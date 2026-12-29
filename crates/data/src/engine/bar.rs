// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use std::{collections::hash_map::Entry, fmt::Debug, mem::discriminant};

use anyhow::Context;
use jiff::tz::TimeZone;
use nautilus_common::{
    cache::Cache,
    clock::{Clock, VirtualClock},
    messages::data::{
        BarsResponse, DataResponseEnvelope, PARAMS_AVAILABLE_END, QuoteRouting, QuotesResponse,
        SubscribeBars, SubscribeCommand, SubscribeIndexPrices, SubscribeMarkPrices, TradesResponse,
        quote_routing,
    },
    msgbus::{self, MStr, Topic, TypedHandler},
    timer::TimeEventHandler,
};
use nautilus_core::{
    DurationNanos, Params, UUID4, UnixNanos,
    datetime::{NANOSECONDS_IN_MILLISECOND, get_timezone},
};
use nautilus_model::{
    data::{Bar, BarType, HasTsInit, IndexPriceUpdate, MarkPriceUpdate, QuoteTick, TradeTick},
    identifiers::{ClientId, InstrumentId},
    types::Quantity,
};

use super::{
    BAR_AGGREGATOR_PRIORITY, BarAggregation, BarAggregator, BarBarHandler, BarQuoteHandler,
    BarTradeHandler, DataCommand, DataEngine, DataResponse, Instrument, Price, PriceType,
    RangeBarAggregator, RangeInclusiveBarAggregator, Rc, RefCell, RenkoBarAggregator,
    RequestBarAggregation, RequestCommand, SubscribeQuotes, SubscribeTrades, TickBarAggregator,
    TickImbalanceBarAggregator, TickRunsBarAggregator, TimeBarAggregator, UnsubscribeBars,
    ValueBarAggregator, ValueImbalanceBarAggregator, ValueRunsBarAggregator, VolumeBarAggregator,
    VolumeImbalanceBarAggregator, VolumeRunsBarAggregator,
    handlers::{Released, WarmupBuffer, WarmupData},
    has_continuous_future_params, has_time_range_pipeline_params, log_error_on_cache_insert,
    process_engine_bar, process_engine_bar_closed_before_update,
    request_bar_aggregation_from_params, request_params,
    requests::{
        FILTER_EXPR, INTERLEAVE, INTERLEAVE_REFUSED, time_zone_from_params,
        validate_reference_bar_sources,
    },
    responses::{parent_request_window, quotes_part},
    switchboard,
    synthetic::synthetic_size,
    time_range::TIME_RANGE_POINT_DATA,
};
use crate::aggregation::TIME_BAR_TIMER_PREFIX;

/// An interleaving request's own state, from before its aggregators start until its bars and its
/// one terminal are out.
#[derive(Debug, Default)]
pub(super) struct InterleavedRequest {
    /// Bars its aggregators completed and not yet delivered.
    bars: Rc<RefCell<Vec<Bar>>>,
    /// The client the request was dispatched to, once resolved.
    client_id: Option<ClientId>,
    /// The request's window and parameters, carried by bars delivered without a response.
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
    params: Option<Params>,
}

/// The replay of a request that builds bars on aggregators of its own: one clock that its
/// builders run on as a subscription's builders run on the engine clock, driven by the engine as a
/// backtest drives its clock (see [`DataEngine::replay_until`]). A pipeline's replay is its
/// parent's: every child answer drives it.
///
/// It records, for each builder, what drives its clock (this replay) and where its bars go (the
/// answer of the request, through the output handler set up with it: parts of an interleaving
/// request's answer, otherwise the cache). Its builders end with the request. Builders kept by
/// request (`update_subscriptions`) run on no replay: they build in historical mode on clocks of
/// their own (see [`DataEngine::setup_bar_aggregator`]).
#[derive(Debug)]
pub(super) struct RequestReplay {
    clock: Rc<RefCell<VirtualClock>>,
    /// The builders it drives, in the request's order.
    builders: Vec<BarAggregatorKey>,
    /// Whether its builders' timers are armed: at the request's `start`, or without one at its
    /// first record.
    armed: bool,
    /// The request's `end`: its answer covers no later.
    end: Option<UnixNanos>,
    /// The engine clock's time when the request was dispatched: its answer covers no later.
    dispatched: UnixNanos,
    /// Whether its answer may not hold every record of its window, so its end of coverage fires
    /// nothing: the request named a `limit`, a filter expression or `point_data` (see
    /// [`window_not_wholly_known`]), or its answer, or a pipeline child's, came as a bare
    /// response (see [`DataEngine::mark_bare_response`]).
    partial: bool,
}

/// The completed answer of an interleaving trades request, delivered by
/// [`DataEngine::finish_interleaved`] after the bars its clean-up completes.
pub(super) struct ClosingPart<'a> {
    /// The completed response, whose identity and window the last parts carry.
    pub(super) resp: &'a TradesResponse,
    /// Its trades after its last delivered bar.
    pub(super) pending: Vec<TradeTick>,
    pub(super) sub_correlation_id: Option<UUID4>,
}

impl DataEngine {
    /// Returns snapshots of the active internal bar aggregations for `instrument_id`.
    ///
    /// Aggregations busy handling an update or processing historical data are omitted.
    pub fn bar_aggregation_snapshots(
        &self,
        instrument_id: InstrumentId,
    ) -> impl Iterator<Item = BarAggregationSnapshot> + '_ {
        self.bar_aggregators
            .iter()
            .filter_map(move |(key, aggregator)| {
                let (bar_type, request_id) = *key;
                if request_id.is_some()
                    || bar_type.instrument_id() != instrument_id
                    || self.bar_aggregators_pending_stop.contains(key)
                    || self.has_pending_shared_bar_aggregation(bar_type)
                {
                    return None;
                }

                let aggregator = aggregator.try_borrow().ok()?;
                if !aggregator.is_running() || aggregator.is_historical() {
                    return None;
                }

                let next_close = aggregator
                    .as_any()
                    .downcast_ref::<TimeBarAggregator>()
                    .and_then(TimeBarAggregator::next_close);
                Some(BarAggregationSnapshot {
                    bar_type,
                    forming: aggregator.bar_forming(),
                    next_close,
                })
            })
    }

    /// Admits a request that sets `interleave`, or refuses it with a reason naming the first
    /// shape on its route that cannot be answered in live order.
    ///
    /// Live order is guaranteed only for bars built directly from the request's own trades, so
    /// the one admitted shape is a trades request for one instrument whose every bar type its
    /// trades feed (see [`why_not_fed_by_trades`], the same test that routes a trade to the
    /// request's aggregators), answered by its client or by a date-range plan: each answer
    /// reaches [`Self::respond_interleaved_trades`]. It sees the request's route in the engine's
    /// routing order: its kind, its client, the pipeline it is a leg of, the pipelines its params
    /// nest it in, its instruments, then its bar types.
    /// Without `interleave`, or with it `false`, the request is admitted at once, unread; so is
    /// a request that aggregates no bars (no `bar_types`, or an empty list), whatever its kind,
    /// route or `interleave` value, which nothing else reads then.
    ///
    /// # Errors
    ///
    /// Returns an error if the request sets `interleave`, aggregates bars (its `bar_types` is
    /// present and not an empty list), and:
    /// - The value is not a boolean.
    /// - It is not a trades request.
    /// - Its client is external (this engine would answer nothing).
    /// - It is a leg of a `RequestJoin` (whose answer is rebuilt as one data type).
    /// - It sets continuous-future or time-range pipeline params (those pipelines feed the
    ///   aggregators apart from the trades the requester is given).
    /// - It does not name exactly one instrument (a batch).
    /// - A bar type it asks is not fed by its trades: a composite (built from other bars),
    ///   a bar type built from quotes, or one of another instrument. The error names the first.
    pub(super) fn admit_interleave(&self, req: &RequestCommand) -> anyhow::Result<()> {
        let params = request_params(req);
        let Some(value) = params.and_then(|params| params.get(INTERLEAVE)) else {
            return Ok(());
        };

        // A request that aggregates no bars is answered as without the parameter: no bars to
        // order. A malformed `bar_types` asks for bars, so it is admitted on and refused below
        let aggregation = request_bar_aggregation_from_params(params);
        if matches!(aggregation, Ok(None)) {
            return Ok(());
        }

        match value.as_bool() {
            Some(true) => {}
            Some(false) => return Ok(()),
            None => anyhow::bail!("{INTERLEAVE_REFUSED}: `interleave` must be a boolean"),
        }

        let RequestCommand::Trades(cmd) = req else {
            anyhow::bail!("{INTERLEAVE_REFUSED}: only a trades request can set `interleave`");
        };

        if let Some(client_id) = req.client_id()
            && self.is_external_client(*client_id)
        {
            anyhow::bail!(
                "{INTERLEAVE_REFUSED}: its client {client_id} is external, so this engine \
                 answers nothing"
            );
        }

        if let Some(&(pipeline_id, _)) = self
            .request_pipeline_parent_request_id
            .get(req.request_id())
        {
            let join_id = self
                .parent_join_request_id
                .get(&pipeline_id)
                .copied()
                .unwrap_or(pipeline_id);
            anyhow::bail!(
                "{INTERLEAVE_REFUSED}: it is a leg of the request join {join_id}, whose answer \
                 is rebuilt as one data type"
            );
        }

        if has_continuous_future_params(params) {
            anyhow::bail!(
                "{INTERLEAVE_REFUSED}: its continuous-future params nest it in a \
                 continuous-future pipeline, which answers bars only"
            );
        }

        if has_time_range_pipeline_params(params) {
            anyhow::bail!(
                "{INTERLEAVE_REFUSED}: its `time_range_generator` nests it in a time-range \
                 pipeline, whose windows feed its bars apart from the trades it is given"
            );
        }

        let [instrument_id] = cmd.instrument_ids.as_slice() else {
            anyhow::bail!(
                "{INTERLEAVE_REFUSED}: it must name exactly one instrument (batches are \
                 refused), received {}",
                cmd.instrument_ids.len(),
            );
        };

        // `None` returned above
        let Some(state) = aggregation? else {
            return Ok(());
        };

        for bar_type in &state.bar_types {
            if let Some(reason) = why_not_fed_by_trades(bar_type, *instrument_id) {
                anyhow::bail!(
                    "{INTERLEAVE_REFUSED}: its bar type {bar_type} is not built from its \
                     trades: {reason}"
                );
            }
        }

        Ok(())
    }

    /// Admits a `RequestJoin` before it adopts `leg_ids`, or refuses it when one of them is an
    /// interleaving request already dispatched.
    ///
    /// A join adopts requests in flight, so such a leg was admitted as a plain request; the join
    /// would rebuild its answer as one data type and lose its bars. The refusal leaves the leg as
    /// it is: it is not adopted, and its own answer delivers its bars, cleans up its entry and
    /// its aggregators, and sends its one terminal.
    ///
    /// # Errors
    ///
    /// Returns an error naming the join and the first such leg.
    pub(super) fn admit_join_legs(&self, join_id: UUID4, leg_ids: &[UUID4]) -> anyhow::Result<()> {
        if let Some(leg_id) = leg_ids
            .iter()
            .find(|leg_id| self.interleaved_requests.contains_key(leg_id))
        {
            anyhow::bail!(
                "{INTERLEAVE_REFUSED}: the request join {join_id} would take {leg_id}, already \
                 dispatched, as a leg and rebuild its answer as one data type"
            );
        }

        Ok(())
    }

    /// Returns whether a registered tick-sourced bar closes before replay data at the same time.
    ///
    /// `is_replayed` identifies bar types supplied by the replay input.
    #[must_use]
    pub fn is_time_bar_close_before_data(
        &self,
        handler: &TimeEventHandler,
        is_replayed: impl Fn(BarType) -> bool,
    ) -> bool {
        let Some(bar_type) = handler
            .event
            .name
            .strip_prefix(TIME_BAR_TIMER_PREFIX)
            .and_then(|name| name.parse::<BarType>().ok())
        else {
            return false;
        };

        let key = bar_aggregator_key(bar_type, None);
        if self.bar_aggregators_pending_stop.contains(&key) {
            return false;
        }

        self.bar_aggregators.get(&key).is_some_and(|aggregator| {
            aggregator
                .borrow()
                .as_any()
                .downcast_ref::<TimeBarAggregator>()
                .is_some_and(|bar| {
                    bar.closes_before_data(handler.event.ts_event, &handler.callback, &is_replayed)
                })
        })
    }

    /// Prepares the aggregators of `request_id` (for a pipeline, its parent) as `state`
    /// describes them. Without `update_subscriptions` they are the request's own and end with it,
    /// on a replay (see [`RequestReplay`]) whose window [`Self::open_request_replay`] records.
    /// With it they are kept under their bar types, made or reused, and build in historical mode
    /// (see [`Self::init_request_bar_aggregators`]).
    pub(super) fn prepare_request_bar_aggregators_from_state(
        &mut self,
        request_id: UUID4,
        state: &RequestBarAggregation,
    ) -> anyhow::Result<()> {
        if !self.can_start_request_bar_aggregators(request_id, state) {
            anyhow::bail!(
                "Cannot request aggregated bars: one of the aggregators in `bar_types` is already running"
            );
        }

        self.request_bar_aggregations
            .insert(request_id, state.clone());

        if !state.update_subscriptions {
            let aggregator_request_id = state.aggregator_request_id(request_id);
            let replay = RequestReplay {
                clock: Rc::new(RefCell::new(VirtualClock::new())),
                builders: state
                    .bar_types
                    .iter()
                    .map(|bar_type| bar_aggregator_key(*bar_type, aggregator_request_id))
                    .filter(|key| !self.bar_aggregators.contains_key(key))
                    .collect(),
                armed: false,
                end: None,
                dispatched: self.clock.borrow().timestamp_ns(),
                partial: false,
            };
            self.request_replays.insert(request_id, replay);
        }

        if let Err(e) = self.init_request_bar_aggregators(request_id, state) {
            self.cleanup_request_bar_aggregators(&request_id);
            return Err(e);
        }

        Ok(())
    }

    pub(super) fn prepare_request_bar_aggregators(
        &mut self,
        req: &RequestCommand,
    ) -> anyhow::Result<()> {
        let request_id = *req.request_id();

        let Some(mut state) = request_bar_aggregation_from_params(request_params(req))? else {
            return Ok(());
        };
        state.end = parent_request_window(Some(req)).1;

        let source = match req {
            RequestCommand::Bars(command) => Some(command.single_bar_type()?),
            _ => None,
        };

        validate_reference_bar_sources(&state.bar_types, source)?;

        // The entry exists before the aggregators that deliver into it
        if state.interleave {
            // Fed in the order live delivers the bars of one trade, so they are produced in it
            state.bar_types.sort_by_cached_key(live_delivery_order);

            let (start, end) = parent_request_window(Some(req));
            let interleaved = InterleavedRequest {
                start,
                end,
                params: request_params(req).cloned(),
                ..InterleavedRequest::default()
            };
            self.interleaved_requests.insert(request_id, interleaved);
        }

        let result = self.prepare_request_bar_aggregators_from_state(request_id, &state);
        if result.is_err() {
            self.interleaved_requests.remove(&request_id);
        } else {
            self.open_request_replay(req);
        }

        result
    }

    /// Returns whether a replay drives the clock of the builder under `key`, a request's own.
    pub(super) fn is_replay_driven(&self, key: &BarAggregatorKey) -> bool {
        self.request_replays
            .values()
            .any(|replay| replay.builders.contains(key))
    }

    /// Records the window of the replay of `req` (for a pipeline, its parent), if it has one:
    /// its `end` and whether its window is not wholly known (see [`window_not_wholly_known`]).
    /// Then arms it at the request's `start`; without one it is armed at its first record.
    pub(super) fn open_request_replay(&mut self, req: &RequestCommand) {
        let request_id = *req.request_id();
        let (start, end) = parent_request_window(Some(req));
        let Some(replay) = self.request_replays.get_mut(&request_id) else {
            return;
        };
        replay.end = end;
        replay.partial = window_not_wholly_known(req);

        if let Some(start) = start {
            self.arm_replay(request_id, start);
        }
    }

    /// Marks the replay that `request_id` feeds, if any, as answered by a bare response, which
    /// does not certify that it holds every record of the window (see
    /// [`RequestReplay::partial`]): the request's own, or for a child of a time-range or
    /// continuous-future pipeline its parent's. A leg of a request's plan feeds no replay of its
    /// own: its answer, empty or not, is a source.
    pub(super) fn mark_bare_response(&mut self, request_id: UUID4) {
        let owner = self
            .time_range_pipeline_parent_request_id
            .get(&request_id)
            .copied()
            .or_else(|| {
                self.continuous_future_child_requests
                    .get(&request_id)
                    .map(|(parent, _)| *parent)
            })
            .unwrap_or(request_id);

        if let Some(replay) = self.request_replays.get_mut(&owner) {
            replay.partial = true;
        }
    }

    /// Returns whether `req` builds bars on a replay (see [`RequestReplay`]): its own, or the one
    /// of the time-range pipeline it is a child of. A request whose replay is not made yet is
    /// read from its parameters: any bar types, kept by request or not.
    #[cfg(feature = "streaming")]
    pub(super) fn builds_bars_on_a_replay(&self, req: &RequestCommand) -> bool {
        let request_id = *req.request_id();
        let owner = self
            .time_range_pipeline_parent_request_id
            .get(&request_id)
            .copied()
            .unwrap_or(request_id);

        self.request_replays.contains_key(&owner)
            || request_bar_aggregation_from_params(request_params(req))
                .ok()
                .flatten()
                .is_some()
    }

    /// Returns the replay clock of `request_id`, `None` for a request without a replay.
    fn replay_clock(&self, request_id: UUID4) -> Option<Rc<RefCell<VirtualClock>>> {
        self.request_replays
            .get(&request_id)
            .map(|replay| Rc::clone(&replay.clock))
    }

    /// Arms the timers of the replay of `request_id` at `instant`, once: the replay clock is set
    /// there first, then each builder with a timer starts it as a subscription's builder does,
    /// in the request's order. Then, as for a subscription's builders, each time bar built from
    /// another time bar of the request is linked to that source's builder, so at one instant
    /// the source closes first and its bar is in the dependent's (see
    /// [`Self::connect_time_bar_source`]).
    fn arm_replay(&mut self, request_id: UUID4, instant: UnixNanos) {
        let Some(replay) = self
            .request_replays
            .get_mut(&request_id)
            .filter(|replay| !replay.armed)
        else {
            return;
        };
        replay.armed = true;
        replay.clock.borrow().set_time(instant);

        for key in &replay.builders {
            if let Some(aggregator) = self.bar_aggregators.get(key)
                && has_timer(&key.0)
            {
                aggregator
                    .borrow_mut()
                    .start_timer(Some(Rc::clone(aggregator)));
            }
        }

        let (bar_types, aggregator_request_id) = self
            .request_bar_aggregations
            .get(&request_id)
            .map_or_default(|state| {
                (
                    state.bar_types.clone(),
                    state.aggregator_request_id(request_id),
                )
            });

        for bar_type in bar_types {
            self.connect_time_bar_source(bar_type, aggregator_request_id);
        }
    }

    /// Readies the replay of `request_id` for a record stamped `ts`, as a backtest readies its
    /// clock for a datum: arms it at `ts` when it is not armed yet, otherwise fires every
    /// deadline strictly before `ts` (see [`Self::drive_replay`]), then sets the replay clock
    /// to `ts`. A deadline at `ts` stays armed until a later record or the end of coverage, so
    /// it fires after every record of its instant (a right-open time bar does not wait for it:
    /// the first record stamped at its close ends it). The clock never moves back: a record stamped
    /// before it fires nothing and is the builders' stale case. Does nothing for a request
    /// without a replay.
    pub(super) fn replay_until(&mut self, request_id: UUID4, ts: UnixNanos) {
        let Some(armed) = self
            .request_replays
            .get(&request_id)
            .map(|replay| replay.armed)
        else {
            return;
        };

        if !armed {
            self.arm_replay(request_id, ts);
            return;
        }

        if let Some(clock) = self.replay_clock(request_id) {
            step_clock(&clock, ts);
        }
    }

    /// Drives the replay of `request_id` through `through`, inclusive (see [`drive_clock`]).
    fn drive_replay(&self, request_id: UUID4, through: UnixNanos) {
        if let Some(clock) = self.replay_clock(request_id) {
            drive_clock(&clock, through);
        }
    }

    /// Drives the replay of `request_id` through the end of its coverage at its completed answer
    /// with no failure reason: `min(end, dispatched)` (`dispatched` without an end), so every
    /// close the answer covered fires and nothing later. An answer that may not hold every record
    /// of the window (see [`RequestReplay::partial`]) does not drive it.
    pub(super) fn end_replay_coverage(&self, request_id: UUID4) {
        let Some(replay) = self
            .request_replays
            .get(&request_id)
            .filter(|replay| !replay.partial)
        else {
            return;
        };
        let covered = replay
            .end
            .map_or(replay.dispatched, |end| end.min(replay.dispatched));

        self.drive_replay(request_id, covered);
    }

    /// Records the client an interleaving request (or a leg of its pipeline) was dispatched to.
    pub(super) fn record_interleaved_client(&mut self, request_id: UUID4, client_id: ClientId) {
        let owner = self
            .request_pipeline_parent_request_id
            .get(&request_id)
            .map_or(request_id, |&(parent_id, _)| parent_id);

        if let Some(interleaved) = self.interleaved_requests.get_mut(&owner) {
            interleaved.client_id = Some(client_id);
        }
    }

    /// Ends the historical data of the builder under `key`: feeds it the live records held for
    /// its subscription; then, with `drain_through`, fires with no update the closes due through
    /// it that those records did not (see [`BarAggregator::advance_historical`]), so an interval
    /// the request's window covered closes in it; then fires a close deferred at the last
    /// record's instant.
    fn finish_historical_bar_aggregator(
        &mut self,
        key: &BarAggregatorKey,
        has_live_handlers: bool,
        drain_through: Option<UnixNanos>,
    ) {
        let warmup = self.bar_aggregator_warmups.remove(key);

        // Replay buffered updates before closing their last historical interval
        if has_live_handlers
            && let Some(warmup) = warmup
            && let Some(aggregator) = self.bar_aggregators.get(key)
        {
            warmup.release(aggregator.borrow_mut().as_mut());
        }

        if let Some(through) = drain_through
            && let Some(aggregator) = self.bar_aggregators.get(key)
        {
            aggregator.borrow_mut().advance_historical(through);
        }

        if let Some(aggregator) = self.bar_aggregators.get(key)
            && let Some(aggregator) = aggregator
                .borrow_mut()
                .as_any_mut()
                .downcast_mut::<TimeBarAggregator>()
        {
            aggregator.flush_pending_historical_bar();
        }
    }

    /// Fires the closes of the historical builders of a request that keeps them
    /// (`update_subscriptions`) due strictly before a record stamped `ts` of its interleaved
    /// answer: each builder, in the request's order, advances through `ts` minus 1 ns (see
    /// [`BarAggregator::advance_historical`]). A close at `ts` waits for a later record.
    fn advance_historical_bar_aggregators(&self, state: &RequestBarAggregation, ts: UnixNanos) {
        let through = ts.saturating_sub(DurationNanos::new(1));

        for bar_type in &state.bar_types {
            self.update_request_bar_aggregator(*bar_type, None, |aggregator| {
                aggregator.advance_historical(through);
            });
        }
    }

    fn can_start_request_bar_aggregators(
        &self,
        request_id: UUID4,
        state: &RequestBarAggregation,
    ) -> bool {
        let aggregator_request_id = state.aggregator_request_id(request_id);
        state.bar_types.iter().all(|bar_type| {
            let key = bar_aggregator_key(*bar_type, aggregator_request_id);
            self.bar_aggregators
                .get(&key)
                .is_none_or(|aggregator| !aggregator.borrow().is_running())
        })
    }

    /// Makes the aggregators of `request_id` as `state` describes them, or reuses an existing
    /// one (only its time zone is checked), and sets them running. A request's own are set up as
    /// a subscription's builders on the clock of its replay, armed at its start (see
    /// [`RequestReplay`]). Builders kept by request (`update_subscriptions`) have no replay: each
    /// is set up for historical data (see [`Self::setup_bar_aggregator`]).
    fn init_request_bar_aggregators(
        &mut self,
        request_id: UUID4,
        state: &RequestBarAggregation,
    ) -> anyhow::Result<()> {
        let aggregator_request_id = state.aggregator_request_id(request_id);
        let replay_clock = self
            .request_replays
            .get(&request_id)
            .map(|replay| Rc::clone(&replay.clock));

        for bar_type in &state.bar_types {
            self.create_bar_aggregator_for_key(
                *bar_type,
                aggregator_request_id,
                state.skip_first_non_full_bar,
                state.time_zone.clone(),
            )?;

            let key = bar_aggregator_key(*bar_type, aggregator_request_id);
            match &replay_clock {
                Some(replay_clock) => {
                    if has_timer(bar_type)
                        && let Some(aggregator) = self.bar_aggregators.get(&key)
                    {
                        let clock: Rc<RefCell<dyn Clock>> = Rc::clone(replay_clock) as _;
                        aggregator.borrow_mut().set_clock(clock);
                    }
                }
                None => self.setup_bar_aggregator(*bar_type, true, aggregator_request_id)?,
            }

            if let Some(aggregator) = self.bar_aggregators.get(&key) {
                if state.disable_build_with_no_updates {
                    aggregator.borrow_mut().set_build_with_no_updates(false);
                }

                aggregator.borrow_mut().set_is_running(true);
            }

            if state.update_subscriptions {
                self.bar_aggregator_warmups
                    .insert(key, BarAggregatorWarmup::new(*bar_type));
            }
        }

        self.set_request_bar_aggregator_chain_handlers(request_id, state, replay_clock.is_none());

        Ok(())
    }

    fn set_request_bar_aggregator_chain_handlers(
        &self,
        request_id: UUID4,
        state: &RequestBarAggregation,
        historical: bool,
    ) {
        let aggregator_request_id = state.aggregator_request_id(request_id);

        for bar_type in &state.bar_types {
            let key = bar_aggregator_key(*bar_type, aggregator_request_id);

            let Some(aggregator) = self.bar_aggregators.get(&key).cloned() else {
                continue;
            };

            let downstream: Vec<_> = state
                .bar_types
                .iter()
                .filter(|candidate| {
                    candidate.is_composite()
                        && candidate.composite().standard() == bar_type.standard()
                })
                .filter_map(|candidate| {
                    let key = bar_aggregator_key(*candidate, aggregator_request_id);
                    self.bar_aggregators.get(&key).cloned()
                })
                .collect();

            let cache = Rc::clone(&self.cache);
            let interleaved = self.interleaved_requests.get(&request_id);
            let interleaved_bars = interleaved.map(|interleaved| Rc::clone(&interleaved.bars));

            let handler: Box<dyn FnMut(Bar)> = Box::new(move |bar: Bar| {
                // Request-generated bars are delivered only through the cache, or as response
                // parts when the request interleaves, each part's bars entering the cache as it
                // is delivered.
                if let Some(interleaved_bars) = &interleaved_bars {
                    interleaved_bars.borrow_mut().push(bar);
                } else if let Err(e) = cache.as_ref().borrow_mut().add_bar_historical(bar) {
                    log_error_on_cache_insert(&e);
                }

                for aggregator in &downstream {
                    aggregator.borrow_mut().handle_bar(bar);
                }
            });

            // A replay's builder computes as a subscription's, not in historical mode; a builder
            // kept by request computes historically, on its own clock
            aggregator
                .borrow_mut()
                .set_historical_mode(historical, handler);
        }
    }

    /// Ends the request's aggregators on a failure or a clean-up (see
    /// [`Self::release_request_bar_aggregators`]). Returns whether the request aggregated bars.
    pub(super) fn cleanup_request_bar_aggregators(&mut self, request_id: &UUID4) -> bool {
        let aggregates = self.request_bar_aggregations.contains_key(request_id);
        self.release_request_bar_aggregators(request_id, false);
        aggregates
    }

    /// Ends the request's aggregators: on its completed answer with no failure reason
    /// (`succeeded`), or on a failure, an expiry or a clean-up. The entry of an interleaving
    /// request still held here goes with them, its bars undelivered: only
    /// [`Self::finish_interleaved`], which takes the entry first, delivers them.
    ///
    /// A request's own builders stop with it. Builders kept by request (`update_subscriptions`)
    /// finish their historical data, sources first, so the bars of a source's held live data
    /// reach its dependents still in historical mode (see
    /// [`Self::finish_historical_bar_aggregator`]); after a success each first fires the closes
    /// due through the request's `end`, or the engine clock's time when that is earlier. A
    /// builder whose subscription was held back while the request ran is then set up as that
    /// subscription's (see [`Self::setup_bar_aggregator`]); any other stays idle in historical
    /// mode, until a later request of its bar type reuses it or a subscription takes it.
    pub(super) fn release_request_bar_aggregators(&mut self, request_id: &UUID4, succeeded: bool) {
        self.drop_live_hold(*request_id);
        self.interleaved_requests.remove(request_id);
        self.request_replays.remove(request_id);

        let Some(state) = self.request_bar_aggregations.remove(request_id) else {
            return;
        };

        if !state.update_subscriptions {
            for bar_type in &state.bar_types {
                if let Err(e) = self.stop_bar_aggregator(*bar_type, Some(*request_id)) {
                    log::error!("Error stopping request bar aggregator for {bar_type}: {e}");
                }
            }
            return;
        }

        let now = self.clock.borrow().timestamp_ns();
        let drain_through = succeeded.then(|| state.end.map_or(now, |end| end.min(now)));

        for bar_type in sources_before_dependents(&state.bar_types) {
            let key = bar_aggregator_key(bar_type, None);
            let has_live_handlers = self.bar_aggregator_handlers.contains_key(&key);

            self.finish_historical_bar_aggregator(&key, has_live_handlers, drain_through);

            let live_bar_type =
                self.subscriptions_bar_aggregation
                    .get(&key.0)
                    .map_or(bar_type, |subscription| {
                        subscription
                            .command
                            .single_bar_type()
                            .expect("retained aggregation has one bar type")
                    });

            let keep_running = has_live_handlers
                && match self.setup_bar_aggregator(live_bar_type, false, None) {
                    Ok(()) => true,
                    Err(e) => {
                        log::error!(
                            "Error starting live request bar aggregator for {bar_type}: {e}"
                        );
                        false
                    }
                };

            if let Some(aggregator) = self.bar_aggregators.get(&key) {
                aggregator.borrow_mut().set_is_running(keep_running);
            }

            let stop_after_request = self.bar_aggregators_pending_stop.contains(&key)
                && !self.has_pending_shared_bar_aggregation(bar_type);

            if stop_after_request && let Err(e) = self.stop_bar_aggregator(bar_type, None) {
                log::error!("Error stopping request bar aggregator for {bar_type}: {e}");
            }
        }
    }

    /// Feeds an answer of a request that does not interleave to its aggregators (see
    /// [`Self::feed_request_bar_aggregators`]), their bars entering the cache as they are built.
    ///
    /// A `completed` answer ends the request. With no `failure` reason it first drives the
    /// request's replay through the end of its coverage (see [`Self::end_replay_coverage`]),
    /// once: for a pipeline, this is its parent's terminal, after every child answer. Then its
    /// aggregators are ended (see [`Self::release_request_bar_aggregators`]).
    pub(super) fn process_request_bar_aggregation_response(
        &mut self,
        resp: &DataResponse,
        completed: bool,
        failure: Option<&str>,
    ) {
        let correlation_id = *resp.correlation_id();

        let Some(state) = self.request_bar_aggregations.get(&correlation_id).cloned() else {
            return;
        };

        self.feed_request_bar_aggregators(&state, correlation_id, resp);

        if completed {
            if failure.is_none() {
                self.end_replay_coverage(correlation_id);
            }

            self.release_request_bar_aggregators(&correlation_id, failure.is_none());
        }
    }

    /// Lowers the `end` of the bar aggregation of `resp`'s request, through which the builders
    /// it keeps are drained (see [`Self::release_request_bar_aggregators`]), to the answer's real
    /// end: its `end`, when its source's data ended before the request's (it carries
    /// [`PARAMS_AVAILABLE_END`]). An answer without it leaves the request's `end`.
    pub(super) fn end_request_bar_aggregation_at_real_end(&mut self, resp: &TradesResponse) {
        let ended_early = resp
            .params
            .as_ref()
            .is_some_and(|params| params.contains_key(PARAMS_AVAILABLE_END));

        if let (true, Some(real_end)) = (ended_early, resp.end)
            && let Some(state) = self.request_bar_aggregations.get_mut(&resp.correlation_id)
        {
            state.end = Some(state.end.map_or(real_end, |end| end.min(real_end)));
        }
    }

    /// Feeds the quotes, trades or bars of `resp` to the aggregators of `request_id` (for a
    /// pipeline, its parent), one record at a time. Before each record its replay, when it has
    /// one, fires the closes due strictly before the record's `ts_init` (see
    /// [`Self::replay_until`]); a builder kept by request fires its own on each update.
    pub(super) fn feed_request_bar_aggregators(
        &mut self,
        state: &RequestBarAggregation,
        request_id: UUID4,
        resp: &DataResponse,
    ) {
        match resp {
            DataResponse::Quotes(r) => {
                for quote in r.data.iter() {
                    self.replay_until(request_id, quote.ts_init);
                    self.update_request_bar_aggregators_from_quote(state, request_id, *quote);
                }
            }
            DataResponse::Trades(r) => {
                for trade in r.data.iter() {
                    self.replay_until(request_id, trade.ts_init);
                    self.update_request_bar_aggregators_from_trade(state, request_id, *trade);
                }
            }
            DataResponse::Bars(r) => {
                for bar in r.data.iter() {
                    self.replay_until(request_id, bar.ts_init);
                    self.update_request_bar_aggregators_from_bar(state, request_id, *bar);
                }
            }
            _ => {}
        }
    }

    /// Answers a trades request that set `interleave` with response parts in live order.
    ///
    /// Trades feed the request aggregators one at a time; admission leaves only bar types its
    /// trades feed (see [`Self::admit_interleave`]). Before each trade (and, in a merged answer, before each quote: see [`Self::send_interleaved_quotes`])
    /// the closes due strictly before it fire: on the request's replay (see
    /// [`Self::replay_until`]), in the order of their closes, or, for builders kept by request,
    /// builder by builder (see [`Self::advance_historical_bar_aggregators`]). Time bars and
    /// `RANGE` bars completed at their daily boundary go out before the trade. A bar a trade completes is delivered
    /// before that trade, except a `RANGE_INCLUSIVE` bar, which contains its completing trade and
    /// is delivered after it (the live publication order). The aggregators are fed in live's order (see [`live_delivery_order`]), so bars of
    /// different types one trade completes come in the order live publishes them. Each bar
    /// delivery first sends the trades gathered since the previous one; each bar is a part of
    /// its own, in the order the aggregators produced it, and enters the cache only as
    /// its part is sent, so a trade's or a bar's handler finds in the cache the bars live
    /// publication has cached by then. The last part of a partial envelope, the trades after
    /// the last completed bar (possibly none), is sent as a part; a completed envelope ends the
    /// request through [`Self::finish_interleaved`], with its reason.
    pub(super) fn respond_interleaved_trades(
        &mut self,
        resp: &TradesResponse,
        state: &RequestBarAggregation,
        envelope: &DataResponseEnvelope,
    ) {
        let request_id = resp.correlation_id;
        let bars = self.interleaved_bars(request_id);
        let mut pending = Vec::new();
        // A `hold_live` request's report of its seam (see `live_tail`)
        self.note_answer_trades(request_id, &resp.data);
        // An open session's answer is held back at its newest exchange time (see `live_tail`)
        let held_back = self.holds_back_answer(request_id);

        for trade in resp.data.iter() {
            if held_back {
                let released = self.hold_back_answer_trade(request_id, *trade);
                self.release_answer_records(resp, state, &bars, &mut pending, released);
            } else {
                self.feed_interleaved_trade(resp, state, &bars, &mut pending, *trade);
            }
        }

        if envelope.completed() {
            let closing = ClosingPart {
                resp,
                pending,
                sub_correlation_id: envelope.sub_correlation_id(),
            };
            let failure = envelope.failure_reason().map(str::to_owned);
            self.finish_interleaved(request_id, failure, Some(closing));
            return;
        }

        let last = DataResponseEnvelope::new(
            DataResponse::Trades(trades_part(resp, pending)),
            false,
            envelope.sub_correlation_id(),
        )
        .with_correlation_id(*envelope.correlation_id());
        msgbus::send_response_envelope(&last);
    }

    /// The bars the aggregators of the interleaving request `request_id` completed and that are
    /// not delivered yet (none when it does not interleave).
    pub(super) fn interleaved_bars(&self, request_id: UUID4) -> Rc<RefCell<Vec<Bar>>> {
        self.interleaved_requests
            .get(&request_id)
            .map_or_default(|interleaved| Rc::clone(&interleaved.bars))
    }

    /// Feeds `trade`, of the interleaving answer `resp`, to its request's aggregators (see
    /// [`Self::respond_interleaved_trades`]): the closes due before it fire first, each bar sent
    /// after the trades gathered in `pending`; the trade then joins `pending`, before or after the
    /// bars it completes.
    pub(super) fn feed_interleaved_trade(
        &mut self,
        resp: &TradesResponse,
        state: &RequestBarAggregation,
        bars: &Rc<RefCell<Vec<Bar>>>,
        pending: &mut Vec<TradeTick>,
        trade: TradeTick,
    ) {
        let request_id = resp.correlation_id;

        // The closes due before the trade, each bar before it
        if state.update_subscriptions {
            self.advance_historical_bar_aggregators(state, trade.ts_init);
        } else {
            self.replay_until(request_id, trade.ts_init);
        }
        let fired = std::mem::take(&mut *bars.borrow_mut());
        send_interleaved_bars(&self.cache, resp, pending, fired);

        self.update_request_bar_aggregators_from_trade(state, request_id, trade);

        let completed = std::mem::take(&mut *bars.borrow_mut());
        let (after, before): (Vec<Bar>, Vec<Bar>) = completed
            .into_iter()
            .partition(is_delivered_after_its_trade);

        send_interleaved_bars(&self.cache, resp, pending, before);
        pending.push(trade);
        send_interleaved_bars(&self.cache, resp, pending, after);
    }

    /// Sends `quotes`, one run of quotes of a `quotes` request's merged answer (see
    /// [`Self::send_quote_parts`]), through the ordinary response route.
    ///
    /// For an interleaving request the run is split where a close is due: before each quote, as
    /// before a trade (see [`Self::respond_interleaved_trades`]), the closes due strictly before
    /// the quote's `ts_init` fire, and their bars go out before the quote, each a part of its own
    /// with the identity of the answer's `trades` and entering the cache as it is sent (see
    /// [`send_interleaved_bars`]); the quotes before them are sent first, as one part. A close
    /// at the quote's own instant stays armed, so the quote comes before the bar closing then,
    /// as a backtest runs a timer due at a datum's stamp after that datum (a left-open bar; a
    /// backtest closes a right-open bar before the data stamped at its close, and here the quote
    /// still comes first). Otherwise the quotes
    /// go out as before: in their order, each stretch one quotes part through the route, which
    /// caches it. Any other request's run goes out whole.
    ///
    /// The quotes feed none of the request's builders: admission leaves only bar types its
    /// trades feed (see [`Self::admit_interleave`]), so a quote moves the request's time and
    /// changes no bar.
    pub(super) fn send_interleaved_quotes(
        &mut self,
        trades: &TradesResponse,
        quotes: QuotesResponse,
    ) {
        let request_id = quotes.correlation_id;
        let kept = self
            .request_bar_aggregations
            .get(&request_id)
            .filter(|state| state.update_subscriptions)
            .cloned();
        let bars = self
            .interleaved_requests
            .get(&request_id)
            .filter(|_| self.request_replays.contains_key(&request_id) || kept.is_some())
            .map(|interleaved| Rc::clone(&interleaved.bars));

        let Some(bars) = bars else {
            let part = DataResponse::Quotes(quotes);
            self.process_response_envelope(DataResponseEnvelope::new(part, false, None));
            return;
        };

        let mut run = Vec::new();

        for quote in quotes.data.iter() {
            // The closes due before the quote, each bar before it
            match &kept {
                Some(state) => self.advance_historical_bar_aggregators(state, quote.ts_init),
                None => self.replay_until(request_id, quote.ts_init),
            }
            let fired = std::mem::take(&mut *bars.borrow_mut());

            if !fired.is_empty() {
                if !run.is_empty() {
                    let part = DataResponse::Quotes(quotes_part(&quotes, std::mem::take(&mut run)));
                    self.process_response_envelope(DataResponseEnvelope::new(part, false, None));
                }
                send_interleaved_bars(&self.cache, trades, &mut Vec::new(), fired);
            }
            run.push(*quote);
        }

        if !run.is_empty() {
            let part = DataResponse::Quotes(quotes_part(&quotes, run));
            self.process_response_envelope(DataResponseEnvelope::new(part, false, None));
        }
    }

    /// Ends an interleaving request: on its completed answer (`closing`), on a payload-free
    /// answer, or on expiry.
    ///
    /// At a completed answer with no failure reason, first drives the request's replay through
    /// the end of its coverage (see [`Self::end_replay_coverage`]). Then takes the request's
    /// entry, cleans up its aggregators, and delivers the bars that end and that clean-up completed, each
    /// a part of its own in the order they were produced, entering the cache just before its
    /// part is sent: with the answer's identity, after the answer's trades; or, when there is
    /// no answer and a client was resolved, with the dispatched client's identity and the
    /// request's window (none otherwise, and they do not enter the cache). Then sends exactly
    /// one terminal, the answer's last trades part when there is one, carrying `failure` when
    /// there is a reason.
    ///
    /// A payload-free answer with no failure reason ends the request as a successful answer with
    /// a payload does: it certifies that the request's window holds no more records.
    pub(super) fn finish_interleaved(
        &mut self,
        request_id: UUID4,
        failure: Option<String>,
        mut closing: Option<ClosingPart<'_>>,
    ) {
        // A `hold_live` request's answer delivers its live tail first (see `live_tail`)
        let Some((failure, tail)) = self.deliver_live_tail(request_id, failure, closing.as_mut())
        else {
            return;
        };
        let closing = match &tail {
            Some(resp) => Some(ClosingPart {
                resp,
                pending: Vec::new(),
                sub_correlation_id: closing.and_then(|closing| closing.sub_correlation_id),
            }),
            None => closing,
        };

        self.complete_interleaved(request_id, failure, closing);
    }

    pub(super) fn complete_interleaved(
        &mut self,
        request_id: UUID4,
        failure: Option<String>,
        closing: Option<ClosingPart<'_>>,
    ) {
        let succeeded = failure.is_none();

        if succeeded {
            self.end_replay_coverage(request_id);
        }

        let interleaved = self
            .interleaved_requests
            .remove(&request_id)
            .unwrap_or_default();
        self.release_request_bar_aggregators(&request_id, succeeded);
        let remaining = std::mem::take(&mut *interleaved.bars.borrow_mut());

        let terminal = if let Some(ClosingPart {
            resp,
            mut pending,
            sub_correlation_id,
        }) = closing
        {
            send_interleaved_bars(&self.cache, resp, &mut pending, remaining);
            DataResponseEnvelope::new(
                DataResponse::Trades(trades_part(resp, pending)),
                true,
                sub_correlation_id,
            )
            .with_correlation_id(request_id)
        } else {
            if let Some(client_id) = interleaved.client_id {
                let ts_init = self.clock.borrow().timestamp_ns();
                for bar in remaining {
                    send_bar_part(
                        &self.cache,
                        request_id,
                        client_id,
                        (interleaved.start, interleaved.end),
                        ts_init,
                        interleaved.params.as_ref(),
                        bar,
                    );
                }
            }
            DataResponseEnvelope::terminal(request_id, None)
        };

        let terminal = match failure {
            Some(reason) => terminal.with_failure(reason),
            None => terminal,
        };
        msgbus::send_response_envelope(&terminal);
    }

    pub(super) fn update_request_bar_aggregators_from_quote(
        &self,
        state: &RequestBarAggregation,
        request_id: UUID4,
        quote: QuoteTick,
    ) {
        let aggregator_request_id = state.aggregator_request_id(request_id);

        for bar_type in &state.bar_types {
            if bar_type.is_composite()
                || bar_type.instrument_id() != quote.instrument_id
                || !matches!(
                    bar_type.spec().price_type,
                    PriceType::Bid | PriceType::Ask | PriceType::Mid,
                )
            {
                continue;
            }

            self.update_request_bar_aggregator(*bar_type, aggregator_request_id, |aggregator| {
                aggregator.handle_quote(quote);
            });
        }
    }

    pub(super) fn update_request_bar_aggregators_from_trade(
        &self,
        state: &RequestBarAggregation,
        request_id: UUID4,
        trade: TradeTick,
    ) {
        let aggregator_request_id = state.aggregator_request_id(request_id);

        for bar_type in &state.bar_types {
            if why_not_fed_by_trades(bar_type, trade.instrument_id).is_some() {
                continue;
            }

            self.update_request_bar_aggregator_with_history(
                *bar_type,
                aggregator_request_id,
                &trade,
                |aggregator| aggregator.handle_trade(trade),
            );
        }
    }

    pub(super) fn update_request_bar_aggregators_from_bar(
        &self,
        state: &RequestBarAggregation,
        request_id: UUID4,
        bar: Bar,
    ) {
        let aggregator_request_id = state.aggregator_request_id(request_id);

        for bar_type in &state.bar_types {
            if !bar_type.is_composite()
                || bar_type.composite().standard() != bar.bar_type.standard()
            {
                continue;
            }

            self.update_request_bar_aggregator_with_history(
                *bar_type,
                aggregator_request_id,
                &bar,
                |aggregator| aggregator.handle_bar(bar),
            );
        }
    }

    fn update_request_bar_aggregator_with_history<T, F>(
        &self,
        bar_type: BarType,
        request_id: Option<UUID4>,
        item: &T,
        update: F,
    ) where
        T: WarmupData,
        F: FnOnce(&mut dyn BarAggregator),
    {
        let mut counted = false;
        self.update_request_bar_aggregator(bar_type, request_id, |aggregator| {
            let applied = aggregator.updates_applied();
            update(aggregator);
            counted = aggregator.updates_applied() != applied;
        });

        if !counted {
            return;
        }

        let key = bar_aggregator_key(bar_type, request_id);

        if let Some(warmup) = self
            .bar_aggregator_warmups
            .get(&key)
            .and_then(T::warmup_buffer)
        {
            warmup.record_history(item);
        }
    }

    pub(super) fn update_request_bar_aggregator<F>(
        &self,
        bar_type: BarType,
        request_id: Option<UUID4>,
        update: F,
    ) where
        F: FnOnce(&mut dyn BarAggregator),
    {
        let key = bar_aggregator_key(bar_type, request_id);

        let Some(aggregator) = self.bar_aggregators.get(&key) else {
            log::error!("Cannot update request bar aggregator: no aggregator found for {bar_type}");
            return;
        };

        update(aggregator.borrow_mut().as_mut());
    }

    pub(super) fn subscribe_bars(&mut self, cmd: &SubscribeBars) -> anyhow::Result<()> {
        let bar_type = cmd
            .single_bar_type()
            .expect("native engine receives one bar type");

        if bar_type.instrument_id().is_synthetic()
            && (bar_type.is_externally_aggregated()
                || bar_type.composite().is_externally_aggregated())
        {
            anyhow::bail!(
                "Cannot subscribe for externally aggregated synthetic instrument bar data"
            );
        }

        if bar_type.is_internally_aggregated() {
            self.start_bar_aggregation(cmd)?;
        }

        Ok(())
    }

    pub(super) fn unsubscribe_bars(&mut self, cmd: &UnsubscribeBars) {
        let bar_type = cmd
            .single_bar_type()
            .expect("native engine receives one bar type");

        // Don't remove aggregator if other exact-topic subscribers still exist
        let topic = switchboard::get_bars_topic(bar_type.standard());
        if msgbus::exact_subscriber_count_bars(topic) > 0 {
            return;
        }

        if self
            .continuous_future_subscriptions
            .contains_key(&bar_type.standard())
        {
            self.unsubscribe_continuous_future_bars(cmd);
            return;
        }

        let retained = self
            .subscriptions_bar_aggregation
            .get(&bar_type.standard())
            .map(|subscription| subscription.command.clone());

        let command = retained.map_or_else(
            || cmd.clone(),
            |subscribe| {
                UnsubscribeBars::new(
                    subscribe.bar_types,
                    subscribe.client_id,
                    subscribe.venue,
                    cmd.command_id,
                    cmd.ts_init,
                    Some(subscribe.command_id),
                    subscribe.params,
                )
            },
        );

        let key = bar_aggregator_key(bar_type, None);

        // History retains this instance after its live-source ownership was released
        if self.bar_aggregators_pending_stop.contains(&key) {
            return;
        }

        if self.bar_aggregators.contains_key(&key) {
            let result = if self.has_pending_shared_bar_aggregation(bar_type) {
                // Release live data without canceling an accepted historical aggregation
                self.unsubscribe_bar_aggregator_handlers(&key);
                self.bar_aggregators_pending_stop.insert(key);
                Ok(())
            } else {
                self.stop_bar_aggregator(bar_type, None)
            };

            match result {
                Ok(()) => {
                    if let Some(subscription) = self
                        .subscriptions_bar_aggregation
                        .remove(&bar_type.standard())
                        && let Some(source) = subscription.source
                    {
                        self.release_source_subscription(
                            source,
                            command.ts_init,
                            Some(command.command_id),
                        );
                    }
                }
                Err(e) => log::error!("Error stopping bar aggregator for {bar_type}: {e}"),
            }
        }

        self.release_composite_bar_source(&command);
    }

    fn release_composite_bar_source(&mut self, command: &UnsubscribeBars) {
        // After stopping a composite, release its source through `unsubscribe_bars`, which frees
        // the client feed recorded in the source's retained command.
        if command
            .single_bar_type()
            .expect("retained aggregation has one bar type")
            .is_composite()
        {
            let source_type = command
                .single_bar_type()
                .expect("retained aggregation has one bar type")
                .composite();

            if self
                .bar_aggregators
                .contains_key(&bar_aggregator_key(source_type, None))
            {
                self.unsubscribe_bars(&UnsubscribeBars::new(
                    source_type,
                    command.client_id,
                    command.venue,
                    UUID4::new(),
                    command.ts_init,
                    Some(command.command_id),
                    command.params.clone(),
                ));
            }
        }
    }

    fn has_pending_shared_bar_aggregation(&self, bar_type: BarType) -> bool {
        self.request_bar_aggregations.values().any(|state| {
            state.update_subscriptions
                && state
                    .bar_types
                    .iter()
                    .any(|requested| requested.standard() == bar_type.standard())
        })
    }

    fn create_bar_aggregator(
        &self,
        bar_type: BarType,
        price_precision: u8,
        size_precision: u8,
        price_increment: Price,
        skip_first_non_full_bar: Option<bool>,
        time_zone: TimeZone,
    ) -> Box<dyn BarAggregator> {
        let cache = Rc::clone(&self.cache);
        let validate_sequence = self.config.validate_data_sequence;

        let handler = move |bar: Bar| {
            process_engine_bar(&cache, validate_sequence, true, bar);
        };

        let clock = Rc::clone(&self.clock);
        let config = self.config.clone();
        if bar_type.spec().is_time_aggregated() {
            let time_bars_origin_offset = config
                .time_bars_origin_offset
                .get(&bar_type.spec().aggregation)
                .map(|duration| jiff::SignedDuration::try_from(*duration).unwrap_or_default());

            Box::new(TimeBarAggregator::new(
                bar_type,
                price_precision,
                size_precision,
                clock,
                handler,
                config.time_bars_build_with_no_updates,
                config.time_bars_timestamp_on_close,
                config.time_bars_interval_type,
                time_bars_origin_offset,
                time_zone,
                config.time_bars_build_delay,
                skip_first_non_full_bar.unwrap_or(config.time_bars_skip_first_non_full_bar),
            ))
        } else {
            match bar_type.spec().aggregation {
                BarAggregation::Tick => Box::new(TickBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::TickImbalance => Box::new(TickImbalanceBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::TickRuns => Box::new(TickRunsBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::Volume => Box::new(VolumeBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::VolumeImbalance => Box::new(VolumeImbalanceBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::VolumeRuns => Box::new(VolumeRunsBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::Value => Box::new(ValueBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::ValueImbalance => Box::new(ValueImbalanceBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::ValueRuns => Box::new(ValueRunsBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::Renko => Box::new(RenkoBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    price_increment,
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::Range => Box::new(RangeBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    price_increment,
                    time_zone,
                    config
                        .time_bars_origin_offset
                        .get(&BarAggregation::Range)
                        .map_or(jiff::SignedDuration::ZERO, |duration| {
                            jiff::SignedDuration::try_from(*duration).unwrap_or_default()
                        }),
                    handler,
                )) as Box<dyn BarAggregator>,
                BarAggregation::RangeInclusive => Box::new(RangeInclusiveBarAggregator::new(
                    bar_type,
                    price_precision,
                    size_precision,
                    price_increment,
                    time_zone,
                    config
                        .time_bars_origin_offset
                        .get(&BarAggregation::RangeInclusive)
                        .map_or(jiff::SignedDuration::ZERO, |duration| {
                            jiff::SignedDuration::try_from(*duration).unwrap_or_default()
                        }),
                    handler,
                )) as Box<dyn BarAggregator>,
                other => unreachable!(
                    "Unsupported internal bar aggregation dispatch for {other:?}; update `create_bar_aggregator`"
                ),
            }
        }
    }

    pub(super) fn create_bar_aggregator_for_key(
        &mut self,
        bar_type: BarType,
        request_id: Option<UUID4>,
        skip_first_non_full_bar: Option<bool>,
        time_zone: Option<TimeZone>,
    ) -> anyhow::Result<()> {
        let spec = bar_type.spec();
        anyhow::ensure!(
            !matches!(spec.price_type, PriceType::Mark | PriceType::Index)
                || spec.is_time_aggregated(),
            "Cannot aggregate {bar_type}: MARK and INDEX require time aggregation",
        );

        let key = bar_aggregator_key(bar_type, request_id);
        let time_zone = self.bar_aggregator_time_zone(time_zone)?;

        if self.bar_aggregators.contains_key(&key) {
            anyhow::ensure!(
                self.bar_aggregator_reusable(&key, &time_zone),
                "Cannot reuse bar aggregator {bar_type} with a different time zone"
            );

            return Ok(());
        }

        let id = bar_type.instrument_id();

        let (price_precision, size_precision, price_increment) = {
            let cache = self.cache.borrow();
            if let Some(instrument) = cache.instrument(&id) {
                (
                    instrument.price_precision(),
                    instrument.size_precision(),
                    instrument.price_increment(),
                )
            } else if let Some(synthetic) = cache.synthetic(&id) {
                (
                    synthetic.price_precision,
                    synthetic_size().precision,
                    synthetic.price_increment,
                )
            } else {
                anyhow::bail!("Cannot start bar aggregation: no instrument found for {id}");
            }
        };

        let aggregator = self.create_bar_aggregator(
            bar_type,
            price_precision,
            size_precision,
            price_increment,
            skip_first_non_full_bar,
            time_zone,
        );
        debug_assert_eq!(
            aggregator.bar_type(),
            key.0,
            "aggregator bar type must match its standardized key"
        );
        self.bar_aggregators
            .insert(key, Rc::new(RefCell::new(aggregator)));

        Ok(())
    }

    /// Returns the time zone a builder is made with: `time_zone`, else the configured
    /// `time_bars_time_zone`, else UTC.
    ///
    /// # Errors
    ///
    /// Returns an error if the configured `time_bars_time_zone` is invalid.
    fn bar_aggregator_time_zone(&self, time_zone: Option<TimeZone>) -> anyhow::Result<TimeZone> {
        match time_zone {
            Some(zone) => Ok(zone),
            None => get_timezone(self.config.time_bars_time_zone.as_deref().unwrap_or("UTC"))
                .context("invalid `time_bars_time_zone` configuration"),
        }
    }

    /// Returns whether the builder under `key` can be used with `time_zone`: a time bar's builder
    /// only with its own.
    fn bar_aggregator_reusable(&self, key: &BarAggregatorKey, time_zone: &TimeZone) -> bool {
        self.bar_aggregators.get(key).is_none_or(|aggregator| {
            aggregator
                .borrow()
                .as_any()
                .downcast_ref::<TimeBarAggregator>()
                .is_none_or(|aggregator| aggregator.time_zone() == time_zone)
        })
    }

    fn start_bar_aggregation(&mut self, cmd: &SubscribeBars) -> anyhow::Result<()> {
        let bar_type = cmd
            .single_bar_type()
            .expect("native engine receives one bar type");
        let time_zone = time_zone_from_params(cmd.params.as_ref())?;
        let skip_first_non_full_bar = cmd
            .params
            .as_ref()
            .and_then(|params| params.get_bool("skip_first_non_full_bar"));
        self.create_bar_aggregator_for_key(
            bar_type,
            None,
            skip_first_non_full_bar,
            time_zone.clone(),
        )?;
        let key = bar_aggregator_key(bar_type, None);

        if self
            .bar_aggregators
            .get(&key)
            .is_some_and(|aggregator| aggregator.borrow().is_running())
            && self.bar_aggregator_handlers.contains_key(&key)
        {
            // Engine-owned sources have one owner per bar aggregator.
            if !bar_type.instrument_id().is_synthetic()
                && let Some(source_command) = self
                    .subscriptions_bar_aggregation
                    .get(&bar_type.standard())
                    .and_then(|subscription| subscription.source.clone())
            {
                if let SubscribeCommand::Quotes(quotes) = &source_command
                    && quote_routing(
                        &quotes.instrument_ids,
                        quotes.client_id.as_ref(),
                        quotes.params.as_ref(),
                        &self.cache.borrow(),
                    )? == QuoteRouting::Spread
                {
                    self.subscribe_spread_quotes(quotes, false);
                } else {
                    self.retry_source_subscription(source_command);
                }
            }

            log::debug!("Reusing running bar aggregator for {bar_type}");
            return Ok(());
        }

        self.start_bar_aggregator(bar_type, None, skip_first_non_full_bar, time_zone)?;
        self.bar_aggregators_pending_stop.remove(&key);
        let source = self.subscribe_bar_aggregator(cmd);
        self.subscriptions_bar_aggregation.insert(
            bar_type.standard(),
            BarAggregationSubscription {
                command: cmd.clone(),
                source,
            },
        );

        Ok(())
    }

    fn start_bar_aggregator(
        &mut self,
        bar_type: BarType,
        request_id: Option<UUID4>,
        skip_first_non_full_bar: Option<bool>,
        time_zone: Option<TimeZone>,
    ) -> anyhow::Result<()> {
        let key = bar_aggregator_key(bar_type, request_id);
        self.create_bar_aggregator_for_key(
            bar_type,
            request_id,
            skip_first_non_full_bar,
            time_zone,
        )?;
        let aggregator = self
            .bar_aggregators
            .get(&key)
            .map(Rc::clone)
            .ok_or_else(|| anyhow::anyhow!("Cannot start bar aggregation for {bar_type}"))?;
        // A deferred aggregator is still replaying its request in historical mode, so live data
        // is held back and replayed once the request completes
        let defer_subscription_activation = request_id.is_none()
            && aggregator.borrow().is_running()
            && !self.bar_aggregator_handlers.contains_key(&key);

        if !self.bar_aggregator_handlers.contains_key(&key) {
            self.subscribe_bar_aggregator_handlers(
                key,
                bar_type,
                &aggregator,
                defer_subscription_activation,
            );
        }

        if defer_subscription_activation {
            return Ok(());
        }

        self.setup_bar_aggregator(bar_type, false, request_id)?;

        aggregator.borrow_mut().set_is_running(true);

        if request_id.is_none() {
            self.publish_taken_over_bar(bar_type.standard(), &aggregator);
        }

        Ok(())
    }

    /// Publishes the bar a request left open in the aggregator its live subscription takes over,
    /// when forming bars are published: no update may come before it closes.
    fn publish_taken_over_bar(
        &self,
        bar_type: BarType,
        aggregator: &Rc<RefCell<Box<dyn BarAggregator>>>,
    ) {
        if self.config.forming_bar_interval_ms.is_none() {
            return;
        }

        let forming = aggregator.borrow().forming_bar();

        if let Some(bar) = forming {
            msgbus::publish_bar(switchboard::get_bars_forming_topic(bar_type), &bar);
        }
    }

    fn subscribe_bar_aggregator_handlers(
        &mut self,
        key: BarAggregatorKey,
        bar_type: BarType,
        aggregator: &Rc<RefCell<Box<dyn BarAggregator>>>,
        defer: bool,
    ) {
        let bar_type_std = bar_type.standard();
        let forming_interval_ns = self
            .config
            .forming_bar_interval_ms
            .map(|ms| ms.saturating_mul(NANOSECONDS_IN_MILLISECOND));
        let warmup = defer.then(|| {
            let warmup = BarAggregatorWarmup::new(bar_type);

            // A request that warms this bar type from other data, such as source bars, holds none
            // of the data this subscription delivers.
            match self.bar_aggregator_warmups.entry(key) {
                Entry::Occupied(held) if discriminant(held.get()) == discriminant(&warmup) => {
                    &*held.into_mut()
                }
                entry => &*entry.insert_entry(warmup).into_mut(),
            }
        });

        let input = BarInput::from(bar_type);
        let subscription = match input {
            BarInput::Bar(source) => {
                let topic = switchboard::get_bars_topic(source);
                let buffer = warmup.and_then(Bar::warmup_buffer).cloned();

                let handler = TypedHandler::new(
                    BarBarHandler::new(aggregator, bar_type_std)
                        .with_warmup(buffer)
                        .with_forming(forming_interval_ns),
                );

                msgbus::subscribe_bars(topic.into(), handler.clone(), None);
                BarAggregatorSubscription::Bar { topic, handler }
            }
            BarInput::Trade => {
                let topic = switchboard::get_trades_topic(bar_type.instrument_id());
                let buffer = warmup.and_then(TradeTick::warmup_buffer).cloned();

                let handler = TypedHandler::new(
                    BarTradeHandler::new(aggregator, bar_type_std)
                        .with_warmup(buffer)
                        .with_forming(forming_interval_ns),
                );

                msgbus::subscribe_trades(
                    topic.into(),
                    handler.clone(),
                    Some(BAR_AGGREGATOR_PRIORITY),
                );
                BarAggregatorSubscription::Trade { topic, handler }
            }
            BarInput::Quote => {
                // Warn if imbalance/runs aggregation is wired to quotes (needs aggressor_side from trades)
                if matches!(
                    bar_type.spec().aggregation,
                    BarAggregation::TickImbalance
                        | BarAggregation::VolumeImbalance
                        | BarAggregation::ValueImbalance
                        | BarAggregation::TickRuns
                        | BarAggregation::VolumeRuns
                        | BarAggregation::ValueRuns
                ) {
                    log::warn!(
                        "Bar type {bar_type} uses imbalance/runs aggregation which requires trade \
                     data with `aggressor_side`, but `price_type` is not LAST so it will receive \
                     quote data: bars will not emit correctly",
                    );
                }

                let topic = switchboard::get_quotes_topic(bar_type.instrument_id());
                let buffer = warmup.and_then(QuoteTick::warmup_buffer).cloned();

                let handler = TypedHandler::new(
                    BarQuoteHandler::new(aggregator, bar_type_std)
                        .with_warmup(buffer)
                        .with_forming(forming_interval_ns),
                );

                msgbus::subscribe_quotes(
                    topic.into(),
                    handler.clone(),
                    Some(BAR_AGGREGATOR_PRIORITY),
                );
                BarAggregatorSubscription::Quote { topic, handler }
            }
            BarInput::Mark | BarInput::Index => {
                subscribe_reference_price(input, aggregator, bar_type, warmup)
            }
        };

        if let Some(aggregator) = aggregator
            .borrow_mut()
            .as_any_mut()
            .downcast_mut::<TimeBarAggregator>()
        {
            aggregator.set_subscription_source(!bar_type.is_composite());
        }

        self.bar_aggregator_handlers.insert(key, vec![subscription]);
    }

    fn subscribe_bar_aggregator(&mut self, cmd: &SubscribeBars) -> Option<SubscribeCommand> {
        let subscribe = self.bar_aggregator_source_command(cmd)?;
        self.execute(DataCommand::Subscribe(subscribe.clone()));
        Some(subscribe)
    }

    fn bar_aggregator_source_command(&self, cmd: &SubscribeBars) -> Option<SubscribeCommand> {
        let bar_type = cmd
            .single_bar_type()
            .expect("native engine receives one bar type");
        let key = bar_aggregator_key(bar_type, None);
        if !self.bar_aggregators.contains_key(&key) {
            log::error!("Cannot subscribe bar aggregator: no aggregator found for {bar_type}");
            return None;
        }

        let instrument_id = bar_type.instrument_id();
        let command_id = UUID4::new();
        let correlation_id = Some(cmd.command_id);
        let params = cmd.params.clone();
        let (client, venue, ts) = (cmd.client_id, cmd.venue, cmd.ts_init);

        let source = match BarInput::from(bar_type) {
            BarInput::Bar(source) if source.is_externally_aggregated() => {
                SubscribeCommand::Bars(SubscribeBars::new(
                    source,
                    client,
                    venue,
                    command_id,
                    ts,
                    correlation_id,
                    params,
                ))
            }
            BarInput::Bar(_) => return None,
            BarInput::Quote => SubscribeCommand::Quotes(SubscribeQuotes::new(
                instrument_id,
                client,
                venue,
                command_id,
                ts,
                correlation_id,
                params,
            )),
            BarInput::Trade => SubscribeCommand::Trades(SubscribeTrades::new(
                instrument_id,
                client,
                venue,
                command_id,
                ts,
                correlation_id,
                params,
            )),
            BarInput::Mark => SubscribeCommand::MarkPrices(SubscribeMarkPrices::new(
                instrument_id,
                client,
                venue,
                command_id,
                ts,
                correlation_id,
                params,
            )),
            BarInput::Index => SubscribeCommand::IndexPrices(SubscribeIndexPrices::new(
                instrument_id,
                client,
                venue,
                command_id,
                ts,
                correlation_id,
                params,
            )),
        };

        Some(source)
    }

    /// Sets up a bar aggregator.
    ///
    /// Historical: its output handler adds each bar to the cache, and a time bar gets a clock of
    /// its own, whose timer its first update starts. A time bar that is already historical on a
    /// clock its first update started keeps that clock, so the next request for it closes the
    /// interval the previous one left forming, on the same grid.
    ///
    /// Otherwise as a live subscription's: the publishing output handler (see
    /// [`Self::engine_bar_handler`]), then, for a time bar or a `RANGE` bar, its timer started on
    /// the engine clock, and, for a subscription's builder (no `request_id`), its link to the
    /// builder of its time bar source (see [`Self::connect_time_bar_sources`]). A request's own
    /// builders are set up on its replay instead (see [`RequestReplay`]).
    pub(super) fn setup_bar_aggregator(
        &mut self,
        bar_type: BarType,
        historical: bool,
        request_id: Option<UUID4>,
    ) -> anyhow::Result<()> {
        let key = bar_aggregator_key(bar_type, request_id);

        let aggregator = self.bar_aggregators.get(&key).ok_or_else(|| {
            anyhow::anyhow!("Cannot setup bar aggregator: no aggregator found for {bar_type}")
        })?;

        let continues_historical_clock = historical
            && aggregator
                .borrow()
                .as_any()
                .downcast_ref::<TimeBarAggregator>()
                .is_some_and(TimeBarAggregator::has_started_historical_clock);

        let handler = self.engine_bar_handler(bar_type, !historical);
        aggregator
            .borrow_mut()
            .set_historical_mode(historical, handler);

        if historical {
            if bar_type.spec().is_time_aggregated() && !continues_historical_clock {
                // Each aggregator gets its own independent clock, its timer started by its first
                // update (see `preprocess_historical_events`) through this weak reference
                let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
                aggregator.borrow_mut().set_clock(clock);
                aggregator
                    .borrow_mut()
                    .set_aggregator_weak(Rc::downgrade(aggregator));
            }
        } else if has_timer(&bar_type) {
            // Time bars close, and range bars arm their completion alerts, on the engine clock
            aggregator.borrow_mut().set_clock(Rc::clone(&self.clock));
            if self.is_stopped {
                aggregator
                    .borrow_mut()
                    .set_aggregator_weak(Rc::downgrade(aggregator));
            } else {
                aggregator
                    .borrow_mut()
                    .start_timer(Some(Rc::clone(aggregator)));
            }
        }

        if !historical && request_id.is_none() {
            self.connect_time_bar_sources(bar_type);
            if is_live_last_time_bar(bar_type) {
                let entry = self
                    .live_last_time_bars
                    .entry(bar_type.instrument_id())
                    .or_default();
                if !entry.contains(&bar_type) {
                    entry.push(bar_type);
                }
            }
        }

        Ok(())
    }

    /// Advances due live tick-built `LAST`-priced time bar aggregators for `instrument_id` ahead
    /// of a co-ordered live quote stamped `ts_init`, closing earliest due intervals first.
    pub(super) fn advance_live_last_time_bars_on_quote(
        &self,
        instrument_id: InstrumentId,
        ts_init: UnixNanos,
    ) {
        struct DueTimeBar {
            close: UnixNanos,
            timer_name: String,
            aggregator: Rc<RefCell<Box<dyn BarAggregator>>>,
        }

        let Some(bar_types) = self.live_last_time_bars.get(&instrument_id) else {
            return;
        };

        loop {
            let mut next: Option<DueTimeBar> = None;

            for &bar_type in bar_types {
                let key = bar_aggregator_key(bar_type, None);
                if self
                    .bar_aggregator_warmups
                    .get(&key)
                    .is_some_and(BarAggregatorWarmup::is_holding)
                {
                    continue;
                }

                let Some(aggregator) = self.bar_aggregators.get(&key) else {
                    continue;
                };

                let due = {
                    let borrowed = aggregator.borrow();
                    borrowed
                        .as_any()
                        .downcast_ref::<TimeBarAggregator>()
                        .and_then(|time_bar| {
                            time_bar
                                .next_due_live_close(ts_init)
                                .map(|(close, name)| (close, name.to_owned()))
                        })
                };

                if let Some((close, timer_name)) = due
                    && next.as_ref().is_none_or(|best| {
                        (close, timer_name.as_str()) < (best.close, best.timer_name.as_str())
                    })
                {
                    next = Some(DueTimeBar {
                        close,
                        timer_name,
                        aggregator: Rc::clone(aggregator),
                    });
                }
            }

            let Some(DueTimeBar {
                close, aggregator, ..
            }) = next
            else {
                return;
            };

            if let Some(time_bar) = aggregator
                .borrow_mut()
                .as_any_mut()
                .downcast_mut::<TimeBarAggregator>()
            {
                time_bar.close_due_live_interval(close);
            }
        }
    }

    /// Returns the output handler of a builder of `bar_type` the engine runs: it adds each bar to
    /// the cache and, with `publish`, publishes it.
    fn engine_bar_handler(&self, bar_type: BarType, publish: bool) -> Box<dyn FnMut(Bar)> {
        let cache = Rc::clone(&self.cache);
        let validate_sequence = self.config.validate_data_sequence;

        // A live update-fed RANGE_INCLUSIVE bar contains its completing update, so it is
        // published after that update has reached every subscriber (see `publish_deferred_bars`)
        let defer_until_update_delivered = publish
            && bar_type.spec().aggregation == BarAggregation::RangeInclusive
            && !bar_type.is_composite();

        if defer_until_update_delivered {
            let deferred_bars = Rc::clone(&self.deferred_bars);
            return Box::new(move |bar: Bar| deferred_bars.borrow_mut().push_back(bar));
        }

        // A time bar built from ticks is closed by its timer or by the first later tick, which is
        // not in it, so its close goes out ahead of that tick. A time bar built from other bars
        // keeps the ordinary order: its handler runs beside the source bar's other recipients, so
        // a shared ordinal would not put its close ahead of them.
        if bar_type.spec().is_time_aggregated() && !bar_type.is_composite() {
            return Box::new(move |bar: Bar| {
                process_engine_bar_closed_before_update(&cache, validate_sequence, publish, bar);
            });
        }

        Box::new(move |bar: Bar| {
            process_engine_bar(&cache, validate_sequence, publish, bar);
        })
    }

    fn connect_time_bar_sources(&self, bar_type: BarType) {
        let bar_types = self
            .subscriptions_bar_aggregation
            .values()
            .map(|subscription| {
                subscription
                    .command
                    .single_bar_type()
                    .expect("retained aggregation has one bar type")
            })
            .chain(std::iter::once(bar_type));

        for bar_type in bar_types {
            self.connect_time_bar_source(bar_type, None);
        }
    }

    /// Links the builder of `bar_type` keyed by `request_id` (`None` for a subscription's) to
    /// the builder of its source under the same key, when both exist and `bar_type` is a time
    /// bar built from an internally aggregated time bar: when both close at one instant, the
    /// source closes first, so its bar is in the dependent's.
    fn connect_time_bar_source(&self, bar_type: BarType, request_id: Option<UUID4>) {
        if !bar_type.is_composite()
            || !bar_type.spec().is_time_aggregated()
            || !bar_type.composite().is_internally_aggregated()
            || !bar_type.composite().spec().is_time_aggregated()
        {
            return;
        }

        let Some(source) = self
            .bar_aggregators
            .get(&bar_aggregator_key(bar_type.composite(), request_id))
        else {
            return;
        };

        let Some(aggregator) = self
            .bar_aggregators
            .get(&bar_aggregator_key(bar_type, request_id))
        else {
            return;
        };

        if let Some(aggregator) = aggregator
            .borrow_mut()
            .as_any_mut()
            .downcast_mut::<TimeBarAggregator>()
        {
            aggregator.set_timer_source(Rc::downgrade(source));
        }
    }

    pub(super) fn clear_bar_aggregators(&mut self) {
        let keys: Vec<BarAggregatorKey> = self.bar_aggregators.keys().copied().collect();
        for (bar_type, request_id) in keys {
            if let Err(e) = self.stop_bar_aggregator(bar_type, request_id) {
                log::error!("Error stopping bar aggregator during reset for {bar_type}: {e}");
            }
        }

        self.subscriptions_bar_aggregation.clear();
        self.live_last_time_bars.clear();
    }

    pub(super) fn stop_bar_aggregator(
        &mut self,
        bar_type: BarType,
        request_id: Option<UUID4>,
    ) -> anyhow::Result<()> {
        let key = bar_aggregator_key(bar_type, request_id);

        let aggregator = self.bar_aggregators.shift_remove(&key).ok_or_else(|| {
            anyhow::anyhow!("Cannot stop bar aggregator: no aggregator to stop for {bar_type}")
        })?;

        aggregator.borrow_mut().stop();
        self.bar_aggregators_pending_stop.remove(&key);
        if request_id.is_none()
            && let Some(bar_types) = self.live_last_time_bars.get_mut(&bar_type.instrument_id())
        {
            bar_types.retain(|&existing| existing != bar_type);
            if bar_types.is_empty() {
                self.live_last_time_bars.remove(&bar_type.instrument_id());
            }
        }
        self.unsubscribe_bar_aggregator_handlers(&key);
        self.bar_aggregator_warmups.remove(&key);

        Ok(())
    }

    /// Unsubscribes the message handlers of the builder under `key` and drops the live data held
    /// back for it, retaining the request history for any later subscription.
    fn unsubscribe_bar_aggregator_handlers(&mut self, key: &BarAggregatorKey) {
        // The held data belongs to the released subscription, the history to the request
        if let Some(warmup) = self.bar_aggregator_warmups.get(key) {
            warmup.drop_held();
        }

        // Unsubscribe any registered message handlers
        if let Some(subs) = self.bar_aggregator_handlers.remove(key) {
            for sub in subs {
                sub.unsubscribe();
            }
        }
    }
}

fn is_live_last_time_bar(bar_type: BarType) -> bool {
    bar_type.is_internally_aggregated()
        && bar_type.spec().is_time_aggregated()
        && !bar_type.is_composite()
        && bar_type.spec().price_type == PriceType::Last
}

#[derive(Clone, Copy)]
pub(super) enum BarInput {
    Bar(BarType),
    Quote,
    Trade,
    Mark,
    Index,
}

impl From<BarType> for BarInput {
    fn from(bar_type: BarType) -> Self {
        if bar_type.is_composite() {
            return Self::Bar(bar_type.composite());
        }

        match bar_type.spec().price_type {
            PriceType::Bid | PriceType::Ask | PriceType::Mid => Self::Quote,
            PriceType::Last => Self::Trade,
            PriceType::Mark => Self::Mark,
            PriceType::Index => Self::Index,
        }
    }
}

pub(super) fn ensure_historical_bar_source(bar_type: BarType) -> anyhow::Result<()> {
    anyhow::ensure!(
        !bar_type.is_internally_aggregated()
            || !matches!(BarInput::from(bar_type), BarInput::Mark | BarInput::Index),
        "Cannot request {bar_type}: historical MARK and INDEX aggregation requires source bars",
    );
    Ok(())
}

fn subscribe_reference_price(
    input: BarInput,
    aggregator: &Rc<RefCell<Box<dyn BarAggregator>>>,
    bar_type: BarType,
    warmup: Option<&BarAggregatorWarmup>,
) -> BarAggregatorSubscription {
    let volume = reference_bar_volume(aggregator.borrow().as_ref());
    let aggregator = Rc::downgrade(aggregator);
    let buffer = warmup.and_then(ReferencePrice::warmup_buffer).cloned();

    let update = move |value, ts_init| {
        let update = ReferencePrice { value, ts_init };

        if buffer.as_ref().is_some_and(|buffer| buffer.hold(&update)) {
            return;
        }

        if let Some(aggregator) = aggregator.upgrade() {
            aggregator.borrow_mut().update(value, volume, ts_init);
        }
    };

    let priority = Some(BAR_AGGREGATOR_PRIORITY);

    match input {
        BarInput::Mark => {
            let topic = switchboard::get_mark_price_topic(bar_type.instrument_id());

            let handler = TypedHandler::from(move |mark: &MarkPriceUpdate| {
                update(mark.value, mark.ts_init);
            });

            msgbus::subscribe_mark_prices(topic.into(), handler.clone(), priority);
            BarAggregatorSubscription::Mark { topic, handler }
        }
        BarInput::Index => {
            let topic = switchboard::get_index_price_topic(bar_type.instrument_id());

            let handler = TypedHandler::from(move |index: &IndexPriceUpdate| {
                update(index.value, index.ts_init);
            });

            msgbus::subscribe_index_prices(topic.into(), handler.clone(), priority);
            BarAggregatorSubscription::Index { topic, handler }
        }
        _ => unreachable!("only reference price inputs have quantity-free updates"),
    }
}

fn reference_bar_volume(aggregator: &dyn BarAggregator) -> Quantity {
    aggregator
        .as_any()
        .downcast_ref::<TimeBarAggregator>()
        .expect("reference prices only feed time bar aggregators")
        .zero_volume()
}

#[derive(Clone, Debug)]
pub(super) struct BarAggregationSubscription {
    pub(super) command: SubscribeBars,
    pub(super) source: Option<SubscribeCommand>,
}

/// Read-only view of an active internal bar aggregation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BarAggregationSnapshot {
    /// The standard bar type used for published bars.
    pub bar_type: BarType,
    /// The current OHLCV, if the aggregator has a bar in progress.
    /// For time bars, `ts_event` follows the configured open or close convention
    /// and `ts_init` is the scheduled close. Other bars use the last input's `ts_init` for both.
    pub forming: Option<Bar>,
    /// The scheduled time-bar close on the engine clock, including any build delay.
    pub next_close: Option<UnixNanos>,
}

/// Identifies a bar aggregator instance.
///
/// Live subscriptions key on `(bar_type.standard(), None)`. Request-scoped
/// aggregators carrying a `request_id` key on `(bar_type.standard(), Some(id))`
/// so they can run alongside a live aggregator on the same bar type.
pub(crate) type BarAggregatorKey = (BarType, Option<UUID4>);

#[inline]
pub(crate) fn bar_aggregator_key(bar_type: BarType, request_id: Option<UUID4>) -> BarAggregatorKey {
    (bar_type.standard(), request_id)
}

/// Returns `bar_types` ordered so that every composite follows the bar type it aggregates from.
///
/// Bar types at the same depth of the chain keep their original order.
fn sources_before_dependents(bar_types: &[BarType]) -> Vec<BarType> {
    // Depth is bounded by the number of bar types so a cyclic chain cannot loop
    let depth = |bar_type: &BarType| {
        let mut depth = 0;
        let mut current = *bar_type;

        while current.is_composite() && depth < bar_types.len() {
            let Some(source) = bar_types
                .iter()
                .find(|candidate| candidate.standard() == current.composite().standard())
            else {
                break;
            };
            current = *source;
            depth += 1;
        }

        depth
    };

    let mut ordered = bar_types.to_vec();
    ordered.sort_by_cached_key(depth);
    ordered
}

/// Returns why the request aggregator of `bar_type` is not fed by the trades of `instrument_id`,
/// or `None` when it is: a trade reaches only the aggregators of bar types that are not
/// composites, price `LAST` and are of its instrument.
fn why_not_fed_by_trades(bar_type: &BarType, instrument_id: InstrumentId) -> Option<&'static str> {
    if bar_type.is_composite() {
        Some("it is a composite, built from other bars")
    } else if bar_type.spec().price_type != PriceType::Last {
        Some("it is built from quotes")
    } else if bar_type.instrument_id() != instrument_id {
        Some("it is of another instrument")
    } else {
        None
    }
}

/// Returns the key that orders the bar types of an interleaving request as live delivers the bars
/// one trade completes, so its aggregators are fed, and produce their bars, in that order.
///
/// Every bar type admitted is fed by the trades (see [`why_not_fed_by_trades`]). A request's
/// builders build no left-open time bar from a trade (a trade stamped at a right-open bar's
/// close ends it, and that bar goes out before the trade): its own run on a replay (see
/// [`RequestReplay`]),
/// which fires every close before the trade, in close order, ties in timer name order
/// (`RANGE_BAR_<bar type>` before `TIME_BAR_<bar type>`), and builders kept by request are
/// advanced before the trade in this order, time bars first; so the key orders only the other
/// bar types. The trades topic's router calls those aggregators at one priority in
/// handler ID order, `BarTradeHandler|<bar type>`: the bar type's string order. A
/// `RANGE_INCLUSIVE` bar is published after the trade, its aggregator having been called in
/// that same order.
fn live_delivery_order(bar_type: &BarType) -> (bool, String) {
    (!bar_type.spec().is_time_aggregated(), bar_type.to_string())
}

/// Returns whether the window of `req` is not wholly known by the asker's own choice: it names a
/// `limit`, so its answer may stop before its window ends (only the kinds whose records feed
/// aggregators are read), a filter expression (`filter_expr`), so rows of its window are left
/// out, or `point_data`, so its time-range pipeline asks only single instants of its window.
fn window_not_wholly_known(req: &RequestCommand) -> bool {
    names_a_limit(req) || names_a_filter(req) || names_point_data(req)
}

/// Returns whether `req` runs a time-range pipeline with `point_data`, whose children ask only
/// the instant at the start of each of their windows.
fn names_point_data(req: &RequestCommand) -> bool {
    let params = request_params(req);
    has_time_range_pipeline_params(params)
        && params.and_then(|params| params.get_bool(TIME_RANGE_POINT_DATA)) == Some(true)
}

/// Returns whether `req` names a non-empty filter expression (`filter_expr`), so its answer may
/// hold only some records of its window.
fn names_a_filter(req: &RequestCommand) -> bool {
    request_params(req)
        .and_then(|params| params.get_str(FILTER_EXPR))
        .is_some_and(|filter_expr| !filter_expr.is_empty())
}

/// Returns whether `req` names a `limit` (only the kinds whose records feed aggregators are
/// read), so its answer may stop before its window ends.
fn names_a_limit(req: &RequestCommand) -> bool {
    match req {
        RequestCommand::Quotes(cmd) => cmd.limit.is_some(),
        RequestCommand::Trades(cmd) => cmd.limit.is_some(),
        RequestCommand::Bars(cmd) => cmd.limit.is_some(),
        _ => false,
    }
}

/// Returns whether `bar_type`'s builder runs on a clock: a time bar closes, and a `RANGE` bar
/// completes at its daily boundary, when a timer fires.
fn has_timer(bar_type: &BarType) -> bool {
    bar_type.spec().is_time_aggregated() || bar_type.spec().aggregation == BarAggregation::Range
}

/// Returns the earliest deadline armed on `clock`, if any.
fn next_deadline(clock: &VirtualClock) -> Option<UnixNanos> {
    clock
        .timer_names()
        .into_iter()
        .filter_map(|name| clock.next_time_ns(name))
        .min()
}

/// Drives `clock`, a replay's, through `through`, inclusive, as a backtest drives its clock:
/// takes the earliest armed deadline, sets the clock to it and runs its handlers (ties in the
/// clock's order, time then timer name) with no borrow of the clock or a builder held, then
/// looks again, since a handler may arm a new deadline, until none is left at or before
/// `through`.
fn drive_clock(clock: &Rc<RefCell<VirtualClock>>, through: UnixNanos) {
    loop {
        let handlers = {
            let mut clock = clock.borrow_mut();
            let Some(deadline) = next_deadline(&clock).filter(|deadline| *deadline <= through)
            else {
                break;
            };
            let events = clock.advance_time(deadline, true);
            clock.match_handlers(events)
        };

        for handler in handlers {
            handler.run();
        }
    }
}

/// Readies `clock`, a replay's, for a record stamped `ts`: fires every deadline strictly before
/// `ts` (see [`drive_clock`]), then sets the clock to `ts`; it never moves back. A deadline at
/// `ts` stays armed, so it fires after every record of its instant.
fn step_clock(clock: &Rc<RefCell<VirtualClock>>, ts: UnixNanos) {
    drive_clock(clock, ts.saturating_sub(DurationNanos::new(1)));

    let clock = clock.borrow();
    if ts > clock.timestamp_ns() {
        clock.set_time(ts);
    }
}

/// Returns whether a bar an interleaving request's trade completes is delivered after that trade:
/// a `RANGE_INCLUSIVE` bar, which contains it; every other bar is delivered before it.
fn is_delivered_after_its_trade(bar: &Bar) -> bool {
    bar.bar_type.spec().aggregation == BarAggregation::RangeInclusive
}

/// The live data a bar aggregator holds while it replays a request's history, and the record of
/// that history that drops the held copies.
///
/// A request with `update_subscriptions` creates it, a subscription that delivers other data
/// replaces it, and it lives until the request completes.
#[derive(Debug)]
pub(super) enum BarAggregatorWarmup {
    Bar(WarmupBuffer<Bar>),
    Trade(WarmupBuffer<TradeTick>),
    Quote(WarmupBuffer<QuoteTick>),
    Reference(WarmupBuffer<ReferencePrice>),
}

impl BarAggregatorWarmup {
    /// Creates the warm-up for the data that `bar_type` aggregates.
    pub(super) fn new(bar_type: BarType) -> Self {
        match BarInput::from(bar_type) {
            BarInput::Bar(_) => Self::Bar(WarmupBuffer::new()),
            BarInput::Trade => Self::Trade(WarmupBuffer::new()),
            BarInput::Quote => Self::Quote(WarmupBuffer::new()),
            BarInput::Mark | BarInput::Index => Self::Reference(WarmupBuffer::new()),
        }
    }

    /// Returns whether the warm-up buffer is still holding live data.
    pub(super) fn is_holding(&self) -> bool {
        match self {
            Self::Bar(buffer) => buffer.is_holding(),
            Self::Trade(buffer) => buffer.is_holding(),
            Self::Quote(buffer) => buffer.is_holding(),
            Self::Reference(buffer) => buffer.is_holding(),
        }
    }

    /// Drops the held data and keeps holding.
    pub(super) fn drop_held(&self) {
        match self {
            Self::Bar(buffer) => buffer.drop_held(),
            Self::Trade(buffer) => buffer.drop_held(),
            Self::Quote(buffer) => buffer.drop_held(),
            Self::Reference(buffer) => buffer.drop_held(),
        }
    }

    /// Ends the warm-up and feeds the held data the history did not deliver to `aggregator` in
    /// arrival order.
    pub(super) fn release(&self, aggregator: &mut dyn BarAggregator) {
        match self {
            Self::Bar(buffer) => replay(buffer, aggregator, true, |aggregator, bar| {
                aggregator.handle_bar(bar);
            }),
            Self::Trade(buffer) => replay(buffer, aggregator, false, |aggregator, trade| {
                aggregator.handle_trade(trade);
            }),
            Self::Quote(buffer) => replay(buffer, aggregator, false, |aggregator, quote| {
                aggregator.handle_quote(quote);
            }),
            Self::Reference(buffer) => {
                let volume = reference_bar_volume(aggregator);
                replay(buffer, aggregator, false, |aggregator, price| {
                    aggregator.update(price.value, volume, price.ts_init);
                });
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ReferencePrice {
    value: Price,
    ts_init: UnixNanos,
}

impl HasTsInit for ReferencePrice {
    fn ts_init(&self) -> UnixNanos {
        self.ts_init
    }
}

impl WarmupData for ReferencePrice {
    type Key = ();

    fn warmup_key(&self) -> Option<Self::Key> {
        None
    }

    fn warmup_buffer(warmup: &BarAggregatorWarmup) -> Option<&WarmupBuffer<Self>> {
        match warmup {
            BarAggregatorWarmup::Reference(buffer) => Some(buffer),
            _ => None,
        }
    }
}

fn replay<T: WarmupData>(
    buffer: &WarmupBuffer<T>,
    aggregator: &mut dyn BarAggregator,
    completed_bar: bool,
    handle: impl Fn(&mut dyn BarAggregator, T),
) {
    for released in buffer.release() {
        match released {
            Released::Replay(item) => handle(aggregator, item),
            Released::Skip(ts_init) => aggregator.skip_update(ts_init, completed_bar),
        }
    }
}

/// Typed subscription for bar aggregator handlers.
///
/// Stores the topic and handler for each data type so we can properly
/// unsubscribe from the typed routers.
#[derive(Clone)]
pub enum BarAggregatorSubscription {
    Bar {
        topic: MStr<Topic>,
        handler: TypedHandler<Bar>,
    },
    Trade {
        topic: MStr<Topic>,
        handler: TypedHandler<TradeTick>,
    },
    Quote {
        topic: MStr<Topic>,
        handler: TypedHandler<QuoteTick>,
    },
    Mark {
        topic: MStr<Topic>,
        handler: TypedHandler<MarkPriceUpdate>,
    },
    Index {
        topic: MStr<Topic>,
        handler: TypedHandler<IndexPriceUpdate>,
    },
}

impl BarAggregatorSubscription {
    pub(super) fn unsubscribe(self) {
        match self {
            Self::Bar { topic, handler } => msgbus::unsubscribe_bars(topic.into(), &handler),
            Self::Trade { topic, handler } => msgbus::unsubscribe_trades(topic.into(), &handler),
            Self::Quote { topic, handler } => msgbus::unsubscribe_quotes(topic.into(), &handler),
            Self::Mark { topic, handler } => {
                msgbus::unsubscribe_mark_prices(topic.into(), &handler);
            }
            Self::Index { topic, handler } => {
                msgbus::unsubscribe_index_prices(topic.into(), &handler);
            }
        }
    }
}

impl Debug for BarAggregatorSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (name, topic, handler_id) = match self {
            Self::Bar { topic, handler } => ("Bar", topic, handler.id()),
            Self::Trade { topic, handler } => ("Trade", topic, handler.id()),
            Self::Quote { topic, handler } => ("Quote", topic, handler.id()),
            Self::Mark { topic, handler } => ("Mark", topic, handler.id()),
            Self::Index { topic, handler } => ("Index", topic, handler.id()),
        };

        f.debug_struct(name)
            .field("topic", topic)
            .field("handler_id", &handler_id)
            .finish()
    }
}

/// Builds a trades part of an interleaved response, carrying the request's identity and window.
pub(super) fn trades_part(resp: &TradesResponse, data: Vec<TradeTick>) -> TradesResponse {
    TradesResponse::new(
        resp.correlation_id,
        resp.client_id,
        resp.instrument_ids.clone(),
        data,
        resp.start,
        resp.end,
        resp.ts_init,
        resp.params.clone(),
    )
}

/// Sends the trades gathered in `pending`, then each of `bars` as a bars part of its own, in the
/// order the aggregators produced them. A bar enters the cache just before its part is sent.
/// Queued actor callbacks can run after subsequent parts have been cached. Sends nothing when `bars` is empty.
fn send_interleaved_bars(
    cache: &Rc<RefCell<Cache>>,
    resp: &TradesResponse,
    pending: &mut Vec<TradeTick>,
    bars: Vec<Bar>,
) {
    if bars.is_empty() {
        return;
    }

    if !pending.is_empty() {
        let trades = trades_part(resp, std::mem::take(pending));
        msgbus::send_response_part(&resp.correlation_id, &DataResponse::Trades(trades));
    }

    for bar in bars {
        send_bar_part(
            cache,
            resp.correlation_id,
            resp.client_id,
            (resp.start, resp.end),
            resp.ts_init,
            resp.params.as_ref(),
            bar,
        );
    }
}

/// Sends `bar` as a bars part of its own, carrying the request's identity and window. The bar
/// enters the cache just before the part is sent.
fn send_bar_part(
    cache: &Rc<RefCell<Cache>>,
    correlation_id: UUID4,
    client_id: ClientId,
    (start, end): (Option<UnixNanos>, Option<UnixNanos>),
    ts_init: UnixNanos,
    params: Option<&Params>,
    bar: Bar,
) {
    if let Err(e) = cache.as_ref().borrow_mut().add_bar_historical(bar) {
        log_error_on_cache_insert(&e);
    }

    let part = BarsResponse::new(
        correlation_id,
        client_id,
        bar.bar_type,
        vec![bar],
        start,
        end,
        ts_init,
        params.cloned(),
    );
    msgbus::send_response_part(&correlation_id, &DataResponse::Bars(part));
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use indexmap::IndexMap;
    use jiff::Timestamp;
    use nautilus_common::{
        cache::Cache,
        clock::{Clock, VirtualClock},
        messages::data::SubscribeBars,
        msgbus::MessageBus,
    };
    use nautilus_core::{UUID4, UnixNanos, datetime::get_timezone};
    use nautilus_model::{
        data::{Bar, BarType},
        identifiers::TraderId,
        instruments::{InstrumentAny, stubs::audusd_sim},
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::{
        BarAggregationSnapshot, RequestBarAggregation, bar_aggregator_key,
        request_bar_aggregation_from_params, sources_before_dependents, time_zone_from_params,
    };
    use crate::engine::{DataEngine, config::DataEngineConfig};

    #[rstest]
    fn test_snapshot_omits_non_time_bar_during_shared_history() {
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(audusd_sim()))
            .unwrap();
        let mut engine = DataEngine::new(clock, cache, None);
        let bar_type = BarType::from("AUD/USD.SIM-3-TICK-LAST-INTERNAL");

        let request = RequestBarAggregation {
            bar_types: vec![bar_type],
            end: None,
            interleave: false,
            update_subscriptions: true,
            disable_build_with_no_updates: false,
            skip_first_non_full_bar: None,
            time_zone: None,
        };

        let request_id = UUID4::new();
        engine
            .prepare_request_bar_aggregators_from_state(request_id, &request)
            .unwrap();
        engine.bar_aggregators[&bar_aggregator_key(bar_type, None)]
            .borrow_mut()
            .update(Price::from("0.65000"), Quantity::from(2), 10.into());

        let snapshots = engine
            .bar_aggregation_snapshots(bar_type.instrument_id())
            .collect::<Vec<_>>();
        assert_eq!(snapshots, []);
    }

    #[rstest]
    fn test_snapshot_at_epoch_reports_first_valid_close() {
        let _msgbus = MessageBus::new(TraderId::new("TESTER-001"), UUID4::new(), None, None)
            .register_message_bus();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(audusd_sim()))
            .unwrap();
        let mut engine = DataEngine::new(clock, cache, None);
        let bar_type = BarType::from("AUD/USD.SIM-1-SECOND-LAST-INTERNAL");
        let instrument_id = bar_type.instrument_id();

        let cmd = SubscribeBars::new(
            bar_type,
            None,
            Some(instrument_id.venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        engine.subscribe_bars(&cmd).unwrap();

        let snapshots = engine
            .bar_aggregation_snapshots(instrument_id)
            .collect::<Vec<_>>();
        assert_eq!(
            snapshots,
            [BarAggregationSnapshot {
                bar_type,
                forming: None,
                next_close: Some(1_000_000_000.into())
            }]
        );
    }

    #[rstest]
    fn test_snapshot_reads_clamped_calendar_close() {
        let _msgbus = MessageBus::new(TraderId::new("TESTER-001"), UUID4::new(), None, None)
            .register_message_bus();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let start = UnixNanos::from("2026-01-15T00:00:00Z".parse::<Timestamp>().unwrap());
        let late = UnixNanos::from("2026-03-15T00:00:00Z".parse::<Timestamp>().unwrap());
        clock.borrow_mut().set_time(start);
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(audusd_sim()))
            .unwrap();
        let mut engine = DataEngine::new(Rc::clone(&clock) as Rc<RefCell<dyn Clock>>, cache, None);
        let bar_type = BarType::from("AUD/USD.SIM-1-MONTH-LAST-INTERNAL");
        let instrument_id = bar_type.instrument_id();

        let cmd = SubscribeBars::new(
            bar_type,
            None,
            Some(instrument_id.venue),
            UUID4::new(),
            start,
            None,
            None,
        );

        engine.subscribe_bars(&cmd).unwrap();

        let events = clock.borrow_mut().advance_time(late, true);
        let handlers = clock.borrow().match_handlers(events);
        for handler in handlers {
            handler.callback.call(handler.event);
        }

        let snapshots = engine
            .bar_aggregation_snapshots(instrument_id)
            .collect::<Vec<_>>();
        assert_eq!(
            snapshots,
            [BarAggregationSnapshot {
                bar_type,
                forming: None,
                next_close: Some(late)
            }]
        );
    }

    #[rstest]
    #[case::utc_default(None, None, "2026-11-02T00:00:00Z")]
    #[case::config(Some("America/New_York"), None, "2026-11-02T05:00:00Z")]
    #[case::utc_override(Some("America/New_York"), Some("UTC"), "2026-11-02T00:00:00Z")]
    fn test_calendar_zone_precedence_and_reuse(
        #[case] config_zone: Option<&str>,
        #[case] override_zone: Option<&str>,
        #[case] expected: &str,
    ) {
        let _msgbus = MessageBus::new(TraderId::new("TESTER-001"), UUID4::new(), None, None)
            .register_message_bus();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().set_time(UnixNanos::from(
            "2026-11-01T12:00:00Z".parse::<Timestamp>().unwrap(),
        ));
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(audusd_sim()))
            .unwrap();
        let config = DataEngineConfig::builder()
            .maybe_time_bars_time_zone(config_zone.map(str::to_owned))
            .time_bars_skip_first_non_full_bar(true)
            .build();
        let mut engine = DataEngine::new(
            Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
            Rc::clone(&cache),
            Some(config),
        );
        let bar_type = BarType::from("AUD/USD.SIM-1-DAY-LAST-INTERNAL");
        let mut params = IndexMap::from([(
            "skip_first_non_full_bar".to_owned(),
            serde_json::json!(false),
        )]);

        if let Some(zone) = override_zone {
            params.insert("time_zone".to_owned(), serde_json::json!(zone));
        }

        let cmd = SubscribeBars::new(
            bar_type,
            None,
            Some(bar_type.instrument_id().venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            Some(nautilus_core::Params::new(params)),
        );
        engine.subscribe_bars(&cmd).unwrap();
        engine.subscribe_bars(&cmd).unwrap();
        let mut params = IndexMap::clone(cmd.params.as_ref().unwrap());
        params.insert("time_zone".to_owned(), serde_json::json!("Asia/Tokyo"));

        let cmd = SubscribeBars {
            params: Some(nautilus_core::Params::new(params)),
            ..cmd
        };

        let e = engine.subscribe_bars(&cmd).unwrap_err();

        // Request-local instances can use another zone without replacing the live instance
        engine
            .create_bar_aggregator_for_key(
                bar_type,
                Some(UUID4::new()),
                None,
                Some(get_timezone("Asia/Tokyo").unwrap()),
            )
            .unwrap();
        assert_eq!(
            e.to_string(),
            format!("Cannot reuse bar aggregator {bar_type} with a different time zone")
        );
        let close = UnixNanos::from(expected.parse::<Timestamp>().unwrap());
        assert_eq!(
            clock.borrow().next_time_ns(&format!("TIME_BAR_{bar_type}")),
            Some(close)
        );
        let instrument_id = bar_type.instrument_id();
        let waiting = engine
            .bar_aggregation_snapshots(instrument_id)
            .collect::<Vec<_>>();
        let now = clock.borrow().timestamp_ns();
        let aggregator = engine
            .bar_aggregators
            .get(&bar_aggregator_key(bar_type, None))
            .unwrap();
        let price = Price::from("0.65000");
        let size = Quantity::from(2);
        let mut aggregator = aggregator.borrow_mut();
        aggregator.update(price, size, now);
        let busy = engine
            .bar_aggregation_snapshots(instrument_id)
            .collect::<Vec<_>>();
        drop(aggregator);
        let forming = engine
            .bar_aggregation_snapshots(instrument_id)
            .collect::<Vec<_>>();

        let events = clock.borrow_mut().advance_time(close, true);
        let handlers = clock.borrow().match_handlers(events);
        for handler in handlers {
            handler.callback.call(handler.event);
        }

        let bar = Bar::new(bar_type, price, price, price, price, size, close, close);
        assert_eq!(
            waiting,
            [BarAggregationSnapshot {
                bar_type,
                forming: None,
                next_close: Some(close)
            }]
        );
        assert_eq!(busy, []);
        assert_eq!(
            forming,
            [BarAggregationSnapshot {
                bar_type,
                forming: Some(bar),
                next_close: Some(close)
            }]
        );
        assert_eq!(cache.borrow().bar(&bar_type).copied(), Some(bar));
    }

    #[rstest]
    #[case::wrong_type(serde_json::json!(17), "`time_zone` parameter must be a string")]
    #[case::unknown_zone(serde_json::json!("Not/A_Zone"), "invalid `time_zone` parameter \"Not/A_Zone\"")]
    fn test_calendar_zone_parameter_rejects_invalid_value(
        #[case] value: serde_json::Value,
        #[case] expected: &str,
    ) {
        let params = nautilus_core::Params::new([("time_zone".to_owned(), value)].into());
        assert_eq!(
            time_zone_from_params(Some(&params))
                .unwrap_err()
                .to_string(),
            expected
        );
    }

    #[rstest]
    fn test_calendar_request_zone_checks_shared_instance() {
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(audusd_sim()))
            .unwrap();
        let mut engine = DataEngine::new(clock, cache, None);
        let bar_type = BarType::from("AUD/USD.SIM-1-MONTH-LAST-INTERNAL");
        engine
            .create_bar_aggregator_for_key(bar_type, None, None, None)
            .unwrap();
        let params: nautilus_core::Params = serde_json::from_value(serde_json::json!({
            "bar_types": [bar_type.to_string()], "update_subscriptions": true,
            "time_zone": "America/New_York"
        }))
        .unwrap();
        let state = request_bar_aggregation_from_params(Some(&params))
            .unwrap()
            .unwrap();
        let id = UUID4::new();
        let error = engine
            .prepare_request_bar_aggregators_from_state(id, &state)
            .unwrap_err();
        let mut params = IndexMap::clone(&params);
        params.insert("update_subscriptions".to_owned(), serde_json::json!(false));
        let params = nautilus_core::Params::new(params);
        let state = request_bar_aggregation_from_params(Some(&params))
            .unwrap()
            .unwrap();
        engine
            .prepare_request_bar_aggregators_from_state(id, &state)
            .unwrap();
        let instance = engine
            .bar_aggregators
            .get(&bar_aggregator_key(bar_type, Some(id)))
            .unwrap()
            .borrow();
        let request_zone = instance
            .as_any()
            .downcast_ref::<crate::aggregation::TimeBarAggregator>()
            .unwrap()
            .time_zone()
            .clone();
        let live = engine
            .bar_aggregators
            .get(&bar_aggregator_key(bar_type, None))
            .unwrap()
            .borrow();
        let live_zone = live
            .as_any()
            .downcast_ref::<crate::aggregation::TimeBarAggregator>()
            .unwrap()
            .time_zone()
            .clone();
        assert_eq!(
            error.to_string(),
            format!("Cannot reuse bar aggregator {bar_type} with a different time zone")
        );
        assert_eq!(request_zone, get_timezone("America/New_York").unwrap());
        assert_eq!(live_zone, jiff::tz::TimeZone::UTC);
        assert_eq!(engine.bar_aggregators.len(), 2);
    }

    #[rstest]
    #[case::source_first(&["1-MINUTE-MID-INTERNAL", "5-MINUTE-MID-INTERNAL@1-MINUTE-INTERNAL"])]
    #[case::composite_first(&["5-MINUTE-MID-INTERNAL@1-MINUTE-INTERNAL", "1-MINUTE-MID-INTERNAL"])]
    fn test_sources_before_dependents_orders_two_level_chain(#[case] raw: &[&str]) {
        let bar_types = to_bar_types(raw);

        let ordered = sources_before_dependents(&bar_types);

        assert_eq!(
            ordered,
            to_bar_types(&[
                "1-MINUTE-MID-INTERNAL",
                "5-MINUTE-MID-INTERNAL@1-MINUTE-INTERNAL",
            ])
        );
    }

    #[rstest]
    fn test_sources_before_dependents_orders_three_level_chain_and_keeps_unrelated_order() {
        let bar_types = to_bar_types(&[
            "15-MINUTE-MID-INTERNAL@5-MINUTE-INTERNAL",
            "100-TICK-LAST-INTERNAL",
            "5-MINUTE-MID-INTERNAL@1-MINUTE-INTERNAL",
            "1-MINUTE-MID-INTERNAL",
            "50-TICK-LAST-INTERNAL",
        ]);

        let ordered = sources_before_dependents(&bar_types);

        assert_eq!(
            ordered,
            to_bar_types(&[
                "100-TICK-LAST-INTERNAL",
                "1-MINUTE-MID-INTERNAL",
                "50-TICK-LAST-INTERNAL",
                "5-MINUTE-MID-INTERNAL@1-MINUTE-INTERNAL",
                "15-MINUTE-MID-INTERNAL@5-MINUTE-INTERNAL",
            ])
        );
    }

    fn to_bar_types(raw: &[&str]) -> Vec<BarType> {
        raw.iter()
            .map(|bar_type| BarType::from(format!("AUD/USD.SIM-{bar_type}").as_str()))
            .collect()
    }
}
