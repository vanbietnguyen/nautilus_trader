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

//! The live tail of a kept, interleaved trades request that sets `hold_live`: the live trades
//! and quotes of its instrument are held from the request on, and its answer, when it reaches
//! them, delivers them as its last parts (what callers get is documented on
//! `DataActor::request_trades`, `nautilus_common::actor`).
//!
//! A `hold_live` request that names `hold_live_deadline_ms` (an open session) is not planned at
//! once: it waits in its hold for the first held live trade, then is planned with its `end` moved
//! to one second after it, an end in the past that the answer can reach.

use std::{cell::RefCell, hash::Hash, rc::Rc};

use ahash::AHashMap;
use indexmap::IndexMap;
use nautilus_common::{
    clock::{Clock, VirtualClock},
    messages::data::{
        DataResponseEnvelope, PARAMS_AVAILABLE_END, PARAMS_LAST_TRADE_EXCHANGE_TS,
        PARAMS_LIVE_TAIL, PARAMS_PLANNED_END, QuotesResponse, TradesResponse,
    },
    msgbus,
    timer::{TimeEvent, TimeEventCallback},
};
use nautilus_core::{
    Params, UUID4, UnixNanos, WeakCell,
    datetime::{NANOSECONDS_IN_MILLISECOND, NANOSECONDS_IN_SECOND},
};
use nautilus_model::{
    data::{DataRef, QuoteTick, TradeTick},
    identifiers::{ClientId, InstrumentId},
    types::{Price, Quantity},
};
use serde_json::Value;

use super::{
    DataEngine, DataResponse, RequestCommand,
    bar::{ClosingPart, trades_part},
    bar_aggregator_key, request_bar_aggregation_from_params, request_params,
    responses::parent_request_window,
};

/// Params key of a kept, interleaved trades request whose answer carries the live tail.
pub(super) const HOLD_LIVE: &str = "hold_live";
/// Params key of a `hold_live` request: the venue's close, in UNIX nanoseconds, when its
/// session is closed (absent while it is open).
pub(super) const HOLD_LIVE_CLOSE: &str = "hold_live_close";
/// Params key of a `hold_live` request in an open session: how long, in milliseconds, it waits
/// for a live trade before it is planned (absent: it is planned at once).
pub(super) const HOLD_LIVE_DEADLINE_MS: &str = "hold_live_deadline_ms";
pub(super) const HOLD_LIVE_REFUSED: &str = "Cannot hold the live data of a `hold_live` request";

/// How long after its first held live trade a waiting `hold_live` request is planned, its `end`
/// the engine clock's time then. The pad is unmeasured: it is meant to let the history source
/// record that trade before the end it is asked for; the admission of the answer (its last trade
/// at or after the first held one) remains the safeguard.
const RESUME_PAD_NS: u64 = NANOSECONDS_IN_SECOND;

/// The live trades and quotes of one instrument held for a `hold_live` request, in arrival
/// order, with what its tail's parts carry when its answer has no payload.
#[derive(Debug)]
pub(super) struct LiveHold {
    request_id: UUID4,
    instrument_id: InstrumentId,
    client_id: ClientId,
    window: (Option<UnixNanos>, Option<UnixNanos>),
    params: Option<Params>,
    close: Option<UnixNanos>,
    /// `hold_live_deadline_ms`: the request waits for a live trade before it is planned.
    deadline_ms: Option<u64>,
    /// The request while it waits (see [`DataEngine::park_live_hold`]).
    parked: Option<RequestCommand>,
    /// Whether the alert that plans the waiting request is set (at its first held trade).
    resume_set: bool,
    held: Vec<Held>,
    /// The `ts_event`, price and size of each trade of the answer at or after the first held
    /// trade's `ts_event`, as the answer passes (see [`DataEngine::note_answer_trades`]).
    answer_trades: Vec<Fill>,
}

/// A trade's `ts_event`, price and size, as the seam's reports compare them.
type Fill = (UnixNanos, Price, Quantity);

/// Routes the clock alerts of a waiting `hold_live` request back to the engine, through a weak
/// reference (the clock owns the alert's callback), as `ContinuousFutureRoller` does.
#[derive(Debug)]
pub(super) struct LiveHoldAlarm {
    engine: WeakCell<DataEngine>,
}

impl LiveHoldAlarm {
    pub(super) fn new(engine: &Rc<RefCell<DataEngine>>) -> Self {
        Self {
            engine: WeakCell::from(Rc::downgrade(engine)),
        }
    }

    // Sets the alert `name` at `at` on `clock`, which calls `fire` on the engine for `request_id`
    fn set(
        self: &Rc<Self>,
        clock: &Rc<RefCell<dyn Clock>>,
        name: &str,
        at: UnixNanos,
        request_id: UUID4,
        fire: fn(&mut DataEngine, UUID4),
    ) -> anyhow::Result<()> {
        let alarm = Rc::clone(self);
        let callback_fn: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_event| {
            if let Some(engine) = alarm.engine.upgrade() {
                fire(&mut engine.borrow_mut(), request_id);
            }
        });
        clock.borrow_mut().set_time_alert_ns(
            name,
            at,
            Some(TimeEventCallback::from(callback_fn)),
            Some(true),
        )
    }
}

#[derive(Clone, Copy, Debug)]
enum Held {
    Trade(TradeTick),
    Quote(QuoteTick),
}

impl DataEngine {
    /// Admits a request that sets `hold_live` and holds its instrument's live trades and quotes
    /// from now on, or refuses it with a reason. Without the parameter, or with `false`, the
    /// request is admitted at once, unread.
    ///
    /// # Errors
    ///
    /// Returns an error if the value is not a boolean; the engine's clock is virtual (a
    /// backtest); the request is not a trades request setting `interleave`, `bar_types` and
    /// `update_subscriptions`; `hold_live_close` is not an integer; `hold_live_deadline_ms` is
    /// not a positive integer, or is named with `hold_live_close`; or its instrument is held
    /// already, or has a live trades or quotes subscription in this engine.
    pub(super) fn admit_live_hold(&mut self, req: &RequestCommand) -> anyhow::Result<()> {
        let params = request_params(req);
        let Some(value) = params.and_then(|params| params.get(HOLD_LIVE)) else {
            return Ok(());
        };

        match value.as_bool() {
            Some(true) => {}
            Some(false) => return Ok(()),
            None => anyhow::bail!("{HOLD_LIVE_REFUSED}: `hold_live` must be a boolean"),
        }

        if (*self.clock.borrow()).as_any().is::<VirtualClock>() {
            anyhow::bail!(
                "{HOLD_LIVE_REFUSED}: the engine runs on a virtual clock, where no live data \
                 arrives during a request"
            );
        }

        let kept_interleaved = request_bar_aggregation_from_params(params)
            .ok()
            .flatten()
            .is_some_and(|state| state.interleave && state.update_subscriptions);
        let (RequestCommand::Trades(cmd), true) = (req, kept_interleaved) else {
            anyhow::bail!(
                "{HOLD_LIVE_REFUSED}: only a trades request that sets `interleave`, \
                 `bar_types` and `update_subscriptions` can hold live data"
            );
        };

        // `admit_interleave` admitted one instrument
        let [instrument_id] = cmd.instrument_ids.as_slice() else {
            anyhow::bail!("{HOLD_LIVE_REFUSED}: it must name exactly one instrument");
        };

        let close = match params.and_then(|params| params.get(HOLD_LIVE_CLOSE)) {
            None => None,
            Some(value) => Some(value.as_u64().map(UnixNanos::from).ok_or_else(|| {
                anyhow::anyhow!("{HOLD_LIVE_REFUSED}: `hold_live_close` must be UNIX nanoseconds")
            })?),
        };

        let deadline_ms = match params.and_then(|params| params.get(HOLD_LIVE_DEADLINE_MS)) {
            None => None,
            Some(value) => Some(value.as_u64().filter(|ms| *ms > 0).ok_or_else(|| {
                anyhow::anyhow!(
                    "{HOLD_LIVE_REFUSED}: `hold_live_deadline_ms` must be a positive integer of \
                     milliseconds"
                )
            })?),
        };

        if deadline_ms.is_some() && close.is_some() {
            anyhow::bail!(
                "{HOLD_LIVE_REFUSED}: `hold_live_deadline_ms` waits for a live trade of an open \
                 session, so it cannot be named with `hold_live_close`"
            );
        }

        if let Some(hold) = self.live_holds.get(instrument_id) {
            anyhow::bail!(
                "{HOLD_LIVE_REFUSED}: the live data of {instrument_id} is held already, for the \
                 request {}",
                hold.request_id,
            );
        }

        if self.subscribed_trades().contains(instrument_id)
            || self.subscribed_quotes().contains(instrument_id)
        {
            anyhow::bail!(
                "{HOLD_LIVE_REFUSED}: the engine already has a live trades or quotes \
                 subscription of {instrument_id}"
            );
        }

        let venue = instrument_id.venue;
        let client_id = cmd
            .client_id
            .or_else(|| {
                self.get_client(None, Some(&venue))
                    .map(|client| client.client_id())
            })
            .unwrap_or_else(|| ClientId::new(venue.as_str()));

        log::info!(
            "Holding the live trades and quotes of {instrument_id} for the request {}",
            cmd.request_id,
        );
        self.live_holds.insert(
            *instrument_id,
            LiveHold {
                request_id: cmd.request_id,
                instrument_id: *instrument_id,
                client_id,
                window: parent_request_window(Some(req)),
                params: params.cloned(),
                close,
                deadline_ms,
                parked: None,
                resume_set: false,
                held: Vec::new(),
                answer_trades: Vec::new(),
            },
        );
        Ok(())
    }

    /// Parks `req`, a request admitted with `hold_live_deadline_ms`, in its hold, plans nothing
    /// and returns `None`; any other request is returned, to be planned at once.
    ///
    /// The request's builders of `bar_types` are reserved: made or reused, and set running, as
    /// the request's own entry, as while a kept request runs. So a live bar subscription made
    /// while it is parked is deferred behind the request exactly as then: the builder keeps its
    /// handlers, buffering, and is set up live once the request's terminal part is out (see
    /// `DataEngine::release_request_bar_aggregators`). The reservation is lifted just before the
    /// request is planned, whose preparation then reuses the builders. Nothing else of the
    /// request exists while it waits: no catalog session, no leg, nothing sent to its client.
    /// An alert is set at the deadline (see [`Self::expire_live_hold`]); the first held trade
    /// sets one to plan it (see [`Self::resume_live_hold`]).
    ///
    /// # Errors
    ///
    /// Returns an error if the engine cannot set alerts (its message bus handlers are not
    /// registered), a builder in `bar_types` is running already, or the deadline's alert cannot
    /// be set. The request's terminal failure then drops its hold and releases its builders.
    pub(super) fn park_live_hold(
        &mut self,
        req: RequestCommand,
    ) -> anyhow::Result<Option<RequestCommand>> {
        let request_id = *req.request_id();
        let Some((instrument_id, deadline_ms)) = self
            .live_holds
            .values()
            .find(|hold| hold.request_id == request_id)
            .and_then(|hold| Some((hold.instrument_id, hold.deadline_ms?)))
        else {
            return Ok(Some(req));
        };

        let Some(alarm) = self.live_hold_alarm.clone() else {
            anyhow::bail!(
                "{HOLD_LIVE_REFUSED}: the engine cannot set the alerts a request with \
                 `hold_live_deadline_ms` waits with (its message bus handlers are not registered)"
            );
        };

        self.reserve_kept_builders(&req)?;

        let now = self.clock.borrow().timestamp_ns().as_u64();
        let deadline = now.saturating_add(deadline_ms.saturating_mul(NANOSECONDS_IN_MILLISECOND));
        alarm.set(
            &self.clock,
            &deadline_alert(request_id),
            UnixNanos::from(deadline),
            request_id,
            Self::expire_live_hold,
        )?;

        log::info!(
            "Waiting up to {deadline_ms} ms for a live trade of {instrument_id} before planning \
             the request {request_id}"
        );
        if let Some(hold) = self.live_holds.get_mut(&instrument_id) {
            hold.parked = Some(req);
        }
        Ok(None)
    }

    /// Plans the parked request `request_id`, when it is still parked: its `end` becomes the
    /// engine clock's time, in place (its ID unchanged), and its hold's window with it; its
    /// deadline is cancelled and its builders' reservation lifted. One trades part with no
    /// records, carrying that end as [`PARAMS_PLANNED_END`], goes to the requester first, not
    /// completing the request; then the request runs from where it parked, not admitted again.
    pub(super) fn resume_live_hold(&mut self, request_id: UUID4) {
        let now = self.clock.borrow().timestamp_ns();
        let Some(hold) = self
            .live_holds
            .values_mut()
            .find(|hold| hold.request_id == request_id)
        else {
            return;
        };
        let Some(mut req) = hold.parked.take() else {
            return;
        };

        if let RequestCommand::Trades(cmd) = &mut req {
            cmd.end = Some(now.to_datetime_utc());
        }
        hold.window = parent_request_window(Some(&req));
        let part = hold.planned_end_part(now);
        log::info!(
            "Planning the request {request_id} through {now} after its first held live trade of \
             {}: {}",
            hold.instrument_id,
            hold.counts(),
        );

        self.clock
            .borrow_mut()
            .cancel_timer(&deadline_alert(request_id));
        self.lift_kept_builders(request_id);
        msgbus::send_response_part(&request_id, &DataResponse::Trades(part));

        if let Err(e) = self.execute_admitted_request(req) {
            self.process_response_envelope(DataResponseEnvelope::terminal(
                request_id,
                Some(e.to_string()),
            ));
        }
    }

    /// Ends the parked request `request_id` at its deadline when no live trade is held yet,
    /// through the engine's terminal failure path, which drops its hold and releases its
    /// reserved builders as for any failed kept request. With a trade held, the alert that plans
    /// it is set and the deadline does nothing.
    pub(super) fn expire_live_hold(&mut self, request_id: UUID4) {
        let Some(hold) = self
            .live_holds
            .values()
            .find(|hold| hold.request_id == request_id)
            .filter(|hold| hold.parked.is_some() && !hold.resume_set)
        else {
            return;
        };

        let reason = format!(
            "{HOLD_LIVE_REFUSED}: no live trade of {} was held within {} ms ({})",
            hold.instrument_id,
            hold.deadline_ms.unwrap_or_default(),
            hold.counts(),
        );
        log::warn!("{reason}");
        self.process_response_envelope(DataResponseEnvelope::terminal(request_id, Some(reason)));
    }

    // Sets the alert that plans the parked request `request_id`, one pad after now; a request
    // whose alert cannot be set fails
    fn set_resume_alert(&mut self, request_id: UUID4) {
        let now = self.clock.borrow().timestamp_ns().as_u64();
        let at = UnixNanos::from(now.saturating_add(RESUME_PAD_NS));
        let result = match &self.live_hold_alarm {
            Some(alarm) => alarm.set(
                &self.clock,
                &resume_alert(request_id),
                at,
                request_id,
                Self::resume_live_hold,
            ),
            None => Err(anyhow::anyhow!("the engine cannot set alerts")),
        };

        if let Err(e) = result {
            let reason = format!(
                "{HOLD_LIVE_REFUSED}: the alert that plans it after its first held live trade \
                 cannot be set: {e}"
            );
            log::error!("{reason}");
            self.clock
                .borrow_mut()
                .cancel_timer(&deadline_alert(request_id));
            self.process_response_envelope(DataResponseEnvelope::terminal(
                request_id,
                Some(reason),
            ));
        }
    }

    // Reserves the builders of `req`'s `bar_types` for it (see `park_live_hold`): its entry first,
    // so its terminal failure releases what was made
    fn reserve_kept_builders(&mut self, req: &RequestCommand) -> anyhow::Result<()> {
        let request_id = *req.request_id();
        let Some(state) = request_bar_aggregation_from_params(request_params(req))? else {
            return Ok(());
        };

        if !self.can_start_request_bar_aggregators(request_id, &state) {
            anyhow::bail!(
                "{HOLD_LIVE_REFUSED}: one of the builders in `bar_types` is already running, so \
                 it cannot be reserved"
            );
        }

        self.request_bar_aggregations
            .insert(request_id, state.clone());
        for bar_type in &state.bar_types {
            self.create_bar_aggregator_for_key(
                *bar_type,
                None,
                state.skip_first_non_full_bar,
                state.time_zone.clone(),
            )?;
            if let Some(aggregator) = self
                .bar_aggregators
                .get(&bar_aggregator_key(*bar_type, None))
            {
                aggregator.borrow_mut().set_is_running(true);
            }
        }
        Ok(())
    }

    // Lifts the reservation of `request_id`'s builders, which stay with any deferred
    // subscription's handlers, so its preparation reuses them
    fn lift_kept_builders(&mut self, request_id: UUID4) {
        let Some(state) = self.request_bar_aggregations.remove(&request_id) else {
            return;
        };

        for bar_type in &state.bar_types {
            if let Some(aggregator) = self
                .bar_aggregators
                .get(&bar_aggregator_key(*bar_type, None))
            {
                aggregator.borrow_mut().set_is_running(false);
            }
        }
    }

    /// Holds `data` when it is a live trade or quote of an instrument held by a `hold_live`
    /// request: before the cache and before any topic. Returns whether it was held.
    pub(super) fn hold_live_data(&mut self, data: &DataRef<'_>) -> bool {
        if self.live_holds.is_empty() {
            return false;
        }

        let (instrument_id, held) = match data {
            DataRef::Trade(trade) => (trade.instrument_id, Held::Trade(**trade)),
            DataRef::Quote(quote) => (quote.instrument_id, Held::Quote(**quote)),
            _ => return false,
        };

        let Some(hold) = self.live_holds.get_mut(&instrument_id) else {
            return false;
        };
        hold.held.push(held);

        // The first held trade of a parked request sets the alert that plans it, once
        if held.is_trade() && hold.parked.is_some() && !hold.resume_set {
            hold.resume_set = true;
            let request_id = hold.request_id;
            self.set_resume_alert(request_id);
        }
        true
    }

    /// Drops the live data held for `request_id`, unpublished, when it is held.
    pub(super) fn drop_live_hold(&mut self, request_id: UUID4) {
        if let Some(hold) = self.take_live_hold(request_id) {
            log::warn!(
                "Dropped the live data of {} held for the request {request_id}: {}",
                hold.instrument_id,
                hold.counts(),
            );
        }
    }

    /// Ends the hold of an interleaving request's answer, before its builders are released (see
    /// [`Self::finish_interleaved`]). Returns the failure reason to end it with and, when the
    /// answer reached the held data, the response whose identity its last parts carry.
    ///
    /// A request that failed drops its hold. An answer is admitted (see [`LiveHold::admit`]) or
    /// refused with a reason, its hold dropped. An admitted answer's trades after its last bar go
    /// out first; then one part with no records marked [`PARAMS_LIVE_TAIL`]; then the held trades
    /// whose `ts_event` is after the answer's last trade's exchange time and every held quote, in
    /// arrival order, through the interleave route, so its builders build their bars in
    /// historical mode, each part marked. Its builders then fire the closes due through the
    /// engine clock's time before they are taken over.
    pub(super) fn deliver_live_tail(
        &mut self,
        request_id: UUID4,
        failure: Option<String>,
        closing: Option<&mut ClosingPart<'_>>,
    ) -> (Option<String>, Option<TradesResponse>) {
        let Some(hold) = self.take_live_hold(request_id) else {
            return (failure, None);
        };

        if failure.is_some() {
            log::warn!(
                "Dropped the live data of {} held for the request {request_id}, which failed: {}",
                hold.instrument_id,
                hold.counts(),
            );
            return (failure, None);
        }

        let answer = closing.as_ref().map(|closing| closing.resp);
        if let Err(reason) = hold.admit(answer) {
            log::warn!("{reason}");
            return (Some(reason), None);
        }

        let last_trade = answer.and_then(last_trade_exchange_ts);
        let tail = hold.tail_identity(answer);
        log::info!(
            "Delivering the live tail of {} for the request {request_id}: {}",
            hold.instrument_id,
            hold.counts(),
        );
        log::info!(
            "Live tail seam of {} for the request {request_id}: {}",
            hold.instrument_id,
            hold.seam(last_trade),
        );
        log::info!(
            "Live tail seam keys of {} for the request {request_id}: {}",
            hold.instrument_id,
            hold.seam_keys(last_trade),
        );

        if let Some(closing) = closing
            && !closing.pending.is_empty()
        {
            let trades = trades_part(closing.resp, std::mem::take(&mut closing.pending));
            msgbus::send_response_part(&request_id, &DataResponse::Trades(trades));
        }

        let marker = trades_part(&tail, Vec::new());
        msgbus::send_response_part(&request_id, &DataResponse::Trades(marker));

        let records: Vec<Held> = hold
            .held
            .into_iter()
            .filter(|held| match (held, last_trade) {
                (Held::Trade(trade), Some(last)) => trade.ts_event > last,
                _ => true,
            })
            .collect();
        self.feed_live_tail(&tail, &records);

        let now = self.clock.borrow().timestamp_ns();
        if let Some(state) = self.request_bar_aggregations.get_mut(&request_id) {
            state.end = Some(now);
        }

        (None, Some(tail))
    }

    // Each run of held trades is cached and answered as an interleaved part, each run of held
    // quotes as quotes parts, in arrival order
    fn feed_live_tail(&mut self, tail: &TradesResponse, records: &[Held]) {
        let Some(state) = self
            .request_bar_aggregations
            .get(&tail.correlation_id)
            .cloned()
        else {
            return;
        };

        for run in records.chunk_by(|a, b| a.is_trade() == b.is_trade()) {
            if run[0].is_trade() {
                let trades: Vec<TradeTick> = run.iter().filter_map(Held::trade).collect();
                self.handle_trades(&trades);
                let part = trades_part(tail, trades);
                let envelope =
                    DataResponseEnvelope::new(DataResponse::Trades(part.clone()), false, None);
                self.respond_interleaved_trades(&part, &state, &envelope);
            } else {
                let quotes = QuotesResponse::new(
                    tail.correlation_id,
                    tail.client_id,
                    tail.instrument_ids.clone(),
                    run.iter().filter_map(Held::quote).collect::<Vec<_>>(),
                    tail.start,
                    tail.end,
                    tail.ts_init,
                    tail.params.clone(),
                );
                self.send_interleaved_quotes(tail, quotes);
            }
        }
    }

    /// Keeps, for the seam's reports (see [`LiveHold::seam`]), the `ts_event`, price and size of
    /// each of `trades`, a part of the answer of `request_id`, at or after the first held trade's
    /// `ts_event`, once a trade is held: a request that waited for a live trade has one before
    /// its answer starts; one that did not keeps those that pass after it.
    pub(super) fn note_answer_trades(&mut self, request_id: UUID4, trades: &[TradeTick]) {
        if self.live_holds.is_empty() {
            return;
        }

        let Some(hold) = self
            .live_holds
            .values_mut()
            .find(|hold| hold.request_id == request_id)
        else {
            return;
        };
        let Some(first) = hold.first_trade() else {
            return;
        };
        hold.answer_trades.extend(
            trades
                .iter()
                .filter(|trade| trade.ts_event >= first)
                .map(|trade| (trade.ts_event, trade.price, trade.size)),
        );
    }

    fn take_live_hold(&mut self, request_id: UUID4) -> Option<LiveHold> {
        let instrument_id = self
            .live_holds
            .values()
            .find(|hold| hold.request_id == request_id)?
            .instrument_id;
        self.live_holds.remove(&instrument_id)
    }
}

impl LiveHold {
    /// Admits the answer when it reaches the held data, or returns the reason it does not:
    /// - With a trade held, its last trade's exchange time is at or after the first held trade's
    ///   `ts_event` (the history overlaps the live stream).
    /// - With no trade held and a venue close given, it was not clamped, or its available end
    ///   ([`PARAMS_AVAILABLE_END`], which the source excludes) is at or after the close: it then
    ///   holds every trade before the close.
    /// - Otherwise it is refused.
    fn admit(&self, answer: Option<&TradesResponse>) -> Result<(), String> {
        let params = answer.and_then(|answer| answer.params.as_ref());
        let clamped = params.is_some_and(|params| params.contains_key(PARAMS_AVAILABLE_END));
        let available_end = params
            .and_then(|params| params.get_u64(PARAMS_AVAILABLE_END))
            .map(UnixNanos::from);
        let real_end = answer.and_then(|answer| answer.end);
        let last_trade = answer.and_then(last_trade_exchange_ts);
        let first_trade = self.held.iter().find_map(Held::trade).map(|t| t.ts_event);

        let why = match (first_trade, self.close) {
            (Some(first), _) if last_trade.is_some_and(|last| last >= first) => return Ok(()),
            (Some(_), _) => "its last trade is before the first held trade",
            (None, Some(close)) if !clamped || available_end.is_some_and(|end| end >= close) => {
                return Ok(());
            }
            (None, Some(_)) => "no trade is held and its available end is before the venue's close",
            (None, None) => "no trade is held and no venue close was given",
        };

        Err(format!(
            "{HOLD_LIVE_REFUSED}: its answer does not reach the live data of {}: {why} (real \
             end {}, available end {}, last trade's exchange time {}, first held trade {}, close \
             {}; {})",
            self.instrument_id,
            nanos(real_end),
            nanos(available_end),
            nanos(last_trade),
            nanos(first_trade),
            nanos(self.close),
            self.counts(),
        ))
    }

    // The answer's identity, or the request's without one, with the live tail's mark
    fn tail_identity(&self, answer: Option<&TradesResponse>) -> TradesResponse {
        let (client_id, (start, end), ts_init, params) = match answer {
            Some(answer) => (
                answer.client_id,
                (answer.start, answer.end),
                answer.ts_init,
                answer.params.as_ref(),
            ),
            None => (
                self.client_id,
                self.window,
                UnixNanos::default(),
                self.params.as_ref(),
            ),
        };
        let mut params = params.map_or_default(|params| IndexMap::clone(params));
        params.insert(PARAMS_LIVE_TAIL.to_owned(), Value::Bool(true));

        TradesResponse::new(
            self.request_id,
            client_id,
            self.instrument_id,
            Vec::new(),
            start,
            end,
            ts_init,
            Some(Params::new(params)),
        )
    }

    // The first part of a parked request's answer: no records, the request's identity and window,
    // and `end`, the end it is planned with
    fn planned_end_part(&self, end: UnixNanos) -> TradesResponse {
        let mut params = self
            .params
            .as_ref()
            .map_or_default(|params| IndexMap::clone(params));
        params.insert(PARAMS_PLANNED_END.to_owned(), Value::from(end.as_u64()));

        TradesResponse::new(
            self.request_id,
            self.client_id,
            self.instrument_id,
            Vec::new(),
            self.window.0,
            self.window.1,
            end,
            Some(Params::new(params)),
        )
    }

    fn first_trade(&self) -> Option<UnixNanos> {
        self.held
            .iter()
            .find_map(Held::trade)
            .map(|trade| trade.ts_event)
    }

    // The seam of an admitted answer whose last trade's exchange time is `last_trade`: where the
    // answer ends and the held trades begin, what the cut dropped and kept, and the overlap
    // check over the first held trade's exchange time through `last_trade`, both inclusive: the
    // answer's trades in it against the dropped held trades in it, each a count and a summed
    // size. A venue groups fills apart from Databento, so the counts can differ; the sizes agree
    // when no trade is missing or doubled at the seam. A report only: nothing is refused on it
    fn seam(&self, last_trade: Option<UnixNanos>) -> String {
        let first = self.first_trade();
        let trades = || self.held.iter().filter_map(Held::trade);
        let dropped = |trade: &TradeTick| last_trade.is_some_and(|last| trade.ts_event <= last);
        let dropped_count = trades().filter(|trade| dropped(trade)).count();
        let kept_count = trades().count() - dropped_count;
        let first_kept = trades().find(|trade| !dropped(trade)).map(|t| t.ts_event);
        let quotes = self.held.len() - trades().count();

        let overlap = match (first, last_trade) {
            (Some(first), Some(last)) => {
                let within = |ts: UnixNanos| first <= ts && ts <= last;
                let answer = if exchange_times_stamped(self.params.as_ref()) {
                    sized(
                        self.answer_trades
                            .iter()
                            .filter(|(ts, _, _)| within(*ts))
                            .map(|(_, _, size)| *size),
                    )
                } else {
                    "exchange times not available".to_owned()
                };
                let held = sized(
                    trades()
                        .filter(|trade| dropped(trade) && within(trade.ts_event))
                        .map(|trade| trade.size),
                );
                format!(
                    "overlap {} through {}: answer {answer}, dropped {held}",
                    first.as_u64(),
                    last.as_u64(),
                )
            }
            _ => "no overlap to check".to_owned(),
        };

        format!(
            "answer's last trade (exchange time) {}, first held trade {}; the cut dropped \
             {dropped_count} held trades and kept {kept_count}, the first kept {}; {quotes} held \
             quotes delivered; {overlap}",
            nanos(last_trade),
            nanos(first),
            nanos(first_kept),
        )
    }

    // The overlap of an admitted answer whose last trade's exchange time is `last_trade` (the
    // first held trade's exchange time through it, both inclusive) compared by key: the answer's
    // trades in it and the dropped held trades in it as multisets keyed by exchange time and
    // price, each key's sizes summed (a venue groups the fills of one aggressor order into one
    // tick), as counts of keys; the answer's and every held trade's summed size at `last_trade`;
    // then the same counts keyed by exchange time alone, so that a difference in price precision
    // reads as equal by time and different by time and price. No other price, size or time goes
    // into it. A report only: nothing is refused on it
    fn seam_keys(&self, last_trade: Option<UnixNanos>) -> String {
        let (Some(first), Some(last)) = (self.first_trade(), last_trade) else {
            return "no overlap to compare".to_owned();
        };
        let overlap = format!("overlap {} through {}", first.as_u64(), last.as_u64());
        if !exchange_times_stamped(self.params.as_ref()) {
            return format!("{overlap}: the answer's trades carry no exchange time");
        }

        let within = |ts: UnixNanos| first <= ts && ts <= last;
        let answer: Vec<Fill> = self
            .answer_trades
            .iter()
            .copied()
            .filter(|(ts, _, _)| within(*ts))
            .collect();
        let held_trades = || self.held.iter().filter_map(Held::trade);
        // Within the overlap every held trade is at or before `last_trade`: the cut dropped it
        let dropped: Vec<Fill> = held_trades()
            .filter(|trade| within(trade.ts_event))
            .map(|trade| (trade.ts_event, trade.price, trade.size))
            .collect();

        let by_price = compare_keys(&answer, &dropped, |(ts, price, _)| (*ts, *price));
        let by_time = compare_keys(&answer, &dropped, |(ts, _, _)| *ts);
        let answer_at_last = total(
            answer
                .iter()
                .filter(|(ts, _, _)| *ts == last)
                .map(|(_, _, size)| *size),
        );
        let held_at_last = total(
            held_trades()
                .filter(|trade| trade.ts_event == last)
                .map(|trade| trade.size),
        );

        format!(
            "{overlap}: by exchange time and price, {by_price}; at the answer's last trade, the \
             answer's size {answer_at_last} and the held size {held_at_last}; by exchange time \
             alone, {by_time}"
        )
    }

    fn counts(&self) -> String {
        let trades = self.held.iter().filter(|held| held.is_trade()).count();
        let quotes = self.held.len() - trades;
        format!("held {trades} trades and {quotes} quotes")
    }
}

impl Held {
    const fn is_trade(&self) -> bool {
        matches!(self, Self::Trade(_))
    }

    const fn trade(&self) -> Option<TradeTick> {
        match self {
            Self::Trade(trade) => Some(*trade),
            Self::Quote(_) => None,
        }
    }

    const fn quote(&self) -> Option<QuoteTick> {
        match self {
            Self::Quote(quote) => Some(*quote),
            Self::Trade(_) => None,
        }
    }
}

fn last_trade_exchange_ts(answer: &TradesResponse) -> Option<UnixNanos> {
    answer
        .params
        .as_ref()?
        .get_u64(PARAMS_LAST_TRADE_EXCHANGE_TS)
        .map(UnixNanos::from)
}

// Whether the answer's trades carry the exchange's time in `ts_event`: the request asked it of
// its client legs (`client_ts_event_source`) or of its client (`ts_event_source`)
fn exchange_times_stamped(params: Option<&Params>) -> bool {
    params.is_some_and(|params| {
        ["client_ts_event_source", "ts_event_source"]
            .iter()
            .any(|key| params.get_str(key) == Some("exchange"))
    })
}

// `sizes` as "N trades of size S"
fn sized(sizes: impl Iterator<Item = Quantity>) -> String {
    let mut count = 0_usize;
    let total = total(sizes.inspect(|_| count += 1));
    format!("{count} trades of size {total}")
}

// The sum of `sizes`, "0" when there are none
fn total(sizes: impl Iterator<Item = Quantity>) -> String {
    sizes
        .reduce(|total, size| total + size)
        .map_or_else(|| "0".to_owned(), |total| total.to_string())
}

// `answer` against `held` as multisets keyed by `key`, each key's sizes summed: how many keys
// are on both sides with equal and with different sizes, and how many on one side only
fn compare_keys<K: Hash + Eq>(answer: &[Fill], held: &[Fill], key: impl Fn(&Fill) -> K) -> String {
    let summed = |fills: &[Fill]| {
        let mut sums: AHashMap<K, Quantity> = AHashMap::new();
        for fill in fills {
            sums.entry(key(fill))
                .and_modify(|sum| *sum = *sum + fill.2)
                .or_insert(fill.2);
        }
        sums
    };
    let answer = summed(answer);
    let mut held = summed(held);

    let (mut equal, mut different, mut answer_only) = (0_usize, 0_usize, 0_usize);
    for (key, size) in answer {
        match held.remove(&key) {
            Some(held_size) if held_size == size => equal += 1,
            Some(_) => different += 1,
            None => answer_only += 1,
        }
    }

    format!(
        "keys equal {equal}, of a different size {different}, only in the answer {answer_only}, \
         only in the held {}",
        held.len(),
    )
}

fn resume_alert(request_id: UUID4) -> String {
    format!("live-hold-resume:{request_id}")
}

fn deadline_alert(request_id: UUID4) -> String {
    format!("live-hold-deadline:{request_id}")
}

fn nanos(ts: Option<UnixNanos>) -> String {
    ts.map_or_else(|| "none".to_owned(), |ts| ts.as_u64().to_string())
}
