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
//! A `hold_live` request in an open session (no `hold_live_close`) is planned at once, but its
//! client legs go out only when its hold receives its first live record, a trade or a quote (see
//! `DataEngine::dispatch_request_plan`). Each asks its client to read on to the source's own
//! "caught up" event ([`HOLD_LIVE_TO_COMPLETION`]), so its answer can end after the request's
//! `end`: where the earliest of its legs reaches ([`PARAMS_REPLAY_END`]).
//!
//! Several fills can share one exchange time, and either side can hold only part of that event
//! at the seam. So an open session's answer whose trades carry exchange times is held back at
//! its newest exchange time (see [`DataEngine::hold_back_answer_trade`]): when it completes, what
//! is held back is its trades at its last trade's exchange time `L`. History owns every trade
//! before `L`, the hold every trade after it; at `L` the side with the larger total size owns
//! it, history on equal totals or with no held trade there (see [`LiveHold::owner_at_last`]),
//! and only the owner's trades at `L` are delivered.

use std::hash::Hash;

use ahash::AHashMap;
use indexmap::IndexMap;
use nautilus_common::{
    clock::VirtualClock,
    messages::data::{
        DataResponseEnvelope, PARAMS_AVAILABLE_END, PARAMS_LAST_TRADE_EXCHANGE_TS,
        PARAMS_LIVE_TAIL, PARAMS_PLANNED_END, PARAMS_REPLAY_END, QuotesResponse, TradesResponse,
    },
    msgbus,
};
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    data::{Bar, DataRef, QuoteTick, TradeTick},
    identifiers::{ClientId, InstrumentId},
    types::{Price, Quantity},
};
use serde_json::Value;

use super::{
    DataEngine, DataResponse, Rc, RefCell, RequestBarAggregation, RequestCommand,
    bar::{ClosingPart, trades_part},
    request_bar_aggregation_from_params, request_params,
    responses::parent_request_window,
};

/// Params key of a kept, interleaved trades request whose answer carries the live tail.
pub(super) const HOLD_LIVE: &str = "hold_live";
/// Params key of a `hold_live` request: the venue's close, in UNIX nanoseconds, when its
/// session is closed (absent while it is open).
pub(super) const HOLD_LIVE_CLOSE: &str = "hold_live_close";
/// Params key, `true`, of a client leg of a `hold_live` request in an open session: its source
/// reads on past the leg's `end` to its own "caught up" event and reports where its records
/// reach under [`PARAMS_REPLAY_END`].
pub(super) const HOLD_LIVE_TO_COMPLETION: &str = "hold_live_to_completion";
pub(super) const HOLD_LIVE_REFUSED: &str = "Cannot hold the live data of a `hold_live` request";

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
    held: Vec<Held>,
    /// The `ts_event`, price and size of each trade of the answer at or after the first held
    /// trade's `ts_event`, as the answer passes (see [`DataEngine::note_answer_trades`]).
    answer_trades: Vec<Fill>,
    /// The answer's records from its first trade at the newest exchange time so far on, in
    /// their order, not yet cached, fed or sent (see [`DataEngine::hold_back_answer_trade`]).
    held_back: Vec<HeldBack>,
    /// Where its answer really ends, when its legs reported it ([`PARAMS_REPLAY_END`], see
    /// [`DataEngine::held_answer_parent`]): an open session only.
    replay_end: Option<UnixNanos>,
}

/// Held records waiting for their turn on a queued runner. Arrivals during replay join
/// the end, after the certified seam, until we hand the builders to live subscribers.
#[derive(Debug)]
pub(super) struct Releasing {
    tail: TradesResponse,
    records: Vec<Held>,
    next: usize,
    sub_correlation_id: Option<UUID4>,
}

/// A trade's `ts_event`, price and size, as the seam's reports compare them.
type Fill = (UnixNanos, Price, Quantity);

#[derive(Clone, Copy, Debug)]
enum Held {
    Trade(TradeTick),
    Quote(QuoteTick),
}

/// A record of an answer held back at its newest exchange time: a trade, or a run of quotes of
/// a merged answer that came after one.
#[derive(Debug)]
pub(super) enum HeldBack {
    Trade(TradeTick),
    Quotes(QuotesResponse),
}

/// Which side owns the answer's last trade's exchange time `L`, and each side's total size there.
#[derive(Debug)]
struct AtLast {
    hold_owns: bool,
    answer: Option<Quantity>,
    held: Option<Quantity>,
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
    /// `update_subscriptions`; `hold_live_close` is not an integer; without it (an open session)
    /// the request sets `update_catalog`, whose write-back would claim the request's window for
    /// an answer that can end after it; or its instrument is held already, or has a live trades
    /// or quotes subscription in this engine.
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

        #[cfg(feature = "streaming")]
        if close.is_none()
            && params.and_then(|params| params.get_bool(super::streaming::PARAM_UPDATE_CATALOG))
                == Some(true)
        {
            anyhow::bail!(
                "{HOLD_LIVE_REFUSED}: in an open session its answer can end after its `end`, so \
                 it cannot set `update_catalog`"
            );
        }

        if let Some(request) = self
            .live_holds
            .get(instrument_id)
            .map(|hold| hold.request_id)
            .or_else(|| {
                self.releasing
                    .get(instrument_id)
                    .map(|batch| batch.tail.correlation_id)
            })
        {
            anyhow::bail!(
                "{HOLD_LIVE_REFUSED}: the live data of {instrument_id} is held already, for the \
                 request {request}",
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
                held: Vec::new(),
                answer_trades: Vec::new(),
                held_back: Vec::new(),
                replay_end: None,
            },
        );
        Ok(())
    }

    /// Holds `data` when it is a live trade or quote of an instrument held by a `hold_live`
    /// request: before the cache and before any topic. Returns whether it was held.
    pub(super) fn hold_live_data(&mut self, data: &DataRef<'_>) -> bool {
        if self.live_holds.is_empty() && self.releasing.is_empty() {
            return false;
        }

        let (instrument_id, held) = match data {
            DataRef::Trade(trade) => (trade.instrument_id, Held::Trade(**trade)),
            DataRef::Quote(quote) => (quote.instrument_id, Held::Quote(**quote)),
            _ => return false,
        };

        if let Some(batch) = self.releasing.get_mut(&instrument_id) {
            batch.records.push(held);
            return true;
        }
        let Some(hold) = self.live_holds.get_mut(&instrument_id) else {
            return false;
        };
        hold.held.push(held);

        // An open session's first held record opens the gate of its request's client legs
        #[cfg(feature = "streaming")]
        if hold.close.is_none() && hold.held.len() == 1 {
            let request_id = hold.request_id;
            self.send_gated_client_legs(request_id);
        }
        true
    }

    /// Drops the live data held for `request_id`, unpublished, when it is held; its client legs
    /// still waiting for its first live record are not sent and end its answer with a failure
    /// (see `DataEngine::end_gated_client_legs`).
    pub(super) fn drop_live_hold(&mut self, request_id: UUID4) {
        self.merging.remove(&request_id);
        self.releasing
            .retain(|_, batch| batch.tail.correlation_id != request_id);
        if let Some(hold) = self.take_live_hold(request_id) {
            log::warn!(
                "Dropped the live data of {} held for the request {request_id}: {}",
                hold.instrument_id,
                hold.counts(),
            );
        }
        #[cfg(feature = "streaming")]
        self.end_gated_client_legs(request_id);
    }

    /// Whether `request_id` holds the live data of an open session (no `hold_live_close`): its
    /// client legs wait for its first live record and read on to their source's completion.
    pub(super) fn holds_open_session(&self, request_id: UUID4) -> bool {
        self.live_holds
            .values()
            .any(|hold| hold.request_id == request_id && hold.close.is_none())
    }

    /// Whether the client legs of `request_id` wait: it holds an open session and has held no
    /// live record yet.
    #[cfg(feature = "streaming")]
    pub(super) fn awaits_first_live_record(&self, request_id: UUID4) -> bool {
        self.live_holds.values().any(|hold| {
            hold.request_id == request_id && hold.close.is_none() && hold.held.is_empty()
        })
    }

    /// Returns `parent`, a request holding an open session, with its `end` moved to where its
    /// answer really ends: the earliest instant its `legs`, trades and quotes, report their
    /// records reach ([`PARAMS_REPLAY_END`]); `None` for any other request, or when no leg
    /// reports one. When that end is after the request's own, the requester first gets one
    /// trades part with no records carrying it as [`PARAMS_PLANNED_END`], which does not
    /// complete the request, before any row of its answer. The hold keeps that end: its answer is
    /// then admitted and its held quotes cut as one whose end its legs reported (see
    /// [`LiveHold::admit`] and [`LiveHold::kept`]).
    pub(super) fn held_answer_parent(
        &mut self,
        parent_id: UUID4,
        parent: Option<&RequestCommand>,
        legs: &[DataResponse],
    ) -> Option<RequestCommand> {
        let Some(RequestCommand::Trades(cmd)) = parent else {
            return None;
        };
        if !self.holds_open_session(parent_id) {
            return None;
        }
        let real_end = legs.iter().filter_map(replay_end).min()?;

        let hold = self
            .live_holds
            .values_mut()
            .find(|hold| hold.request_id == parent_id)?;
        hold.replay_end = Some(real_end);
        if hold.window.1.is_none_or(|end| real_end > end) {
            log::info!(
                "The answer of the request {parent_id} ends at {real_end}, where its client legs \
                 reach, after its end {}",
                nanos(hold.window.1),
            );
            let part = hold.planned_end_part(real_end);
            msgbus::send_response_part(&parent_id, &DataResponse::Trades(part));
        }

        let mut cmd = cmd.clone();
        cmd.end = Some(real_end.to_datetime_utc());
        Some(RequestCommand::Trades(cmd))
    }

    /// Ends the hold of an interleaving request's answer, before its builders are released (see
    /// [`Self::finish_interleaved`]). Returns the failure reason to end it with and, when the
    /// answer reached the held data, the response whose identity its last parts carry.
    ///
    /// A request that failed drops its hold. An answer is admitted (see [`LiveHold::admit`]) or
    /// refused with a reason, its hold dropped; either way, what it held back of its answer goes
    /// out as it came. An admitted answer's trades after its last bar go out first, with what it
    /// held back but the trades the hold owns (see [`LiveHold::owner_at_last`]); then one part
    /// with no records marked [`PARAMS_LIVE_TAIL`]; then the held trades whose `ts_event` is after
    /// the answer's last trade's exchange time `L` (or at it, when the hold owns it) and the held
    /// quotes the answer does not cover (see [`LiveHold::kept`]), in arrival order, through the
    /// interleave route, so its builders build their
    /// bars in historical mode, each part marked. Its builders then fire the closes due through
    /// the engine clock's time before they are taken over.
    pub(super) fn deliver_live_tail(
        &mut self,
        request_id: UUID4,
        failure: Option<String>,
        mut closing: Option<&mut ClosingPart<'_>>,
    ) -> Option<(Option<String>, Option<TradesResponse>)> {
        let Some(mut hold) = self.take_live_hold(request_id) else {
            return Some((failure, None));
        };
        let held_back = std::mem::take(&mut hold.held_back);

        if failure.is_some() {
            self.release_held_back(&hold, closing, held_back);
            log::warn!(
                "Dropped the live data of {} held for the request {request_id}, which failed: {}",
                hold.instrument_id,
                hold.counts(),
            );
            return Some((failure, None));
        }

        let answer = closing.as_ref().map(|closing| closing.resp);
        match hold.admit(answer) {
            Ok(Some(note)) => log::info!("{note}"),
            Ok(None) => {}
            Err(reason) => {
                log::warn!("{reason}");
                self.release_held_back(&hold, closing, held_back);
                return Some((Some(reason), None));
            }
        }

        let last_trade = answer.and_then(last_trade_exchange_ts);
        let at_last = hold.owner_at_last(last_trade, &held_back);
        let hold_owns = at_last.as_ref().is_some_and(|at_last| at_last.hold_owns);
        let kept = hold.kept(last_trade, hold_owns, answer.and_then(|answer| answer.end));
        let tail = hold.tail_identity(answer);
        log::info!(
            "Delivering the live tail of {} for the request {request_id}: {}",
            hold.instrument_id,
            hold.counts(),
        );
        log::info!(
            "Live tail seam of {} for the request {request_id}: {}",
            hold.instrument_id,
            hold.seam(last_trade, at_last.as_ref(), &kept),
        );
        log::info!(
            "Live tail seam keys of {} for the request {request_id}: {}",
            hold.instrument_id,
            hold.seam_keys(last_trade),
        );

        // What it held back is the answer's trades at `L`: not delivered when the hold owns it
        let released = if hold_owns {
            held_back
                .into_iter()
                .filter(|record| !record.is_trade())
                .collect()
        } else {
            held_back
        };
        self.release_held_back(&hold, closing.as_deref_mut(), released);

        let sub_correlation_id = closing.as_ref().and_then(|part| part.sub_correlation_id);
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
            .zip(kept)
            .filter_map(|(held, kept)| kept.then_some(held))
            .collect();
        let batch = Releasing {
            tail,
            records,
            next: 0,
            sub_correlation_id,
        };
        self.pump_tail(hold.instrument_id, batch)
            .map(|tail| (None, Some(tail)))
    }

    fn pump_tail(
        &mut self,
        instrument: InstrumentId,
        mut batch: Releasing,
    ) -> Option<TradesResponse> {
        let request_id = batch.tail.correlation_id;
        let end = batch
            .records
            .len()
            .min(batch.next.saturating_add(self.replay_budget()));
        self.feed_live_tail(&batch.tail, &batch.records[batch.next..end]);
        if end < batch.records.len() {
            batch.next = end;
            self.releasing.insert(instrument, batch);
            nautilus_common::actor::queue_replay_batch(
                (
                    std::rc::Weak::clone(&self.registered),
                    instrument,
                    request_id,
                ),
                |(weak, instrument, id)| {
                    if let Some(engine) = weak.upgrade() {
                        let Ok(mut engine) = engine.try_borrow_mut() else {
                            return false;
                        };
                        if engine
                            .releasing
                            .get(instrument)
                            .is_some_and(|batch| batch.tail.correlation_id == *id)
                            && let Some(batch) = engine.releasing.remove(instrument)
                        {
                            let sub_correlation_id = batch.sub_correlation_id;
                            if let Some(tail) = engine.pump_tail(*instrument, batch) {
                                engine.complete_interleaved(
                                    *id,
                                    None,
                                    Some(ClosingPart {
                                        resp: &tail,
                                        pending: Vec::new(),
                                        sub_correlation_id,
                                    }),
                                );
                            }
                        }
                    }
                    true
                },
            );
            return None;
        }

        let now = self.clock.borrow().timestamp_ns();
        if let Some(state) = self.request_bar_aggregations.get_mut(&request_id) {
            state.end_ns = Some(now);
            // The held stream continued past dispatch. The native completion cap must
            // include its admitted tail, even when the final interval was quiet.
            state.requested_ns = state.requested_ns.max(now);
        }
        Some(batch.tail)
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
    /// `ts_event`, once a trade is held: the answer's trades that pass before then are not kept.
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

    /// Whether the answer of `request_id` is held back at its newest exchange time: it holds the
    /// live data of an open session (no `hold_live_close`) and its trades carry the exchange's
    /// time (see [`exchange_times_stamped`]).
    pub(super) fn holds_back_answer(&self, request_id: UUID4) -> bool {
        self.live_holds
            .values()
            .any(|hold| hold.request_id == request_id && hold.holds_back())
    }

    /// Holds back `trade`, the next trade of the answer of `request_id` (see
    /// [`Self::holds_back_answer`]), and returns the records it releases, in their order: the
    /// trades from the first at the newest exchange time so far on and the quotes after them,
    /// when `trade`'s exchange time is later (none otherwise). What is held back is not cached,
    /// fed or sent until it is released (see [`Self::release_answer_records`]); when the answer
    /// completes, it is its trades at its last trade's exchange time, which the cut takes (see
    /// [`Self::deliver_live_tail`]).
    pub(super) fn hold_back_answer_trade(
        &mut self,
        request_id: UUID4,
        trade: TradeTick,
    ) -> Vec<HeldBack> {
        let Some(hold) = self
            .live_holds
            .values_mut()
            .find(|hold| hold.request_id == request_id)
        else {
            return vec![HeldBack::Trade(trade)];
        };

        // The first record held back is a trade at the newest exchange time
        let newest = hold
            .held_back
            .iter()
            .find_map(HeldBack::trade)
            .map(|t| t.ts_event);
        let released = if newest.is_none_or(|newest| trade.ts_event > newest) {
            std::mem::take(&mut hold.held_back)
        } else {
            Vec::new()
        };
        hold.held_back.push(HeldBack::Trade(trade));
        released
    }

    /// Holds back `quotes`, a run of a merged answer, behind the answer's trades held back, so
    /// they keep their order; returns them when nothing is held back.
    pub(super) fn hold_back_answer_quotes(
        &mut self,
        quotes: QuotesResponse,
    ) -> Option<QuotesResponse> {
        let Some(hold) = self
            .live_holds
            .values_mut()
            .find(|hold| hold.request_id == quotes.correlation_id && !hold.held_back.is_empty())
        else {
            return Some(quotes);
        };
        hold.held_back.push(HeldBack::Quotes(quotes));
        None
    }

    /// Releases `records`, held back of an answer, in their order through the path they were
    /// held back from, as parts of `resp`: each run of trades is cached, then fed trade by trade
    /// to the request's aggregators (see [`Self::feed_interleaved_trade`]), gathered in `pending`;
    /// before each run of quotes `pending` goes out, then the quotes as a merged answer's (see
    /// [`Self::send_interleaved_quotes`]).
    pub(super) fn release_answer_records(
        &mut self,
        resp: &TradesResponse,
        state: &RequestBarAggregation,
        bars: &Rc<RefCell<Vec<Bar>>>,
        pending: &mut Vec<TradeTick>,
        records: Vec<HeldBack>,
    ) {
        let mut records = records.into_iter().peekable();
        while let Some(record) = records.next() {
            match record {
                HeldBack::Trade(first) => {
                    let mut run = vec![first];
                    while let Some(HeldBack::Trade(trade)) = records.next_if(HeldBack::is_trade) {
                        run.push(trade);
                    }
                    self.handle_trades(&run);
                    for trade in run {
                        self.feed_interleaved_trade(resp, state, bars, pending, trade);
                    }
                }
                HeldBack::Quotes(quotes) => {
                    if !pending.is_empty() {
                        let trades = trades_part(resp, std::mem::take(pending));
                        msgbus::send_response_part(
                            &resp.correlation_id,
                            &DataResponse::Trades(trades),
                        );
                    }
                    self.send_interleaved_quotes(resp, quotes);
                }
            }
        }
    }

    // Releases `records`, held back of the answer of `hold` as it ends, through the path they
    // were held back from: into the trades of `closing` after its last bar, or, with no answer,
    // as parts with the request's identity
    fn release_held_back(
        &mut self,
        hold: &LiveHold,
        closing: Option<&mut ClosingPart<'_>>,
        records: Vec<HeldBack>,
    ) {
        if records.is_empty() {
            return;
        }
        let Some(state) = self.request_bar_aggregations.get(&hold.request_id).cloned() else {
            return;
        };
        let bars = self.interleaved_bars(hold.request_id);

        match closing {
            Some(closing) => {
                let resp = closing.resp;
                self.release_answer_records(resp, &state, &bars, &mut closing.pending, records);
            }
            None => {
                let identity = hold.request_identity();
                let mut pending = Vec::new();
                self.release_answer_records(&identity, &state, &bars, &mut pending, records);
                if !pending.is_empty() {
                    let trades = trades_part(&identity, pending);
                    msgbus::send_response_part(&hold.request_id, &DataResponse::Trades(trades));
                }
            }
        }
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
    /// - In an open session whose answer ends where its legs reported their records reach
    ///   ([`PARAMS_REPLAY_END`]), a trade held is required to overlap only when it was received
    ///   (`ts_init`) at or before the answer's real end, its `end`. With none so received and
    ///   some record held, the answer is admitted on the order its client legs' gate made (they
    ///   went out after the first held record), and the returned note says so: "no trade
    ///   overlap", with the time from the first held record's `ts_init` to the answer's real
    ///   end. Any other open session's answer is held to the rules above.
    /// - Otherwise it is refused.
    fn admit(&self, answer: Option<&TradesResponse>) -> Result<Option<String>, String> {
        let params = answer.and_then(|answer| answer.params.as_ref());
        let clamped = params.is_some_and(|params| params.contains_key(PARAMS_AVAILABLE_END));
        let available_end = params
            .and_then(|params| params.get_u64(PARAMS_AVAILABLE_END))
            .map(UnixNanos::from);
        let real_end = answer.and_then(|answer| answer.end);
        let last_trade = answer.and_then(last_trade_exchange_ts);
        let first_trade = self.held.iter().find_map(Held::trade).map(|t| t.ts_event);
        let trade_received_by_the_end = self
            .held
            .iter()
            .filter_map(Held::trade)
            .any(|trade| real_end.is_none_or(|end| trade.ts_init <= end));

        // Only an answer that ends where its legs' records reach can be admitted without overlap
        let replayed = self.replay_end.is_some();

        let why = match (first_trade, self.close) {
            (Some(first), _) if last_trade.is_some_and(|last| last >= first) => return Ok(None),
            (Some(_), None) if replayed && !trade_received_by_the_end => {
                return Ok(Some(self.no_trade_overlap(real_end)));
            }
            (Some(_), _) => "its last trade is before the first held trade",
            (None, None) if replayed && !self.held.is_empty() => {
                return Ok(Some(self.no_trade_overlap(real_end)));
            }
            (None, Some(close)) if !clamped || available_end.is_some_and(|end| end >= close) => {
                return Ok(None);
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

    // The note of an open session's answer admitted with no held trade received by its real end
    // `real_end`
    fn no_trade_overlap(&self, real_end: Option<UnixNanos>) -> String {
        let first_record = self.held.first().map(Held::ts_init);
        let elapsed = match (first_record, real_end) {
            (Some(first), Some(end)) => {
                format!(
                    "{} ns",
                    i128::from(end.as_u64()) - i128::from(first.as_u64())
                )
            }
            _ => "none".to_owned(),
        };
        format!(
            "Live tail of {} for the request {}: no trade overlap: no held trade was received by \
             the answer's real end {}, so it is admitted on the order its client legs' gate made; \
             {elapsed} from the hold's first record {} to the answer's real end ({})",
            self.instrument_id,
            self.request_id,
            nanos(real_end),
            nanos(first_record),
            self.counts(),
        )
    }

    // Whether its answer is held back at its newest exchange time: an open session's, whose
    // trades carry the exchange's time
    fn holds_back(&self) -> bool {
        self.close.is_none() && exchange_times_stamped(self.params.as_ref())
    }

    /// Which side owns `last`, the answer's last trade's exchange time `L`, when its answer was
    /// held back (see [`Self::holds_back`]; `None` otherwise or without `L`), given `held_back`,
    /// what it held back as it completed: the hold when its trades at `L` total a larger size than
    /// the answer's there; history on equal totals, or with no held trade at `L`, or when
    /// something other than trades at `L` was held back (the answer's exchange times ran out of
    /// order), as no trade at `L` is then held back alone.
    fn owner_at_last(&self, last: Option<UnixNanos>, held_back: &[HeldBack]) -> Option<AtLast> {
        let last = last.filter(|_| self.holds_back())?;
        let answer = size_at(held_back.iter().filter_map(HeldBack::trade), last);
        let held = size_at(self.held.iter().filter_map(Held::trade), last);
        let alone = held_back
            .iter()
            .all(|record| record.trade().is_some_and(|trade| trade.ts_event == last));
        let hold_owns =
            alone && matches!((answer, held), (Some(answer), Some(held)) if held > answer);

        Some(AtLast {
            hold_owns,
            answer,
            held,
        })
    }

    // The request's identity, for the parts of an answer that has none
    fn request_identity(&self) -> TradesResponse {
        TradesResponse::new(
            self.request_id,
            self.client_id,
            self.instrument_id,
            Vec::new(),
            self.window.0,
            self.window.1,
            UnixNanos::default(),
            self.params.clone(),
        )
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

    // The first part of an open session's answer that ends after its request's `end`: no
    // records, the request's identity and window, and `end`, where the answer really ends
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

    /// The cut of its held records, in arrival order: whether each goes out with the tail of an
    /// answer whose last trade's exchange time is `last_trade` and whose real end is `real_end`.
    /// A held trade is kept after `last_trade`, and at it when the hold owns it (`hold_owns`, see
    /// [`Self::owner_at_last`]); with no `last_trade`, every one. A held quote is kept, but in an
    /// open session whose answer ends where its legs reported their records reach
    /// ([`Self::admit`]): the answer's quotes then run to that end, so a held quote is kept only
    /// when it arrived after the last held trade the cut dropped, or, when the cut dropped none,
    /// when it was received (`ts_init`) after `real_end`.
    fn kept(
        &self,
        last_trade: Option<UnixNanos>,
        hold_owns: bool,
        real_end: Option<UnixNanos>,
    ) -> Vec<bool> {
        let trade_kept = |trade: &TradeTick| match last_trade {
            Some(last) if hold_owns => trade.ts_event >= last,
            Some(last) => trade.ts_event > last,
            None => true,
        };
        let mut kept: Vec<bool> = self
            .held
            .iter()
            .map(|held| held.trade().is_none_or(|trade| trade_kept(&trade)))
            .collect();
        if self.close.is_some() || self.replay_end.is_none() {
            return kept;
        }

        let last_dropped = self
            .held
            .iter()
            .zip(&kept)
            .rposition(|(held, kept)| held.is_trade() && !kept);
        for (i, (held, kept)) in self.held.iter().zip(kept.iter_mut()).enumerate() {
            if let Held::Quote(quote) = held {
                *kept = match last_dropped {
                    Some(last_dropped) => i > last_dropped,
                    None => real_end.is_none_or(|end| quote.ts_init > end),
                };
            }
        }
        kept
    }

    // The seam of an admitted answer whose last trade's exchange time is `last_trade`: where the
    // answer ends and the held trades begin, what the cut dropped and kept, and the overlap
    // check over the first held trade's exchange time through `last_trade`, both inclusive: the
    // answer's trades in it against the dropped held trades in it, each a count and a summed
    // size. A venue groups fills apart from Databento, so the counts can differ; the sizes agree
    // when no trade is missing or doubled at the seam. With `at_last` (see `owner_at_last`), the
    // side that owned `last_trade` and the two sides' total sizes there. `kept` is the cut, one
    // flag per held record (see `kept`). A report only: nothing is refused on it
    fn seam(
        &self,
        last_trade: Option<UnixNanos>,
        at_last: Option<&AtLast>,
        kept: &[bool],
    ) -> String {
        let first = self.first_trade();
        // Each held trade, and whether the cut dropped it
        let trades = || {
            self.held
                .iter()
                .zip(kept)
                .filter_map(|(held, kept)| held.trade().map(|trade| (trade, !kept)))
        };
        let dropped_count = trades().filter(|(_, dropped)| *dropped).count();
        let kept_count = trades().count() - dropped_count;
        let first_kept = trades()
            .find(|(_, dropped)| !dropped)
            .map(|(trade, _)| trade.ts_event);
        let quotes = self.held.len() - trades().count();
        let quotes_dropped = self
            .held
            .iter()
            .zip(kept)
            .filter(|(held, kept)| !held.is_trade() && !**kept)
            .count();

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
                        .filter(|(trade, dropped)| *dropped && within(trade.ts_event))
                        .map(|(trade, _)| trade.size),
                );
                format!(
                    "overlap {} through {}: answer {answer}, dropped {held}",
                    first.as_u64(),
                    last.as_u64(),
                )
            }
            _ => "no overlap to check".to_owned(),
        };
        let owner = at_last.map_or_default(|at_last| {
            format!(
                "; {} owned the answer's last trade's exchange time, the answer's size there {} \
                 against the held {}",
                if at_last.hold_owns {
                    "the hold"
                } else {
                    "history"
                },
                quantity(at_last.answer),
                quantity(at_last.held),
            )
        });

        format!(
            "answer's last trade (exchange time) {}, first held trade {}; the cut dropped \
             {dropped_count} held trades and kept {kept_count}, the first kept {}; {} held quotes \
             delivered and {quotes_dropped} dropped; {overlap}{owner}",
            nanos(last_trade),
            nanos(first),
            nanos(first_kept),
            quotes - quotes_dropped,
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
        // Within the overlap every held trade is at or before `last_trade`: the cut dropped it,
        // but those at `last_trade` when the hold owned it (see `seam`, which says so)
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

    const fn ts_init(&self) -> UnixNanos {
        match self {
            Self::Trade(trade) => trade.ts_init,
            Self::Quote(quote) => quote.ts_init,
        }
    }
}

impl HeldBack {
    const fn is_trade(&self) -> bool {
        matches!(self, Self::Trade(_))
    }

    const fn trade(&self) -> Option<TradeTick> {
        match self {
            Self::Trade(trade) => Some(*trade),
            Self::Quotes(_) => None,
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
    quantity(sum(sizes))
}

// The summed size of `trades` at `ts`, `None` when there are none
fn size_at(trades: impl Iterator<Item = TradeTick>, ts: UnixNanos) -> Option<Quantity> {
    sum(trades
        .filter(|trade| trade.ts_event == ts)
        .map(|trade| trade.size))
}

fn sum(sizes: impl Iterator<Item = Quantity>) -> Option<Quantity> {
    sizes.reduce(|total, size| total + size)
}

fn quantity(size: Option<Quantity>) -> String {
    size.map_or_else(|| "0".to_owned(), |size| size.to_string())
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

/// Trims `response` to its window on `ts_init`, as `DataResponse::trim_to_bounds` does, but
/// through where its records reach instead of its `end` when it answers a client leg asked to
/// read on to its source's completion ([`HOLD_LIVE_TO_COMPLETION`]) and reports a later instant
/// ([`PARAMS_REPLAY_END`]); its `end` stays its request's.
pub(super) fn trim_to_reach(response: &mut DataResponse) {
    let reach = response
        .params()
        .filter(|params| params.get_bool(HOLD_LIVE_TO_COMPLETION) == Some(true))
        .and(replay_end(response));
    let (Some(reach), Some(end)) = (reach, end_mut(response)) else {
        response.trim_to_bounds();
        return;
    };

    let own_end = *end;
    *end = Some(own_end.map_or(reach, |own_end| own_end.max(reach)));
    response.trim_to_bounds();
    if let Some(end) = end_mut(response) {
        *end = own_end;
    }
}

// Where the trades or quotes answer `leg` reports its records reach (`PARAMS_REPLAY_END`)
fn replay_end(leg: &DataResponse) -> Option<UnixNanos> {
    if !matches!(leg, DataResponse::Trades(_) | DataResponse::Quotes(_)) {
        return None;
    }
    leg.params()?
        .get_u64(PARAMS_REPLAY_END)
        .map(UnixNanos::from)
}

fn end_mut(response: &mut DataResponse) -> Option<&mut Option<UnixNanos>> {
    match response {
        DataResponse::Trades(response) => Some(&mut response.end),
        DataResponse::Quotes(response) => Some(&mut response.end),
        _ => None,
    }
}

fn nanos(ts: Option<UnixNanos>) -> String {
    ts.map_or_else(|| "none".to_owned(), |ts| ts.as_u64().to_string())
}
