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

use indexmap::IndexMap;
use nautilus_common::{
    clock::VirtualClock,
    messages::data::{
        DataResponseEnvelope, PARAMS_AVAILABLE_END, PARAMS_LAST_TRADE_EXCHANGE_TS,
        PARAMS_LIVE_TAIL, QuotesResponse, TradesResponse,
    },
    msgbus,
};
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    data::{DataRef, QuoteTick, TradeTick},
    identifiers::{ClientId, InstrumentId},
};
use serde_json::Value;

use super::{
    DataEngine, DataResponse, RequestCommand,
    bar::{ClosingPart, trades_part},
    request_bar_aggregation_from_params, request_params,
    responses::parent_request_window,
};

/// Params key of a kept, interleaved trades request whose answer carries the live tail.
pub(super) const HOLD_LIVE: &str = "hold_live";
/// Params key of a `hold_live` request: the venue's close, in UNIX nanoseconds, when its
/// session is closed (absent while it is open).
pub(super) const HOLD_LIVE_CLOSE: &str = "hold_live_close";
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
    /// `update_subscriptions`; `hold_live_close` is not an integer; or its instrument is held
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
                held: Vec::new(),
            },
        );
        Ok(())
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

fn nanos(ts: Option<UnixNanos>) -> String {
    ts.map_or_else(|| "none".to_owned(), |ts| ts.as_u64().to_string())
}
