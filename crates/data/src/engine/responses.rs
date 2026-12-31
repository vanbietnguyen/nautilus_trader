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

use std::{iter::Fuse, ops::Range, sync::Arc};

use indexmap::IndexMap;
use nautilus_common::messages::data::{
    InstrumentsResponse, PARAMS_AVAILABLE_END, PARAMS_LAST_TRADE_EXCHANGE_TS, QuotesResponse,
    TradesResponse,
};
use nautilus_core::Params;
use nautilus_model::{
    data::{BatchView, DataBatch, QuoteTick, TradeTick},
    enums::AggressorSide,
};

use super::{
    BookDeltasResponse, BookType, CustomData, CustomDataResponse, Data, DataEngine, DataResponse,
    DataResponseEnvelope, Display, FromStr, HasTsInit, InstrumentAny, InstrumentId,
    NANOSECONDS_IN_DAY, OrderBook, OrderBookDeltas, RecordFlag, RequestCommand, UUID4, UnixNanos,
    bar::trades_part,
    requests::{QuotesAt, request_dates},
    type_name,
};
use crate::replay::{DataIterator, ReplayBatch, ReplayPoll, ReplaySource};

const PARAM_DATA_COUNT: &str = "data_count";

impl DataEngine {
    // Replays a day-start snapshot forward to the request's original start: when the first delta
    // is an F_SNAPSHOT on a UTC day boundary, rebuilds the book from the deltas before the start
    // and replaces them with one snapshot keyed at the start, then forwards the rest unchanged.
    pub(super) fn book_deltas_snapshot_replay(
        &self,
        resp: &mut BookDeltasResponse,
    ) -> anyhow::Result<()> {
        let Some(original_start_ns) = resp.start else {
            return Ok(());
        };

        let Some(first) = resp.data.first().copied() else {
            return Ok(());
        };

        if !RecordFlag::F_SNAPSHOT.matches(first.flags) {
            return Ok(());
        }

        if first.ts_init.as_u64() % NANOSECONDS_IN_DAY != 0 {
            return Ok(());
        }

        // Nothing to fast-forward when the request starts at or before the day-start snapshot
        if original_start_ns <= first.ts_init {
            return Ok(());
        }

        if self
            .cache
            .borrow()
            .instrument(&resp.instrument_id)
            .is_none()
        {
            log::warn!(
                "Instrument {} not found in cache, skipping snapshot replay",
                resp.instrument_id,
            );
            return Ok(());
        }

        let book_type = resp
            .params
            .as_ref()
            .and_then(|p| p.get_str("book_type"))
            .and_then(|s| BookType::from_str(s).ok())
            .unwrap_or(BookType::L2_MBP);

        let split = resp
            .data
            .iter()
            .position(|delta| delta.ts_init >= original_start_ns)
            .unwrap_or(resp.data.len());
        let (before, after) = resp.data.split_at(split);

        let mut book = OrderBook::new(resp.instrument_id, book_type);
        let batch = OrderBookDeltas::new(resp.instrument_id, before.to_vec());
        if let Err(e) = book.apply_deltas(&batch) {
            anyhow::bail!(
                "Failed to rebuild order book {} for snapshot replay: {e}",
                resp.instrument_id,
            );
        }

        let mut new_data = book.to_deltas(original_start_ns, original_start_ns).deltas;
        new_data.extend_from_slice(after);
        resp.data = new_data.into();

        Ok(())
    }
}

// Keeps an earlier failure reason when a completed envelope fails again
pub(super) fn append_failure(
    envelope: DataResponseEnvelope,
    reason: String,
) -> DataResponseEnvelope {
    let reason = match envelope.failure_reason() {
        Some(existing) => format!("{existing}; {reason}"),
        None => reason,
    };

    envelope.with_failure(reason)
}

#[inline(always)]
pub(super) fn log_if_empty_response<T, I: Display>(
    data: &[T],
    id: &I,
    correlation_id: &UUID4,
) -> bool {
    if data.is_empty() {
        let name = type_name::<T>();
        let short_name = name.rsplit("::").next().unwrap_or(name);
        log::warn!("Received empty {short_name} response for {id} {correlation_id}");
        return true;
    }

    false
}

pub(super) fn response_data_count(resp: &DataResponse) -> u64 {
    resp.params()
        .and_then(|params| params.get_u64(PARAM_DATA_COUNT))
        .or_else(|| resp.record_count().map(|count| count as u64))
        .unwrap_or(0)
}

pub(super) fn parent_response_params(params: Option<&Params>, data_count: u64) -> Params {
    let mut params = params.map_or_default(|params| IndexMap::clone(params));
    if data_count != 0 {
        params.insert(PARAM_DATA_COUNT.to_string(), serde_json::json!(data_count));
    }

    Params::new(params)
}

// A book-delta batch carries one instrument ID, so different instruments must stay separate
pub(super) fn rebuild_pipeline_response(
    parent_id: UUID4,
    parent: Option<&RequestCommand>,
    legs: Vec<DataResponse>,
) -> Option<DataResponse> {
    let (start, end) = parent_request_window(parent);
    let trades_end = TradesRealEnd::of(&legs, start);
    let mut iter = legs.into_iter();
    let first = iter.next()?;

    let response = match first {
        DataResponse::Data(mut acc) => {
            let mut data = custom_response_data(&acc, parent_id)?;

            for leg in iter {
                let DataResponse::Data(other) = leg else {
                    return None;
                };

                data.extend(custom_response_data(&other, parent_id)?);
            }

            data.sort_by_key(CustomData::ts_init);
            acc.data = Arc::new(data);
            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::Data(acc)
        }
        DataResponse::Instrument(acc) => {
            let data = merge_instrument_data(vec![acc.data], iter)?;
            DataResponse::Instruments(InstrumentsResponse::new(
                parent_id,
                acc.client_id,
                acc.instrument_id.venue,
                data,
                start.or(acc.start),
                end.or(acc.end),
                acc.ts_init,
                acc.params,
            ))
        }
        DataResponse::Instruments(mut acc) => {
            acc.data = merge_instrument_data(acc.data, iter)?;
            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::Instruments(acc)
        }
        DataResponse::Quotes(mut acc) => {
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::Quotes(r) = r else {
                        return None;
                    };

                    Some(r.data)
                }),
                |row| (row.ts_init, row.instrument_id),
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            if let Some(RequestCommand::Quotes(parent)) = parent {
                acc.instrument_ids.clone_from(&parent.instrument_ids);
            }

            DataResponse::Quotes(acc)
        }
        DataResponse::Trades(mut acc) => {
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::Trades(r) = r else {
                        return None;
                    };

                    Some(r.data)
                }),
                |row| (row.ts_init, row.instrument_id),
            )?;

            acc.start = start.or(acc.start);
            acc.end = trades_end.end(end).or(acc.end);
            acc.params = trades_end.with_params(acc.params, acc.data.last());
            if let Some(RequestCommand::Trades(parent)) = parent {
                acc.instrument_ids.clone_from(&parent.instrument_ids);
            }

            DataResponse::Trades(acc)
        }
        DataResponse::FundingRates(mut acc) => {
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::FundingRates(r) = r else {
                        return None;
                    };

                    Some(r.data)
                }),
                |row| row.ts_init,
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::FundingRates(acc)
        }
        DataResponse::Bars(mut acc) => {
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::Bars(r) = r else {
                        return None;
                    };

                    Some(r.data)
                }),
                |row| row.ts_init,
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::Bars(acc)
        }
        DataResponse::BookDeltas(mut acc) => {
            let instrument_id = acc.instrument_id;
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::BookDeltas(r) = r else {
                        return None;
                    };

                    same_instrument(r.instrument_id, instrument_id).then_some(r.data)
                }),
                |row| row.ts_init,
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::BookDeltas(acc)
        }
        DataResponse::BookDepth(mut acc) => {
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::BookDepth(r) = r else {
                        return None;
                    };

                    Some(r.data)
                }),
                |row| row.ts_init,
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::BookDepth(acc)
        }
        _ => return None,
    };

    Some(rebind_response_correlation(response, parent_id))
}

/// Where the trades of a pipeline's answer really end, from its trades legs. A leg whose source's
/// data ended before its request's carries [`PARAMS_AVAILABLE_END`] (a clamped leg): the answer
/// ends at the earliest `end` of its clamped legs and carries the earliest of their available
/// ends; with none it ends at the request's `end`. It carries the exchange time of its last trade
/// ([`PARAMS_LAST_TRADE_EXCHANGE_TS`]): a leg's own param when that trade is the last of a leg
/// carrying it, otherwise the trade's `ts_event` (a catalog stamps it with the exchange time).
/// An answer none of whose trades legs carries either key (a catalog's alone) keeps its params.
#[derive(Debug, Default)]
pub(super) struct TradesRealEnd {
    end: Option<UnixNanos>,
    available_end: Option<u64>,
    // Whether a leg says where its source ended
    reported: bool,
    // Each leg's last trade with the exchange time its param gives
    leg_lasts: Vec<(TradeTick, u64)>,
}

impl TradesRealEnd {
    /// Reads the trades legs among `legs`, before their rows are taken out.
    pub(super) fn of(legs: &[DataResponse], parent_start: Option<UnixNanos>) -> Self {
        let mut real = Self::default();

        for leg in legs {
            let DataResponse::Trades(leg) = leg else {
                continue;
            };
            let Some(params) = leg.params.as_ref() else {
                continue;
            };
            real.reported |= params.contains_key(PARAMS_AVAILABLE_END)
                || params.contains_key(PARAMS_LAST_TRADE_EXCHANGE_TS);

            if let Some(available_end) = params.get_u64(PARAMS_AVAILABLE_END) {
                // A missing later leg can truncate the parent at its own start, never inside
                // an earlier catalog window. Keep the provider's original leg unchanged.
                let mut available_end = available_end;
                let mut end = leg.end;
                if let Some(start) = leg.start
                    && start > parent_start.unwrap_or_default()
                    && available_end < start.as_u64()
                {
                    available_end = start.as_u64();
                    end = Some(UnixNanos::from(available_end - 1));
                }
                real.available_end = Some(
                    real.available_end
                        .map_or(available_end, |earliest| earliest.min(available_end)),
                );
                real.end = match (real.end, end) {
                    (Some(earliest), Some(end)) => Some(earliest.min(end)),
                    (earliest, end) => earliest.or(end),
                };
            }

            if let (Some(exchange_ts), Some(last)) = (
                params.get_u64(PARAMS_LAST_TRADE_EXCHANGE_TS),
                leg.data.last(),
            ) {
                real.leg_lasts.push((*last, exchange_ts));
            }
        }

        real
    }

    /// The answer's `end`: the earliest `end` of its clamped legs, else `request_end`.
    pub(super) fn end(&self, request_end: Option<UnixNanos>) -> Option<UnixNanos> {
        self.end.or(request_end)
    }

    /// The answer's params, `params` with the legs' real-end keys replaced by the answer's: its
    /// available end, and the exchange time of `last_trade`, the answer's last trade (none
    /// without one).
    pub(super) fn with_params(
        &self,
        params: Option<Params>,
        last_trade: Option<&TradeTick>,
    ) -> Option<Params> {
        if !self.reported {
            return params;
        }

        let last_trade_exchange_ts = last_trade.map(|last| {
            self.leg_lasts
                .iter()
                .find(|(leg_last, _)| leg_last == last)
                .map_or(last.ts_event.as_u64(), |&(_, exchange_ts)| exchange_ts)
        });

        let mut map = params.map_or_default(|params| IndexMap::clone(&params));
        map.shift_remove(PARAMS_AVAILABLE_END);
        map.shift_remove(PARAMS_LAST_TRADE_EXCHANGE_TS);
        if let Some(available_end) = self.available_end {
            map.insert(PARAMS_AVAILABLE_END.to_owned(), available_end.into());
        }
        if let Some(exchange_ts) = last_trade_exchange_ts {
            map.insert(PARAMS_LAST_TRADE_EXCHANGE_TS.to_owned(), exchange_ts.into());
        }
        Some(Params::new(map))
    }
}

/// The rows one part of a merged answer carries (the catalog's chunk size): a run that holds them
/// is sent as a part when the next row of its type has a later stamp, and a new run starts. A
/// part holds more only where the rows of its last stamp carry it past them, as a catalog chunk
/// is extended through its last stamp.
const MERGED_PART_ROWS: usize = 10_000;

/// Open merge state across callback drains. A yield never flushes an incomplete timestamp
/// group or forgets which quote was in force at an unsided trade.
#[derive(Debug)]
pub(super) struct QuoteRuns {
    replay: DataIterator,
    mode: QuotesAt,
    quotes: OpenRun<QuoteTick>,
    trades: OpenRun<TradeTick>,
    held: Vec<HeldQuote>,
}

/// Sends the rows of `quote_sources` and `trade_sources` in one time order through `send` as
/// typed parts, and returns the last run of trades, possibly empty, which completes the answer.
///
/// Each source is one leg's rows, or one open catalog session of a catalog leg, and goes into the
/// replay iterator on its own, by `ts_init`:
/// every quotes source first, then every trades source, each feed's in slot order, so a quote
/// comes before a trade at an equal stamp (the backtest's order), also where a source's next
/// batch starts at that stamp. The rows of one type at one stamp are a group: a group of more
/// than one instrument is stably sorted by instrument before it is sent, as each feed's rows
/// were sorted by `ts_init`, then instrument, before its legs became sources of their own (an
/// instrument's rows keep their slot order). A run of one type is cut where the type changes
/// and, once it holds 10,000 rows, when the next row of its type has a later stamp, so a group
/// is never cut in two and a run of exactly 10,000 trades that ends the answer is its last part;
/// each run is sent as it is cut, so no two parts are held at once. Each part carries the
/// identity and window of `quotes` or `trades`, whose rows are not read.
///
/// With `quotes_at` set to [`QuotesAt::UnsidedTrades`] only the quotes its unsided trades read
/// are sent, and every trade as above (see [`cut_unsided_trade_runs`]).
///
/// # Errors
///
/// Returns an error if a source cannot be admitted or the replay iterator fails; the parts sent
/// before it stay sent.
#[cfg(test)]
fn quote_and_trade_runs(
    quotes: &QuotesResponse,
    trades: &TradesResponse,
    quote_sources: Vec<Box<dyn ReplaySource>>,
    trade_sources: Vec<Box<dyn ReplaySource>>,
    quotes_at: QuotesAt,
    mut send: impl FnMut(DataResponse),
) -> anyhow::Result<TradesResponse> {
    let mut runs = QuoteRuns::new(quote_sources, trade_sources, quotes_at)?;
    loop {
        // Exercise suspension in every merge fixture, including inside a timestamp.
        if let Some(last) = runs.pump(quotes, trades, 2, &mut send)? {
            return Ok(last);
        }
    }
}

impl QuoteRuns {
    pub(super) fn new(
        quote_sources: Vec<Box<dyn ReplaySource>>,
        trade_sources: Vec<Box<dyn ReplaySource>>,
        mode: QuotesAt,
    ) -> anyhow::Result<Self> {
        let mut replay = DataIterator::new();
        let quote_sources = quote_sources.into_iter().map(|source| ("quotes", source));
        let trade_sources = trade_sources.into_iter().map(|source| ("trades", source));

        for (slot, (feed, source)) in quote_sources.chain(trade_sources).enumerate() {
            replay.add_source(&format!("{feed}-{slot}"), source, true)?;
        }

        Ok(Self {
            replay,
            mode,
            quotes: OpenRun::new(|quote| quote.instrument_id),
            trades: OpenRun::new(|trade| trade.instrument_id),
            held: Vec::new(),
        })
    }

    pub(super) fn pump(
        &mut self,
        quotes: &QuotesResponse,
        trades: &TradesResponse,
        budget: usize,
        send: impl FnMut(DataResponse),
    ) -> anyhow::Result<Option<TradesResponse>> {
        match self.mode {
            QuotesAt::Every => cut_quote_and_trade_runs(self, quotes, trades, budget, send),
            QuotesAt::UnsidedTrades => cut_unsided_trade_runs(self, quotes, trades, budget, send),
        }
    }
}

/// Takes the rows out of the quotes and trades legs of a merged answer, in leg order, each leg's
/// rows in the order the rebuild sorts them (by `ts_init`, then instrument; copied only when they
/// come unsorted). Each leg is left with no rows, so the rebuild of the legs makes the answer's
/// identity alone. Any other leg keeps its rows and adds none.
pub(super) fn take_merge_rows(legs: &mut [DataResponse]) -> Vec<DataBatch> {
    legs.iter_mut()
        .filter_map(|leg| match leg {
            DataResponse::Quotes(r) => {
                Some(DataBatch::Quote(take_sorted_rows(&mut r.data, |row| {
                    (row.ts_init, row.instrument_id)
                })))
            }
            DataResponse::Trades(r) => {
                Some(DataBatch::Trade(take_sorted_rows(&mut r.data, |row| {
                    (row.ts_init, row.instrument_id)
                })))
            }
            _ => None,
        })
        .collect()
}

fn take_sorted_rows<T: Clone, K: Ord>(
    data: &mut BatchView<T>,
    key: impl Fn(&T) -> K,
) -> BatchView<T> {
    let mut rows = std::mem::replace(data, Vec::new().into());

    if !rows.is_sorted_by_key(&key) {
        rows.make_mut().sort_by_key(key);
    }

    rows
}

/// A source of a merged answer that is not a leg's collected rows (an open catalog session), with
/// its place among its feed's sources: the count of that feed's legs before its slot.
pub(super) type PlacedSource = (usize, Box<dyn ReplaySource>);

/// Makes each leg's collected rows, its one chunk, a source of the merge narrowed to
/// `[start, end]` (see [`WindowSource`]).
///
/// # Errors
///
/// Returns an error if a leg's first chunk cannot be read.
pub(super) fn leg_sources(
    rows: Vec<DataBatch>,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> anyhow::Result<Vec<Box<dyn ReplaySource>>> {
    rows.into_iter()
        .map(|rows| {
            let source = WindowSource::new(std::iter::once(Ok(rows)), start, end)?;
            Ok(Box::new(source) as Box<dyn ReplaySource>)
        })
        .collect()
}

/// One leg of a merged answer as a replay source: its chunks, each in `ts_init` order, narrowed
/// to `[start, end]` as views of their rows (the rows the answer's trim keeps), a chunk left
/// empty skipped. It reads its first nonempty chunk when it is made, so a leg that cannot be
/// read fails before any part is sent, and passes a chunk's error on unchanged.
pub(super) struct WindowSource<I: Iterator> {
    chunks: Fuse<I>,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
    first: Option<DataBatch>,
}

impl<I: Iterator<Item = anyhow::Result<DataBatch>>> WindowSource<I> {
    /// Creates a source over `chunks`, reading up to its first chunk with a row in the window.
    ///
    /// # Errors
    ///
    /// Returns the error of a chunk read before a chunk with a row in the window.
    pub(super) fn new(
        chunks: I,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
    ) -> anyhow::Result<Self> {
        let mut source = Self {
            chunks: chunks.fuse(),
            start,
            end,
            first: None,
        };
        source.first = source.next_chunk()?;
        Ok(source)
    }

    fn next_chunk(&mut self) -> anyhow::Result<Option<DataBatch>> {
        for chunk in self.chunks.by_ref() {
            let chunk = chunk?;
            let rows = window_rows(&chunk, self.start, self.end);

            if !rows.is_empty() {
                return Ok(Some(chunk.slice(rows.start, rows.end)));
            }
        }

        Ok(None)
    }
}

impl<I: Iterator<Item = anyhow::Result<DataBatch>>> ReplaySource for WindowSource<I> {
    fn poll_batch(&mut self) -> anyhow::Result<ReplayPoll<ReplayBatch>> {
        let chunk = match self.first.take() {
            Some(chunk) => Some(chunk),
            None => self.next_chunk()?,
        };

        Ok(chunk.map_or(ReplayPoll::Complete, |chunk| {
            ReplayPoll::Ready(ReplayBatch::Typed(chunk))
        }))
    }
}

// The rows of `chunk`, in `ts_init` order, from the first at or after `start` through the last
// at or before `end`, found as the answer's trim finds them
fn window_rows(
    chunk: &DataBatch,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> Range<usize> {
    let stamp_at = |index: usize| chunk.get(index).map(|row| row.ts_init());
    let len = chunk.len();
    let first = start.map_or(0, |start| {
        (0..len)
            .position(|index| stamp_at(index).is_some_and(|ts| ts >= start))
            .unwrap_or(len)
    });
    let last = end.map_or(len, |end| {
        (0..len)
            .rposition(|index| stamp_at(index).is_some_and(|ts| ts <= end))
            .map_or(0, |index| index + 1)
    });

    first..last.max(first)
}

// Takes `replay`'s rows in order, sending each run as it is cut (see `quote_and_trade_runs`)
fn cut_quote_and_trade_runs(
    runs: &mut QuoteRuns,
    quotes: &QuotesResponse,
    trades: &TradesResponse,
    mut budget: usize,
    mut send: impl FnMut(DataResponse),
) -> anyhow::Result<Option<TradesResponse>> {
    let QuoteRuns {
        replay,
        quotes: quote_run,
        trades: trade_run,
        ..
    } = runs;
    loop {
        if budget == 0 {
            return Ok(None);
        }
        budget -= 1;
        match replay.next()? {
            ReplayPoll::Ready(Data::Quote(quote)) => {
                if !trade_run.is_empty() {
                    send(DataResponse::Trades(trades_part(trades, trade_run.take())));
                }

                if let Some(run) = quote_run.push(quote) {
                    send(DataResponse::Quotes(quotes_part(quotes, run)));
                }
            }
            ReplayPoll::Ready(Data::Trade(trade)) => {
                if !quote_run.is_empty() {
                    send(DataResponse::Quotes(quotes_part(quotes, quote_run.take())));
                }

                if let Some(run) = trade_run.push(trade) {
                    send(DataResponse::Trades(trades_part(trades, run)));
                }
            }
            ReplayPoll::Ready(other) => {
                anyhow::bail!("The replay of quotes and trades yielded {other:?}")
            }
            ReplayPoll::Pending { .. } => {
                anyhow::bail!("The replay of quotes and trades is pending on static input")
            }
            ReplayPoll::Complete => break,
        }
    }

    if !quote_run.is_empty() {
        send(DataResponse::Quotes(quotes_part(quotes, quote_run.take())));
    }

    Ok(Some(trades_part(trades, trade_run.take())))
}

/// Cuts the runs of a merged answer that keeps only the quotes its trades without an aggressor
/// read (`quotes_at = "unsided_trades"`). Every trade is sent as [`cut_quote_and_trade_runs`]
/// sends it, in its order. A quote is held instead, with its place among the trades, each
/// instrument's latest replacing the one before, and sent only:
/// - when a trade of its instrument without an aggressor (`NoAggressor`) comes after it, so it is
///   the instrument's last quote that trade's reader was handed, as in the whole answer; once,
///   however many such trades come before the instrument's next quote;
/// - at the end of the answer, when it is the instrument's last quote and was not sent above.
///
/// A held quote goes out at its place: after the trades before it, before the trades after it.
/// Where the trades around that place have already been sent, as part of a run cut at 10,000
/// rows or before another instrument's kept quote, it goes out before the open run, after trades
/// stamped later than it. The last quotes held at one place go out as one part, in the merge's
/// order (by `ts_init`, then instrument). A run of trades is cut only where a kept quote sits,
/// or at 10,000 rows as above. Besides the open run it holds one quote and its place per
/// instrument.
fn cut_unsided_trade_runs(
    runs: &mut QuoteRuns,
    quotes: &QuotesResponse,
    trades: &TradesResponse,
    mut budget: usize,
    mut send: impl FnMut(DataResponse),
) -> anyhow::Result<Option<TradesResponse>> {
    let QuoteRuns {
        replay,
        held,
        trades: trade_run,
        ..
    } = runs;
    loop {
        if budget == 0 {
            return Ok(None);
        }
        budget -= 1;
        match replay.next()? {
            ReplayPoll::Ready(Data::Quote(quote)) => {
                let quote = HeldQuote {
                    quote,
                    at: trade_run.len(),
                };
                let instrument_id = quote.quote.instrument_id;

                match held
                    .iter_mut()
                    .find(|held| held.instrument_id() == instrument_id)
                {
                    Some(held) => *held = quote,
                    None => held.push(quote),
                }
            }
            ReplayPoll::Ready(Data::Trade(trade)) => {
                if trade.aggressor_side == AggressorSide::NoAggressor
                    && let Some(index) = held
                        .iter()
                        .position(|held| held.instrument_id() == trade.instrument_id)
                {
                    let kept = held.swap_remove(index);
                    send_trades_before(trade_run, kept.at, held, trades, &mut send);
                    send(DataResponse::Quotes(quotes_part(quotes, vec![kept.quote])));
                }

                if let Some(run) = trade_run.push(trade) {
                    send(DataResponse::Trades(trades_part(trades, run)));
                    // The held quotes sat in the run sent, so before the trade that opens the next
                    for held in held.iter_mut() {
                        held.at = 0;
                    }
                }
            }
            ReplayPoll::Ready(other) => {
                anyhow::bail!("The replay of quotes and trades yielded {other:?}")
            }
            ReplayPoll::Pending { .. } => {
                anyhow::bail!("The replay of quotes and trades is pending on static input")
            }
            ReplayPoll::Complete => break,
        }
    }

    // Each instrument's last quote, unless sent above, so its reader ends holding it
    while let Some(at) = held.iter().map(|held| held.at).min() {
        let (mut last, rest): (Vec<_>, Vec<_>) = std::mem::take(held)
            .into_iter()
            .partition(|held| held.at == at);
        *held = rest;
        send_trades_before(trade_run, at, held, trades, &mut send);
        last.sort_by_key(|held| (held.quote.ts_init, held.quote.instrument_id));
        let last = last.into_iter().map(|held| held.quote).collect();
        send(DataResponse::Quotes(quotes_part(quotes, last)));
    }

    Ok(Some(trades_part(trades, trade_run.take())))
}

/// A quote of a merged answer that keeps only the quotes its unsided trades read, held until it
/// is sent or replaced: the latest of its instrument not yet sent.
#[derive(Debug)]
struct HeldQuote {
    quote: QuoteTick,
    /// Its place in the open run of trades: the count of the run's trades before it.
    at: usize,
}

impl HeldQuote {
    const fn instrument_id(&self) -> InstrumentId {
        self.quote.instrument_id
    }
}

// Sends the trades of the open run before `at` as one part, when there are any, and moves the
// place of each quote still held by the trades sent
fn send_trades_before(
    trade_run: &mut OpenRun<TradeTick>,
    at: usize,
    held: &mut [HeldQuote],
    trades: &TradesResponse,
    send: &mut impl FnMut(DataResponse),
) {
    let before = trade_run.take_before(at);

    if !before.is_empty() {
        for held in held.iter_mut() {
            held.at = held.at.saturating_sub(before.len());
        }
        send(DataResponse::Trades(trades_part(trades, before)));
    }
}

/// The open run of one type of a merged answer: its rows, of which those from `group` on are the
/// rows of its last stamp.
#[derive(Debug)]
struct OpenRun<T> {
    rows: Vec<T>,
    group: usize,
    instrument: fn(&T) -> InstrumentId,
}

impl<T: HasTsInit> OpenRun<T> {
    fn new(instrument: fn(&T) -> InstrumentId) -> Self {
        Self {
            rows: Vec::new(),
            group: 0,
            instrument,
        }
    }

    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Adds `row`. A row at another stamp than the run's last ends that stamp's group first and,
    /// when the run then holds [`MERGED_PART_ROWS`], returns the run's rows as a part's; a row at
    /// the last stamp joins its group.
    fn push(&mut self, row: T) -> Option<Vec<T>> {
        let mut part = None;

        if self
            .rows
            .last()
            .is_some_and(|last| last.ts_init() != row.ts_init())
        {
            self.end_group();

            if self.rows.len() >= MERGED_PART_ROWS {
                part = Some(self.take());
            }
        }
        self.rows.push(row);
        part
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    /// Takes the rows before `at`, the run's length when a row of the other type came (all of
    /// them when `at` is the run's length); the rows after it stay the open run.
    ///
    /// The rows before `at` are stamped before that row and the rows after it at or after its
    /// stamp (the merge's order, a quote before a trade at an equal stamp), so `at` ends a group:
    /// it is the run's length or no later than the last stamp's group, never inside a group.
    fn take_before(&mut self, at: usize) -> Vec<T> {
        if at >= self.rows.len() {
            return self.take();
        }
        let after = self.rows.split_off(at);
        self.group = self.group.saturating_sub(at);
        std::mem::replace(&mut self.rows, after)
    }

    /// Ends the last stamp's group and takes the run's rows, leaving it empty.
    fn take(&mut self) -> Vec<T> {
        self.end_group();
        self.group = 0;
        std::mem::take(&mut self.rows)
    }

    // Sorts the last stamp's rows stably by instrument and starts the next group after them
    fn end_group(&mut self) {
        self.rows[self.group..].sort_by_key(self.instrument);
        self.group = self.rows.len();
    }
}

/// Builds a quotes part of a merged answer, carrying the quotes response's identity and window.
pub(super) fn quotes_part(resp: &QuotesResponse, data: Vec<QuoteTick>) -> QuotesResponse {
    QuotesResponse::new(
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

pub(super) fn same_instrument(left: InstrumentId, right: InstrumentId) -> bool {
    left == right
        || (left.symbol.as_str() == right.symbol.as_str()
            && left.venue.as_str() == right.venue.as_str())
}

fn merge_series<T: Clone, K: Ord>(
    mut data: BatchView<T>,
    legs: impl Iterator<Item = Option<BatchView<T>>>,
    key: impl Fn(&T) -> K,
) -> Option<BatchView<T>> {
    let mut batches = Vec::new();

    for leg in legs {
        let leg = leg?;

        if leg.is_empty() {
            continue;
        }

        if data.is_empty() {
            data = leg;
        } else {
            batches.push(leg);
        }
    }

    if !batches.is_empty() {
        let len = data.len() + batches.iter().map(|batch| batch.len()).sum::<usize>();
        let mut rows = Vec::with_capacity(len);
        rows.extend_from_slice(&data);
        for batch in batches {
            rows.extend_from_slice(&batch);
        }

        data = rows.into();
    }

    sort_series(&mut data, key);
    Some(data)
}

pub(super) fn sort_series<T: Clone, K: Ord>(data: &mut BatchView<T>, key: impl Fn(&T) -> K) {
    if !data.is_sorted_by_key(&key) {
        data.make_mut().sort_by_key(key);
    }
}

fn merge_instrument_data(
    mut data: Vec<InstrumentAny>,
    legs: impl Iterator<Item = DataResponse>,
) -> Option<Vec<InstrumentAny>> {
    for leg in legs {
        match leg {
            DataResponse::Instrument(r) => data.push(r.data),
            DataResponse::Instruments(r) => data.extend(r.data),
            _ => return None,
        }
    }

    Some(data)
}

fn custom_response_data(resp: &CustomDataResponse, parent_id: UUID4) -> Option<Vec<CustomData>> {
    if let Some(data) = resp.data.as_ref().downcast_ref::<Vec<CustomData>>() {
        return Some(data.clone());
    }

    if let Some(data) = resp.data.as_ref().downcast_ref::<CustomData>() {
        return Some(vec![data.clone()]);
    }

    if let Some(data) = resp.data.as_ref().downcast_ref::<Vec<Data>>() {
        let mut custom = Vec::with_capacity(data.len());
        for item in data {
            let Data::Custom(value) = item else {
                log::error!("Custom data pipeline {parent_id} received non-custom data {item:?}");
                return None;
            };

            custom.push(value.clone());
        }

        return Some(custom);
    }

    log::error!(
        "Custom data pipeline {parent_id} received unsupported payload for {}",
        resp.data_type,
    );
    None
}

pub(super) fn parent_request_window(
    parent: Option<&RequestCommand>,
) -> (Option<UnixNanos>, Option<UnixNanos>) {
    let Some(parent) = parent else {
        return (None, None);
    };

    let (start, end) = match parent {
        RequestCommand::Join(cmd) => (cmd.start, cmd.end),
        _ => request_dates(parent),
    };

    (
        start.map(datetime_to_unix_nanos_or_zero),
        end.map(datetime_to_unix_nanos_or_zero),
    )
}

pub(super) fn datetime_to_unix_nanos_or_zero(dt: jiff::Timestamp) -> UnixNanos {
    UnixNanos::from(u64::try_from(dt.as_nanosecond().max(0)).unwrap_or(0))
}

pub(super) fn rebind_response_correlation(mut resp: DataResponse, new_id: UUID4) -> DataResponse {
    match &mut resp {
        DataResponse::Data(r) => r.correlation_id = new_id,
        DataResponse::Instrument(r) => r.correlation_id = new_id,
        DataResponse::Instruments(r) => r.correlation_id = new_id,
        DataResponse::Book(r) => r.correlation_id = new_id,
        DataResponse::BookDeltas(r) => r.correlation_id = new_id,
        DataResponse::BookDepth(r) => r.correlation_id = new_id,
        DataResponse::Quotes(r) => r.correlation_id = new_id,
        DataResponse::Trades(r) => r.correlation_id = new_id,
        DataResponse::FundingRates(r) => r.correlation_id = new_id,
        DataResponse::OptionChainReferencePrice(r) => r.correlation_id = new_id,
        DataResponse::Bars(r) => r.correlation_id = new_id,
    }

    resp
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::AggressorSide,
        identifiers::{ClientId, TradeId},
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;
    use crate::replay::{ReplayBatch, ReplaySource};

    // A quote at `ts`, its slot carried as its `ts_event`
    fn quote(ts: u64, slot: u64) -> QuoteTick {
        QuoteTick::new(
            InstrumentId::from("AUD/USD.SIM"),
            Price::from("1.0000"),
            Price::from("1.0002"),
            Quantity::from(1),
            Quantity::from(1),
            UnixNanos::from(slot),
            UnixNanos::from(ts),
        )
    }

    // A trade at `ts`, its slot carried as its `ts_event`
    fn trade(ts: u64, slot: u64) -> TradeTick {
        TradeTick::new(
            InstrumentId::from("AUD/USD.SIM"),
            Price::from("1.0001"),
            Quantity::from(1),
            AggressorSide::Buy,
            TradeId::new(ts.to_string()),
            UnixNanos::from(slot),
            UnixNanos::from(ts),
        )
    }

    fn chunks(rows: Vec<DataBatch>) -> impl Iterator<Item = anyhow::Result<DataBatch>> + 'static {
        rows.into_iter().map(Ok)
    }

    fn source(rows: Vec<DataBatch>) -> Box<dyn ReplaySource> {
        Box::new(WindowSource::new(chunks(rows), None, None).unwrap())
    }

    // An unsided trade of `instrument` at `ts`, its slot carried as its `ts_event`
    fn unsided_of(instrument: &str, ts: u64, slot: u64) -> TradeTick {
        let mut trade = trade(ts, slot);
        trade.instrument_id = InstrumentId::from(instrument);
        trade.aggressor_side = AggressorSide::NoAggressor;
        trade
    }

    fn unsided(ts: u64, slot: u64) -> TradeTick {
        unsided_of("AUD/USD.SIM", ts, slot)
    }

    // Each part as its type and its rows' (stamp, slot), the last trades run included
    fn merged_parts(
        quote_sources: Vec<Box<dyn ReplaySource>>,
        trade_sources: Vec<Box<dyn ReplaySource>>,
    ) -> Vec<(&'static str, Vec<(u64, u64)>)> {
        merged_parts_at(QuotesAt::Every, quote_sources, trade_sources)
    }

    // The parts of `merged_parts` when the answer sends the quotes `quotes_at` keeps
    fn merged_parts_at(
        quotes_at: QuotesAt,
        quote_sources: Vec<Box<dyn ReplaySource>>,
        trade_sources: Vec<Box<dyn ReplaySource>>,
    ) -> Vec<(&'static str, Vec<(u64, u64)>)> {
        let instrument_id = InstrumentId::from("AUD/USD.SIM");
        let (client_id, ts_init) = (ClientId::new("SIM"), UnixNanos::default());
        let quotes = QuotesResponse::new(
            UUID4::new(),
            client_id,
            vec![instrument_id],
            Vec::new(),
            None,
            None,
            ts_init,
            None,
        );
        let trades = TradesResponse::new(
            quotes.correlation_id,
            client_id,
            vec![instrument_id],
            Vec::new(),
            None,
            None,
            ts_init,
            None,
        );
        let trade_rows = |part: &TradesResponse| {
            let rows = part.data.iter();
            rows.map(|row| (row.ts_init.as_u64(), row.ts_event.as_u64()))
                .collect()
        };

        let mut parts = Vec::new();
        let last = quote_and_trade_runs(
            &quotes,
            &trades,
            quote_sources,
            trade_sources,
            quotes_at,
            |part| match part {
                DataResponse::Quotes(part) => {
                    let rows = part.data.iter();
                    let rows = rows.map(|row| (row.ts_init.as_u64(), row.ts_event.as_u64()));
                    parts.push(("quotes", rows.collect()));
                }
                DataResponse::Trades(part) => parts.push(("trades", trade_rows(&part))),
                part => panic!("a quotes or trades part: {part:?}"),
            },
        )
        .unwrap();
        parts.push(("trades", trade_rows(&last)));
        parts
    }

    #[rstest]
    fn test_merged_answer_sends_the_rows_of_one_feed_at_one_stamp_in_slot_order() {
        // Two sources of each feed, as two files of it, each with a row at 5
        let quote_sources = vec![
            source(vec![DataBatch::Quote(
                vec![quote(5, 1), quote(6, 1)].into(),
            )]),
            source(vec![DataBatch::Quote(vec![quote(5, 2)].into())]),
        ];
        let trade_sources = vec![
            source(vec![DataBatch::Trade(vec![trade(5, 3)].into())]),
            source(vec![DataBatch::Trade(vec![trade(5, 4)].into())]),
        ];

        let parts = merged_parts(quote_sources, trade_sources);

        assert_eq!(
            parts,
            [
                ("quotes", vec![(5, 1), (5, 2)]),
                ("trades", vec![(5, 3), (5, 4)]),
                ("quotes", vec![(6, 1)]),
                ("trades", vec![]),
            ]
        );
    }

    #[rstest]
    fn test_merged_answer_leaves_out_a_leg_empty_in_its_window() {
        let window = (Some(UnixNanos::from(10)), Some(UnixNanos::from(20)));
        let rows = |rows: Vec<QuoteTick>| vec![DataBatch::Quote(rows.into())];
        let outside = rows(vec![quote(5, 1), quote(25, 1)]);
        let inside = rows(vec![quote(9, 2), quote(10, 2), quote(20, 2), quote(21, 2)]);
        let mut quote_sources = leg_sources(outside, window.0, window.1).unwrap();
        quote_sources.extend(leg_sources(inside, window.0, window.1).unwrap());
        let trades = vec![DataBatch::Trade(vec![trade(15, 3)].into())];
        let trade_sources = leg_sources(trades, window.0, window.1).unwrap();

        let parts = merged_parts(quote_sources, trade_sources);

        assert_eq!(
            parts,
            [
                ("quotes", vec![(10, 2)]),
                ("trades", vec![(15, 3)]),
                ("quotes", vec![(20, 2)]),
                ("trades", vec![]),
            ]
        );
    }

    fn quote_rows(rows: Vec<QuoteTick>) -> Vec<Box<dyn ReplaySource>> {
        vec![source(vec![DataBatch::Quote(rows.into())])]
    }

    fn trade_rows(rows: Vec<TradeTick>) -> Vec<Box<dyn ReplaySource>> {
        vec![source(vec![DataBatch::Trade(rows.into())])]
    }

    // Quotes (slot 1) and trades (slot 2) alternating, with unsided trades right after a quote
    // (4), several trades after its last quote (13) and at a quote's stamp (15)
    fn alternating() -> (Vec<QuoteTick>, Vec<TradeTick>) {
        let quotes = [1, 3, 5, 10, 15, 20].map(|ts| quote(ts, 1)).to_vec();
        let trades = vec![
            trade(2, 2),
            unsided(4, 2),
            trade(6, 2),
            trade(11, 2),
            trade(12, 2),
            unsided(13, 2),
            unsided(15, 2),
            trade(21, 2),
        ];
        (quotes, trades)
    }

    #[rstest]
    fn test_merged_answer_without_quotes_at_sends_every_quote() {
        let (quotes, trades) = alternating();

        let parts = merged_parts(quote_rows(quotes), trade_rows(trades));

        assert_eq!(
            parts,
            [
                ("quotes", vec![(1, 1)]),
                ("trades", vec![(2, 2)]),
                ("quotes", vec![(3, 1)]),
                ("trades", vec![(4, 2)]),
                ("quotes", vec![(5, 1)]),
                ("trades", vec![(6, 2)]),
                ("quotes", vec![(10, 1)]),
                ("trades", vec![(11, 2), (12, 2), (13, 2)]),
                ("quotes", vec![(15, 1)]),
                ("trades", vec![(15, 2)]),
                ("quotes", vec![(20, 1)]),
                ("trades", vec![(21, 2)]),
            ]
        );
    }

    #[rstest]
    fn test_merged_answer_at_unsided_trades_sends_the_quote_each_reads_and_every_trade() {
        let (quotes, trades) = alternating();

        let parts = merged_parts_at(
            QuotesAt::UnsidedTrades,
            quote_rows(quotes),
            trade_rows(trades),
        );

        // The quote at 10 keeps its place before the trades at 11 and 12; the one at 20 is the
        // last, sent at its place
        assert_eq!(
            parts,
            [
                ("trades", vec![(2, 2)]),
                ("quotes", vec![(3, 1)]),
                ("trades", vec![(4, 2), (6, 2)]),
                ("quotes", vec![(10, 1)]),
                ("trades", vec![(11, 2), (12, 2), (13, 2)]),
                ("quotes", vec![(15, 1)]),
                ("trades", vec![(15, 2)]),
                ("quotes", vec![(20, 1)]),
                ("trades", vec![(21, 2)]),
            ]
        );
    }

    #[rstest]
    fn test_merged_answer_at_unsided_trades_sends_no_quote_for_one_with_none_before_it() {
        let quotes = vec![quote(2, 1)];
        let trades = vec![unsided(1, 2), trade(3, 2)];

        let parts = merged_parts_at(
            QuotesAt::UnsidedTrades,
            quote_rows(quotes),
            trade_rows(trades),
        );

        assert_eq!(
            parts,
            [
                ("trades", vec![(1, 2)]),
                ("quotes", vec![(2, 1)]),
                ("trades", vec![(3, 2)]),
            ]
        );
    }

    #[rstest]
    #[case::sent_for_an_unsided_trade(vec![1, 5], vec![("trades", vec![(2, 2)]), ("quotes", vec![(5, 1)]), ("trades", vec![(6, 2), (7, 2)])])]
    #[case::after_the_last_trade(vec![1, 5, 9], vec![("trades", vec![(2, 2)]), ("quotes", vec![(5, 1)]), ("trades", vec![(6, 2), (7, 2)]), ("quotes", vec![(9, 1)]), ("trades", vec![])])]
    fn test_merged_answer_at_unsided_trades_sends_the_last_quote_once_last(
        #[case] stamps: Vec<u64>,
        #[case] expected: Vec<(&'static str, Vec<(u64, u64)>)>,
    ) {
        let quotes = stamps.into_iter().map(|ts| quote(ts, 1)).collect();
        let trades = vec![trade(2, 2), unsided(6, 2), unsided(7, 2)];

        let parts = merged_parts_at(
            QuotesAt::UnsidedTrades,
            quote_rows(quotes),
            trade_rows(trades),
        );

        assert_eq!(parts, expected);
    }

    #[rstest]
    fn test_merged_answer_at_unsided_trades_sends_a_quote_whose_place_was_cut_before_the_open_run()
    {
        // The quote at 1, then 10,001 trades with an aggressor (the run is cut at 10,000, the
        // quote's place among them), then an unsided trade at 20,000
        let quotes = vec![quote(1, 1)];
        let mut trades: Vec<_> = (2..=10_002).map(|ts| trade(ts, 2)).collect();
        trades.push(unsided(20_000, 2));
        let sent_order: Vec<_> = trades
            .iter()
            .map(|trade| (trade.ts_init.as_u64(), trade.ts_event.as_u64()))
            .collect();

        let parts = merged_parts_at(
            QuotesAt::UnsidedTrades,
            quote_rows(quotes),
            trade_rows(trades),
        );

        // The reader of the unsided trade was handed exactly the quote at 1 last before it
        let rows: Vec<_> = parts
            .iter()
            .flat_map(|(kind, rows)| rows.iter().map(move |row| (*kind, *row)))
            .collect();
        let unsided_at = rows
            .iter()
            .position(|row| *row == ("trades", (20_000, 2)))
            .unwrap();
        let last_quote = rows[..unsided_at]
            .iter()
            .rev()
            .find(|(kind, _)| *kind == "quotes");
        assert_eq!(last_quote, Some(&("quotes", (1, 1))));
        // That quote is the only one sent, after the cut run, and no trade is reordered
        let quote_parts: Vec<_> = parts.iter().filter(|(kind, _)| *kind == "quotes").collect();
        assert_eq!(quote_parts, [&("quotes", vec![(1, 1)])]);
        assert_eq!(parts[0].1.len(), MERGED_PART_ROWS);
        assert_eq!(parts[1], ("quotes", vec![(1, 1)]));
        let trades_sent: Vec<_> = rows
            .iter()
            .filter(|(kind, _)| *kind == "trades")
            .map(|(_, row)| *row)
            .collect();
        assert_eq!(trades_sent, sent_order);
    }

    #[rstest]
    fn test_merged_answer_at_unsided_trades_keeps_each_instruments_last_quote_apart() {
        // AUD/USD in slot 1, EUR/USD in slot 3
        let eur = |ts: u64| {
            let mut quote = quote(ts, 3);
            quote.instrument_id = InstrumentId::from("EUR/USD.SIM");
            quote
        };
        let quotes = vec![quote(1, 1), eur(2), quote(4, 1), eur(7)];
        let trades = vec![
            unsided_of("EUR/USD.SIM", 3, 4),
            trade(5, 2),
            unsided(6, 2),
            trade(8, 2),
        ];

        let parts = merged_parts_at(
            QuotesAt::UnsidedTrades,
            quote_rows(quotes),
            trade_rows(trades),
        );

        // EUR/USD's trade at 3 reads its quote at 2, not AUD/USD's at 1; AUD/USD's at 6 reads
        // its own at 4; EUR/USD's last, at 7, goes out at its place
        assert_eq!(
            parts,
            [
                ("quotes", vec![(2, 3)]),
                ("trades", vec![(3, 4)]),
                ("quotes", vec![(4, 1)]),
                ("trades", vec![(5, 2), (6, 2)]),
                ("quotes", vec![(7, 3)]),
                ("trades", vec![(8, 2)]),
            ]
        );
    }

    #[rstest]
    fn test_window_source_skips_a_chunk_empty_in_its_window_and_completes() {
        let page =
            |stamps: [u64; 2]| DataBatch::Quote(stamps.map(|ts| quote(ts, 1)).to_vec().into());
        let pages = vec![page([1, 2]), page([3, 4]), page([5, 6]), page([7, 8])];
        let (start, end) = (Some(UnixNanos::from(4)), Some(UnixNanos::from(5)));
        let mut source = WindowSource::new(chunks(pages), start, end).unwrap();

        let mut stamps = Vec::new();
        while let ReplayPoll::Ready(ReplayBatch::Typed(chunk)) = source.poll_batch().unwrap() {
            let chunk = (0..chunk.len()).filter_map(|index| chunk.get(index));
            stamps.push(chunk.map(|row| row.ts_init().as_u64()).collect::<Vec<_>>());
        }

        assert_eq!(stamps, [vec![4], vec![5]]);
        assert!(matches!(source.poll_batch(), Ok(ReplayPoll::Complete)));
    }

    #[rstest]
    #[case::sorted(vec![9, 1, 2, 8], true)]
    #[case::unsorted(vec![9, 2, 1, 8], false)]
    fn test_merge_series_preserves_single_visible_leg(
        #[case] rows: Vec<u64>,
        #[case] shared: bool,
    ) {
        let backing = Arc::new(rows.clone());
        let view = BatchView::new(Arc::clone(&backing), 1..3);
        let empty: BatchView<u64> = Vec::new().into();

        let merged = merge_series(
            empty.clone(),
            [Some(view), Some(empty)].into_iter(),
            |row| *row,
        )
        .unwrap();

        assert_eq!(merged.as_ref(), &[1, 2]);
        assert_eq!(Arc::ptr_eq(merged.arc(), &backing), shared);
        assert_eq!(merged.range(), if shared { 1..3 } else { 0..2 });
        assert_eq!(backing.as_slice(), rows.as_slice());
    }

    #[rstest]
    fn test_merge_series_materializes_visible_rows_in_stable_leg_order() {
        let first = Arc::new(vec![(0, 90), (2, 11), (1, 12), (9, 91)]);
        let second = Arc::new(vec![(0, 92), (1, 21), (2, 22), (9, 93)]);

        let merged = merge_series(
            BatchView::new(Arc::clone(&first), 1..3),
            [Some(BatchView::new(Arc::clone(&second), 1..3))].into_iter(),
            |row| row.0,
        )
        .unwrap();

        assert_eq!(merged.as_ref(), &[(1, 12), (1, 21), (2, 11), (2, 22)]);
        assert_eq!(merged.range(), 0..4);
        assert_eq!(first.as_slice(), &[(0, 90), (2, 11), (1, 12), (9, 91)]);
        assert_eq!(second.as_slice(), &[(0, 92), (1, 21), (2, 22), (9, 93)]);
    }

    #[rstest]
    fn test_merge_series_rejects_missing_variant_after_empty_legs() {
        let data: BatchView<u64> = vec![1, 2].into();
        let empty: BatchView<u64> = Vec::new().into();

        let merged = merge_series(data, [Some(empty), None].into_iter(), |row| *row);

        assert!(merged.is_none());
    }

    // A trades leg answering [start, end] with `rows`, its params `params`
    fn trades_leg(
        rows: Vec<TradeTick>,
        start: u64,
        end: u64,
        params: serde_json::Value,
    ) -> DataResponse {
        DataResponse::Trades(TradesResponse::new(
            UUID4::new(),
            ClientId::new("SIM"),
            InstrumentId::from("AUD/USD.SIM"),
            rows,
            Some(UnixNanos::from(start)),
            Some(UnixNanos::from(end)),
            UnixNanos::default(),
            Some(serde_json::from_value(params).unwrap()),
        ))
    }

    /// A catalog leg answers [100, 200] and a client leg the rest of [100, 400]; when the client
    /// leg's source had data only up to 300 its answer ends at 299 and says so, and the rebuilt
    /// answer ends there too, carrying its last trade's exchange time. Otherwise it ends at the
    /// request's end, its rows the same.
    #[rstest]
    #[case::clamped(true, 299)]
    #[case::not_clamped(false, 400)]
    fn test_rebuilt_trades_answer_ends_where_its_latest_leg_really_ended(
        #[case] clamped: bool,
        #[case] expected_end: u64,
    ) {
        use nautilus_common::messages::data::RequestTrades;
        use serde_json::json;

        let parent_id = UUID4::new();
        let parent = RequestCommand::Trades(RequestTrades::new(
            InstrumentId::from("AUD/USD.SIM"),
            Some(UnixNanos::from(100).to_datetime_utc()),
            Some(UnixNanos::from(400).to_datetime_utc()),
            None,
            None,
            parent_id,
            UnixNanos::default(),
            None,
        ));
        let client_params = if clamped {
            json!({ "available_end": 300, "last_trade_exchange_ts": 245 })
        } else {
            json!({ "last_trade_exchange_ts": 245 })
        };
        let legs = vec![
            trades_leg(
                vec![trade(150, 0)],
                100,
                200,
                json!({ "update_catalog": false }),
            ),
            trades_leg(
                vec![trade(250, 1)],
                201,
                if clamped { 299 } else { 400 },
                client_params,
            ),
        ];

        let Some(DataResponse::Trades(rebuilt)) =
            rebuild_pipeline_response(parent_id, Some(&parent), legs)
        else {
            panic!("expected a rebuilt trades answer");
        };
        let params = rebuilt.params.unwrap();

        assert_eq!(rebuilt.correlation_id, parent_id);
        assert_eq!(rebuilt.start, Some(UnixNanos::from(100)));
        assert_eq!(rebuilt.end, Some(UnixNanos::from(expected_end)));
        assert_eq!(
            rebuilt
                .data
                .iter()
                .map(|row| row.ts_init.as_u64())
                .collect::<Vec<_>>(),
            [150, 250],
        );
        assert_eq!(params.get_bool("update_catalog"), Some(false));
        assert_eq!(params.get_u64(PARAMS_LAST_TRADE_EXCHANGE_TS), Some(245));
        assert_eq!(params.get_u64(PARAMS_AVAILABLE_END), clamped.then_some(300),);
    }
}
