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

//! Completes a historical trades or quotes range past the dataset's available end from a
//! Databento live replay.
//!
//! Historical stops at its available end `E`, which it excludes, and filters a range on each
//! record's `ts_recv`. A replay opens its own live session (a replay `start` cannot be added to a
//! session already started), subscribes the one raw symbol on `tbbo` from one second before `E`,
//! keeps the records whose `ts_recv` is at or after `E` and drops the earlier ones, and decodes
//! each as the historical range does, so both sources make one series.
//!
//! Records arrive in `ts_recv` order. A replay ends at the first of a record past the range's
//! end, which is not kept, and the gateway's "replay completed" system message, which says the
//! replay has caught up with real time. A range asked [`RangeReplay::to_completion`] does not
//! stop at its end: it keeps every record up to that message. Nothing is retried and nothing is
//! returned in part: an error message from the gateway, a closed session, a read error (a decode
//! error, or the client's heartbeat timeout, see [`REPLAY_HEARTBEAT_INTERVAL`]) or
//! [`REPLAY_TIME_BOUND`] without reaching the stop fails the replay.
//!
//! The trades and the quotes of one request read the same records: a replay joins the session in
//! flight for its [`ReplayKey`], if any, and decodes its own type from that session's records.
//! Every replay that joined a session gets its outcome; one asked after the session ended opens
//! its own.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use ahash::AHashMap;
use databento::{
    LiveClient,
    dbn::{self, ErrorRec, SType, Schema, SystemRec},
    live::Subscription,
};
use nautilus_core::{DurationNanos, UnixNanos, consts::NAUTILUS_USER_AGENT};
use nautilus_model::{
    data::{QuoteTick, TradeTick},
    identifiers::InstrumentId,
};
use parking_lot::Mutex;
use time::OffsetDateTime;
use tokio::{
    sync::OnceCell,
    time::{Instant, timeout},
};

use crate::{
    common::Credential,
    decode::DatabentoDecodeConfig,
    historical::{decode_range_quote, decode_range_trade},
};

/// The longest a replay session may run, connecting included, without reaching its stop.
pub(crate) const REPLAY_TIME_BOUND: Duration = Duration::from_secs(120);

/// The heartbeat interval a replay session asks of the gateway, which sends a heartbeat after
/// sending nothing for that long (5 to 1800 whole seconds). The client fails a read with its
/// heartbeat timeout after the interval plus 5 s without a byte, so a dead connection fails the
/// replay in 35 s, the client's default.
const REPLAY_HEARTBEAT_INTERVAL: time::Duration = time::Duration::seconds(30);

/// How far before the available end a replay's session starts.
const REPLAY_START_BEFORE: DurationNanos = DurationNanos::from_secs(1);

/// When a replay fails for want of its stop: [`REPLAY_TIME_BOUND`] unless a test shortens it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReplayLimits {
    pub(crate) time_bound: Duration,
}

impl Default for ReplayLimits {
    fn default() -> Self {
        Self {
            time_bound: REPLAY_TIME_BOUND,
        }
    }
}

/// The live gateway a replay connects to, with the data client's key, gateway override and
/// sessions in flight.
#[derive(Clone, Debug)]
pub(crate) struct ReplayGateway {
    pub(crate) credential: Credential,
    pub(crate) addr: Option<String>,
    pub(crate) limits: ReplayLimits,
    pub(crate) joins: ReplayJoins,
}

/// The range a replay completes: one instrument from its available end through its end.
#[derive(Clone, Debug)]
pub(crate) struct RangeReplay {
    pub(crate) dataset: String,
    /// The raw symbol subscribed; every record is the range's one instrument.
    pub(crate) raw_symbol: String,
    pub(crate) instrument_id: InstrumentId,
    pub(crate) price_precision: u8,
    /// The historical range's decode config.
    pub(crate) decode_config: Option<DatabentoDecodeConfig>,
    /// The first `ts_recv` kept: where the historical range stopped, which it excludes.
    pub(crate) from: UnixNanos,
    /// The last `ts_recv` kept, inclusive, unless the replay reads on to its completion.
    pub(crate) end: UnixNanos,
    /// Whether the replay keeps every record up to the gateway's "replay completed" message,
    /// past `end`, and reports where they reach.
    pub(crate) to_completion: bool,
}

/// The trades a replay adds to a range, with the exchange time of the last one: its record
/// header's `ts_event`.
#[derive(Debug, Default)]
pub(crate) struct ReplayedTrades {
    pub(crate) trades: Vec<TradeTick>,
    pub(crate) last_trade_exchange_ts: Option<UnixNanos>,
    /// Where a replay asked to completion reaches (see [`SessionRecords::replay_end`]).
    pub(crate) replay_end: Option<UnixNanos>,
}

/// The quotes a replay adds to a range.
#[derive(Debug, Default)]
pub(crate) struct ReplayedQuotes {
    pub(crate) quotes: Vec<QuoteTick>,
    /// Where a replay asked to completion reaches (see [`SessionRecords::replay_end`]).
    pub(crate) replay_end: Option<UnixNanos>,
}

/// What makes two replays one session: the records it reads, which it keeps and where it stops.
/// The decode options are not part of it: every replay decodes the session's records its own way.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ReplayKey {
    dataset: String,
    raw_symbol: String,
    from: UnixNanos,
    end: UnixNanos,
    to_completion: bool,
}

/// The replay sessions in flight on one data client, by key.
#[derive(Clone, Debug, Default)]
pub(crate) struct ReplayJoins(Arc<Mutex<AHashMap<ReplayKey, Arc<InFlight>>>>);

/// A replay session in flight: the replays that joined it, and its outcome once it ends.
#[derive(Debug, Default)]
struct InFlight {
    /// Changed and read only under the [`ReplayJoins`] lock.
    legs: AtomicUsize,
    outcome: OnceCell<SessionOutcome>,
}

/// A session's kept records, or why it failed.
type SessionOutcome = Result<Arc<SessionRecords>, String>;

/// The `tbbo` records a replay session kept, in arrival order, and the header time of the
/// "replay completed" message it stopped at, if it did.
#[derive(Debug)]
struct SessionRecords {
    kept: Vec<dbn::TbboMsg>,
    completed_at: Option<u64>,
}

/// Why a replay session stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplayStop {
    /// A record's `ts_recv` passed the range's end.
    PastEnd,
    /// The gateway's "replay completed" message, with its header's `ts_event`.
    Completed(u64),
}

/// A replay session at its stop.
#[derive(Debug)]
struct SessionRead {
    records: SessionRecords,
    stop: ReplayStop,
    /// The `tbbo` records read, kept or not.
    read: u64,
    /// The `tbbo` records dropped, before the range's first `ts_recv`.
    dropped: u64,
}

/// What a replay session has read so far, for the line each of its system messages logs.
#[derive(Debug)]
struct SessionProgress {
    /// When the session started.
    started: Instant,
    /// The `tbbo` records read, kept or not.
    read: u64,
    /// The `tbbo` records kept.
    kept: u64,
    /// The `ts_recv` of the last `tbbo` record read.
    last_ts_recv: Option<u64>,
}

impl ReplayGateway {
    /// Replays the trades of `range`.
    ///
    /// # Errors
    ///
    /// Returns an error if the replay fails (see the module docs).
    pub(crate) async fn replay_trades(
        &self,
        range: &RangeReplay,
    ) -> anyhow::Result<ReplayedTrades> {
        let records = self.records(range).await?;
        let mut replayed = ReplayedTrades {
            replay_end: records.replay_end(range),
            ..ReplayedTrades::default()
        };
        for msg in &records.kept {
            if let Some(trade) = decode_range_trade(
                &dbn::RecordRef::from(msg),
                range.instrument_id,
                range.price_precision,
                range.decode_config.as_ref(),
            )
            .map_err(|e| decode_failure(range, &e))?
            {
                replayed.trades.push(trade);
                replayed.last_trade_exchange_ts = Some(UnixNanos::from(msg.hd.ts_event));
            }
        }
        Ok(replayed)
    }

    /// Replays the quotes of `range`.
    ///
    /// # Errors
    ///
    /// Returns an error if the replay fails (see the module docs).
    pub(crate) async fn replay_quotes(
        &self,
        range: &RangeReplay,
    ) -> anyhow::Result<ReplayedQuotes> {
        let records = self.records(range).await?;
        let mut replayed = ReplayedQuotes {
            replay_end: records.replay_end(range),
            ..ReplayedQuotes::default()
        };
        for msg in &records.kept {
            if let Some(quote) = decode_range_quote(
                &dbn::RecordRef::from(msg),
                range.instrument_id,
                range.price_precision,
                range.decode_config.as_ref(),
            )
            .map_err(|e| decode_failure(range, &e))?
            {
                replayed.quotes.push(quote);
            }
        }
        Ok(replayed)
    }

    /// The records of `range`'s session: the one in flight for its key, or a new one.
    async fn records(&self, range: &RangeReplay) -> anyhow::Result<Arc<SessionRecords>> {
        let key = ReplayKey::of(range);
        let in_flight = self.joins.join(&key);
        in_flight
            .outcome
            .get_or_init(|| self.run_session(range, &key, &in_flight))
            .await
            .clone()
            .map_err(anyhow::Error::msg)
    }

    /// Runs the session of `key` in flight as `in_flight` and ends it; logs its line.
    async fn run_session(
        &self,
        range: &RangeReplay,
        key: &ReplayKey,
        in_flight: &Arc<InFlight>,
    ) -> SessionOutcome {
        let started = Instant::now();
        let outcome = timeout(self.limits.time_bound, self.read_session(range)).await;
        let legs = self.joins.end(key, in_flight);

        let Ok(result) = outcome else {
            return Err(format!(
                "Replay of {} did not reach {} within {}s",
                range.raw_symbol,
                if range.to_completion {
                    "replay_completed".to_owned()
                } else {
                    format!("a record past {} or replay_completed", range.end)
                },
                self.limits.time_bound.as_secs_f64(),
            ));
        };
        let read = result.map_err(|e| format!("Replay of {} failed: {e}", range.raw_symbol))?;

        log::info!(
            "Replayed {} {} from {} through {}{}: read {}, kept {}, dropped {}, {:.3}s, stopped \
             {}, legs served {legs}",
            range.dataset,
            range.raw_symbol,
            range.from,
            range.end,
            if range.to_completion {
                " and on to its completion"
            } else {
                ""
            },
            read.read,
            read.records.kept.len(),
            read.dropped,
            started.elapsed().as_secs_f64(),
            match read.stop {
                ReplayStop::PastEnd => "at the first record past the end".to_owned(),
                ReplayStop::Completed(ts_event) => format!("at replay_completed at {ts_event}"),
            },
        );
        Ok(Arc::new(read.records))
    }

    /// Reads one session until its stop.
    async fn read_session(&self, range: &RangeReplay) -> anyhow::Result<SessionRead> {
        let mut client = self.start_session(range).await?;
        let mut progress = SessionProgress::new(Instant::now());
        let mut kept = Vec::new();
        let mut dropped = 0_u64;

        let stop = loop {
            let Some(record) = client.next_record().await? else {
                anyhow::bail!("the gateway closed the session");
            };

            if let Some(msg) = record.get::<dbn::ErrorMsg>() {
                let line = error_line(msg);
                log::warn!("Replay of {}: {line}", range.raw_symbol);
                anyhow::bail!(line);
            }

            if let Ok(msg) = record.try_get::<dbn::SystemMsg>() {
                let line = progress.system_line(msg);
                if msg.is_heartbeat() {
                    log::debug!("Replay of {}: {line}", range.raw_symbol);
                } else {
                    log::info!("Replay of {}: {line}", range.raw_symbol);
                }
                if matches!(msg.code(), Ok(dbn::SystemCode::ReplayCompleted)) {
                    break ReplayStop::Completed(msg.hd.ts_event);
                }
                continue;
            }

            let Some(msg) = record.get::<dbn::TbboMsg>() else {
                continue; // Symbol mapping records carry no data
            };
            progress.read(msg.ts_recv);

            if !range.to_completion && msg.ts_recv > range.end.as_u64() {
                break ReplayStop::PastEnd;
            }

            if msg.ts_recv < range.from.as_u64() {
                dropped += 1;
                continue;
            }

            kept.push(msg.clone());
            progress.kept += 1;
        };

        if let Err(e) = client.close().await {
            log::debug!("Closing replay session of {}: {e}", range.raw_symbol);
        }
        let completed_at = match stop {
            ReplayStop::PastEnd => None,
            ReplayStop::Completed(ts_event) => Some(ts_event),
        };
        Ok(SessionRead {
            records: SessionRecords { kept, completed_at },
            stop,
            read: progress.read,
            dropped,
        })
    }

    async fn start_session(&self, range: &RangeReplay) -> anyhow::Result<LiveClient> {
        let builder = LiveClient::builder();
        let builder = match &self.addr {
            Some(addr) => builder.addr(addr.as_str()).await?,
            None => builder,
        };
        let mut client = builder
            .user_agent_extension(NAUTILUS_USER_AGENT.into())
            .key(self.credential.api_key())?
            .dataset(&range.dataset)
            .heartbeat_interval(REPLAY_HEARTBEAT_INTERVAL)
            .build()
            .await?;

        let start = range.from.saturating_sub(REPLAY_START_BEFORE);
        let subscription = Subscription::builder()
            .symbols(range.raw_symbol.as_str())
            .schema(Schema::Tbbo)
            .stype_in(SType::RawSymbol)
            .start(OffsetDateTime::from_unix_timestamp_nanos(i128::from(
                start.as_u64(),
            ))?)
            .build();
        client.subscribe(subscription).await?;
        client.start().await?;
        Ok(client)
    }
}

impl ReplayKey {
    fn of(range: &RangeReplay) -> Self {
        Self {
            dataset: range.dataset.clone(),
            raw_symbol: range.raw_symbol.clone(),
            from: range.from,
            end: range.end,
            to_completion: range.to_completion,
        }
    }
}

impl ReplayJoins {
    // The session in flight for `key`, a new one if none is, with this replay counted in it
    fn join(&self, key: &ReplayKey) -> Arc<InFlight> {
        let mut sessions = self.0.lock();
        let in_flight = sessions.entry(key.clone()).or_default();
        in_flight.legs.fetch_add(1, Ordering::Relaxed);
        Arc::clone(in_flight)
    }

    // Ends `in_flight`, the session of `key`, so that no replay joins it after this; returns the
    // replays that joined it
    fn end(&self, key: &ReplayKey, in_flight: &Arc<InFlight>) -> usize {
        let mut sessions = self.0.lock();
        if sessions
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(current, in_flight))
        {
            sessions.remove(key);
        }
        in_flight.legs.load(Ordering::Relaxed)
    }
}

impl SessionRecords {
    // Where a replay of `range` asked to completion reaches, on Databento's clock: the later of
    // its last kept record's `ts_recv` and the completion's header time; none otherwise
    fn replay_end(&self, range: &RangeReplay) -> Option<UnixNanos> {
        if !range.to_completion {
            return None;
        }
        let last_kept = self.kept.last().map(|msg| msg.ts_recv);
        self.completed_at.max(last_kept).map(UnixNanos::from)
    }
}

impl SessionProgress {
    const fn new(started: Instant) -> Self {
        Self {
            started,
            read: 0,
            kept: 0,
            last_ts_recv: None,
        }
    }

    const fn read(&mut self, ts_recv: u64) {
        self.read += 1;
        self.last_ts_recv = Some(ts_recv);
    }

    // The line of the system message `msg`: its code (its text when it has none), its header's
    // time, the `tbbo` records read and kept so far, the last read's `ts_recv`, and the wall time
    // since the session started
    fn system_line(&self, msg: &dbn::SystemMsg) -> String {
        let text = msg.msg().unwrap_or("<invalid utf-8>");
        let code = match msg.code() {
            Ok(dbn::SystemCode::Unset) => format!("with no code, text {text:?}"),
            Ok(code) => format!("{} ({})", code.as_str(), u8::from(code)),
            Err(_) => format!("of unknown code {}, text {text:?}", msg.code),
        };
        let last = self
            .last_ts_recv
            .map_or_else(|| "none".to_owned(), |ts| ts.to_string());
        format!(
            "system message {code} at {}; {} tbbo records read, {} kept, the last read's \
             ts_recv {last}; {:.3}s since the session started",
            msg.hd.ts_event,
            self.read,
            self.kept,
            self.started.elapsed().as_secs_f64(),
        )
    }
}

// The line of the gateway's error `msg`: its code and its text
fn error_line(msg: &dbn::ErrorMsg) -> String {
    let text = msg.err().unwrap_or("<invalid utf-8>");
    match msg.code() {
        Ok(code) => format!(
            "gateway error {} ({}): {text}",
            code.as_str(),
            u8::from(code)
        ),
        Err(_) => format!("gateway error of unknown code {}: {text}", msg.code),
    }
}

// The failure of a replay of `range` whose records `e` could not decode
fn decode_failure(range: &RangeReplay, e: &anyhow::Error) -> anyhow::Error {
    anyhow::anyhow!("Replay of {} failed: decode error: {e}", range.raw_symbol)
}

#[cfg(test)]
#[allow(
    dead_code,
    reason = "the replay tests use part of the feed handler tests' fake gateway"
)]
#[path = "../tests/common/mock_server.rs"]
pub(crate) mod mock_server;

#[cfg(test)]
mod tests {
    use databento::dbn;
    use nautilus_core::UnixNanos;
    use nautilus_model::identifiers::InstrumentId;
    use rstest::rstest;
    use tokio::time::{Duration, Instant, advance, timeout};

    use super::{
        RangeReplay, ReplayGateway, ReplayJoins, ReplayLimits, SessionProgress, error_line,
        mock_server::MockLsgServer,
    };
    use crate::{common::Credential, historical::tests::tbbo_record};

    /// 2020-12-28 13:00:00 UTC.
    const T0: u64 = 1_609_160_400_000_000_000;
    const SECOND: u64 = 1_000_000_000;
    /// Longer than any of these replays takes, far shorter than the time bound: a replay that
    /// waited for anything after its stop would not end within it.
    const NO_WAIT: Duration = Duration::from_secs(5);

    /// A system message's line names its code and number, or its text when it has no code (the
    /// older text form), its header's time, the `tbbo` records read and kept so far, the last
    /// read's `ts_recv` (none before the first), and the wall time since the session started.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn test_system_line_reports_the_code_and_the_progress() {
        let mut progress = SessionProgress::new(Instant::now());
        let ack = dbn::SystemMsg::new(
            T0,
            Some(dbn::SystemCode::SubscriptionAck),
            "Subscription request 1 for tbbo data succeeded",
        )
        .unwrap();
        assert_eq!(
            progress.system_line(&ack),
            format!(
                "system message subscription_ack (1) at {T0}; 0 tbbo records read, 0 kept, the \
                 last read's ts_recv none; 0.000s since the session started"
            ),
        );

        progress.read(T0 + SECOND);
        progress.read(T0 + 2 * SECOND);
        progress.kept += 1;
        advance(Duration::from_millis(1_250)).await;
        let text_only = dbn::SystemMsg::new(T0 + 3 * SECOND, None, "Finished tbbo replay").unwrap();
        assert_eq!(
            progress.system_line(&replay_completed(T0 + 3 * SECOND)),
            format!(
                "system message replay_completed (3) at {}; 2 tbbo records read, 1 kept, the \
                 last read's ts_recv {}; 1.250s since the session started",
                T0 + 3 * SECOND,
                T0 + 2 * SECOND,
            ),
        );
        assert!(
            progress
                .system_line(&text_only)
                .starts_with("system message with no code, text \"Finished tbbo replay\" at "),
        );
    }

    /// A gateway error's line names its code and number and its text.
    #[rstest]
    fn test_error_line_reports_the_code_and_the_text() {
        assert_eq!(
            error_line(&aged_out()),
            "gateway error replay_data_aged_out (8): Replay data is no longer available",
        );
    }

    fn aged_out() -> dbn::ErrorMsg {
        dbn::ErrorMsg::new(
            T0,
            Some(dbn::ErrorCode::ReplayDataAgedOut),
            "Replay data is no longer available",
            true,
        )
    }

    fn replay_completed(ts_event: u64) -> dbn::SystemMsg {
        dbn::SystemMsg::new(
            ts_event,
            Some(dbn::SystemCode::ReplayCompleted),
            "Finished tbbo replay",
        )
        .unwrap()
    }

    /// The gateway at `gateway`, its sessions bounded by `time_bound`.
    fn replay_at(gateway: &MockLsgServer, time_bound: Duration) -> ReplayGateway {
        ReplayGateway {
            credential: Credential::new("32-character-with-lots-of-filler"),
            addr: Some(gateway.addr()),
            limits: ReplayLimits { time_bound },
            joins: ReplayJoins::default(),
        }
    }

    /// The replay of `ESM4` from `T0` + 10 s through `T0` + 20 s.
    fn range(to_completion: bool) -> RangeReplay {
        RangeReplay {
            dataset: "GLBX.MDP3".to_owned(),
            raw_symbol: "ESM4".to_owned(),
            instrument_id: InstrumentId::from("ESM24.GLBX"),
            price_precision: 2,
            decode_config: None,
            from: UnixNanos::from(T0 + 10 * SECOND),
            end: UnixNanos::from(T0 + 20 * SECOND),
            to_completion,
        }
    }

    /// Scripts `gateway` to open a session and send a `tbbo` record at each of `seconds` after
    /// `T0`; the session stays open after them.
    fn open_session(gateway: &MockLsgServer, seconds: &[u64]) {
        gateway.authenticate();
        gateway.expect_subscription();
        gateway.start();
        for (sequence, &second) in (100..).zip(seconds) {
            gateway.send_record(tbbo_record(T0 + second * SECOND, sequence));
        }
    }

    fn seconds_kept(trades: &[nautilus_model::data::TradeTick]) -> Vec<u64> {
        trades
            .iter()
            .map(|trade| (trade.ts_init.as_u64() - T0) / SECOND)
            .collect()
    }

    /// A heartbeat and a system message other than the completion between its rows change
    /// nothing a replay keeps or where it stops.
    #[rstest]
    #[tokio::test]
    async fn test_system_messages_do_not_change_what_a_replay_keeps() {
        let gateway = MockLsgServer::new("GLBX.MDP3").await;
        gateway.authenticate();
        gateway.expect_subscription();
        gateway.start();
        gateway.send_record(tbbo_record(T0 + 9 * SECOND + SECOND / 2, 100));
        gateway.send_record(tbbo_record(T0 + 10 * SECOND, 101));
        gateway.send_record(dbn::SystemMsg::heartbeat(T0 + 12 * SECOND));
        gateway.send_record(tbbo_record(T0 + 15 * SECOND, 102));
        gateway.send_record(
            dbn::SystemMsg::new(
                T0 + 16 * SECOND,
                Some(dbn::SystemCode::SlowReaderWarning),
                "Warning: slow reading",
            )
            .unwrap(),
        );
        gateway.send_record(tbbo_record(T0 + 18 * SECOND, 103));
        gateway.send_record(tbbo_record(T0 + 21 * SECOND, 104));

        let replayed = replay_at(&gateway, Duration::from_secs(120))
            .replay_trades(&range(false))
            .await
            .unwrap();
        gateway.stop().await;

        assert_eq!(seconds_kept(&replayed.trades), [10, 15, 18]);
        assert_eq!(
            replayed.last_trade_exchange_ts,
            Some(UnixNanos::from(T0 + 18 * SECOND - 3_000_000)),
        );
        assert_eq!(replayed.replay_end, None);
    }

    /// A replay ends at the gateway's "replay completed" message without waiting for anything
    /// after it, or before it at a first record past its end. Asked to completion, it keeps the
    /// records past its end too, and reaches the later of its last record's `ts_recv` and the
    /// completion's header time; otherwise it keeps the records through its end and reports
    /// nothing more.
    #[rstest]
    #[case::completed_at_the_end(false, &[18], 19_000, &[10, 15, 18], None)]
    #[case::past_end_first(false, &[18, 21, 23], 24_000, &[10, 15, 18], None)]
    #[case::to_completion(true, &[18, 21, 23], 24_000, &[10, 15, 18, 21, 23], Some(24_000))]
    #[case::to_completion_stamped_early(
        true,
        &[18, 21, 23],
        22_500,
        &[10, 15, 18, 21, 23],
        Some(23_000)
    )]
    #[tokio::test]
    async fn test_replay_ends_at_its_completion(
        #[case] to_completion: bool,
        #[case] last_seconds: &[u64],
        #[case] completed_at_ms: u64,
        #[case] kept: &[u64],
        #[case] replay_end_ms: Option<u64>,
    ) {
        let gateway = MockLsgServer::new("GLBX.MDP3").await;
        let seconds: Vec<u64> = [9, 10, 15]
            .into_iter()
            .chain(last_seconds.to_vec())
            .collect();
        open_session(&gateway, &seconds);
        gateway.send_record(replay_completed(T0 + completed_at_ms * 1_000_000));

        let replayed = timeout(
            NO_WAIT,
            replay_at(&gateway, Duration::from_secs(120)).replay_trades(&range(to_completion)),
        )
        .await
        .expect("the replay waited past its completion")
        .unwrap();
        gateway.stop().await;

        assert_eq!(seconds_kept(&replayed.trades), kept);
        assert_eq!(
            replayed.replay_end,
            replay_end_ms.map(|ms| UnixNanos::from(T0 + ms * 1_000_000)),
        );
    }

    /// The trades and the quotes of one range read one session, each its own type from its
    /// records; both end at its completion.
    #[rstest]
    #[tokio::test]
    async fn test_trades_and_quotes_join_one_session() {
        let gateway = MockLsgServer::new("GLBX.MDP3").await;
        open_session(&gateway, &[9, 10, 15]);
        gateway.send_record(replay_completed(T0 + 16 * SECOND));
        let replay = replay_at(&gateway, Duration::from_secs(120));
        let range = range(false);

        let (trades, quotes) = timeout(NO_WAIT, async {
            tokio::join!(replay.replay_trades(&range), replay.replay_quotes(&range))
        })
        .await
        .expect("a second session was opened");
        let sessions = gateway.sessions();
        gateway.stop().await;

        assert_eq!(sessions, 1);
        assert_eq!(seconds_kept(&trades.unwrap().trades), [10, 15]);
        let quote_stamps: Vec<u64> = quotes
            .unwrap()
            .quotes
            .iter()
            .map(|quote| quote.ts_init.as_u64())
            .collect();
        assert_eq!(quote_stamps, [T0 + 10 * SECOND, T0 + 15 * SECOND]);
        assert!(replay.joins.0.lock().is_empty());
    }

    /// A session's failure fails every replay that joined it, with the same reason naming the
    /// gateway's error code.
    #[rstest]
    #[tokio::test]
    async fn test_a_session_failure_fails_both_legs() {
        let gateway = MockLsgServer::new("GLBX.MDP3").await;
        open_session(&gateway, &[10]);
        gateway.send_record(aged_out());
        let replay = replay_at(&gateway, Duration::from_secs(120));
        let range = range(false);

        let (trades, quotes) = timeout(NO_WAIT, async {
            tokio::join!(replay.replay_trades(&range), replay.replay_quotes(&range))
        })
        .await
        .unwrap();
        let sessions = gateway.sessions();
        gateway.stop().await;

        let trades = trades.unwrap_err().to_string();
        assert_eq!(
            trades,
            "Replay of ESM4 failed: gateway error replay_data_aged_out (8): Replay data is no \
             longer available",
        );
        assert_eq!(quotes.unwrap_err().to_string(), trades);
        assert_eq!(sessions, 1);
    }

    /// A session that sends no frame at all after it starts fails its replay at the time bound.
    #[rstest]
    #[tokio::test]
    async fn test_a_silent_session_fails_at_the_time_bound() {
        let gateway = MockLsgServer::new("GLBX.MDP3").await;
        open_session(&gateway, &[]);

        let failure = replay_at(&gateway, Duration::from_millis(300))
            .replay_quotes(&range(true))
            .await
            .unwrap_err();
        gateway.stop().await;

        assert_eq!(
            failure.to_string(),
            "Replay of ESM4 did not reach replay_completed within 0.3s",
        );
    }

    /// A replay asked after the session of the same range ended opens a session of its own.
    #[rstest]
    #[tokio::test]
    async fn test_a_replay_after_the_session_ended_opens_its_own() {
        let gateway = MockLsgServer::new("GLBX.MDP3").await;
        open_session(&gateway, &[10]);
        gateway.send_record(replay_completed(T0 + 11 * SECOND));
        let replay = replay_at(&gateway, Duration::from_secs(120));
        let range = range(false);

        let trades = replay.replay_trades(&range).await.unwrap();
        open_session(&gateway, &[10, 12]);
        gateway.send_record(replay_completed(T0 + 13 * SECOND));
        let quotes = timeout(NO_WAIT, replay.replay_quotes(&range))
            .await
            .unwrap()
            .unwrap();
        let sessions = gateway.sessions();
        gateway.stop().await;

        assert_eq!(sessions, 2);
        assert_eq!(seconds_kept(&trades.trades), [10]);
        assert_eq!(quotes.quotes.len(), 2);
    }
}
