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
//! The gateway does not announce that a replay has caught up. Records arrive in `ts_recv`
//! order, so the replay ends at the first record past the range's end, which is not kept, or
//! when no record arrives for [`REPLAY_QUIET_AFTER_END`] once the wall clock has passed that end.
//! Nothing is retried: an error from the gateway, a closed session, a decode error or
//! [`REPLAY_TIME_BOUND`] without reaching the stop fails the replay.
//!
//! For a measurement only, a replay then reads on past its stop, keeping nothing, until a
//! "replay completed" system message or [`REPLAY_DRAIN_AFTER_STOP`], and logs what it read.

use std::time::Duration;

use databento::{
    LiveClient,
    dbn::{self, SType, Schema},
    live::Subscription,
};
use nautilus_core::{DurationNanos, UnixNanos, consts::NAUTILUS_USER_AGENT, time::AtomicTime};
use nautilus_model::{
    data::{QuoteTick, TradeTick},
    identifiers::InstrumentId,
};
use time::OffsetDateTime;
use tokio::time::{Instant, timeout, timeout_at};

use crate::{
    common::Credential,
    decode::DatabentoDecodeConfig,
    historical::{decode_range_quote, decode_range_trade},
};

/// How long a replay waits for its next record once the wall clock has passed the range's end
/// before it takes itself as caught up with a quiet market. A starting guess against the worst
/// replay lag measured behind real time, 3.2 s.
pub(crate) const REPLAY_QUIET_AFTER_END: Duration = Duration::from_secs(10);

/// The longest a replay may run, connecting included, without reaching its stop.
pub(crate) const REPLAY_TIME_BOUND: Duration = Duration::from_secs(120);

/// How far before the available end a replay's session starts.
const REPLAY_START_BEFORE: DurationNanos = DurationNanos::from_secs(1);

/// How long a replay reads on past its stop, keeping nothing, for the gateway's "replay
/// completed" system message. It exists only for the slice 0 measurement of #3018 (does the
/// gateway send that message for a `tbbo` replay, and where): what a replay returns does not
/// depend on it. Tests shorten it.
#[cfg(not(test))]
const REPLAY_DRAIN_AFTER_STOP: Duration = Duration::from_secs(20);
#[cfg(test)]
const REPLAY_DRAIN_AFTER_STOP: Duration = Duration::from_millis(300);

/// When a replay stops: [`REPLAY_QUIET_AFTER_END`] and [`REPLAY_TIME_BOUND`] unless a test
/// shortens them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReplayLimits {
    pub(crate) quiet_after_end: Duration,
    pub(crate) time_bound: Duration,
}

impl Default for ReplayLimits {
    fn default() -> Self {
        Self {
            quiet_after_end: REPLAY_QUIET_AFTER_END,
            time_bound: REPLAY_TIME_BOUND,
        }
    }
}

/// The live gateway a replay connects to, with the data client's key and gateway override.
#[derive(Clone, Debug)]
pub(crate) struct ReplayGateway {
    pub(crate) credential: Credential,
    pub(crate) addr: Option<String>,
    pub(crate) limits: ReplayLimits,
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
    /// The last `ts_recv` kept, inclusive.
    pub(crate) end: UnixNanos,
}

/// The trades a replay adds to a range, with the exchange time of the last one: its record
/// header's `ts_event`.
#[derive(Debug, Default)]
pub(crate) struct ReplayedTrades {
    pub(crate) trades: Vec<TradeTick>,
    pub(crate) last_trade_exchange_ts: Option<UnixNanos>,
}

/// Why a replay stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplayStop {
    /// A record's `ts_recv` passed the range's end.
    PastEnd,
    /// No record arrived for the quiet time once the wall clock passed the range's end.
    Quiet,
}

/// A replay session at its stop, still open.
#[derive(Debug)]
struct StoppedSession {
    stop: ReplayStop,
    /// The `tbbo` records dropped, before the range's first `ts_recv`.
    dropped: u64,
    client: LiveClient,
    progress: SessionProgress,
}

/// What a replay read on past its stop (see [`REPLAY_DRAIN_AFTER_STOP`]).
#[derive(Debug, Default)]
struct Drain {
    /// The `tbbo` records read after the stop.
    read: u64,
    first_ts_recv: Option<u64>,
    last_ts_recv: Option<u64>,
    /// The `ts_recv` of the last `tbbo` record the session read, before or after the stop.
    session_last_ts_recv: Option<u64>,
    end: DrainEnd,
}

/// How reading on past a replay's stop ended.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum DrainEnd {
    /// A "replay completed" system message arrived: its header's `ts_event`, the wall clock
    /// then, and the wall time since the stop.
    Completed {
        ts_event: u64,
        wall: u64,
        after_stop: Duration,
    },
    /// None arrived within [`REPLAY_DRAIN_AFTER_STOP`].
    #[default]
    Bound,
    /// The session ended after the wall time since the stop.
    SessionEnded(Duration),
    /// Reading failed after the wall time since the stop.
    Failed(Duration),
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
        clock: &'static AtomicTime,
    ) -> anyhow::Result<ReplayedTrades> {
        let mut replayed = ReplayedTrades::default();
        self.replay(range, clock, |record| {
            if let Some(trade) = decode_range_trade(
                record,
                range.instrument_id,
                range.price_precision,
                range.decode_config.as_ref(),
            )? {
                replayed.trades.push(trade);
                replayed.last_trade_exchange_ts = Some(UnixNanos::from(record.header().ts_event));
            }
            Ok(())
        })
        .await?;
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
        clock: &'static AtomicTime,
    ) -> anyhow::Result<Vec<QuoteTick>> {
        let mut quotes = Vec::new();
        self.replay(range, clock, |record| {
            if let Some(quote) = decode_range_quote(
                record,
                range.instrument_id,
                range.price_precision,
                range.decode_config.as_ref(),
            )? {
                quotes.push(quote);
            }
            Ok(())
        })
        .await?;
        Ok(quotes)
    }

    async fn replay(
        &self,
        range: &RangeReplay,
        clock: &'static AtomicTime,
        keep: impl FnMut(&dbn::RecordRef) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let started = Instant::now();
        let outcome = timeout(
            self.limits.time_bound,
            self.read_session(range, clock, keep),
        )
        .await;

        let Ok(result) = outcome else {
            anyhow::bail!(
                "Replay of {} did not reach {} within {}s",
                range.raw_symbol,
                range.end,
                self.limits.time_bound.as_secs_f64(),
            );
        };
        let StoppedSession {
            stop,
            dropped,
            mut client,
            mut progress,
        } = result.map_err(|e| anyhow::anyhow!("Replay of {} failed: {e}", range.raw_symbol))?;
        let kept = progress.kept;

        log::info!(
            "Replayed {} {} from {} through {}: kept {kept}, dropped {dropped}, {:.3}s, stopped {}",
            range.dataset,
            range.raw_symbol,
            range.from,
            range.end,
            started.elapsed().as_secs_f64(),
            match stop {
                ReplayStop::PastEnd => "at the first record past the end",
                ReplayStop::Quiet => "quiet after the end",
            },
        );

        let drain = drain_after_stop(
            &mut client,
            &mut progress,
            &range.raw_symbol,
            clock,
            REPLAY_DRAIN_AFTER_STOP,
        )
        .await;
        log::info!(
            "Replay of {} after its stop: {}",
            range.raw_symbol,
            drain.line(REPLAY_DRAIN_AFTER_STOP),
        );

        if let Err(e) = client.close().await {
            log::debug!("Closing replay session of {}: {e}", range.raw_symbol);
        }
        Ok(())
    }

    /// Reads one session until its stop; returns why it stopped, the records dropped, and the
    /// session, still open, with what it read.
    async fn read_session(
        &self,
        range: &RangeReplay,
        clock: &'static AtomicTime,
        mut keep: impl FnMut(&dbn::RecordRef) -> anyhow::Result<()>,
    ) -> anyhow::Result<StoppedSession> {
        let mut client = self.start_session(range).await?;
        let mut progress = SessionProgress::new(Instant::now());

        // The instant the wall clock passes the range's end
        let wall_end = Instant::now()
            + Duration::from_nanos(
                range
                    .end
                    .as_u64()
                    .saturating_sub(clock.get_time_ns().as_u64()),
            );
        let mut last_record = None;
        let mut dropped = 0_u64;

        let stop = loop {
            let quiet_from = last_record.map_or(wall_end, |at: Instant| at.max(wall_end));
            let next = timeout_at(
                quiet_from + self.limits.quiet_after_end,
                client.next_record(),
            );
            let Ok(next) = next.await else {
                break ReplayStop::Quiet;
            };
            let Some(record) = next? else {
                anyhow::bail!("the gateway closed the session");
            };

            if let Some(msg) = record.get::<dbn::ErrorMsg>() {
                log::warn!("Replay of {}: {}", range.raw_symbol, error_line(msg));
                anyhow::bail!("gateway error: {}", msg.err().unwrap_or("<invalid utf-8>"));
            }

            if let Ok(msg) = record.try_get::<dbn::SystemMsg>() {
                progress.log_system(&range.raw_symbol, msg);
            }

            let Some(msg) = record.get::<dbn::TbboMsg>() else {
                continue; // System and symbol mapping records carry no data
            };
            last_record = Some(Instant::now());
            progress.read(msg.ts_recv);

            if msg.ts_recv > range.end.as_u64() {
                break ReplayStop::PastEnd;
            }

            if msg.ts_recv < range.from.as_u64() {
                dropped += 1;
                continue;
            }

            keep(&record)?;
            progress.kept += 1;
        };

        Ok(StoppedSession {
            stop,
            dropped,
            client,
            progress,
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

// Reads `client` on past a replay's stop, keeping nothing, until a "replay completed" system
// message, the end of the session, a failure, or `bound`; logs each system message as the
// replay does and a failure at warn. Never fails: the replay's answer was complete at its stop
async fn drain_after_stop(
    client: &mut LiveClient,
    progress: &mut SessionProgress,
    raw_symbol: &str,
    clock: &'static AtomicTime,
    bound: Duration,
) -> Drain {
    let stopped = Instant::now();
    let mut drain = Drain::default();

    drain.end = loop {
        let Ok(next) = timeout_at(stopped + bound, client.next_record()).await else {
            break DrainEnd::Bound;
        };
        let record = match next {
            Ok(Some(record)) => record,
            Ok(None) => break DrainEnd::SessionEnded(stopped.elapsed()),
            Err(e) => {
                log::warn!("Replay of {raw_symbol}: reading after its stop failed: {e}");
                break DrainEnd::Failed(stopped.elapsed());
            }
        };

        if let Some(msg) = record.get::<dbn::ErrorMsg>() {
            log::warn!("Replay of {raw_symbol} after its stop: {}", error_line(msg));
            break DrainEnd::Failed(stopped.elapsed());
        }

        if let Ok(msg) = record.try_get::<dbn::SystemMsg>() {
            progress.log_system(raw_symbol, msg);
            if is_replay_completed(msg) {
                break DrainEnd::Completed {
                    ts_event: msg.hd.ts_event,
                    wall: clock.get_time_ns().as_u64(),
                    after_stop: stopped.elapsed(),
                };
            }
            continue;
        }

        if let Some(msg) = record.get::<dbn::TbboMsg>() {
            progress.read(msg.ts_recv);
            drain.read += 1;
            drain.first_ts_recv.get_or_insert(msg.ts_recv);
            drain.last_ts_recv = Some(msg.ts_recv);
        }
    };
    drain.session_last_ts_recv = progress.last_ts_recv;
    drain
}

// Whether `msg` says the replay caught up: its code, or the older text form "Finished … replay"
fn is_replay_completed(msg: &dbn::SystemMsg) -> bool {
    matches!(msg.code(), Ok(dbn::SystemCode::ReplayCompleted))
        || msg
            .msg()
            .is_ok_and(|text| text.starts_with("Finished ") && text.ends_with(" replay"))
}

impl Drain {
    // The line of what was read after the stop: the `tbbo` records and the first and last of
    // their `ts_recv`; the completion's header time against the last read record's `ts_recv`
    // and against the wall clock, and the wall time from the stop to it, or why none arrived
    fn line(&self, bound: Duration) -> String {
        let ts = |ts: Option<u64>| ts.map_or_else(|| "none".to_owned(), |ts| ts.to_string());
        let since = |ts_event: u64, other: u64| i128::from(ts_event) - i128::from(other);
        let completion = match self.end {
            DrainEnd::Completed {
                ts_event,
                wall,
                after_stop,
            } => format!(
                "replay completed at {ts_event}, {} ns after the last read record's ts_recv {}, \
                 {:+} ns after the wall clock {wall}, {:.3}s after the stop",
                self.session_last_ts_recv.map_or_else(
                    || "none".to_owned(),
                    |last| format!("{:+}", since(ts_event, last))
                ),
                ts(self.session_last_ts_recv),
                since(ts_event, wall),
                after_stop.as_secs_f64(),
            ),
            DrainEnd::Bound => format!("replay completed none within {} s", bound.as_secs_f64()),
            DrainEnd::SessionEnded(after) => format!(
                "replay completed none: the session ended {:.3}s after the stop",
                after.as_secs_f64()
            ),
            DrainEnd::Failed(after) => format!(
                "replay completed none: reading failed {:.3}s after the stop",
                after.as_secs_f64()
            ),
        };
        format!(
            "{} tbbo records read, ts_recv {} through {}; {completion}",
            self.read,
            ts(self.first_ts_recv),
            ts(self.last_ts_recv),
        )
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

    // Logs the system message `msg` of the replay of `raw_symbol` at info, a heartbeat at debug
    fn log_system(&self, raw_symbol: &str, msg: &dbn::SystemMsg) {
        let line = self.system_line(msg);
        if msg.is_heartbeat() {
            log::debug!("Replay of {raw_symbol}: {line}");
        } else {
            log::info!("Replay of {raw_symbol}: {line}");
        }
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
    use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
    use nautilus_model::identifiers::InstrumentId;
    use rstest::rstest;
    use tokio::time::{Duration, Instant, advance};

    use super::{
        Drain, DrainEnd, REPLAY_DRAIN_AFTER_STOP, RangeReplay, ReplayGateway, ReplayLimits,
        ReplayStop, SessionProgress, drain_after_stop, error_line, mock_server::MockLsgServer,
    };
    use crate::{common::Credential, historical::tests::tbbo_record};

    /// 2020-12-28 13:00:00 UTC.
    const T0: u64 = 1_609_160_400_000_000_000;
    const SECOND: u64 = 1_000_000_000;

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
        let completed = dbn::SystemMsg::new(
            T0 + 3 * SECOND,
            Some(dbn::SystemCode::ReplayCompleted),
            "Finished tbbo replay",
        )
        .unwrap();
        let text_only = dbn::SystemMsg::new(T0 + 3 * SECOND, None, "Finished tbbo replay").unwrap();
        assert_eq!(
            progress.system_line(&completed),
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
        let aged_out = dbn::ErrorMsg::new(
            T0,
            Some(dbn::ErrorCode::ReplayDataAgedOut),
            "Replay data is no longer available",
            true,
        );

        assert_eq!(
            error_line(&aged_out),
            "gateway error replay_data_aged_out (8): Replay data is no longer available",
        );
    }

    /// The replay of `ESM4` from `T0` + 10 s through `T0` + 20 s, at `gateway`.
    fn replay_at(gateway: &MockLsgServer) -> (ReplayGateway, RangeReplay) {
        let replay = ReplayGateway {
            credential: Credential::new("32-character-with-lots-of-filler"),
            addr: Some(gateway.addr()),
            limits: ReplayLimits::default(),
        };
        let range = RangeReplay {
            dataset: "GLBX.MDP3".to_owned(),
            raw_symbol: "ESM4".to_owned(),
            instrument_id: InstrumentId::from("ESM24.GLBX"),
            price_precision: 2,
            decode_config: None,
            from: UnixNanos::from(T0 + 10 * SECOND),
            end: UnixNanos::from(T0 + 20 * SECOND),
        };
        (replay, range)
    }

    /// A fake gateway that opens a session and sends `tbbo` records at 9.5 s, 10 s, 15 s and 18 s
    /// after `T0`, then the first past the range's end (21 s): the replay's stop.
    async fn gateway_through_stop() -> MockLsgServer {
        let gateway = MockLsgServer::new("GLBX.MDP3").await;
        gateway.authenticate();
        gateway.expect_subscription();
        gateway.start();
        gateway.send_record(tbbo_record(T0 + 9 * SECOND + SECOND / 2, 100));
        gateway.send_record(tbbo_record(T0 + 10 * SECOND, 101));
        gateway.send_record(tbbo_record(T0 + 15 * SECOND, 102));
        gateway.send_record(tbbo_record(T0 + 18 * SECOND, 103));
        gateway.send_record(tbbo_record(T0 + 21 * SECOND, 104));
        gateway
    }

    fn replay_completed(ts_event: u64) -> dbn::SystemMsg {
        dbn::SystemMsg::new(
            ts_event,
            Some(dbn::SystemCode::ReplayCompleted),
            "Finished tbbo replay",
        )
        .unwrap()
    }

    /// A replay that reads a heartbeat and a "replay completed" system message between its rows
    /// keeps the same records and stops at the same record past its end as without them.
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
        gateway.send_record(replay_completed(T0 + 16 * SECOND));
        gateway.send_record(tbbo_record(T0 + 18 * SECOND, 103));
        gateway.send_record(tbbo_record(T0 + 21 * SECOND, 104));
        let (replay, range) = replay_at(&gateway);

        let replayed = replay
            .replay_trades(&range, get_atomic_clock_realtime())
            .await
            .unwrap();
        gateway.stop().await;

        let kept: Vec<u64> = replayed
            .trades
            .iter()
            .map(|trade| trade.ts_init.as_u64())
            .collect();
        assert_eq!(kept, [10, 15, 18].map(|second| T0 + second * SECOND));
        assert_eq!(
            replayed.last_trade_exchange_ts,
            Some(UnixNanos::from(T0 + 18 * SECOND - 3_000_000)),
        );
    }

    /// Two more records and a "replay completed" message after the stop do not change what the
    /// replay returns: the same trades and last exchange time as a replay with nothing after it.
    #[rstest]
    #[tokio::test]
    async fn test_reading_on_after_the_stop_keeps_nothing() {
        let plain = gateway_through_stop().await;
        let (replay, range) = replay_at(&plain);
        let without = replay
            .replay_trades(&range, get_atomic_clock_realtime())
            .await
            .unwrap();
        plain.stop().await;

        let gateway = gateway_through_stop().await;
        gateway.send_record(tbbo_record(T0 + 22 * SECOND, 105));
        gateway.send_record(tbbo_record(T0 + 23 * SECOND, 106));
        gateway.send_record(replay_completed(T0 + 23 * SECOND + SECOND / 2));
        let (replay, range) = replay_at(&gateway);
        let with = replay
            .replay_trades(&range, get_atomic_clock_realtime())
            .await
            .unwrap();
        gateway.stop().await;

        assert_eq!(with.trades.len(), 3);
        assert_eq!(with.trades, without.trades);
        assert_eq!(with.last_trade_exchange_ts, without.last_trade_exchange_ts);
    }

    /// After the stop, the replay reads on to the "replay completed" message: the two records
    /// read after the stop, the first and last of their `ts_recv`, and the completion's header
    /// time; its line puts that time against the last read record's `ts_recv` and the wall clock.
    #[rstest]
    #[tokio::test]
    async fn test_reading_on_after_the_stop_ends_at_the_completion() {
        let gateway = gateway_through_stop().await;
        gateway.send_record(tbbo_record(T0 + 22 * SECOND, 105));
        gateway.send_record(dbn::SystemMsg::heartbeat(T0 + 22 * SECOND));
        gateway.send_record(tbbo_record(T0 + 23 * SECOND, 106));
        gateway.send_record(replay_completed(T0 + 23 * SECOND + SECOND / 2));
        let (replay, range) = replay_at(&gateway);
        let clock = get_atomic_clock_realtime();

        let mut session = replay
            .read_session(&range, clock, |_| Ok(()))
            .await
            .unwrap();
        let drain = drain_after_stop(
            &mut session.client,
            &mut session.progress,
            "ESM4",
            clock,
            REPLAY_DRAIN_AFTER_STOP,
        )
        .await;
        gateway.stop().await;

        assert_eq!(session.stop, ReplayStop::PastEnd);
        assert_eq!(session.progress.kept, 3);
        assert_eq!(drain.read, 2);
        assert_eq!(drain.first_ts_recv, Some(T0 + 22 * SECOND));
        assert_eq!(drain.last_ts_recv, Some(T0 + 23 * SECOND));
        assert_eq!(drain.session_last_ts_recv, Some(T0 + 23 * SECOND));
        let DrainEnd::Completed { ts_event, .. } = drain.end else {
            panic!("expected a completion, read {drain:?}");
        };
        assert_eq!(ts_event, T0 + 23 * SECOND + SECOND / 2);

        let reported = Drain {
            end: DrainEnd::Completed {
                ts_event,
                wall: T0 + 30 * SECOND,
                after_stop: Duration::from_millis(12),
            },
            ..drain
        };
        assert_eq!(
            reported.line(REPLAY_DRAIN_AFTER_STOP),
            format!(
                "2 tbbo records read, ts_recv {} through {}; replay completed at {}, +500000000 ns \
                 after the last read record's ts_recv {}, -6500000000 ns after the wall clock {}, \
                 0.012s after the stop",
                T0 + 22 * SECOND,
                T0 + 23 * SECOND,
                T0 + 23 * SECOND + SECOND / 2,
                T0 + 23 * SECOND,
                T0 + 30 * SECOND,
            ),
        );
    }

    /// With no "replay completed" message after the stop, reading on ends at its bound.
    #[rstest]
    #[tokio::test]
    async fn test_reading_on_after_the_stop_ends_at_its_bound() {
        let gateway = gateway_through_stop().await;
        let (replay, range) = replay_at(&gateway);
        let clock = get_atomic_clock_realtime();

        let mut session = replay
            .read_session(&range, clock, |_| Ok(()))
            .await
            .unwrap();
        let started = Instant::now();
        let drain = drain_after_stop(
            &mut session.client,
            &mut session.progress,
            "ESM4",
            clock,
            REPLAY_DRAIN_AFTER_STOP,
        )
        .await;
        let elapsed = started.elapsed();
        gateway.stop().await;

        assert_eq!(drain.end, DrainEnd::Bound);
        assert!(REPLAY_DRAIN_AFTER_STOP <= elapsed && elapsed < Duration::from_secs(5));
        assert_eq!(
            drain.line(REPLAY_DRAIN_AFTER_STOP),
            "0 tbbo records read, ts_recv none through none; replay completed none within 0.3 s",
        );
    }
}
