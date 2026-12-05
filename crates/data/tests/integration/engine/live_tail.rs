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

//! A kept, interleaved trades request that sets `hold_live`: the live data held while it runs,
//! the admission of its answer and the live tail its answer delivers.

use std::sync::Arc;

use log::Level;
use nautilus_common::{
    messages::data::{
        PARAMS_AVAILABLE_END, PARAMS_LAST_TRADE_EXCHANGE_TS, PARAMS_LIVE_TAIL, PARAMS_PLANNED_END,
    },
    timer::{TimeEventCallback, TimerSchedule},
};
use nautilus_model::instruments::stubs::equity_aapl;

use super::{
    clients::{capture_engine_logs, take_engine_logs},
    *,
};

const SECOND: u64 = 1_000_000_000;
// A minute boundary
const OPEN: u64 = 1_700_000_100 * SECOND;
// The request's end: the engine clock's time when it is sent
const SENT: u64 = OPEN + 300 * SECOND;
const REFUSED: &str = "Cannot hold the live data of a `hold_live` request";

/// A virtual clock behind a type of its own: the engine holds live data only on a clock that is
/// not a `VirtualClock`, the clock of a backtest.
#[derive(Debug)]
pub(super) struct LiveStandIn(pub(super) VirtualClock);

impl Clock for LiveStandIn {
    fn timestamp_ns(&self) -> UnixNanos {
        self.0.timestamp_ns()
    }

    fn timestamp_us(&self) -> u64 {
        self.0.timestamp_us()
    }

    fn timestamp_ms(&self) -> u64 {
        self.0.timestamp_ms()
    }

    fn timestamp(&self) -> f64 {
        self.0.timestamp()
    }

    fn timer_names(&self) -> Vec<&str> {
        self.0.timer_names()
    }

    fn timer_count(&self) -> usize {
        self.0.timer_count()
    }

    fn timer_exists(&self, name: &Ustr) -> bool {
        self.0.timer_exists(name)
    }

    fn register_default_handler(&mut self, callback: TimeEventCallback) {
        self.0.register_default_handler(callback);
    }

    fn cancel_default_handler(&mut self) {
        self.0.cancel_default_handler();
    }

    fn cancel_callbacks(&mut self) {
        self.0.cancel_callbacks();
    }

    fn set_time_alert_ns(
        &mut self,
        name: &str,
        alert_time_ns: UnixNanos,
        callback: Option<TimeEventCallback>,
        allow_past: Option<bool>,
    ) -> anyhow::Result<()> {
        self.0
            .set_time_alert_ns(name, alert_time_ns, callback, allow_past)
    }

    fn set_timer_ns(
        &mut self,
        name: &str,
        interval_ns: DurationNanos,
        start_time_ns: Option<UnixNanos>,
        stop_time_ns: Option<UnixNanos>,
        callback: Option<TimeEventCallback>,
        allow_past: Option<bool>,
        fire_immediately: Option<bool>,
    ) -> anyhow::Result<()> {
        self.0.set_timer_ns(
            name,
            interval_ns,
            start_time_ns,
            stop_time_ns,
            callback,
            allow_past,
            fire_immediately,
        )
    }

    fn set_timer_schedule(
        &mut self,
        name: &str,
        schedule: Arc<dyn TimerSchedule>,
        stop_time_ns: Option<UnixNanos>,
        callback: Option<TimeEventCallback>,
        allow_past: Option<bool>,
        fire_immediately: Option<bool>,
    ) -> anyhow::Result<()> {
        self.0.set_timer_schedule(
            name,
            schedule,
            stop_time_ns,
            callback,
            allow_past,
            fire_immediately,
        )
    }

    fn next_time_ns(&self, name: &str) -> Option<UnixNanos> {
        self.0.next_time_ns(name)
    }

    fn cancel_timer(&mut self, name: &str) {
        self.0.cancel_timer(name);
    }

    fn cancel_timers(&mut self) {
        self.0.cancel_timers();
    }

    fn reset(&mut self) {
        self.0.reset();
    }
}

/// An engine on a live stand-in clock at [`SENT`] (or on a virtual clock), with one client and
/// one instrument, and savers on that instrument's trades and quotes topics and on the bars
/// topic of [`Rig::minute`].
struct Rig {
    engine: DataEngine,
    clock: Rc<RefCell<LiveStandIn>>,
    cache: Rc<RefCell<Cache>>,
    instrument_id: InstrumentId,
    client_id: ClientId,
    minute: BarType,
    trades: TypedMessageSavingHandler<TradeTick>,
    quotes: TypedMessageSavingHandler<QuoteTick>,
    bars: TypedMessageSavingHandler<Bar>,
}

impl Rig {
    fn new(live: bool, client_id: ClientId) -> Self {
        let clock = Rc::new(RefCell::new(LiveStandIn(VirtualClock::new())));
        clock
            .borrow_mut()
            .0
            .advance_time(UnixNanos::from(SENT), true);
        let engine_clock: Rc<RefCell<dyn Clock>> = if live {
            Rc::clone(&clock) as Rc<RefCell<dyn Clock>>
        } else {
            data_engine_clock_at(SENT)
        };
        let cache = Rc::new(RefCell::new(Cache::default()));
        let instrument = equity_aapl();
        let instrument_id = instrument.id();
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::Equity(instrument))
            .unwrap();
        let mut engine = DataEngine::new(engine_clock, Rc::clone(&cache), None);
        register_mock_client(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            client_id,
            instrument_id.venue,
            None,
            &Rc::new(RefCell::new(Vec::new())),
            &mut engine,
        );

        let minute = BarType::from("AAPL.XNAS-1-MINUTE-LAST-INTERNAL");
        let (handler, trades) = get_typed_message_saving_handler::<TradeTick>(None);
        msgbus::subscribe_trades(
            switchboard::get_trades_topic(instrument_id).into(),
            handler,
            None,
        );
        let (handler, quotes) = get_typed_message_saving_handler::<QuoteTick>(None);
        msgbus::subscribe_quotes(
            switchboard::get_quotes_topic(instrument_id).into(),
            handler,
            None,
        );
        let (handler, bars) = get_typed_message_saving_handler::<Bar>(None);
        msgbus::subscribe_bars(switchboard::get_bars_topic(minute).into(), handler, None);

        Self {
            engine,
            clock,
            cache,
            instrument_id,
            client_id,
            minute,
            trades,
            quotes,
            bars,
        }
    }

    /// Sends a kept, interleaved trades request over `[OPEN + 240 s, SENT]` with `extra` params,
    /// and returns its ID and the saver of the envelopes it is answered with.
    fn request(
        &mut self,
        extra: &Value,
    ) -> (UUID4, TypedMessageSavingHandler<DataResponseEnvelope>) {
        let mut params = json!({
            "bar_types": [self.minute.to_string()],
            "interleave": true,
            "update_subscriptions": true,
        });
        for (key, value) in extra.as_object().unwrap() {
            params[key] = value.clone();
        }

        let request_id = UUID4::new();
        let (handler, saver) = get_typed_message_saving_handler::<DataResponseEnvelope>(None);
        msgbus::register_response_handler(&request_id, handler);
        let _ = self
            .engine
            .execute_request(RequestCommand::Trades(RequestTrades::new(
                self.instrument_id,
                Some(UnixNanos::from(OPEN + 240 * SECOND).to_datetime_utc()),
                Some(UnixNanos::from(SENT).to_datetime_utc()),
                None,
                Some(self.client_id),
                request_id,
                UnixNanos::default(),
                Some(params_from_json(params)),
            )));
        (request_id, saver)
    }

    /// Subscribes the request's minute bars, as a member does after its last request.
    fn subscribe_minute_bars(&mut self) {
        self.engine
            .execute(DataCommand::Subscribe(SubscribeCommand::Bars(
                SubscribeBars::new(
                    self.minute,
                    Some(self.client_id),
                    Some(self.instrument_id.venue),
                    UUID4::new(),
                    UnixNanos::default(),
                    None,
                    None,
                ),
            )));
    }

    fn live_trade(&mut self, trade_id: &str, second: u64) {
        let trade = make_trade(self.instrument_id, "100.00", 10, trade_id, at(second));
        self.engine.process_data(Data::Trade(trade));
    }

    fn live_quote(&mut self, second: u64) {
        let quote = make_quote(self.instrument_id, "99.99", "100.01", at(second));
        self.engine.process_data(Data::Quote(quote));
    }

    /// Answers `request_id` with `history`'s trades (named by their seconds after `OPEN`), its
    /// last trade's exchange time and, when clamped, the available end `E` in UNIX nanoseconds
    /// (its `end` then `E` minus 1 ns), at `now` seconds after `OPEN`.
    fn answer(
        &mut self,
        request_id: UUID4,
        history: &[(&str, u64)],
        last_trade_second: Option<u64>,
        available_end: Option<u64>,
        now: u64,
    ) {
        self.clock
            .borrow_mut()
            .0
            .advance_time(UnixNanos::from(at(now)), true);
        let mut params = json!({});
        if let Some(second) = last_trade_second {
            params[PARAMS_LAST_TRADE_EXCHANGE_TS] = json!(at(second));
        }
        let end = match available_end {
            Some(available_end) => {
                params[PARAMS_AVAILABLE_END] = json!(available_end);
                available_end - 1
            }
            None => SENT,
        };
        let trades: Vec<TradeTick> = history
            .iter()
            .map(|(id, second)| make_trade(self.instrument_id, "100.00", 10, id, at(*second)))
            .collect();
        self.engine.response_envelope(DataResponseEnvelope::new(
            DataResponse::Trades(TradesResponse::new(
                request_id,
                self.client_id,
                self.instrument_id,
                trades,
                Some(UnixNanos::from(OPEN + 240 * SECOND)),
                Some(UnixNanos::from(end)),
                UnixNanos::from(at(now)),
                Some(params_from_json(params)),
            )),
            true,
            None,
        ));
    }

    /// Moves the engine clock to `second` after `OPEN`, firing its timers.
    fn advance_to(&self, second: u64) {
        let events = self
            .clock
            .borrow_mut()
            .0
            .advance_time(UnixNanos::from(at(second)), true);
        let handlers = self.clock.borrow().0.match_handlers(events);
        for handler in handlers {
            handler.callback.call(handler.event);
        }
    }

    // Nothing live (a trade named `t…`, any quote) reached the cache, a topic or a builder
    fn assert_nothing_live_seen(&self) {
        let trades = self.cache.borrow().trades(&self.instrument_id);
        assert!(
            trades
                .unwrap_or_default()
                .iter()
                .all(|trade| !trade.trade_id.as_str().starts_with('t'))
        );
        assert!(self.cache.borrow().quote(&self.instrument_id).is_none());
        assert!(self.trades.get_messages().is_empty());
        assert!(self.quotes.get_messages().is_empty());
        assert!(self.bars.get_messages().is_empty());
    }
}

const fn at(second: u64) -> u64 {
    OPEN + second * SECOND
}

/// Each envelope as `T[ids]` (trades), `Q[seconds]` (quotes) or `B<close second>` (a bar), then
/// `*` when it carries the live tail's mark and `!` when it completes the request.
fn parts(saver: &TypedMessageSavingHandler<DataResponseEnvelope>) -> Vec<String> {
    let second = |ts: UnixNanos| (ts.as_u64() - OPEN) / SECOND;
    saver
        .get_messages()
        .iter()
        .map(|envelope| {
            let (body, params) = match envelope.response() {
                Some(DataResponse::Trades(r)) => {
                    let ids: Vec<String> = r.data.iter().map(|t| t.trade_id.to_string()).collect();
                    (format!("T[{}]", ids.join(",")), r.params.as_ref())
                }
                Some(DataResponse::Quotes(r)) => {
                    let ts: Vec<String> = r
                        .data
                        .iter()
                        .map(|q| second(q.ts_init).to_string())
                        .collect();
                    (format!("Q[{}]", ts.join(",")), r.params.as_ref())
                }
                Some(DataResponse::Bars(r)) => {
                    (format!("B{}", second(r.data[0].ts_init)), r.params.as_ref())
                }
                Some(other) => (other.kind().to_owned(), None),
                None => ("-".to_owned(), None),
            };
            let marked =
                params.is_some_and(|params| params.get_bool(PARAMS_LIVE_TAIL) == Some(true));
            format!(
                "{body}{}{}",
                if marked { "*" } else { "" },
                if envelope.completed() { "!" } else { "" },
            )
        })
        .collect()
}

fn failure(saver: &TypedMessageSavingHandler<DataResponseEnvelope>) -> Option<String> {
    saver
        .get_messages()
        .last()
        .and_then(|envelope| envelope.failure_reason().map(str::to_owned))
}

/// The engine holds the instrument's live trades and quotes from the request on: no cache,
/// topic or builder sees them. The answer's last trade (exchange time 290 s) overlaps the first
/// held trade (289 s), so it is admitted: the held trade at or before 290 s is cut, no quote is,
/// and after one part with no records that carries the mark and does not complete the request,
/// the rest follows in arrival order, each part marked, its bars built in historical mode (none
/// published). The kept builder closes the minute due at 360 s, after the last held record and
/// before the engine clock's 400 s, before it is taken over; its first live bar closes at 420 s
/// on the engine clock with only the live trade after the answer.
#[rstest]
fn test_overlapping_answer_delivers_the_cut_live_tail_then_goes_live(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let mut rig = Rig::new(true, client_id);
    let (request_id, saver) = rig.request(&json!({ "hold_live": true }));
    rig.subscribe_minute_bars();

    rig.live_quote(285);
    rig.live_trade("t0", 289);
    rig.live_quote(291);
    rig.live_trade("t1", 295);
    rig.live_trade("t2", 350);
    rig.live_quote(352);
    rig.assert_nothing_live_seen();

    rig.answer(
        request_id,
        &[("h0", 250), ("h1", 290)],
        Some(290),
        None,
        400,
    );

    assert_eq!(
        parts(&saver),
        [
            "T[h0,h1]",
            "T[]*",
            "Q[285,291]*",
            "T[t1]*",
            "B300*",
            "T[t2]*",
            "Q[352]*",
            "B360*",
            "T[]*!",
        ],
    );
    assert!(failure(&saver).is_none());
    assert!(rig.bars.get_messages().is_empty());
    let cached: Vec<String> = rig
        .cache
        .borrow()
        .trades(&rig.instrument_id)
        .unwrap_or_default()
        .iter()
        .map(|trade| trade.trade_id.to_string())
        .collect();
    assert!(!cached.contains(&"t0".to_owned()));
    assert!(cached.contains(&"t2".to_owned()));

    rig.live_trade("t3", 405);
    rig.advance_to(420);

    assert_eq!(rig.trades.get_messages().len(), 1);
    let live_bars = rig.bars.get_messages();
    assert_eq!(live_bars.len(), 1);
    assert_eq!(live_bars[0].ts_event, UnixNanos::from(at(420)));
    assert_eq!(live_bars[0].volume, Quantity::from(10));
}

/// An answer whose last trade (exchange time 290 s) ends before the first held trade (295 s)
/// is refused: the request fails with one terminal naming why, the real end, the first held
/// trade and the held counts; nothing held is delivered or published, and live data flows again
/// at once.
#[rstest]
fn test_answer_short_of_the_first_held_trade_is_refused_and_drops_the_hold(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let mut rig = Rig::new(true, client_id);
    let (request_id, saver) = rig.request(&json!({ "hold_live": true }));

    rig.live_quote(294);
    rig.live_trade("t0", 295);
    rig.answer(request_id, &[("h1", 290)], Some(290), None, 400);

    assert_eq!(parts(&saver), ["T[h1]!"]);
    assert_eq!(
        failure(&saver).unwrap(),
        format!(
            "{REFUSED}: its answer does not reach the live data of AAPL.XNAS: its last trade is \
             before the first held trade (real end {SENT}, available end none, last trade's \
             exchange time {}, first held trade {}, close none; held 1 trades and 1 quotes)",
            at(290),
            at(295),
        ),
    );
    rig.assert_nothing_live_seen();

    rig.live_trade("t1", 401);
    assert_eq!(rig.trades.get_messages().len(), 1);
}

/// With no trade held (a closed session: the venue closed at 280 s, before the request), an
/// answer is admitted when the request gave the venue's close and the answer was not clamped or
/// its available end `E`, which the source excludes, is at or after the close (`E` at the close
/// holds every trade before it); the held quote follows the mark, after the bar due before it.
/// A clamped answer whose `E` is short of the close, by 1 ns included, is refused, and so is any
/// answer of an open session (no close given).
#[rstest]
#[case::clamped_past_the_close(Some(280), Some(at(290)), None)]
#[case::clamped_at_the_close(Some(280), Some(at(280)), None)]
#[case::not_clamped(Some(280), None, None)]
#[case::clamped_one_ns_short_of_the_close(
    Some(280),
    Some(at(280) - 1),
    Some("no trade is held and its available end is before the venue's close")
)]
#[case::open_session(None, None, Some("no trade is held and no venue close was given"))]
fn test_answer_with_no_trade_held_is_admitted_only_through_the_venues_close(
    #[case] close_second: Option<u64>,
    #[case] available_end: Option<u64>,
    #[case] refusal: Option<&str>,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let mut rig = Rig::new(true, client_id);
    let mut extra = json!({ "hold_live": true });
    if let Some(second) = close_second {
        extra["hold_live_close"] = json!(at(second));
    }
    let (request_id, saver) = rig.request(&extra);

    rig.live_quote(340);
    rig.answer(request_id, &[("h1", 270)], Some(270), available_end, 345);

    match refusal {
        None => {
            assert_eq!(
                parts(&saver),
                ["T[h1]", "T[]*", "B300*", "Q[340]*", "T[]*!"]
            );
            assert!(failure(&saver).is_none());
        }
        Some(why) => {
            assert_eq!(parts(&saver), ["T[h1]!"]);
            let reason = failure(&saver).unwrap();
            assert!(reason.starts_with(&format!("{REFUSED}: ")), "{reason}");
            assert!(reason.contains(why), "{reason}");
            assert!(reason.contains("held 0 trades and 1 quotes"), "{reason}");
            rig.assert_nothing_live_seen();
        }
    }
}

/// A request that fails drops what it held: its one terminal carries its own reason, and live
/// data flows again.
#[rstest]
fn test_failed_request_drops_its_hold(stub_msgbus: Rc<RefCell<MessageBus>>, client_id: ClientId) {
    let _ = stub_msgbus;
    let mut rig = Rig::new(true, client_id);
    let (request_id, saver) = rig.request(&json!({ "hold_live": true }));

    rig.live_trade("t0", 301);
    rig.engine.request_failed(DataRequestFailed {
        request_id,
        reason: "source interrupted".to_owned(),
        response: None,
    });

    assert_eq!(parts(&saver), ["-!"]);
    assert_eq!(failure(&saver).as_deref(), Some("source interrupted"));
    rig.assert_nothing_live_seen();

    rig.live_trade("t1", 302);
    assert_eq!(rig.trades.get_messages().len(), 1);
}

/// The engine refuses a `hold_live` request before dispatching anything, with one terminal
/// naming the reason: a second hold of an instrument, an instrument the engine already
/// subscribes live, a virtual clock, a request that is not kept and interleaved, and malformed
/// values. The first hold is untouched by a refused second.
#[rstest]
#[case::second_hold("second")]
#[case::live_subscription("subscribed")]
#[case::virtual_clock("virtual")]
#[case::not_interleaved("not_interleaved")]
#[case::not_a_boolean("not_a_boolean")]
#[case::malformed_close("malformed_close")]
fn test_hold_live_request_refused_before_dispatch(
    #[case] shape: &str,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let mut rig = Rig::new(shape != "virtual", client_id);
    let mut extra = json!({ "hold_live": true });
    match shape {
        "second" => {
            let _ = rig.request(&json!({ "hold_live": true }));
        }
        "subscribed" => rig
            .engine
            .execute(DataCommand::Subscribe(SubscribeCommand::Trades(
                SubscribeTrades::new(
                    rig.instrument_id,
                    Some(client_id),
                    Some(rig.instrument_id.venue),
                    UUID4::new(),
                    UnixNanos::default(),
                    None,
                    None,
                ),
            ))),
        "not_interleaved" => extra["interleave"] = json!(false),
        "not_a_boolean" => extra["hold_live"] = json!("yes"),
        "malformed_close" => extra["hold_live_close"] = json!("17:00"),
        _ => {}
    }

    let (_, saver) = rig.request(&extra);

    assert_eq!(parts(&saver), ["-!"]);
    let reason = failure(&saver).unwrap();
    let expected = match shape {
        "second" => "the live data of AAPL.XNAS is held already, for the request",
        "subscribed" => "the engine already has a live trades or quotes subscription of AAPL.XNAS",
        "virtual" => "the engine runs on a virtual clock",
        "not_interleaved" => "only a trades request that sets `interleave`, `bar_types` and",
        "not_a_boolean" => "`hold_live` must be a boolean",
        _ => "`hold_live_close` must be UNIX nanoseconds",
    };
    assert!(
        reason.starts_with(&format!("{REFUSED}: {expected}")),
        "{reason}"
    );

    // A second hold leaves the first holding; any other refusal holds nothing
    rig.live_trade("t0", 301);
    assert_eq!(
        rig.trades.get_messages().len(),
        usize::from(shape != "second")
    );
}

/// An engine as [`Rig`]'s behind a shared handle, its message bus handlers registered so it can
/// set the alerts a request that names `hold_live_deadline_ms` waits with, and the commands its
/// client receives recorded.
struct WaitingRig {
    engine: Rc<RefCell<DataEngine>>,
    clock: Rc<RefCell<LiveStandIn>>,
    instrument_id: InstrumentId,
    client_id: ClientId,
    minute: BarType,
    recorder: Rc<RefCell<Vec<DataCommand>>>,
    trades: TypedMessageSavingHandler<TradeTick>,
    bars: TypedMessageSavingHandler<Bar>,
}

impl WaitingRig {
    fn new(client_id: ClientId) -> Self {
        let clock = Rc::new(RefCell::new(LiveStandIn(VirtualClock::new())));
        clock
            .borrow_mut()
            .0
            .advance_time(UnixNanos::from(SENT), true);
        let cache = Rc::new(RefCell::new(Cache::default()));
        let instrument = equity_aapl();
        let instrument_id = instrument.id();
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::Equity(instrument))
            .unwrap();
        let engine = Rc::new(RefCell::new(DataEngine::new(
            Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
            Rc::clone(&cache),
            None,
        )));
        DataEngine::register_msgbus_handlers(&engine);
        let recorder = Rc::new(RefCell::new(Vec::new()));
        register_mock_client(
            Rc::new(RefCell::new(VirtualClock::new())),
            cache,
            client_id,
            instrument_id.venue,
            None,
            &recorder,
            &mut engine.borrow_mut(),
        );

        let minute = BarType::from("AAPL.XNAS-1-MINUTE-LAST-INTERNAL");
        let (handler, trades) = get_typed_message_saving_handler::<TradeTick>(None);
        msgbus::subscribe_trades(
            switchboard::get_trades_topic(instrument_id).into(),
            handler,
            None,
        );
        let (handler, bars) = get_typed_message_saving_handler::<Bar>(None);
        msgbus::subscribe_bars(switchboard::get_bars_topic(minute).into(), handler, None);

        Self {
            engine,
            clock,
            instrument_id,
            client_id,
            minute,
            recorder,
            trades,
            bars,
        }
    }

    /// Sends a kept, interleaved `hold_live` trades request over `[OPEN + 240 s, SENT]` with
    /// `extra` params, and returns its ID and the saver of the envelopes it is answered with.
    fn request(&self, extra: &Value) -> (UUID4, TypedMessageSavingHandler<DataResponseEnvelope>) {
        let mut params = json!({
            "bar_types": [self.minute.to_string()],
            "interleave": true,
            "update_subscriptions": true,
            "hold_live": true,
        });
        for (key, value) in extra.as_object().unwrap() {
            params[key] = value.clone();
        }

        let request_id = UUID4::new();
        let (handler, saver) = get_typed_message_saving_handler::<DataResponseEnvelope>(None);
        msgbus::register_response_handler(&request_id, handler);
        let _ = self
            .engine
            .borrow_mut()
            .execute_request(RequestCommand::Trades(RequestTrades::new(
                self.instrument_id,
                Some(UnixNanos::from(OPEN + 240 * SECOND).to_datetime_utc()),
                Some(UnixNanos::from(SENT).to_datetime_utc()),
                None,
                Some(self.client_id),
                request_id,
                UnixNanos::default(),
                Some(params_from_json(params)),
            )));
        (request_id, saver)
    }

    fn subscribe_minute_bars(&self) {
        self.engine
            .borrow_mut()
            .execute(DataCommand::Subscribe(SubscribeCommand::Bars(
                SubscribeBars::new(
                    self.minute,
                    Some(self.client_id),
                    Some(self.instrument_id.venue),
                    UUID4::new(),
                    UnixNanos::default(),
                    None,
                    None,
                ),
            )));
    }

    fn live_trade(&self, trade_id: &str, second: u64) {
        self.live_trade_of(trade_id, second, 10);
    }

    fn live_trade_of(&self, trade_id: &str, second: u64, size: u64) {
        self.live_trade_at(trade_id, second, size, "100.00");
    }

    fn live_trade_at(&self, trade_id: &str, second: u64, size: u64, price: &str) {
        let trade = make_trade(self.instrument_id, price, size, trade_id, at(second));
        self.engine.borrow_mut().process_data(Data::Trade(trade));
    }

    fn live_quote(&self, second: u64) {
        let quote = make_quote(self.instrument_id, "99.99", "100.01", at(second));
        self.engine.borrow_mut().process_data(Data::Quote(quote));
    }

    /// Moves the engine clock to `second` after `OPEN`, firing its timers and alerts.
    fn advance_to(&self, second: u64) {
        let events = self
            .clock
            .borrow_mut()
            .0
            .advance_time(UnixNanos::from(at(second)), true);
        let handlers = self.clock.borrow().0.match_handlers(events);
        for handler in handlers {
            handler.callback.call(handler.event);
        }
    }

    /// The trades requests the client was sent: each one's ID and `end`.
    fn client_requests(&self) -> Vec<(UUID4, Option<UnixNanos>)> {
        self.recorder
            .borrow()
            .iter()
            .filter_map(|command| match command {
                DataCommand::Request(RequestCommand::Trades(cmd)) => Some((
                    cmd.request_id,
                    cmd.end
                        .map(|end| UnixNanos::from(u64::try_from(end.as_nanosecond()).unwrap())),
                )),
                _ => None,
            })
            .collect()
    }

    /// Answers `request_id` as its client would through `end` (seconds after `OPEN`) with
    /// `history`'s trades and its last trade's exchange time, at `now`.
    fn answer(
        &self,
        request_id: UUID4,
        history: &[(&str, u64)],
        last_trade_second: u64,
        end: u64,
        now: u64,
    ) {
        let history: Vec<(&str, u64, u64)> = history
            .iter()
            .map(|&(id, second)| (id, second, 10))
            .collect();
        self.answer_sized(request_id, &history, last_trade_second, end, now);
    }

    /// As [`Self::answer`], each trade of `history` with its size.
    fn answer_sized(
        &self,
        request_id: UUID4,
        history: &[(&str, u64, u64)],
        last_trade_second: u64,
        end: u64,
        now: u64,
    ) {
        self.advance_to(now);
        let trades: Vec<TradeTick> = history
            .iter()
            .map(|&(id, second, size)| {
                make_trade(self.instrument_id, "100.00", size, id, at(second))
            })
            .collect();
        self.engine
            .borrow_mut()
            .response_envelope(DataResponseEnvelope::new(
                DataResponse::Trades(TradesResponse::new(
                    request_id,
                    self.client_id,
                    self.instrument_id,
                    trades,
                    Some(UnixNanos::from(OPEN + 240 * SECOND)),
                    Some(UnixNanos::from(at(end))),
                    UnixNanos::from(at(now)),
                    Some(params_from_json(
                        json!({ PARAMS_LAST_TRADE_EXCHANGE_TS: at(last_trade_second) }),
                    )),
                )),
                true,
                None,
            ));
    }

    fn resume_alerts(&self) -> Vec<String> {
        self.clock
            .borrow()
            .timer_names()
            .into_iter()
            .filter(|name| name.starts_with("live-hold-resume:"))
            .map(str::to_owned)
            .collect()
    }
}

/// The planned end the first envelope carries, when it is a payload-free trades part that does
/// not complete the request.
fn planned_end(saver: &TypedMessageSavingHandler<DataResponseEnvelope>) -> Option<u64> {
    let envelopes = saver.get_messages();
    let first = envelopes.first()?;
    match first.response() {
        Some(DataResponse::Trades(r)) if r.data.is_empty() && !first.completed() => {
            r.params.as_ref()?.get_u64(PARAMS_PLANNED_END)
        }
        _ => None,
    }
}

/// A request that names `hold_live_deadline_ms` waits: nothing goes to its client or its
/// requester while only a quote is held, nor at its first held trade (309 s), nor at a second
/// (310 s), which sets no second alert. A minute bar subscription made meanwhile is deferred
/// behind it. One second after the first trade (310 s) the request goes to its client with the
/// same ID and its `end` the engine clock's time; its requester first gets one payload-free part
/// carrying that end that does not complete it. A trade held after that (311 s) stays held. The
/// client's answer through the new end holds the first held trade (exchange time 309 s), so it is
/// admitted: the cut drops that trade and keeps the later ones in arrival order. After the
/// terminal part the deferred subscription's builder takes over on the engine clock: it
/// publishes the minute the tail left forming (360 s: h1, t1 and t2), then a bar at 420 s with
/// only the live trade after the answer.
#[rstest]
fn test_waiting_request_is_planned_one_second_after_its_first_held_trade(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let rig = WaitingRig::new(client_id);
    let (request_id, saver) = rig.request(&json!({ "hold_live_deadline_ms": 60_000 }));
    rig.subscribe_minute_bars();

    rig.advance_to(305);
    rig.live_quote(305);
    rig.advance_to(309);
    rig.live_trade("t0", 309);
    assert_eq!(rig.resume_alerts().len(), 1);
    rig.live_trade("t1", 310);
    assert_eq!(rig.resume_alerts().len(), 1);
    assert!(rig.client_requests().is_empty());
    assert!(saver.get_messages().is_empty());

    rig.advance_to(310);

    assert_eq!(
        rig.client_requests(),
        [(request_id, Some(UnixNanos::from(at(310))))]
    );
    assert_eq!(planned_end(&saver), Some(at(310)));
    assert_eq!(parts(&saver), ["T[]"]);
    assert!(rig.resume_alerts().is_empty());

    rig.advance_to(311);
    rig.live_trade("t2", 311);
    rig.answer(request_id, &[("h0", 250), ("h1", 309)], 309, 310, 315);

    assert_eq!(
        parts(&saver),
        [
            "T[]",
            "T[h0]",
            "B300",
            "T[h1]",
            "T[]*",
            "Q[305]*",
            "T[t1,t2]*",
            "T[]*!",
        ],
    );
    assert!(failure(&saver).is_none());
    assert_eq!(rig.client_requests().len(), 1);
    assert!(rig.trades.get_messages().is_empty());
    assert!(rig.bars.get_messages().is_empty());

    rig.advance_to(360);
    rig.live_trade("t3", 405);
    rig.advance_to(420);

    assert_eq!(rig.trades.get_messages().len(), 1);
    let live_bars: Vec<(UnixNanos, Quantity)> = rig
        .bars
        .get_messages()
        .iter()
        .map(|bar| (bar.ts_event, bar.volume))
        .collect();
    assert_eq!(
        live_bars,
        [
            (UnixNanos::from(at(360)), Quantity::from(30)),
            (UnixNanos::from(at(420)), Quantity::from(10)),
        ],
    );
}

/// With no trade held by its deadline (a quote does not count), the waiting request fails with
/// one terminal naming the deadline and the held counts; nothing went to its client. Its hold is
/// dropped (live trades flow again) and its builder released: a minute bar subscription, made
/// while it waited (deferred) or after, builds its first live bar from live trades.
#[rstest]
#[case::subscribed_while_waiting(true)]
#[case::subscribed_after(false)]
fn test_waiting_request_with_no_trade_by_its_deadline_fails_and_releases_its_builders(
    #[case] subscribed_while_waiting: bool,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let rig = WaitingRig::new(client_id);
    let (_, saver) = rig.request(&json!({ "hold_live_deadline_ms": 50_000 }));
    if subscribed_while_waiting {
        rig.subscribe_minute_bars();
    }

    rig.advance_to(310);
    rig.live_quote(310);
    rig.advance_to(349);
    assert!(saver.get_messages().is_empty());

    rig.advance_to(350);

    assert_eq!(parts(&saver), ["-!"]);
    assert_eq!(
        failure(&saver).unwrap(),
        format!(
            "{REFUSED}: no live trade of AAPL.XNAS was held within 50000 ms (held 0 trades and 1 \
             quotes)"
        ),
    );
    assert!(rig.client_requests().is_empty());

    if !subscribed_while_waiting {
        rig.subscribe_minute_bars();
    }
    rig.advance_to(361);
    rig.live_trade("t0", 361);
    rig.advance_to(420);

    assert_eq!(rig.trades.get_messages().len(), 1);
    let live_bars = rig.bars.get_messages();
    assert_eq!(live_bars.len(), 1);
    assert_eq!(live_bars[0].ts_event, UnixNanos::from(at(420)));
    assert_eq!(live_bars[0].volume, Quantity::from(10));
}

/// A `hold_live` request with `hold_live_close` and no deadline goes to its client at once, as
/// before.
#[rstest]
fn test_closed_session_request_is_planned_at_once(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let rig = WaitingRig::new(client_id);
    let (request_id, saver) = rig.request(&json!({ "hold_live_close": at(280) }));

    assert_eq!(
        rig.client_requests(),
        [(request_id, Some(UnixNanos::from(SENT)))]
    );
    assert!(saver.get_messages().is_empty());
}

/// The engine refuses a request whose `hold_live_deadline_ms` is not a positive integer, or is
/// named with `hold_live_close`, before dispatching anything, and one it cannot set the alerts
/// of (its message bus handlers not registered); each with one terminal naming the reason and
/// nothing held after it.
#[rstest]
#[case::zero(json!(0), false, true, "`hold_live_deadline_ms` must be a positive integer of milliseconds")]
#[case::negative(json!(-5), false, true, "`hold_live_deadline_ms` must be a positive integer of milliseconds")]
#[case::fraction(json!(1.5), false, true, "`hold_live_deadline_ms` must be a positive integer of milliseconds")]
#[case::text(json!("60000"), false, true, "`hold_live_deadline_ms` must be a positive integer of milliseconds")]
#[case::with_close(json!(60_000), true, true, "`hold_live_deadline_ms` waits for a live trade of an open session, so it cannot be named with `hold_live_close`")]
#[case::no_alerts(json!(60_000), false, false, "the engine cannot set the alerts a request with `hold_live_deadline_ms` waits with")]
fn test_waiting_request_refused_before_dispatch(
    #[case] deadline: Value,
    #[case] close: bool,
    #[case] registered: bool,
    #[case] expected: &str,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let mut extra = json!({ "hold_live": true, "hold_live_deadline_ms": deadline });
    if close {
        extra["hold_live_close"] = json!(at(280));
    }

    let saver = if registered {
        let rig = WaitingRig::new(client_id);
        let (_, saver) = rig.request(&extra);
        rig.live_trade("t0", 301);
        assert_eq!(rig.trades.get_messages().len(), 1);
        assert!(rig.client_requests().is_empty());
        saver
    } else {
        let mut rig = Rig::new(true, client_id);
        let (_, saver) = rig.request(&extra);
        rig.live_trade("t0", 301);
        assert_eq!(rig.trades.get_messages().len(), 1);
        saver
    };

    assert_eq!(parts(&saver), ["-!"]);
    let reason = failure(&saver).unwrap();
    assert!(
        reason.starts_with(&format!("{REFUSED}: {expected}")),
        "{reason}"
    );
}

/// A waiting request's seam, logged as one line when its tail is delivered: the answer's last
/// trade (exchange time 310 s) and the first held trade (309 s); the cut drops the two held
/// trades at or before 310 s (a venue's grouped fills, 30 at 309 s and 20 at 310 s) and keeps
/// the one after (311 s); the held quote is delivered; over 309 s through 310 s the answer's
/// three trades (10 and 20 at 309 s, 20 at 310 s) against the two dropped: the counts differ,
/// the summed sizes agree. Without the exchange's time on the answer's trades (no
/// `ts_event_source`) its side reads so. Neither the planned-end part nor the tail's mark warns
/// of an empty response.
#[rstest]
#[case::exchange_times(true)]
#[case::receive_times(false)]
fn test_waiting_request_logs_its_seam(
    #[case] exchange_times: bool,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    capture_engine_logs();
    let rig = WaitingRig::new(client_id);
    let mut extra = json!({ "hold_live_deadline_ms": 60_000 });
    if exchange_times {
        extra["ts_event_source"] = json!("exchange");
    }
    let (request_id, saver) = rig.request(&extra);

    rig.advance_to(305);
    rig.live_quote(305);
    rig.advance_to(309);
    rig.live_trade_of("g0", 309, 30);
    rig.live_trade_of("g1", 310, 20);
    rig.advance_to(310);
    rig.advance_to(311);
    rig.live_trade_of("t2", 311, 10);
    rig.answer_sized(
        request_id,
        &[
            ("h0", 250, 10),
            ("a1", 309, 10),
            ("a2", 309, 20),
            ("a3", 310, 20),
        ],
        310,
        310,
        315,
    );

    assert_eq!(planned_end(&saver), Some(at(310)));
    assert!(failure(&saver).is_none());
    let logs = take_engine_logs();
    let seam: Vec<&str> = logs
        .iter()
        .filter(|(_, line)| line.starts_with("Live tail seam of"))
        .map(|(_, line)| line.as_str())
        .collect();
    let answer = if exchange_times {
        "3 trades of size 50"
    } else {
        "exchange times not available"
    };
    assert_eq!(
        seam,
        [format!(
            "Live tail seam of AAPL.XNAS for the request {request_id}: answer's last trade \
             (exchange time) {}, first held trade {}; the cut dropped 2 held trades and kept 1, \
             the first kept {}; 1 held quotes delivered; overlap {} through {}: answer {answer}, \
             dropped 2 trades of size 50",
            at(310),
            at(309),
            at(311),
            at(309),
            at(310),
        )],
    );
    assert!(
        !logs
            .iter()
            .any(|(level, line)| *level == Level::Warn && line.starts_with("Received empty")),
        "{logs:?}",
    );
}

/// A waiting request's seam compared by key, logged as one more line: over 309 s through 310 s,
/// the answer's three trades at 100.00 (10 and 20 at 309 s, 20 at 310 s) against the held trades
/// the cut dropped, each key's sizes summed. Two grouped held trades (30 at 309 s, 20 at 310 s)
/// match both keys; with the held trade at 310 s missing, that key is only in the answer; with
/// it at another price, the keys are equal by time and differ by time and price. The held size
/// at the answer's last trade (310 s) counts every held trade there. Without the exchange's time
/// on the answer's trades the line says so and gives no counts.
#[rstest]
#[case::grouped(
    true,
    Some("100.00"),
    "by exchange time and price, keys equal 2, of a different size 0, only in the answer 0, \
     only in the held 0; at the answer's last trade, the answer's size 20 and the held size 20; \
     by exchange time alone, keys equal 2, of a different size 0, only in the answer 0, \
     only in the held 0"
)]
#[case::missing_held(
    true,
    None,
    "by exchange time and price, keys equal 1, of a different size 0, only in the answer 1, \
     only in the held 0; at the answer's last trade, the answer's size 20 and the held size 0; \
     by exchange time alone, keys equal 1, of a different size 0, only in the answer 1, \
     only in the held 0"
)]
#[case::other_price(
    true,
    Some("100.25"),
    "by exchange time and price, keys equal 1, of a different size 0, only in the answer 1, \
     only in the held 1; at the answer's last trade, the answer's size 20 and the held size 20; \
     by exchange time alone, keys equal 2, of a different size 0, only in the answer 0, \
     only in the held 0"
)]
#[case::receive_times(false, Some("100.00"), "the answer's trades carry no exchange time")]
fn test_waiting_request_logs_its_seam_keys(
    #[case] exchange_times: bool,
    #[case] held_at_310: Option<&str>,
    #[case] expected: &str,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    capture_engine_logs();
    let rig = WaitingRig::new(client_id);
    let mut extra = json!({ "hold_live_deadline_ms": 60_000 });
    if exchange_times {
        extra["ts_event_source"] = json!("exchange");
    }
    let (request_id, saver) = rig.request(&extra);

    rig.advance_to(309);
    rig.live_trade_of("g0", 309, 30);
    if let Some(price) = held_at_310 {
        rig.live_trade_at("g1", 310, 20, price);
    }
    rig.advance_to(310);
    rig.advance_to(311);
    rig.live_trade_of("t2", 311, 10);
    rig.answer_sized(
        request_id,
        &[
            ("h0", 250, 10),
            ("a1", 309, 10),
            ("a2", 309, 20),
            ("a3", 310, 20),
        ],
        310,
        310,
        315,
    );

    assert!(failure(&saver).is_none());
    let lines: Vec<String> = take_engine_logs()
        .into_iter()
        .filter(|(level, line)| *level == Level::Info && line.starts_with("Live tail seam keys"))
        .map(|(_, line)| line)
        .collect();
    assert_eq!(
        lines,
        [format!(
            "Live tail seam keys of AAPL.XNAS for the request {request_id}: overlap {} through \
             {}: {expected}",
            at(309),
            at(310),
        )],
    );
}

/// An empty answer to an ordinary trades request still warns.
#[rstest]
fn test_ordinary_empty_trades_answer_warns(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    capture_engine_logs();
    let rig = WaitingRig::new(client_id);
    let request_id = UUID4::new();
    rig.engine
        .borrow_mut()
        .execute_request(RequestCommand::Trades(RequestTrades::new(
            rig.instrument_id,
            None,
            None,
            None,
            Some(rig.client_id),
            request_id,
            UnixNanos::default(),
            None,
        )))
        .unwrap();
    rig.engine
        .borrow_mut()
        .response_envelope(DataResponseEnvelope::new(
            DataResponse::Trades(TradesResponse::new(
                request_id,
                rig.client_id,
                rig.instrument_id,
                Vec::new(),
                None,
                None,
                UnixNanos::default(),
                None,
            )),
            true,
            None,
        ));

    let logs = take_engine_logs();
    assert!(
        logs.iter().any(|(level, line)| *level == Level::Warn
            && line.starts_with("Received empty TradeTick response for")
            && line.ends_with(&request_id.to_string())),
        "{logs:?}",
    );
}
