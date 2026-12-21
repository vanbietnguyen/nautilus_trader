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
    actor::{
        self, DataActor, DataActorConfig, DataActorCore,
        data_actor::deliver,
        registry::{deregister_actor, register_actor},
    },
    component::Component,
    messages::data::{PARAMS_AVAILABLE_END, PARAMS_LAST_TRADE_EXCHANGE_TS, PARAMS_LIVE_TAIL},
    nautilus_actor,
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
    engine: Rc<RefCell<DataEngine>>,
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

        let engine = Rc::new(RefCell::new(engine));
        DataEngine::register_msgbus_handlers(&engine);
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
        let (handler, saver) = get_typed_message_saving_handler::<DataResponseEnvelope>(None);
        (self.request_with(extra, handler), saver)
    }

    fn request_with(
        &mut self,
        extra: &Value,
        handler: TypedHandler<DataResponseEnvelope>,
    ) -> UUID4 {
        let mut params = json!({
            "bar_types": [self.minute.to_string()],
            "interleave": true,
            "update_subscriptions": true,
        });
        for (key, value) in extra.as_object().unwrap() {
            params[key] = value.clone();
        }

        let request_id = UUID4::new();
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
        request_id
    }

    /// Subscribes the request's minute bars, as a member does after its last request.
    fn subscribe_minute_bars(&mut self) {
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

    fn live_trade(&mut self, trade_id: &str, second: u64) {
        let trade = make_trade(self.instrument_id, "100.00", 10, trade_id, at(second));
        self.engine.borrow_mut().process_data(Data::Trade(trade));
    }

    fn live_quote(&mut self, second: u64) {
        let quote = make_quote(self.instrument_id, "99.99", "100.01", at(second));
        self.engine.borrow_mut().process_data(Data::Quote(quote));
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
        self.engine
            .borrow_mut()
            .response_envelope(DataResponseEnvelope::new(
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

/// A `hold_live` request that aggregates no bars (an empty `bar_types`) holds and delivers its
/// live tail as one that does: the held records after the answer's last trade, in arrival
/// order, each part marked, then live trades flow again.
#[rstest]
fn test_barless_hold_delivers_the_cut_live_tail_then_goes_live(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let mut rig = Rig::new(true, client_id);
    let (request_id, saver) = rig.request(&json!({ "hold_live": true, "bar_types": [] }));

    rig.live_quote(285);
    rig.live_trade("t0", 289);
    rig.live_trade("t1", 295);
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
        ["T[h0,h1]", "T[]*", "Q[285]*", "T[t1]*", "Q[352]*", "T[]*!"],
    );
    assert!(failure(&saver).is_none());

    rig.live_trade("t2", 405);

    let live: Vec<String> = rig
        .trades
        .get_messages()
        .iter()
        .map(|trade| trade.trade_id.to_string())
        .collect();
    assert_eq!(live, ["t2"]);
}

#[derive(Debug)]
struct TailObserver {
    core: DataActorCore,
    seen: Rc<RefCell<Vec<String>>>,
}

nautilus_actor!(TailObserver);
impl DataActor for TailObserver {}

impl TailObserver {
    fn history(&mut self, part: &DataResponseEnvelope) {
        assert!(part.failure_reason().is_none());
        let mut seen = self.seen.borrow_mut();
        if let Some(DataResponse::Trades(response)) = part.response() {
            seen.extend(response.data.iter().map(|tick| tick.trade_id.to_string()));
        }
        if matches!(part.response(), Some(DataResponse::Quotes(_))) {
            seen.push("quote".to_owned());
        }
        if part.completed() {
            seen.push("terminal".to_string());
        }
    }

    fn live(&mut self, trade: &TradeTick) {
        self.seen.borrow_mut().push(trade.trade_id.to_string());
    }
}

/// A runner can poll the next trade between callback batches. The bar builder has taken over
/// before that trade arrives and the actor sees it after the terminal, even with a drain budget of one.
#[rstest]
#[case::one_turn(0)]
#[case::pressure(530_000)]
fn test_queued_tail_precedes_the_first_live_trade(
    #[case] pairs: usize,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let mut rig = Rig::new(true, client_id);
    let seen = Rc::new(RefCell::new(Vec::new()));
    let mut observer = TailObserver {
        core: DataActorCore::new(DataActorConfig::default()),
        seen: Rc::clone(&seen),
    };
    observer
        .register(
            TraderId::test_default(),
            rig.clock.clone(),
            Rc::clone(&rig.cache),
        )
        .unwrap();
    observer.start().unwrap();
    let id = observer.actor_id().inner();
    register_actor(observer);
    let _scope = actor::QueuedCallbackScope::enter();
    let handler = TypedHandler::from(move |part: &DataResponseEnvelope| {
        assert!(deliver(id, part, TailObserver::history));
    });
    let request = rig.request_with(&json!({"hold_live": true}), handler);
    rig.subscribe_minute_bars();
    msgbus::subscribe_trades(
        switchboard::get_trades_topic(rig.instrument_id).into(),
        TypedHandler::from(move |trade: &TradeTick| {
            assert!(deliver(id, trade, TailObserver::live))
        }),
        None,
    );
    rig.live_trade("overlap", 289);
    // More alternating runs than the dispatcher permits in one chain. Yield between
    // batches, including while an arriving trade still belongs to the hold.
    for _ in 0..pairs {
        rig.live_quote(340);
        rig.live_trade("held", 340);
    }
    rig.live_trade("tail", 350);
    rig.answer(request, &[("history", 290)], Some(290), None, 400);
    assert!(seen.borrow().is_empty());
    assert!(actor::drain_callbacks(1).unwrap());
    assert_eq!(&*seen.borrow(), &["history"]);
    if pairs != 0 {
        rig.live_trade("during", 355);
        assert!(rig.trades.get_messages().is_empty());
        while actor::drain_callbacks(128).unwrap() {}
        let mut seen = seen.borrow_mut();
        assert_eq!(seen.len(), 2 * pairs + 4);
        assert!(
            seen[1..1 + 2 * pairs]
                .chunks_exact(2)
                .all(|pair| pair == ["quote", "held"])
        );
        assert_eq!(&seen[1 + 2 * pairs..], &["tail", "during", "terminal"]);
        seen.clear();
    }
    rig.live_trade("live", 405);
    rig.advance_to(420);
    while actor::drain_callbacks(1).unwrap() {}
    if pairs == 0 {
        assert_eq!(&*seen.borrow(), &["history", "tail", "terminal", "live"]);
    } else {
        assert_eq!(&*seen.borrow(), &["live"]);
    }
    assert!(actor::callback_failure().is_none());
    assert_eq!(rig.bars.get_messages().len(), 1);
    assert_eq!(rig.bars.get_messages()[0].volume, Quantity::from(10));
    deregister_actor(&id);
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
/// A clamped answer whose `E` is short of the close, by 1 ns included, is refused.
#[rstest]
#[case::clamped_past_the_close(Some(280), Some(at(290)), None)]
#[case::clamped_at_the_close(Some(280), Some(at(280)), None)]
#[case::not_clamped(Some(280), None, None)]
#[case::clamped_one_ns_short_of_the_close(
    Some(280),
    Some(at(280) - 1),
    Some("no trade is held and its available end is before the venue's close")
)]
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

/// In an open session whose answer's legs report no reach (`replay_end`; here its client answers
/// the request itself), the answer ends at the request's end (300 s) and is held to the overlap
/// rule however late a held trade was received: a held trade (305 s, received after that end)
/// after the answer's last trade (270 s) is refused; an answer reaching it (its last trade at
/// 305 s, its available end 310 s) is admitted and the held trade cut; with only a quote held it
/// is refused as with no trade held and no venue close. None is noted "no trade overlap".
#[rstest]
#[case::trade_after_the_last(
    Some(305),
    (270, None),
    Some("its last trade is before the first held trade")
)]
#[case::reaching_the_trade(Some(305), (305, Some(at(310))), None)]
#[case::quotes_only(None, (270, None), Some("no trade is held and no venue close was given"))]
fn test_open_session_answer_whose_legs_report_no_reach_is_held_to_the_overlap(
    #[case] trade_second: Option<u64>,
    #[case] (last_trade_second, available_end): (u64, Option<u64>),
    #[case] refusal: Option<&str>,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    capture_engine_logs();
    let mut rig = Rig::new(true, client_id);
    let (request_id, saver) = rig.request(&json!({ "hold_live": true }));

    rig.live_quote(290);
    if let Some(second) = trade_second {
        rig.live_trade("t0", second);
    }
    rig.answer(
        request_id,
        &[("h1", last_trade_second)],
        Some(last_trade_second),
        available_end,
        345,
    );

    let notes: Vec<String> = take_engine_logs()
        .into_iter()
        .filter(|(_, line)| line.contains("no trade overlap"))
        .map(|(_, line)| line)
        .collect();
    assert!(notes.is_empty(), "{notes:?}");
    match refusal {
        Some(why) => {
            assert_eq!(parts(&saver), ["T[h1]!"]);
            let reason = failure(&saver).unwrap();
            assert!(
                reason.starts_with(&format!(
                    "{REFUSED}: its answer does not reach the live data of AAPL.XNAS: {why}"
                )),
                "{reason}"
            );
            rig.assert_nothing_live_seen();
        }
        None => {
            assert!(failure(&saver).is_none());
            assert_eq!(parts(&saver), ["T[h1]", "T[]*", "Q[290]*", "T[]*!"]);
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
    rig.engine.borrow_mut().request_failed(DataRequestFailed {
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
        "subscribed" => {
            rig.engine
                .borrow_mut()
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
                )))
        }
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

/// An engine as [`Rig`]'s behind a shared handle, its message bus handlers registered, and the
/// commands its client receives recorded.
struct SharedRig {
    engine: Rc<RefCell<DataEngine>>,
    clock: Rc<RefCell<LiveStandIn>>,
    instrument_id: InstrumentId,
    client_id: ClientId,
    minute: BarType,
    recorder: Rc<RefCell<Vec<DataCommand>>>,
}

impl SharedRig {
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

        Self {
            engine,
            clock,
            instrument_id,
            client_id,
            minute: BarType::from("AAPL.XNAS-1-MINUTE-LAST-INTERNAL"),
            recorder,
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
    /// `history`'s trades, each with its size, and its last trade's exchange time, at `now`.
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

    /// Answers `request_id` as its client would through `end` with `history`'s trades, each with
    /// its second, size and price, and its last trade's exchange time, at `now`: in one part, or,
    /// with `last_part_empty`, the trades in a part that does not complete the request and then
    /// an empty part that does.
    fn answer_records(
        &self,
        request_id: UUID4,
        history: &[(&str, u64, u64, &str)],
        (last_trade_second, end, now): (u64, u64, u64),
        last_part_empty: bool,
    ) {
        self.advance_to(now);
        let trades: Vec<TradeTick> = history
            .iter()
            .map(|&(id, second, size, price)| {
                make_trade(self.instrument_id, price, size, id, at(second))
            })
            .collect();
        let part = |trades: Vec<TradeTick>, params: Option<Params>| {
            DataResponse::Trades(TradesResponse::new(
                request_id,
                self.client_id,
                self.instrument_id,
                trades,
                Some(UnixNanos::from(OPEN + 240 * SECOND)),
                Some(UnixNanos::from(at(end))),
                UnixNanos::from(at(now)),
                params,
            ))
        };
        let params = params_from_json(json!({
            PARAMS_LAST_TRADE_EXCHANGE_TS: at(last_trade_second),
        }));

        let mut engine = self.engine.borrow_mut();
        if last_part_empty {
            engine.response_envelope(DataResponseEnvelope::new(part(trades, None), false, None));
            engine.response_envelope(DataResponseEnvelope::new(
                part(Vec::new(), Some(params)),
                true,
                None,
            ));
        } else {
            engine.response_envelope(DataResponseEnvelope::new(
                part(trades, Some(params)),
                true,
                None,
            ));
        }
    }
}

/// Each bars part as `<close second>:<open>/<high>/<low>/<close>/<volume>`.
fn bars(saver: &TypedMessageSavingHandler<DataResponseEnvelope>) -> Vec<String> {
    saver
        .get_messages()
        .iter()
        .filter_map(|envelope| match envelope.response() {
            Some(DataResponse::Bars(r)) => r.data.first().map(|bar| {
                format!(
                    "{}:{}/{}/{}/{}/{}",
                    (bar.ts_init.as_u64() - OPEN) / SECOND,
                    bar.open,
                    bar.high,
                    bar.low,
                    bar.close,
                    bar.volume,
                )
            }),
            _ => None,
        })
        .collect()
}

/// A `hold_live` request with `hold_live_close` goes to its client at once, as before.
#[rstest]
fn test_closed_session_request_is_planned_at_once(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let rig = SharedRig::new(client_id);
    let (request_id, saver) = rig.request(&json!({ "hold_live_close": at(280) }));

    assert_eq!(
        rig.client_requests(),
        [(request_id, Some(UnixNanos::from(SENT)))]
    );
    assert!(saver.get_messages().is_empty());
}

/// A held request's seam, logged as one line when its tail is delivered: the answer's last
/// trade (exchange time 310 s) and the first held trade (309 s); the cut drops the two held
/// trades at or before 310 s (a venue's grouped fills, 30 at 309 s and 20 at 310 s) and keeps
/// the one after (311 s); the held quote is delivered; over 309 s through 310 s the answer's
/// three trades (10 and 20 at 309 s, 20 at 310 s) against the two dropped: the counts differ,
/// the summed sizes agree; history owned 310 s, where both sides hold 20. Without the exchange's
/// time on the answer's trades (no `ts_event_source`) its side reads so and no owner is named. The tail's mark does not warn of an empty
/// response.
#[rstest]
#[case::exchange_times(true)]
#[case::receive_times(false)]
fn test_held_request_logs_its_seam(
    #[case] exchange_times: bool,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    capture_engine_logs();
    let rig = SharedRig::new(client_id);
    let mut extra = json!({});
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

    assert!(failure(&saver).is_none());
    let logs = take_engine_logs();
    let seam: Vec<&str> = logs
        .iter()
        .filter(|(_, line)| line.starts_with("Live tail seam of"))
        .map(|(_, line)| line.as_str())
        .collect();
    let (answer, owner) = if exchange_times {
        (
            "3 trades of size 50",
            "; history owned the answer's last trade's exchange time, the answer's size there 20 \
             against the held 20",
        )
    } else {
        ("exchange times not available", "")
    };
    assert_eq!(
        seam,
        [format!(
            "Live tail seam of AAPL.XNAS for the request {request_id}: answer's last trade \
             (exchange time) {}, first held trade {}; the cut dropped 2 held trades and kept 1, \
             the first kept {}; 1 held quotes delivered and 0 dropped; overlap {} through {}: \
             answer {answer}, dropped 2 trades of size 50{owner}",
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

/// A held request's seam compared by key, logged as one more line: over 309 s through 310 s,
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
fn test_held_request_logs_its_seam_keys(
    #[case] exchange_times: bool,
    #[case] held_at_310: Option<&str>,
    #[case] expected: &str,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    capture_engine_logs();
    let rig = SharedRig::new(client_id);
    let mut extra = json!({});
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
    let rig = SharedRig::new(client_id);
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

/// The cut at the answer's last trade's exchange time `L` (310 s) of an open session's answer
/// whose trades carry the exchange's time. The answer: 10 at 250 s, 2 at 309 s and its trades at
/// `L` (`l…`, sizes `answer_at_l`); the hold: 2 at 309 s, its trades at `L` (`g…`, sizes
/// `held_at_l`) and 10 at 311 s. Before `L` history owns (the held trade at 309 s is dropped),
/// after it the hold (311 s is kept); at `L` the side with the larger total: the hold's trades
/// there go out with the tail and the answer's not at all, or the answer's go out and the hold's
/// are dropped (equal totals, or nothing held at `L`: history). Each fill reaches the actor once
/// and the kept builder once: the minute closing at 360 s holds 2 at 309 s, the owner's 5 at `L`
/// and 10 at 311 s. The same when the answer's trades come in a part that does not complete the
/// request and an empty last part completes it: what was held back is released or cut then. The
/// seam line names the owner and both totals at `L`. Without the exchange's time on the answer's
/// trades today's cut stands: every held trade at `L` dropped, every answer trade kept.
#[rstest]
#[case::hold_owns(
    true,
    (&[1][..], &[1, 3, 1][..]),
    (&["T[a1]", "T[]*", "T[g1,g2,g3,t4]*"][..], &["T[a1]", "T[]*", "T[g1,g2,g3,t4]*"][..]),
    ("17", Some("the hold owned the answer's last trade's exchange time, the answer's size there 1 \
          against the held 5"))
)]
#[case::answer_larger(
    true,
    (&[1, 3, 1][..], &[1][..]),
    (&["T[a1,l0,l1,l2]", "T[]*", "T[t4]*"][..], &["T[a1]", "T[l0,l1,l2]", "T[]*", "T[t4]*"][..]),
    ("17", Some("history owned the answer's last trade's exchange time, the answer's size there 5 \
          against the held 1"))
)]
#[case::equal(
    true,
    (&[2, 3][..], &[5][..]),
    (&["T[a1,l0,l1]", "T[]*", "T[t4]*"][..], &["T[a1]", "T[l0,l1]", "T[]*", "T[t4]*"][..]),
    ("17", Some("history owned the answer's last trade's exchange time, the answer's size there 5 \
          against the held 5"))
)]
#[case::nothing_held_at_l(
    true,
    (&[5][..], &[][..]),
    (&["T[a1,l0]", "T[]*", "T[t4]*"][..], &["T[a1]", "T[l0]", "T[]*", "T[t4]*"][..]),
    ("17", Some("history owned the answer's last trade's exchange time, the answer's size there 5 \
          against the held 0"))
)]
#[case::receive_times(
    false,
    (&[1][..], &[1, 3, 1][..]),
    (&["T[a1,l0]", "T[]*", "T[t4]*"][..], &["T[a1,l0]", "T[]*", "T[t4]*"][..]),
    ("13", None)
)]
fn test_held_request_cuts_at_the_last_exchange_time_by_size(
    #[case] exchange_times: bool,
    #[case] (answer_at_l, held_at_l): (&[u64], &[u64]),
    #[case] (one_part, last_part_empty_parts): (&[&str], &[&str]),
    #[case] (volume_at_360, owner): (&str, Option<&str>),
    #[values(false, true)] last_part_empty: bool,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    capture_engine_logs();
    let rig = SharedRig::new(client_id);
    let mut extra = json!({});
    if exchange_times {
        extra["ts_event_source"] = json!("exchange");
    }
    let (request_id, saver) = rig.request(&extra);

    rig.advance_to(309);
    rig.live_trade_of("g0", 309, 2);
    for (i, size) in held_at_l.iter().enumerate() {
        rig.live_trade_of(&format!("g{}", i + 1), 310, *size);
    }
    rig.advance_to(311);
    rig.live_trade_of("t4", 311, 10);
    let answer_ids: Vec<String> = (0..answer_at_l.len()).map(|i| format!("l{i}")).collect();
    let mut history = vec![("h0", 250, 10, "100.00"), ("a1", 309, 2, "100.00")];
    for (id, size) in answer_ids.iter().zip(answer_at_l) {
        history.push((id, 310, *size, "100.00"));
    }
    rig.answer_records(request_id, &history, (310, 310, 365), last_part_empty);

    assert!(failure(&saver).is_none());
    let middle = if last_part_empty {
        last_part_empty_parts
    } else {
        one_part
    };
    let expected: Vec<&str> = ["T[h0]", "B300"]
        .into_iter()
        .chain(middle.iter().copied())
        .chain(["B360*", "T[]*!"])
        .collect();
    assert_eq!(parts(&saver), expected);
    assert_eq!(
        bars(&saver),
        [
            "300:100.00/100.00/100.00/100.00/10".to_owned(),
            format!("360:100.00/100.00/100.00/100.00/{volume_at_360}"),
        ],
    );

    let logs = take_engine_logs();
    let seam: Vec<&str> = logs
        .iter()
        .filter(|(_, line)| line.starts_with("Live tail seam of"))
        .map(|(_, line)| line.as_str())
        .collect();
    assert_eq!(seam.len(), 1);
    match owner {
        Some(owner) => assert!(seam[0].ends_with(&format!("; {owner}")), "{}", seam[0]),
        None => assert!(!seam[0].contains("owned"), "{}", seam[0]),
    }
}

/// The seam line of a held request whose hold owns the answer's last trade's exchange time `L`
/// (310 s): the answer has 1 there, the hold three trades of 5. The cut dropped the held trade
/// before `L` and kept the three at `L` and the one after it.
#[rstest]
fn test_held_request_seam_line_names_the_owner_of_the_last_exchange_time(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    capture_engine_logs();
    let rig = SharedRig::new(client_id);
    let (request_id, _saver) = rig.request(&json!({ "ts_event_source": "exchange" }));

    rig.advance_to(309);
    rig.live_trade_of("g0", 309, 2);
    rig.live_trade_of("g1", 310, 1);
    rig.live_trade_of("g2", 310, 3);
    rig.live_trade_of("g3", 310, 1);
    rig.advance_to(311);
    rig.live_trade_of("t4", 311, 10);
    rig.answer_records(
        request_id,
        &[
            ("h0", 250, 10, "100.00"),
            ("a1", 309, 2, "100.00"),
            ("l0", 310, 1, "100.00"),
        ],
        (310, 310, 365),
        false,
    );

    let seam: Vec<String> = take_engine_logs()
        .into_iter()
        .filter(|(_, line)| line.starts_with("Live tail seam of"))
        .map(|(_, line)| line)
        .collect();
    assert_eq!(
        seam,
        [format!(
            "Live tail seam of AAPL.XNAS for the request {request_id}: answer's last trade \
             (exchange time) {}, first held trade {}; the cut dropped 1 held trades and kept 4, \
             the first kept {}; 0 held quotes delivered and 0 dropped; overlap {} through {}: \
             answer 2 trades of size 3, dropped 1 trades of size 2; the hold owned the answer's \
             last trade's exchange time, the answer's size there 1 against the held 5",
            at(310),
            at(309),
            at(310),
            at(309),
            at(310),
        )],
    );
}

/// When history owns the answer's last trade's exchange time `L` (310 s: the answer has 5 there,
/// the hold 1), holding the answer back changes nothing it delivers: with the exchange's time on
/// its trades and without (no hold-back), the same parts in the same order and the same bars,
/// each bar's open, high, low, close and volume.
#[rstest]
#[case::held_back(true)]
#[case::not_held_back(false)]
fn test_held_request_bars_are_the_same_with_and_without_the_hold_back_when_history_owns(
    #[case] exchange_times: bool,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let rig = SharedRig::new(client_id);
    let mut extra = json!({});
    if exchange_times {
        extra["ts_event_source"] = json!("exchange");
    }
    let (request_id, saver) = rig.request(&extra);

    rig.advance_to(309);
    rig.live_trade_at("g0", 309, 2, "100.25");
    rig.live_trade_at("g1", 310, 1, "100.00");
    rig.advance_to(311);
    rig.live_trade_at("t4", 311, 10, "101.00");
    rig.advance_to(370);
    rig.live_trade_at("t5", 370, 4, "100.25");
    rig.answer_records(
        request_id,
        &[
            ("h0", 250, 10, "100.00"),
            ("h1", 262, 5, "100.50"),
            ("h2", 305, 2, "99.75"),
            ("a1", 309, 2, "100.25"),
            ("l0", 310, 1, "100.00"),
            ("l1", 310, 3, "100.75"),
            ("l2", 310, 1, "100.50"),
        ],
        (310, 310, 375),
        false,
    );

    assert!(failure(&saver).is_none());
    assert_eq!(
        parts(&saver),
        [
            "T[h0,h1]",
            "B300",
            "T[h2,a1,l0,l1,l2]",
            "T[]*",
            "T[t4]*",
            "B360*",
            "T[t5]*",
            "T[]*!",
        ],
    );
    assert_eq!(
        bars(&saver),
        [
            "300:100.00/100.50/100.00/100.50/15",
            "360:99.75/101.00/99.75/101.00/19",
        ],
    );
}
