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

use std::collections::HashMap;

use nautilus_data::engine::config::BarSessionWindow;
use nautilus_model::{
    enums::{
        BarAggregation,
        BarIntervalType::{self, LeftOpen, RightOpen},
    },
    instruments::stubs::equity_aapl,
};

use super::*;

#[rstest]
fn test_request_scoped_bar_aggregator_runs_alongside_live_subscription(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    let live_subscribe = DataCommand::Subscribe(SubscribeCommand::Bars(SubscribeBars::new(
        bar_type,
        Some(client_id),
        Some(venue),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )));
    data_engine.execute(live_subscribe);

    let make_trade = |ts: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from("0.65000"),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    data_engine.process_data(Data::Trade(make_trade(1_000, "live-1")));
    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(1_000)),
    );

    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": false,
    }))
    .unwrap();

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params.clone()),
    );
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        request.clone(),
    )));

    assert_eq!(
        recorder.borrow().last(),
        Some(&DataCommand::Request(RequestCommand::Trades(request))),
    );

    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![make_trade(2_000, "historical-1")],
        None,
        None,
        UnixNanos::from(2_000),
        Some(params),
    )));

    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(2_000)),
        "request-scoped aggregator must process the historical response",
    );

    data_engine.process_data(Data::Trade(make_trade(3_000, "live-2")));

    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(3_000)),
        "live aggregator must remain subscribed after request cleanup",
    );
}

#[rstest]
fn test_request_scoped_quote_bar_aggregators_handle_multiple_bar_types(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let one_tick = BarType::from(format!("{instrument_id}-1-TICK-BID-INTERNAL").as_str());
    let two_tick = BarType::from(format!("{instrument_id}-2-TICK-BID-INTERNAL").as_str());
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [one_tick.to_string(), two_tick.to_string()],
        "update_subscriptions": false,
    }))
    .unwrap();

    let request = RequestQuotes::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params.clone()),
    );
    data_engine.execute(DataCommand::Request(RequestCommand::Quotes(request)));

    let make_quote = |ts: u64, bid: &str| {
        QuoteTick::new(
            instrument_id,
            Price::from(bid),
            Price::from("0.65010"),
            Quantity::from("1000"),
            Quantity::from("1000"),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    data_engine.response(DataResponse::Quotes(QuotesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![make_quote(1_000, "0.65000"), make_quote(2_000, "0.65001")],
        None,
        None,
        UnixNanos::from(2_000),
        Some(params),
    )));

    assert_eq!(
        cache.borrow().bar(&one_tick).map(|bar| bar.ts_event),
        Some(UnixNanos::from(2_000)),
    );
    assert_eq!(
        cache.borrow().bar(&two_tick).map(|bar| bar.ts_event),
        Some(UnixNanos::from(2_000)),
    );
}

#[rstest]
fn test_request_scoped_bar_aggregation_deduplicates_bar_types(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-3-TICK-BID-INTERNAL").as_str());

    let params = || -> Params {
        serde_json::from_value(json!({
        "bar_types": [bar_type.to_string(), bar_type.to_string()],
        "update_subscriptions": false,
        }))
        .unwrap()
    };

    let request_id = UUID4::new();

    let request = RequestQuotes::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params()),
    );
    data_engine.execute(DataCommand::Request(RequestCommand::Quotes(request)));

    let make_quote = |ts: u64, bid: &str| {
        QuoteTick::new(
            instrument_id,
            Price::from(bid),
            Price::from("0.65010"),
            Quantity::from("1000"),
            Quantity::from("1000"),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    data_engine.response(DataResponse::Quotes(QuotesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![make_quote(1_000, "0.65000"), make_quote(2_000, "0.65001")],
        None,
        None,
        UnixNanos::from(2_000),
        Some(params()),
    )));

    assert_eq!(cache.borrow().bar(&bar_type), None);

    let request_id = UUID4::new();

    let request = RequestQuotes::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params()),
    );
    data_engine.execute(DataCommand::Request(RequestCommand::Quotes(request)));

    data_engine.response(DataResponse::Quotes(QuotesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![
            make_quote(1_000, "0.65000"),
            make_quote(2_000, "0.65001"),
            make_quote(3_000, "0.65002"),
        ],
        None,
        None,
        UnixNanos::from(3_000),
        Some(params()),
    )));

    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(3_000)),
    );
}

#[rstest]
fn test_request_scoped_bar_aggregation_does_not_publish_to_live_topic(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    let (handler, saver) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler, None);

    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": false,
    }))
    .unwrap();

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params.clone()),
    );
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(request)));

    let trade = TradeTick::new(
        instrument_id,
        Price::from("0.65000"),
        Quantity::from("1000"),
        AggressorSide::Buy,
        TradeId::new("historical-1"),
        UnixNanos::from(1_000),
        UnixNanos::from(1_000),
    );
    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![trade],
        None,
        None,
        UnixNanos::from(1_000),
        Some(params),
    )));

    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(1_000)),
    );
    assert!(saver.get_messages().is_empty());
}

#[rstest]
fn test_request_scoped_time_bar_aggregation_handles_trade_response(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    // The engine clock reads the time the answer carries, so its end covers the last trade
    let clock = data_engine_clock_at(1_000_000_000);
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-SECOND-LAST-INTERNAL").as_str());
    let (handler, saver) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler, None);

    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": false,
    }))
    .unwrap();

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params.clone()),
    );
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(request)));

    let make_trade = |ts: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from("0.65000"),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    // A completed envelope certifies that the answer holds every record of its window
    data_engine.response_envelope(DataResponseEnvelope::new(
        DataResponse::Trades(TradesResponse::new(
            request_id,
            client_id,
            instrument_id,
            vec![
                make_trade(0, "historical-1"),
                make_trade(1_000_000_000, "historical-2"),
            ],
            None,
            None,
            UnixNanos::from(1_000_000_000),
            Some(params),
        )),
        true,
        None,
    ));

    // The close at the last trade's stamp stays armed until the end, the dispatch time (1 s)
    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(1_000_000_000))
    );
    assert!(saver.get_messages().is_empty());
}

#[rstest]
#[case::configured(None, 10_100_000_000)]
#[case::override_positive(Some(500_000_000_i64), 10_500_000_000)]
#[case::override_negative(Some(-300_000_000_i64), 10_700_000_000)]
#[case::override_zero(Some(0), 11_000_000_000)]
fn test_request_scoped_time_bar_origin_offset_override(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] offset: Option<i64>,
    #[case] close: u64,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let config = DataEngineConfig::builder()
        .time_bars_origin_offset([(BarAggregation::Second, Duration::from_millis(100))].into())
        .build();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), Some(config));
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-SECOND-LAST-INTERNAL").as_str());
    let (handler, saver) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler, None);

    let request_id = UUID4::new();
    let mut params = json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": false,
    });

    if let Some(offset) = offset {
        params["origin_offset"] = json!(offset);
    }
    let params = params_from_json(params);

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params.clone()),
    );
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(request)));

    let make_trade = |ts: u64, trade_id: &str, price: &str, size: &str| {
        TradeTick::new(
            instrument_id,
            Price::from(price),
            Quantity::from(size),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![
            make_trade(close - 50_000_000, "historical-1", "0.65000", "1000"),
            make_trade(close, "historical-2", "0.65010", "2000"),
        ],
        None,
        None,
        UnixNanos::from(close),
        Some(params),
    )));

    assert_eq!(
        cache.borrow().bar(&bar_type).copied(),
        Some(Bar::new(
            bar_type,
            Price::from("0.65000"),
            Price::from("0.65010"),
            Price::from("0.65000"),
            Price::from("0.65010"),
            Quantity::from("3000"),
            close.into(),
            close.into(),
        )),
    );
    assert!(saver.get_messages().is_empty());
}

#[rstest]
#[case::day_positive(
    "DAY",
    7_200_000_000_000,
    "2026-11-01T07:00:00Z",
    "2026-11-02T07:00:00Z"
)]
#[case::day_negative("DAY", -3_600_000_000_000, "2026-11-01T03:00:00Z", "2026-11-02T04:00:00Z")]
#[case::week_negative("WEEK", -3_600_000_000_000, "2026-10-26T03:00:00Z", "2026-11-02T04:00:00Z")]
#[case::month_negative("MONTH", -3_600_000_000_000, "2026-11-01T03:00:00Z", "2026-12-01T04:00:00Z")]
#[case::month_negative_days(
    "MONTH",
    -432_000_000_000_000,
    "2026-02-24T05:00:00Z",
    "2026-03-27T04:00:00Z"
)]
#[case::year_negative("YEAR", -3_600_000_000_000, "2026-01-01T04:00:00Z", "2027-01-01T04:00:00Z")]
fn test_request_scoped_calendar_bar_origin_offset(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    #[case] aggregation: &str,
    #[case] offset_ns: i64,
    #[case] open: &str,
    #[case] close: &str,
) {
    let _ = stub_msgbus;
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    let config = DataEngineConfig::builder()
        .time_bars_timestamp_on_close(false)
        .build();
    let mut engine = DataEngine::new(
        Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
        Rc::clone(&cache),
        Some(config),
    );
    let recorder = Rc::default();
    register_mock_client(
        clock,
        Rc::clone(&cache),
        client_id,
        instrument_id.venue,
        None,
        &recorder,
        &mut engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-{aggregation}-LAST-INTERNAL").as_str());
    let open = UnixNanos::from(open.parse::<jiff::Timestamp>().unwrap());
    let close = UnixNanos::from(close.parse::<jiff::Timestamp>().unwrap());
    let request_id = UUID4::new();
    let params = params_from_json(json!({
        "bar_types": [bar_type.to_string()],
        "time_zone": "America/New_York",
        "origin_offset": offset_ns,
    }));
    engine
        .execute_request(RequestCommand::Trades(RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        )))
        .unwrap();
    let trades = vec![
        make_trade(
            instrument_id,
            "0.65000",
            1000,
            "historical-1",
            open.as_u64() + 1,
        ),
        make_trade(
            instrument_id,
            "0.65010",
            2000,
            "historical-2",
            close.as_u64(),
        ),
    ];
    engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        trades,
        None,
        None,
        close,
        Some(params),
    )));
    assert_eq!(
        cache.borrow().bars(&bar_type),
        Some(vec![Bar::new(
            bar_type,
            Price::from("0.65000"),
            Price::from("0.65010"),
            Price::from("0.65000"),
            Price::from("0.65010"),
            Quantity::from("3000"),
            open,
            close,
        )])
    );
}

#[rstest]
#[case("1-TICK-LAST-INTERNAL@1-TICK-EXTERNAL", 1_000, "1000")]
#[case("2-SECOND-MARK-INTERNAL@1-SECOND-EXTERNAL", 2_000_000_000, "0")]
#[case("2-SECOND-INDEX-INTERNAL@1-SECOND-EXTERNAL", 2_000_000_000, "0")]
fn test_request_scoped_composite_bar_aggregator_handles_bar_response(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] specification: &str,
    #[case] ts: u64,
    #[case] volume: &str,
) {
    let _ = stub_msgbus;
    // The engine clock reads the time the answer carries, so its end covers the source bar
    let clock = data_engine_clock_at(ts);
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let composite = BarType::from(format!("{instrument_id}-{specification}").as_str());
    let source = composite.composite();
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [composite.to_string()],
        "update_subscriptions": false,
    }))
    .unwrap();

    let request = RequestBars::new(
        source,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params.clone()),
    );
    data_engine.execute(DataCommand::Request(RequestCommand::Bars(request)));

    let bar = Bar::new(
        source,
        Price::from("0.65000"),
        Price::from("0.65000"),
        Price::from("0.65000"),
        Price::from("0.65000"),
        Quantity::from(volume),
        UnixNanos::from(ts),
        UnixNanos::from(ts),
    );
    // A completed envelope certifies that the answer holds every record of its window
    data_engine.response_envelope(DataResponseEnvelope::new(
        DataResponse::Bars(BarsResponse::new(
            request_id,
            client_id,
            source,
            vec![bar],
            None,
            None,
            UnixNanos::from(ts),
            Some(params),
        )),
        true,
        None,
    ));

    let expected = Bar {
        bar_type: composite.standard(),
        ..bar
    };

    assert_eq!(cache.borrow().bar(&composite.standard()), Some(&expected),);
}

#[rstest]
#[case("MARK")]
#[case("INDEX")]
fn test_historical_reference_bar_rejects_quote_request(
    data_engine: Rc<RefCell<DataEngine>>,
    client_id: ClientId,
    #[case] source: &str,
    #[values("", "@1-SECOND-EXTERNAL")] composite: &str,
) {
    let mut engine = data_engine.borrow_mut();
    let id = InstrumentId::from("AUD/USD.SIM");
    let bar_type = format!("{id}-1-MINUTE-{source}-INTERNAL{composite}");
    let params: Params = serde_json::from_value(json!({"bar_types": [&bar_type]})).unwrap();

    let quotes = RequestQuotes::new(
        id,
        None,
        None,
        None,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        Some(params),
    );

    let e = engine
        .execute_request(RequestCommand::Quotes(quotes))
        .unwrap_err();
    assert_eq!(
        e.to_string(),
        format!(
            "Cannot request {bar_type}: historical MARK and INDEX aggregation requires source bars"
        ),
    );
    assert_eq!(engine.bar_aggregation_snapshots(id).count(), 0);
}

#[rstest]
fn test_historical_reference_bar_rejects_mismatched_bar_interval(
    data_engine: Rc<RefCell<DataEngine>>,
    client_id: ClientId,
) {
    let mut engine = data_engine.borrow_mut();
    let target = "AUD/USD.SIM-5-MINUTE-INDEX-INTERNAL@1-SECOND-EXTERNAL";
    let source = BarType::from("AUD/USD.SIM-1-MINUTE-INDEX-EXTERNAL");
    let params: Params = serde_json::from_value(json!({"bar_types": [target]})).unwrap();

    let request = RequestBars::new(
        source,
        None,
        None,
        None,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        Some(params),
    );

    let e = engine
        .execute_request(RequestCommand::Bars(request))
        .unwrap_err();
    assert_eq!(
        e.to_string(),
        format!(
            "Cannot aggregate {target} from {source}: the specified source bar chain is disconnected"
        ),
    );
    assert_eq!(
        engine
            .bar_aggregation_snapshots(source.instrument_id())
            .count(),
        0
    );
}

#[rstest]
fn test_update_subscriptions_request_aggregator_can_be_started_live_after_response(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    let (handler, saver) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler, None);

    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params.clone()),
    );
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(request)));

    let make_trade = |ts: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from("0.65000"),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![make_trade(1_000, "historical-1")],
        None,
        None,
        UnixNanos::from(1_000),
        Some(params),
    )));

    assert!(saver.get_messages().is_empty());

    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
        SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));
    data_engine.process_data(Data::Trade(make_trade(2_000, "live-1")));

    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(2_000)),
    );
    let messages = saver.get_messages();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].ts_event, UnixNanos::from(2_000));
}

#[rstest]
#[case::disabled(None, 0)]
#[case::enabled(Some(100), 1)]
fn test_subscription_publishes_the_open_bar_it_takes_over_once(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] forming_bar_interval_ms: Option<u64>,
    #[case] published: usize,
    #[values(false, true)] deferred: bool,
) {
    let _ = stub_msgbus;
    let instrument_id = audusd_sim.id;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    let config = DataEngineConfig::builder()
        .maybe_forming_bar_interval_ms(forming_bar_interval_ms)
        .build();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), Some(config));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-5000-VOLUME-LAST-INTERNAL").as_str());
    let (handler, forming) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_forming_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler, None);

    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ),
    )));
    let subscribe = || {
        DataCommand::Subscribe(SubscribeCommand::Bars(SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )))
    };
    if deferred {
        data_engine.execute(subscribe());
    }
    let trade = TradeTick::new(
        instrument_id,
        Price::from("0.65000"),
        Quantity::from("1000"),
        AggressorSide::Buy,
        TradeId::new("historical-1"),
        UnixNanos::from(1_000),
        UnixNanos::from(1_000),
    );
    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![trade],
        None,
        None,
        UnixNanos::from(1_000),
        Some(params),
    )));
    if !deferred {
        assert!(forming.get_messages().is_empty());
        data_engine.execute(subscribe());
    }
    data_engine.execute(subscribe());

    let forming = forming.get_messages();
    assert_eq!(forming.len(), published);
    assert!(forming.iter().all(|bar| bar.volume == Quantity::from(1000)));
}

#[rstest]
fn test_update_subscriptions_request_aggregator_can_subscribe_before_response(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    let (handler, saver) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler, None);

    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params.clone()),
    );
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(request)));

    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
        SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));

    let make_trade = |ts: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from("0.65000"),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![make_trade(1_000, "historical-1")],
        None,
        None,
        UnixNanos::from(1_000),
        Some(params),
    )));

    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(1_000)),
    );
    assert!(saver.get_messages().is_empty());

    data_engine.process_data(Data::Trade(make_trade(2_000, "live-1")));

    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(2_000)),
    );
    let messages = saver.get_messages();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].ts_event, UnixNanos::from(2_000));
}

#[rstest]
#[case::request_failed("1-MINUTE", None, None)]
#[case::late_response("1-MINUTE", None, Some("2026-04-01T00:01:00Z"))]
#[case::split_response("1-MINUTE", Some("2026-03-31T23:59:00Z"), Some("2026-04-01T00:01:00Z"))]
#[case::late_calendar_response("1-MONTH", None, Some("2026-05-01T00:00:00Z"))]
fn test_update_subscriptions_request_after_stop_keeps_time_bar_timer_stopped(
    #[case] spec: &str,
    #[case] previous: Option<&str>,
    #[case] following: Option<&str>,
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let close = utc_ns("2026-04-01T00:00:00Z");
    clock.borrow_mut().set_time(UnixNanos::from(close - 1));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let engine_clock = Rc::clone(&clock) as Rc<RefCell<dyn Clock>>;
    let mut data_engine = DataEngine::new(engine_clock, Rc::clone(&cache), None);
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = bar_type_of(instrument_id, spec);
    let (handler, bars) = get_typed_message_saving_handler::<Bar>(None);
    msgbus::subscribe_bars(switchboard::get_bars_topic(bar_type).into(), handler, None);
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    let (response_handler, response_saver) =
        get_typed_message_saving_handler::<DataResponseEnvelope>(None);
    msgbus::register_response_handler(&request_id, response_handler);

    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ),
    )));
    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
        SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));

    let history = |id, ts| {
        DataResponse::Trades(TradesResponse::new(
            request_id,
            client_id,
            instrument_id,
            vec![make_trade(instrument_id, "0.65000", 1_000, id, ts)],
            None,
            None,
            UnixNanos::from(close - 1),
            Some(params.clone()),
        ))
    };
    if let Some(previous) = previous {
        let part = history("historical-0", utc_ns(previous) - 1);
        data_engine.response_envelope(DataResponseEnvelope::new(part, false, None));
    }

    data_engine.stop();

    if following.is_none() {
        data_engine.request_failed(DataRequestFailed {
            request_id,
            reason: "cancelled at shutdown".to_string(),
            response: None,
        });
    } else {
        data_engine.response(history("historical-1", close - 2));
    }

    let responses = response_saver.get_messages();
    assert_eq!(responses.len(), 1 + usize::from(previous.is_some()));
    if let Some(previous) = previous {
        let cached = cache.borrow();
        let history = cached.bar(&bar_type).unwrap();
        assert_eq!(history.ts_init, UnixNanos::from(utc_ns(previous)));
        assert_eq!(history.volume, Quantity::from(1_000));
    }
    let terminal = responses.last().unwrap();
    assert!(terminal.completed());
    assert_eq!(terminal.failure_reason().is_some(), following.is_none());
    assert_eq!(clock.borrow().timer_count(), 0);

    if following.is_some() {
        advance_clock_and_dispatch(&clock, 2);
        let trade = make_trade(instrument_id, "0.65000", 2_000, "live-1", close + 1);
        data_engine.process_data(Data::Trade(trade));
        assert_eq!(clock.borrow().timer_count(), 0);
    }

    data_engine.start();

    assert_eq!(clock.borrow().timer_count(), 1);
    if let Some(following) = following {
        let next = utc_ns(following);
        advance_clock_and_dispatch(&clock, next - (close + 1));
        let closed: Vec<_> = bars
            .get_messages()
            .iter()
            .map(|bar| (bar.ts_init.as_u64(), bar.volume))
            .collect();
        assert_eq!(
            closed,
            [
                (close, Quantity::from(1_000)),
                (next, Quantity::from(2_000))
            ]
        );
    }
}

const SEC: u64 = 1_000_000_000;
// Aligned to a 15-minute boundary, and halfway through a 2-minute interval
const BOUNDARY: u64 = 1_700_000_100 * SEC;

// Bar type spec, open, close, volume, and `ts_event` and `ts_init` in seconds from `BOUNDARY`
type ExpectedBar = (
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    i64,
    i64,
);

fn boundary_ts(secs: i64) -> u64 {
    BOUNDARY.saturating_add_signed(secs * SEC as i64)
}

fn boundary_bars(instrument_id: InstrumentId, expected: &[ExpectedBar]) -> Vec<Bar> {
    expected
        .iter()
        .map(|(spec, open, close, volume, ts_event, ts_init)| {
            let open = Price::from(*open);
            let close = Price::from(*close);
            Bar::new(
                BarType::from(format!("{instrument_id}-{spec}").as_str()),
                open,
                close,
                open,
                close,
                Quantity::from(*volume),
                UnixNanos::from(boundary_ts(*ts_event)),
                UnixNanos::from(boundary_ts(*ts_init)),
            )
        })
        .collect()
}

fn make_boundary_trade(instrument_id: InstrumentId, price: &str, size: &str, ts: u64) -> TradeTick {
    TradeTick::new(
        instrument_id,
        Price::from(price),
        Quantity::from(size),
        AggressorSide::Buy,
        TradeId::new(ts.to_string()),
        UnixNanos::from(ts),
        UnixNanos::from(ts),
    )
}

struct ClosedBeforeLive {
    config: DataEngineConfig,
    bar_types: &'static [&'static str],
    subscribe_after_request: bool,
    start: i64,
    // Price, size, and seconds from `BOUNDARY`
    warmup: &'static [(&'static str, &'static str, i64)],
    cached: &'static [ExpectedBar],
    until: i64,
    live: &'static [ExpectedBar],
}

#[rstest]
#[case::composite_subscribed_before_response(ClosedBeforeLive {
        config: DataEngineConfig { time_bars_build_with_no_updates: false, ..Default::default() },
        bar_types: &["5-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL", "1-MINUTE-LAST-INTERNAL"],
        subscribe_after_request: false,
        start: 5,
        warmup: &[("0.65000", "1000", -30)],
        cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
    ],
        until: 300,
        live: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
    ],
})]
#[case::composite_subscribed_after_request(ClosedBeforeLive {
        config: DataEngineConfig { time_bars_build_with_no_updates: false, ..Default::default() },
        bar_types: &["5-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL", "1-MINUTE-LAST-INTERNAL"],
        subscribe_after_request: true,
        start: 5,
        warmup: &[("0.65000", "1000", -30)],
        cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
    ],
        until: 300,
        live: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
    ],
})]
#[case::three_levels_subscribed_after_request(ClosedBeforeLive {
        config: DataEngineConfig { time_bars_build_with_no_updates: false, ..Default::default() },
        bar_types: &[
        "15-MINUTE-LAST-INTERNAL@5-MINUTE-INTERNAL",
        "5-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "1-MINUTE-LAST-INTERNAL",
    ],
        subscribe_after_request: true,
        start: 5,
        warmup: &[("0.65000", "1000", -30)],
        cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("15-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
    ],
        until: 900,
        live: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
        ("15-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 900, 900),
    ],
})]
#[case::source_close_in_earlier_composite_interval(ClosedBeforeLive {
        config: DataEngineConfig { time_bars_build_with_no_updates: false, ..Default::default() },
        bar_types: &["2-MINUTE-LAST-INTERNAL", "5-MINUTE-LAST-INTERNAL@2-MINUTE-INTERNAL"],
        subscribe_after_request: false,
        start: 305,
        warmup: &[("0.65000", "1000", -30)],
        cached: &[
        ("2-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ],
        until: 600,
        live: &[
        ("2-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 420, 420),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 600, 600),
    ],
})]
#[case::right_open_timestamp_on_open(ClosedBeforeLive {
        config: DataEngineConfig {
        time_bars_build_with_no_updates: false,
        time_bars_timestamp_on_close: false,
        time_bars_interval_type: RightOpen,
        ..Default::default()
    },
        bar_types: &["1-MINUTE-LAST-INTERNAL", "5-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL"],
        subscribe_after_request: false,
        start: 5,
        warmup: &[("0.65000", "1000", -30)],
        cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -60, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -300, 0),
    ],
        until: 300,
        live: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 0, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 0, 300),
    ],
})]
#[case::past_delayed_close(ClosedBeforeLive {
        config: DataEngineConfig {
        time_bars_build_with_no_updates: false,
        time_bars_build_delay: 1_000_000,
        ..Default::default()
    },
        bar_types: &["1-MINUTE-LAST-INTERNAL"],
        subscribe_after_request: false,
        start: 5,
        warmup: &[("0.65000", "1000", -30)],
        cached: &[("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 1, 1)],
        until: 61,
        live: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 61, 61)],
})]
#[case::close_at_live_start(ClosedBeforeLive {
        config: DataEngineConfig { time_bars_build_with_no_updates: false, ..Default::default() },
        bar_types: &["1-MINUTE-LAST-INTERNAL", "5-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL"],
        subscribe_after_request: false,
        start: 0,
        warmup: &[("0.65000", "1000", -30)],
        cached: &[],
        until: 300,
        live: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
    ],
})]
#[case::delayed_close_after_live_start(ClosedBeforeLive {
        config: DataEngineConfig {
        time_bars_build_with_no_updates: false,
        time_bars_build_delay: 1_000_000,
        ..Default::default()
    },
        bar_types: &["1-MINUTE-LAST-INTERNAL"],
        subscribe_after_request: false,
        start: 0,
        warmup: &[("0.65000", "1000", -30)],
        cached: &[],
        until: 61,
        live: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 1, 1),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 61, 61),
    ],
})]
#[case::skip_first_non_full_bar(ClosedBeforeLive {
        config: DataEngineConfig {
        time_bars_build_with_no_updates: false,
        time_bars_skip_first_non_full_bar: true,
        ..Default::default()
    },
        bar_types: &["1-MINUTE-LAST-INTERNAL"],
        subscribe_after_request: false,
        start: 5,
        warmup: &[("0.65000", "1000", -90), ("0.65010", "2000", -30)],
        cached: &[("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 0, 0)],
        until: 60,
        live: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::skip_first_non_full_bar_over_partial_interval(ClosedBeforeLive {
        config: DataEngineConfig {
        time_bars_build_with_no_updates: false,
        time_bars_skip_first_non_full_bar: true,
        ..Default::default()
    },
        bar_types: &["1-MINUTE-LAST-INTERNAL"],
        subscribe_after_request: false,
        start: 5,
        warmup: &[("0.65000", "1000", -30)],
        cached: &[],
        until: 60,
        live: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
fn test_update_subscriptions_request_caches_intervals_closed_before_live(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] case: ClosedBeforeLive,
) {
    let ClosedBeforeLive {
        config,
        bar_types,
        subscribe_after_request,
        start,
        warmup,
        cached,
        until,
        live,
    } = case;
    let _ = stub_msgbus;
    let now = UnixNanos::from(boundary_ts(start));
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    clock.borrow_mut().set_time(now);
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(
        Rc::<RefCell<VirtualClock>>::clone(&clock),
        Rc::clone(&cache),
        Some(config),
    );
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_types: Vec<BarType> = bar_types
        .iter()
        .map(|spec| BarType::from(format!("{instrument_id}-{spec}").as_str()))
        .collect();
    let (handler, published) = get_typed_message_saving_handler::<Bar>(None);

    for bar_type in &bar_types {
        let topic = switchboard::get_bars_topic(bar_type.standard());
        msgbus::subscribe_bars(topic.into(), handler.clone(), None);
    }

    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "update_subscriptions": true,
    }))
    .unwrap();
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            now,
            Some(params.clone()),
        ),
    )));

    let subscribe = |data_engine: &mut DataEngine| {
        for bar_type in &bar_types {
            data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
                SubscribeBars::new(
                    *bar_type,
                    Some(client_id),
                    Some(venue),
                    UUID4::new(),
                    now,
                    None,
                    None,
                ),
            )));
        }
    };

    if !subscribe_after_request {
        subscribe(&mut data_engine);
    }

    let trades: Vec<TradeTick> = warmup
        .iter()
        .map(|(price, size, secs)| {
            make_boundary_trade(instrument_id, price, size, boundary_ts(*secs))
        })
        .collect();
    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        trades,
        None,
        None,
        now,
        Some(params),
    )));

    if subscribe_after_request {
        subscribe(&mut data_engine);
    }

    let mut cached_at_start: Vec<Bar> = bar_types
        .iter()
        .flat_map(|bar_type| {
            let cache = cache.borrow();
            let mut series = cache.bars(&bar_type.standard()).unwrap_or_default();
            series.reverse();
            series
        })
        .collect();
    cached_at_start.sort_by_key(|bar| (bar.ts_init, bar.bar_type.spec().step));
    let published_at_start = published.get_messages();

    let live_ts = boundary_ts(start + 5);
    advance_clock_and_dispatch(&clock, live_ts - now.as_u64());
    data_engine.process_data(Data::Trade(make_boundary_trade(
        instrument_id,
        "0.65020",
        "3000",
        live_ts,
    )));
    advance_clock_and_dispatch(&clock, boundary_ts(until) - live_ts);

    assert_eq!(cached_at_start, boundary_bars(instrument_id, cached));
    assert_eq!(published_at_start, Vec::<Bar>::new());
    assert_eq!(published.get_messages(), boundary_bars(instrument_id, live));
}

#[rstest]
#[case::self_reference(
    &["1-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL"],
    "1-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL"
)]
#[case::mutual_reference(
    &[
        "2-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "1-MINUTE-LAST-INTERNAL@2-MINUTE-INTERNAL",
    ],
    "2-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL"
)]
#[case::mutual_reference_through_tick_bars(
    &[
        "1-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL",
        "1-TICK-LAST-INTERNAL@1-MINUTE-INTERNAL",
    ],
    "1-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL"
)]
#[case::tick_bars_behind_time_bar(
    &[
        "5-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL",
        "1-TICK-LAST-INTERNAL@2-TICK-INTERNAL",
        "2-TICK-LAST-INTERNAL@1-TICK-INTERNAL",
    ],
    "1-TICK-LAST-INTERNAL@2-TICK-INTERNAL"
)]
fn test_update_subscriptions_request_rejects_circular_bar_types(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] bar_types: &[&str],
    #[case] rejected: &str,
) {
    let _ = stub_msgbus;
    let now = UnixNanos::from(boundary_ts(5));
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    clock.borrow_mut().set_time(now);
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(
        Rc::<RefCell<VirtualClock>>::clone(&clock),
        Rc::clone(&cache),
        None,
    );
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_types: Vec<BarType> = bar_types
        .iter()
        .map(|spec| BarType::from(format!("{instrument_id}-{spec}").as_str()))
        .collect();
    let params: Params = serde_json::from_value(json!({
        "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "update_subscriptions": true,
    }))
    .unwrap();
    let error = data_engine
        .execute_request(RequestCommand::Trades(RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            UUID4::new(),
            now,
            Some(params),
        )))
        .unwrap_err();

    assert_eq!(
        error.to_string(),
        format!("Cannot request {instrument_id}-{rejected}: its source bar types form a circle"),
    );
    assert!(recorder.borrow().is_empty());

    // Live subscriptions can still form the circle
    for bar_type in &bar_types {
        data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
            SubscribeBars::new(
                *bar_type,
                Some(client_id),
                Some(venue),
                UUID4::new(),
                now,
                None,
                None,
            ),
        )));
    }

    let time_bars = bar_types
        .iter()
        .filter(|bar_type| bar_type.spec().is_time_aggregated())
        .count();
    assert_eq!(clock.borrow().timer_count(), time_bars);
}

#[derive(Clone, Copy)]
enum LiveStep {
    Respond,
    // Delivers the warmup data while the request stays in flight
    RespondPartial,
    RespondEmpty,
    Fail,
    Subscribe(usize),
    SubscribeUnrequested,
    Unsubscribe(usize),
    Stop,
    Start,
    Trade(&'static str, &'static str),
    // Runs the timers due at this time with the five-minute one ahead of its source
    FireFiveMinuteFirst,
}

#[derive(Clone, Copy)]
enum Route {
    Client,
    // The time-range pipeline, which sends its own child request to the client
    Pipeline,
    // The same pipeline with one 100 second duration, which a window without data uses up
    ShortPipeline,
    // The short pipeline with `point_data`, whose windows query one time each
    PointPipeline,
    // A registered catalog holding these trades, given like the warmup data
    #[cfg(feature = "streaming")]
    Catalog(&'static [(&'static str, &'static str, i64)]),
}

struct WarmupToLive {
    config: DataEngineConfig,
    bar_types: &'static [&'static str],
    route: Route,
    // Seconds from `BOUNDARY`
    requested: i64,
    end: Option<i64>,
    // Price, size, and seconds from `BOUNDARY`
    warmup: &'static [(&'static str, &'static str, i64)],
    // Seconds from `BOUNDARY`
    steps: &'static [(i64, LiveStep)],
    until: i64,
    // Grouped by bar type in `bar_types` order
    cached: &'static [ExpectedBar],
    published: &'static [ExpectedBar],
}

fn coverage_config(skip_first_non_full_bar: bool) -> DataEngineConfig {
    DataEngineConfig {
        time_bars_build_with_no_updates: false,
        time_bars_skip_first_non_full_bar: skip_first_non_full_bar,
        ..Default::default()
    }
}

const MINUTE_BARS: &[&str] = &["1-MINUTE-LAST-INTERNAL"];
const MINUTE_CHAIN: &[&str] = &[
    "1-MINUTE-LAST-INTERNAL",
    "5-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL",
];
const MINUTE_TICK_CHAIN: &[&str] = &[
    "1-MINUTE-LAST-INTERNAL",
    "2-TICK-LAST-INTERNAL@1-MINUTE-INTERNAL",
];
const GAP_AFTER_WARMUP_BARS: &[(&str, &str, i64)] = &[
    ("0.65000", "1000", -150),
    ("0.65000", "2000", -90),
    ("0.65000", "1000", -50),
];

#[rstest]
#[case::discards_interval_history_stops_short_of(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: -10,
    end: Some(-20),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (-10, LiveStep::Respond),
        (5, LiveStep::Subscribe(0)),
        (5, LiveStep::Subscribe(1)),
        (10, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 300,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
    ],
})]
#[case::keeps_interval_history_ends_on(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 10,
    end: Some(0),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (10, LiveStep::Respond),
        (10, LiveStep::Subscribe(0)),
        (20, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::history_reaches_last_delivered_item(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 10,
    end: Some(-20),
    warmup: &[("0.65000", "1000", -30), ("0.65010", "2000", 0)],
    steps: &[(10, LiveStep::Respond), (10, LiveStep::Subscribe(0))],
    until: 60,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65010", "3000", 0, 0)],
    published: &[],
})]
#[case::discards_interval_closing_on_live_start(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: -10,
    end: Some(-20),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (-10, LiveStep::Respond),
        (0, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::builds_no_flat_bar_for_missed_interval(WarmupToLive {
    config: DataEngineConfig::default(),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: -10,
    end: Some(-20),
    warmup: &[("0.65000", "1000", -90)],
    steps: &[
        (-10, LiveStep::Respond),
        (0, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::publishes_interval_spanning_gap(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: -30,
    end: Some(-40),
    warmup: &[("0.65000", "1000", -50)],
    steps: &[
        (-30, LiveStep::Respond),
        (-20, LiveStep::Subscribe(0)),
        (-10, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 0,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 0, 0)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 0, 0)],
})]
#[case::publishes_covered_interval_after_warmup_bar(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: -30,
    end: Some(-40),
    warmup: GAP_AFTER_WARMUP_BARS,
    steps: &[
        (-30, LiveStep::Respond),
        (-20, LiveStep::Subscribe(0)),
        (-10, LiveStep::Trade("0.65020", "3000")),
        (10, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 60,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "2000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 60, 60),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 60, 60),
    ],
})]
#[case::discards_interval_while_replaying_held_data(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: -30,
    end: Some(-40),
    warmup: &[("0.65000", "1000", -50)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (70, LiveStep::Trade("0.65020", "3000")),
        (80, LiveStep::Respond),
    ],
    until: 120,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 120, 120)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 120, 120)],
})]
#[case::counts_quiet_interval_history_covers_as_tracked(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", -90)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (5, LiveStep::Respond),
        (10, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::counts_quiet_interval_from_pipeline_as_tracked(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Pipeline,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", -90)],
    steps: &[
        (8, LiveStep::Subscribe(0)),
        (8, LiveStep::Respond),
        (10, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::holds_deferred_close_while_request_replays(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 305,
    end: None,
    warmup: &[("0.65000", "1000", 300)],
    steps: &[
        (305, LiveStep::RespondPartial),
        (305, LiveStep::SubscribeUnrequested),
        (305, LiveStep::Respond),
    ],
    until: 305,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "2000", 300, 300)],
    published: &[],
})]
#[case::open_ended_response_reaches_in_flight_subscription(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: -10,
    end: None,
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (20, LiveStep::Respond),
        (30, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::open_ended_response_stops_before_later_subscription(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: -10,
    end: None,
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (-10, LiveStep::Respond),
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::failed_request_reaches_last_delivered_item(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (5, LiveStep::Fail),
        (10, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::failed_pipeline_request_reaches_last_delivered_item(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Pipeline,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (5, LiveStep::Fail),
        (10, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::discards_late_source_interval_before_live_dependent(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", 2)],
    steps: &[
        (5, LiveStep::Respond),
        (5, LiveStep::Subscribe(1)),
        (400, LiveStep::Subscribe(0)),
        (405, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 600,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 420, 420),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 600, 600),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 420, 420),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 600, 600),
    ],
})]
#[case::keeps_late_warmup_bar_from_live_dependent(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 60,
    end: None,
    warmup: &[("0.65000", "1000", 2)],
    steps: &[
        (60, LiveStep::Respond),
        (60, LiveStep::Subscribe(1)),
        (400, LiveStep::Subscribe(0)),
        (405, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 600,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 420, 420),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 600, 600),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 420, 420),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 600, 600),
    ],
})]
#[case::passes_covered_warmup_bar_to_live_dependent(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 60,
    end: None,
    warmup: &[("0.65000", "1000", 2)],
    steps: &[
        (60, LiveStep::Respond),
        (60, LiveStep::Subscribe(1)),
        (100, LiveStep::Subscribe(0)),
        (105, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 300,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 120, 120),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 300, 300),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 120, 120),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 300, 300),
    ],
})]
#[case::keeps_warmup_bar_closing_at_open_from_live_dependent(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 300,
    end: None,
    warmup: &[("0.65000", "1000", 270)],
    steps: &[
        (300, LiveStep::Respond),
        (300, LiveStep::Subscribe(1)),
        (310, LiveStep::Subscribe(0)),
        (315, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 600,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 360, 360),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 600, 600),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 360, 360),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 600, 600),
    ],
})]
#[case::passes_late_warmup_bar_to_live_tick_dependent(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_TICK_CHAIN,
    route: Route::Client,
    requested: 60,
    end: None,
    warmup: &[("0.65000", "1000", 2)],
    steps: &[
        (60, LiveStep::Respond),
        (60, LiveStep::Subscribe(1)),
        (400, LiveStep::Subscribe(0)),
        (405, LiveStep::Trade("0.65010", "2000")),
        (465, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 480,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 420, 420),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 480, 480),
        ("2-TICK-LAST-INTERNAL", "0.65000", "0.65010", "3000", 420, 420),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 420, 420),
        ("2-TICK-LAST-INTERNAL", "0.65000", "0.65010", "3000", 420, 420),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 480, 480),
    ],
})]
#[case::discards_interval_pipeline_stops_short_of(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Pipeline,
    requested: -30,
    end: None,
    warmup: &[("0.65000", "1000", -40)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Respond),
        (20, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
#[case::skips_interval_pipeline_stops_short_of(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Pipeline,
    requested: -30,
    end: None,
    warmup: &[("0.65000", "1000", -40)],
    steps: &[
        (65, LiveStep::Subscribe(0)),
        (80, LiveStep::Respond),
        (90, LiveStep::Trade("0.65020", "3000")),
        (150, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 180,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 180, 180)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 180, 180)],
})]
#[case::keeps_source_interval_for_dependent_subscribed_alone(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: -1,
    end: None,
    warmup: &[("0.65000", "1000", -90), ("0.65010", "2000", -30)],
    steps: &[(1, LiveStep::Subscribe(1)), (5, LiveStep::Respond)],
    until: 5,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65010", "3000", 0, 0),
    ],
    published: &[],
})]
#[case::keeps_late_warmup_bar_from_unsubscribed_dependent(WarmupToLive {
    config: coverage_config(false),
    bar_types: &[
        "1-MINUTE-LAST-INTERNAL",
        "1-TICK-LAST-INTERNAL@1-MINUTE-INTERNAL",
    ],
    route: Route::Client,
    requested: 60,
    end: None,
    warmup: &[("0.65000", "1000", 2)],
    steps: &[
        (60, LiveStep::Respond),
        (60, LiveStep::Subscribe(1)),
        (100, LiveStep::Unsubscribe(1)),
        (400, LiveStep::Subscribe(0)),
        (405, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 420,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 420, 420),
    ],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 420, 420)],
})]
#[case::caches_gap_spanning_interval_closing_before_completion(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: -30,
    end: Some(-40),
    warmup: &[("0.65000", "1000", -50)],
    steps: &[
        (-20, LiveStep::Subscribe(0)),
        (-10, LiveStep::Trade("0.65020", "3000")),
        (10, LiveStep::Respond),
    ],
    until: 10,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 0, 0)],
    published: &[],
})]
#[case::publishes_covered_interval_after_plain_response(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", -90), ("0.65010", "2000", -30)],
    steps: &[
        (5, LiveStep::Respond),
        (20, LiveStep::Subscribe(0)),
        (30, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
})]
#[case::publishes_covered_interval_after_pipeline(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Pipeline,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", -90), ("0.65010", "2000", -30)],
    steps: &[
        (5, LiveStep::Respond),
        (20, LiveStep::Subscribe(0)),
        (30, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
})]
#[case::publishes_covered_interval_with_end_at_request(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: Some(5),
    warmup: &[("0.65000", "1000", -90), ("0.65010", "2000", -30)],
    steps: &[
        (5, LiveStep::Respond),
        (20, LiveStep::Subscribe(0)),
        (30, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
})]
#[case::publishes_covered_interval_with_end_before_request(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: Some(4),
    warmup: &[("0.65000", "1000", -90), ("0.65010", "2000", -30)],
    steps: &[
        (5, LiveStep::Respond),
        (20, LiveStep::Subscribe(0)),
        (30, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
})]
#[case::publishes_interval_history_ends_at_open_of(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: Some(0),
    warmup: &[("0.65000", "1000", -90), ("0.65010", "2000", -30)],
    steps: &[
        (5, LiveStep::Respond),
        (20, LiveStep::Subscribe(0)),
        (30, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 60,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
})]
#[case::skips_interval_history_ends_just_before(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: Some(-1),
    warmup: &[("0.65000", "1000", -90), ("0.65010", "2000", -30)],
    steps: &[
        (5, LiveStep::Respond),
        (20, LiveStep::Subscribe(0)),
        (30, LiveStep::Trade("0.65020", "3000")),
        (70, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 120,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
    ],
})]
#[case::skips_partial_interval_after_response_while_stopped(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", 2)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Stop),
        (20, LiveStep::Respond),
        (70, LiveStep::Start),
        (80, LiveStep::Trade("0.65020", "3000")),
        (130, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 180,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 180, 180),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 180, 180),
    ],
})]
#[case::skips_partial_interval_after_response_before_stop(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", 2)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (5, LiveStep::Respond),
        (10, LiveStep::Stop),
        (70, LiveStep::Start),
        (80, LiveStep::Trade("0.65020", "3000")),
        (130, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 180,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 180, 180),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 180, 180),
    ],
})]
#[case::skips_partial_chain_intervals_after_response_while_stopped(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", 2)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (5, LiveStep::Subscribe(1)),
        (10, LiveStep::Stop),
        (20, LiveStep::Respond),
        (70, LiveStep::Start),
        (80, LiveStep::Trade("0.65020", "3000")),
        (310, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 600,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 360, 360),
        ("5-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 600, 600),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 360, 360),
        ("5-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 600, 600),
    ],
})]
#[case::keeps_dependent_interval_its_source_was_live_for(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 5,
    end: Some(5),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65000", "1000")),
        (310, LiveStep::Subscribe(1)),
        (320, LiveStep::Respond),
    ],
    until: 320,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ],
    published: &[],
})]
#[case::keeps_dependent_interval_behind_tick_bars(WarmupToLive {
    config: coverage_config(false),
    bar_types: &[
        "1-MINUTE-LAST-INTERNAL",
        "1-TICK-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "5-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL",
    ],
    route: Route::Client,
    requested: 5,
    end: Some(5),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65000", "1000")),
        (310, LiveStep::Subscribe(2)),
        (320, LiveStep::Respond),
    ],
    until: 320,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("1-TICK-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1-TICK-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ],
    published: &[],
})]
#[case::keeps_dependent_interval_behind_volume_bars(WarmupToLive {
    config: coverage_config(false),
    bar_types: &[
        "1-MINUTE-LAST-INTERNAL",
        "1000-VOLUME-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "5-MINUTE-LAST-INTERNAL@1000-VOLUME-INTERNAL",
    ],
    route: Route::Client,
    requested: 5,
    end: Some(5),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65000", "1000")),
        (310, LiveStep::Subscribe(2)),
        (320, LiveStep::Respond),
    ],
    until: 320,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("1000-VOLUME-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1000-VOLUME-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ],
    published: &[],
})]
#[case::keeps_dependent_interval_behind_value_bars(WarmupToLive {
    config: coverage_config(false),
    bar_types: &[
        "1-MINUTE-LAST-INTERNAL",
        "650-VALUE-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "5-MINUTE-LAST-INTERNAL@650-VALUE-INTERNAL",
    ],
    route: Route::Client,
    requested: 5,
    end: Some(5),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65000", "1000")),
        (310, LiveStep::Subscribe(2)),
        (320, LiveStep::Respond),
    ],
    until: 320,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("650-VALUE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("650-VALUE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ],
    published: &[],
})]
#[case::keeps_interval_two_levels_above_live_source(WarmupToLive {
    config: coverage_config(false),
    bar_types: &[
        "1-MINUTE-LAST-INTERNAL",
        "5-MINUTE-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "15-MINUTE-LAST-INTERNAL@5-MINUTE-INTERNAL",
    ],
    route: Route::Client,
    requested: 5,
    end: Some(5),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65000", "1000")),
        (910, LiveStep::Subscribe(2)),
        (920, LiveStep::Respond),
    ],
    until: 920,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 60, 60),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
        ("15-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("15-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 900, 900),
    ],
    published: &[],
})]
#[case::discards_dependent_interval_closed_before_source_live(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 5,
    end: Some(5),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (310, LiveStep::Subscribe(0)),
        (320, LiveStep::Subscribe(1)),
        (330, LiveStep::Respond),
    ],
    until: 330,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
    ],
    published: &[],
})]
#[case::history_reaches_at_most_an_end_after_request(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: Some(10),
    warmup: &[("0.65000", "1000", -30), ("0.65010", "2000", 2)],
    steps: &[
        (70, LiveStep::Subscribe(0)),
        (80, LiveStep::Trade("0.65020", "3000")),
        (90, LiveStep::Respond),
    ],
    until: 120,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 120, 120),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 120, 120),
    ],
})]
#[case::history_reaches_only_requested_windows(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::ShortPipeline,
    requested: 305,
    end: None,
    warmup: &[("0.65000", "1000", -150), ("0.65000", "1000", -110)],
    steps: &[
        (305, LiveStep::Respond),
        (305, LiveStep::RespondEmpty),
        (305, LiveStep::Subscribe(0)),
        (320, LiveStep::Trade("0.65020", "3000")),
        (370, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 420,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 420, 420),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 420, 420),
    ],
})]
#[case::keeps_dependent_interval_of_tick_bars_alone(WarmupToLive {
    config: coverage_config(false),
    bar_types: &[
        "1-TICK-LAST-INTERNAL",
        "5-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL",
    ],
    route: Route::Client,
    requested: 5,
    end: Some(5),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65000", "1000")),
        (310, LiveStep::Subscribe(1)),
        (320, LiveStep::Respond),
    ],
    until: 320,
    cached: &[
        ("1-TICK-LAST-INTERNAL", "0.65000", "0.65000", "1000", -30, -30),
        ("1-TICK-LAST-INTERNAL", "0.65000", "0.65000", "1000", 10, 10),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ],
    published: &[],
})]
#[case::keeps_dependent_interval_of_volume_bars_alone(WarmupToLive {
    config: coverage_config(false),
    bar_types: &[
        "1000-VOLUME-LAST-INTERNAL",
        "5-MINUTE-LAST-INTERNAL@1000-VOLUME-INTERNAL",
    ],
    route: Route::Client,
    requested: 5,
    end: Some(5),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65000", "1000")),
        (310, LiveStep::Subscribe(1)),
        (320, LiveStep::Respond),
    ],
    until: 320,
    cached: &[
        ("1000-VOLUME-LAST-INTERNAL", "0.65000", "0.65000", "1000", -30, -30),
        ("1000-VOLUME-LAST-INTERNAL", "0.65000", "0.65000", "1000", 10, 10),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ],
    published: &[],
})]
#[case::keeps_dependent_interval_of_value_bars_alone(WarmupToLive {
    config: coverage_config(false),
    bar_types: &[
        "650-VALUE-LAST-INTERNAL",
        "5-MINUTE-LAST-INTERNAL@650-VALUE-INTERNAL",
    ],
    route: Route::Client,
    requested: 5,
    end: Some(5),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65000", "1000")),
        (310, LiveStep::Subscribe(1)),
        (320, LiveStep::Respond),
    ],
    until: 320,
    cached: &[
        ("650-VALUE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -30, -30),
        ("650-VALUE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 10, 10),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ],
    published: &[],
})]
#[case::history_reaches_only_queried_points(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::PointPipeline,
    requested: -30,
    end: None,
    warmup: &[("0.65000", "1000", -200)],
    steps: &[
        (-30, LiveStep::Respond),
        (-30, LiveStep::RespondEmpty),
        (-30, LiveStep::Subscribe(0)),
        (-20, LiveStep::Trade("0.65020", "3000")),
        (10, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 60,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 60, 60)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 60, 60)],
})]
// Warmup on 14 November, a restart on the 15th, and the two-day close on the 16th
#[case::keeps_warmup_grid_across_restart(WarmupToLive {
    config: coverage_config(false),
    bar_types: &["2-DAY-LAST-INTERNAL"],
    route: Route::Client,
    requested: 0,
    end: None,
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (0, LiveStep::Respond),
        (0, LiveStep::Subscribe(0)),
        (10, LiveStep::Stop),
        (6_400, LiveStep::Start),
        (6_500, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 92_700,
    cached: &[("2-DAY-LAST-INTERNAL", "0.65000", "0.65020", "4000", 92_700, 92_700)],
    published: &[("2-DAY-LAST-INTERNAL", "0.65000", "0.65020", "4000", 92_700, 92_700)],
})]
#[case::keeps_discarded_source_data_in_dependent(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 30,
    end: None,
    warmup: &[("0.65000", "1000", -150), ("0.65010", "2000", -90), ("0.65020", "3000", 10)],
    steps: &[
        (30, LiveStep::Respond),
        (70, LiveStep::Subscribe(0)),
        (70, LiveStep::Subscribe(1)),
        (80, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 300,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -120, -120),
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65010", "3000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65030", "7000", 300, 300),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65030", "7000", 300, 300),
    ],
})]
#[case::keeps_discarded_source_data_in_dependent_subscribed_first(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 30,
    end: None,
    warmup: &[("0.65000", "1000", -150), ("0.65010", "2000", -90), ("0.65020", "3000", 10)],
    steps: &[
        (30, LiveStep::Respond),
        (70, LiveStep::Subscribe(1)),
        (70, LiveStep::Subscribe(0)),
        (80, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 300,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -120, -120),
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65010", "3000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65030", "7000", 300, 300),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65030", "7000", 300, 300),
    ],
})]
#[case::keeps_discarded_source_data_behind_tick_bars(WarmupToLive {
    config: coverage_config(false),
    bar_types: &[
        "1-MINUTE-LAST-INTERNAL",
        "1-TICK-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "5-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL",
    ],
    route: Route::Client,
    requested: 30,
    end: None,
    warmup: &[("0.65000", "1000", -150), ("0.65010", "2000", -90), ("0.65020", "3000", 10)],
    steps: &[
        (30, LiveStep::Respond),
        (70, LiveStep::Subscribe(0)),
        (70, LiveStep::Subscribe(1)),
        (70, LiveStep::Subscribe(2)),
        (80, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 300,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -120, -120),
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
        ("1-TICK-LAST-INTERNAL", "0.65000", "0.65000", "1000", -120, -120),
        ("1-TICK-LAST-INTERNAL", "0.65010", "0.65010", "2000", -60, -60),
        ("1-TICK-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
        ("1-TICK-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65010", "3000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65030", "7000", 300, 300),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
        ("1-TICK-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
        ("5-MINUTE-LAST-INTERNAL", "0.65020", "0.65030", "7000", 300, 300),
    ],
})]
#[case::discards_dependent_interval_closing_before_live(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 30,
    end: None,
    warmup: &[("0.65000", "1000", -150), ("0.65010", "2000", -90), ("0.65020", "3000", 10)],
    steps: &[
        (30, LiveStep::Respond),
        (310, LiveStep::Subscribe(0)),
        (310, LiveStep::Subscribe(1)),
        (320, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 600,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -120, -120),
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 360, 360),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65010", "3000", 0, 0),
        ("5-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 600, 600),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 360, 360),
        ("5-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 600, 600),
    ],
})]
#[case::skips_partial_interval_after_warmup_bar_while_stopped(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", -150), ("0.65010", "2000", -90), ("0.65020", "3000", 2)],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Stop),
        (20, LiveStep::Respond),
        (70, LiveStep::Start),
        (80, LiveStep::Trade("0.65030", "4000")),
        (130, LiveStep::Trade("0.65040", "5000")),
    ],
    until: 180,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65040", "0.65040", "5000", 180, 180),
    ],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65040", "0.65040", "5000", 180, 180)],
})]
#[case::skips_partial_interval_of_subscription_to_stopped_engine(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", -150), ("0.65010", "2000", -90), ("0.65020", "3000", 2)],
    steps: &[
        (5, LiveStep::Respond),
        (10, LiveStep::Stop),
        (20, LiveStep::Subscribe(0)),
        (70, LiveStep::Start),
        (80, LiveStep::Trade("0.65030", "4000")),
        (130, LiveStep::Trade("0.65040", "5000")),
    ],
    until: 180,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65040", "0.65040", "5000", 180, 180),
    ],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65040", "0.65040", "5000", 180, 180)],
})]
#[case::keeps_interval_left_open_by_restart_after_warmup_bar(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", -150), ("0.65010", "2000", -90), ("0.65020", "3000", 2)],
    steps: &[
        (5, LiveStep::Respond),
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Stop),
        (70, LiveStep::Start),
        (80, LiveStep::Trade("0.65030", "4000")),
    ],
    until: 120,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65030", "7000", 120, 120),
    ],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65030", "7000", 120, 120)],
})]
#[case::keeps_data_around_delayed_close_on_stopped_engine(WarmupToLive {
    config: DataEngineConfig { time_bars_build_delay: 10_000_000, ..coverage_config(false) },
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 30,
    end: None,
    warmup: &[("0.65000", "1000", 20)],
    steps: &[
        (30, LiveStep::Subscribe(0)),
        (35, LiveStep::Stop),
        (65, LiveStep::Respond),
        (66, LiveStep::Start),
        (68, LiveStep::Trade("0.65010", "2000")),
        (80, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 140,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "6000", 130, 130)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "6000", 130, 130)],
})]
#[case::publishes_delayed_close_after_warmup_on_running_engine(WarmupToLive {
    config: DataEngineConfig { time_bars_build_delay: 10_000_000, ..coverage_config(false) },
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 30,
    end: None,
    warmup: &[("0.65000", "1000", 20)],
    steps: &[(30, LiveStep::Subscribe(0)), (65, LiveStep::Respond)],
    until: 80,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 70, 70)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 70, 70)],
})]
#[case::skips_first_live_bar_after_empty_response(WarmupToLive {
    config: coverage_config(true),
    bar_types: MINUTE_BARS,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[],
    steps: &[
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::RespondEmpty),
        (30, LiveStep::Trade("0.65000", "1000")),
        (70, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 120,
    cached: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 120, 120)],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 120, 120)],
})]
#[case::keeps_discarded_source_data_in_live_dependent(WarmupToLive {
    config: coverage_config(false),
    bar_types: MINUTE_CHAIN,
    route: Route::Client,
    requested: 5,
    end: None,
    warmup: &[("0.65000", "1000", 2)],
    steps: &[
        (5, LiveStep::Respond),
        (5, LiveStep::Subscribe(1)),
        (200, LiveStep::Subscribe(0)),
        (250, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 300,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 300, 300),
    ],
    published: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 300, 300),
    ],
})]
#[case::discards_dependent_behind_tick_bars_closing_before_live(WarmupToLive {
    config: coverage_config(false),
    bar_types: &[
        "1-MINUTE-LAST-INTERNAL",
        "1-TICK-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "5-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL",
    ],
    route: Route::Client,
    requested: -10,
    end: Some(-20),
    warmup: &[("0.65000", "1000", -30)],
    steps: &[
        (-10, LiveStep::Respond),
        (5, LiveStep::Subscribe(0)),
        (10, LiveStep::Trade("0.65020", "3000")),
    ],
    until: 300,
    cached: &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
        ("1-TICK-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
    ],
    published: &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
})]
fn test_update_subscriptions_request_history_coverage(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] case: WarmupToLive,
) {
    let _ = stub_msgbus;
    assert_warmup_to_live(&case, audusd_sim, client_id, venue);
}

#[cfg(feature = "streaming")]
#[rstest]
#[case::client_leg_only(
    &[],
    &[("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60)],
)]
#[case::catalog_and_client_legs(
    &[("0.65000", "1000", -100)],
    &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 60, 60),
    ],
)]
fn test_update_subscriptions_request_history_from_catalog_ends_at_request(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] stored: &'static [(&'static str, &'static str, i64)],
    #[case] cached: &'static [ExpectedBar],
) {
    let _ = stub_msgbus;
    let case = WarmupToLive {
        config: coverage_config(false),
        bar_types: MINUTE_BARS,
        route: Route::Catalog(stored),
        requested: -30,
        end: None,
        warmup: &[("0.65010", "2000", -40)],
        steps: &[
            (5, LiveStep::Subscribe(0)),
            (10, LiveStep::Respond),
            (20, LiveStep::Trade("0.65020", "3000")),
        ],
        until: 60,
        cached,
        published: &[(
            "1-MINUTE-LAST-INTERNAL",
            "0.65020",
            "0.65020",
            "3000",
            60,
            60,
        )],
    };

    assert_warmup_to_live(&case, audusd_sim, client_id, venue);
}

#[cfg(feature = "streaming")]
#[rstest]
fn test_update_subscriptions_request_publishes_covered_interval_after_catalog(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let case = WarmupToLive {
        config: coverage_config(true),
        bar_types: MINUTE_BARS,
        route: Route::Catalog(&[("0.65000", "1000", -90)]),
        requested: 5,
        end: None,
        warmup: &[("0.65010", "2000", -30)],
        steps: &[
            (5, LiveStep::Respond),
            (20, LiveStep::Subscribe(0)),
            (30, LiveStep::Trade("0.65020", "3000")),
        ],
        until: 60,
        cached: &[
            ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 0, 0),
            (
                "1-MINUTE-LAST-INTERNAL",
                "0.65020",
                "0.65020",
                "3000",
                60,
                60,
            ),
        ],
        published: &[(
            "1-MINUTE-LAST-INTERNAL",
            "0.65020",
            "0.65020",
            "3000",
            60,
            60,
        )],
    };

    assert_warmup_to_live(&case, audusd_sim, client_id, venue);
}

// Without a client, what the catalog lacks is not fetched. Each file starts at its first trade, so
// the time since the epoch is missing for both instruments, but only the second one stops short of
// the request. With durations, the first window is missing for both
#[cfg(feature = "streaming")]
#[rstest]
fn test_update_subscriptions_request_withholds_coverage_for_unfetched_end(
    audusd_sim: CurrencyPair,
    gbpusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    #[values(&[0], &[1], &[0, 1])] members: &[usize],
    #[values(None, Some(&[][..]), Some(&[60, 60][..]))] durations: Option<&[u64]>,
) {
    let _ = stub_msgbus;
    let requested = UnixNanos::from(boundary_ts(5));
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    clock.borrow_mut().set_time(requested);
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_ids = [audusd_sim.id, gbpusd_sim.id];

    for instrument in [audusd_sim, gbpusd_sim] {
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(instrument))
            .unwrap();
    }

    let mut data_engine = DataEngine::new(
        Rc::<RefCell<VirtualClock>>::clone(&clock),
        Rc::clone(&cache),
        Some(coverage_config(false)),
    );

    let catalog_dir = CatalogTempDir::new("unfetched-instrument");
    let catalog = ParquetDataCatalog::builder()
        .uri(catalog_dir.path())
        .build()
        .unwrap();

    for (instrument_id, trades, covered) in [
        (
            instrument_ids[0],
            [("0.65000", "1000", -90), ("0.65010", "2000", -30)],
            5,
        ),
        (
            instrument_ids[1],
            [("0.80000", "3000", -90), ("0.80010", "4000", -50)],
            -50,
        ),
    ] {
        let trades = trades.map(|(price, size, secs)| {
            make_boundary_trade(instrument_id, price, size, boundary_ts(secs))
        });
        catalog
            .write_to_parquet(
                &trades,
                Some(UnixNanos::from(boundary_ts(-90))),
                Some(UnixNanos::from(boundary_ts(covered))),
                None,
            )
            .unwrap();
    }

    data_engine.register_catalog(Box::new(catalog), None);

    let bar_types: Vec<BarType> = members
        .iter()
        .map(|&i| BarType::from(format!("{}-1-MINUTE-LAST-INTERNAL", instrument_ids[i]).as_str()))
        .collect();
    let mut params = json!({
        "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "update_subscriptions": true,
    });
    let mut start = None;

    if let Some(durations) = durations {
        params["time_range_generator"] = json!("");

        if !durations.is_empty() {
            params["durations_seconds"] = json!(durations);
            start = Some(UnixNanos::from(boundary_ts(-180)).to_datetime_utc());
        }
    }

    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            members
                .iter()
                .map(|&i| instrument_ids[i])
                .collect::<Vec<_>>(),
            start,
            None,
            None,
            None,
            UUID4::new(),
            requested,
            Some(serde_json::from_value(params).unwrap()),
        ),
    )));

    advance_clock_and_dispatch(&clock, 5 * SEC);

    for &bar_type in &bar_types {
        data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
            SubscribeBars::new(
                bar_type,
                None,
                Some(bar_type.instrument_id().venue),
                UUID4::new(),
                requested,
                None,
                None,
            ),
        )));
    }

    advance_clock_and_dispatch(&clock, 50 * SEC);

    let cached: Vec<Vec<Bar>> = bar_types
        .iter()
        .map(|bar_type| {
            let mut series = cache.borrow().bars(bar_type).unwrap_or_default();
            series.reverse();
            series
        })
        .collect();
    let complete: [&[ExpectedBar]; 2] = [
        &[
            (
                "1-MINUTE-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "1000",
                -60,
                -60,
            ),
            ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65010", "2000", 0, 0),
        ],
        &[(
            "1-MINUTE-LAST-INTERNAL",
            "0.80000",
            "0.80000",
            "3000",
            -60,
            -60,
        )],
    ];
    let expected: Vec<Vec<Bar>> = members
        .iter()
        .map(|&i| boundary_bars(instrument_ids[i], complete[i]))
        .collect();
    assert_eq!(cached, expected);
}

#[rstest]
fn test_update_subscriptions_request_failed_for_one_instrument_claims_no_coverage(
    audusd_sim: CurrencyPair,
    gbpusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let requested = UnixNanos::from(boundary_ts(5));
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    clock.borrow_mut().set_time(requested);
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_ids = [audusd_sim.id, gbpusd_sim.id];

    for instrument in [audusd_sim, gbpusd_sim] {
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(instrument))
            .unwrap();
    }

    let mut data_engine = DataEngine::new(
        Rc::<RefCell<VirtualClock>>::clone(&clock),
        Rc::clone(&cache),
        Some(coverage_config(false)),
    );
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_types =
        instrument_ids.map(|id| BarType::from(format!("{id}-1-MINUTE-LAST-INTERNAL").as_str()));
    let params: Params = serde_json::from_value(json!({
        "bar_types": bar_types.map(|bar_type| bar_type.to_string()),
        "update_subscriptions": true,
    }))
    .unwrap();
    let request_id = UUID4::new();
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_ids.to_vec(),
            None,
            None,
            None,
            Some(client_id),
            request_id,
            requested,
            Some(params.clone()),
        ),
    )));

    advance_clock_and_dispatch(&clock, 5 * SEC);

    for bar_type in bar_types {
        data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
            SubscribeBars::new(
                bar_type,
                Some(client_id),
                Some(venue),
                UUID4::new(),
                requested,
                None,
                None,
            ),
        )));
    }

    // The second instrument stops at its first trade, the first one goes on
    let trades = vec![
        make_boundary_trade(instrument_ids[1], "0.80000", "4000", boundary_ts(-50)),
        make_boundary_trade(instrument_ids[0], "0.65000", "1000", boundary_ts(-30)),
        make_boundary_trade(instrument_ids[0], "0.65010", "2000", boundary_ts(2)),
    ];
    data_engine.request_failed(DataRequestFailed {
        request_id,
        reason: "Request timed out".to_owned(),
        response: Some(DataResponse::Trades(TradesResponse::new(
            request_id,
            client_id,
            instrument_ids.to_vec(),
            trades,
            None,
            None,
            requested,
            Some(params),
        ))),
    });
    advance_clock_and_dispatch(&clock, 50 * SEC);

    let cached = bar_types.map(|bar_type| {
        let mut series = cache.borrow().bars(&bar_type).unwrap_or_default();
        series.reverse();
        series
    });
    let expected = boundary_bars(
        instrument_ids[0],
        &[
            ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 0, 0),
            (
                "1-MINUTE-LAST-INTERNAL",
                "0.65010",
                "0.65010",
                "2000",
                60,
                60,
            ),
        ],
    );
    assert_eq!(cached, [expected, Vec::new()]);
}

#[rstest]
#[case::tick(
    &[
        "5-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL",
        "1-TICK-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "1-MINUTE-LAST-INTERNAL",
    ],
    &[
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
        ("1-TICK-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ]
)]
#[case::volume(
    &[
        "5-MINUTE-LAST-INTERNAL@1000-VOLUME-INTERNAL",
        "1000-VOLUME-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "1-MINUTE-LAST-INTERNAL",
    ],
    &[
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
        ("1000-VOLUME-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ]
)]
#[case::value(
    &[
        "5-MINUTE-LAST-INTERNAL@650-VALUE-INTERNAL",
        "650-VALUE-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "1-MINUTE-LAST-INTERNAL",
    ],
    &[
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
        ("650-VALUE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 300, 300),
    ]
)]
fn test_update_subscriptions_request_closes_time_source_behind_other_bars(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] bar_types: &'static [&'static str],
    #[case] cached: &'static [ExpectedBar],
    #[values(
        &[(305, LiveStep::Respond), (305, LiveStep::Subscribe(0))],
        &[
            (305, LiveStep::Respond),
            (305, LiveStep::Subscribe(0)),
            (305, LiveStep::Subscribe(1)),
            (305, LiveStep::Subscribe(2)),
        ]
    )]
    steps: &'static [(i64, LiveStep)],
) {
    let _ = stub_msgbus;
    let case = WarmupToLive {
        config: coverage_config(false),
        bar_types,
        route: Route::Client,
        requested: 305,
        end: None,
        warmup: &[("0.65000", "1000", 270)],
        steps,
        until: 305,
        cached,
        published: &[],
    };

    assert_warmup_to_live(&case, audusd_sim, client_id, venue);
}

// One source bar completes three volume bars at the five-minute close
#[rstest]
#[case::closed_going_live(305, &[("0.65000", "3000", 270)], 0)]
#[case::closed_by_later_data(335, &[("0.65000", "3000", 270), ("0.65000", "1000", 330)], 0)]
#[case::closed_behind_unsubscribed_dependent(305, &[("0.65000", "3000", 270)], 2)]
fn test_update_subscriptions_request_keeps_same_time_warmup_bars_together(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] requested: i64,
    #[case] warmup: &'static [(&'static str, &'static str, i64)],
    #[case] subscribed: usize,
) {
    let _ = stub_msgbus;
    let case = WarmupToLive {
        config: coverage_config(false),
        bar_types: &[
            "5-MINUTE-LAST-INTERNAL@1000-VOLUME-INTERNAL",
            "1000-VOLUME-LAST-INTERNAL@1-MINUTE-INTERNAL",
            "1-MINUTE-LAST-INTERNAL",
        ],
        route: Route::Client,
        requested,
        end: None,
        warmup,
        steps: vec![
            (requested, LiveStep::Respond),
            (requested, LiveStep::Subscribe(subscribed)),
        ]
        .leak(),
        until: requested,
        cached: &[
            (
                "5-MINUTE-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "3000",
                300,
                300,
            ),
            (
                "1000-VOLUME-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "1000",
                300,
                300,
            ),
            (
                "1000-VOLUME-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "1000",
                300,
                300,
            ),
            (
                "1000-VOLUME-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "1000",
                300,
                300,
            ),
            (
                "1-MINUTE-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "3000",
                300,
                300,
            ),
        ],
        published: &[],
    };

    assert_warmup_to_live(&case, audusd_sim, client_id, venue);
}

// The ten-minute bar defers only once the five-minute bar it depends on closes
#[rstest]
fn test_update_subscriptions_request_closes_every_deferred_warmup_interval(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let case = WarmupToLive {
        config: coverage_config(false),
        bar_types: &[
            "10-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL",
            "1-TICK-LAST-INTERNAL@5-MINUTE-INTERNAL",
            "5-MINUTE-LAST-INTERNAL@1000-VOLUME-INTERNAL",
            "1000-VOLUME-LAST-INTERNAL@1-MINUTE-INTERNAL",
            "1-MINUTE-LAST-INTERNAL",
        ],
        route: Route::Client,
        requested: 305,
        end: None,
        warmup: &[("0.65000", "1000", 270)],
        steps: &[(305, LiveStep::Respond), (305, LiveStep::Subscribe(4))],
        until: 305,
        cached: &[
            (
                "10-MINUTE-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "1000",
                300,
                300,
            ),
            (
                "1-TICK-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "1000",
                300,
                300,
            ),
            (
                "5-MINUTE-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "1000",
                300,
                300,
            ),
            (
                "1000-VOLUME-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "1000",
                300,
                300,
            ),
            (
                "1-MINUTE-LAST-INTERNAL",
                "0.65000",
                "0.65000",
                "1000",
                300,
                300,
            ),
        ],
        published: &[],
    };

    assert_warmup_to_live(&case, audusd_sim, client_id, venue);
}

#[rstest]
#[case::tick(
    &[
        "5-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL",
        "1-TICK-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "1-MINUTE-LAST-INTERNAL",
    ],
    &[
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 300, 300),
        ("1-TICK-LAST-INTERNAL", "0.65000", "0.65000", "1000", 240, 240),
        ("1-TICK-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 240, 240),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
    ],
    &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
        ("1-TICK-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 300, 300),
    ]
)]
// One source bar completes three volume bars at the five-minute close
#[case::volume(
    &[
        "5-MINUTE-LAST-INTERNAL@1000-VOLUME-INTERNAL",
        "1000-VOLUME-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "1-MINUTE-LAST-INTERNAL",
    ],
    &[
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 300, 300),
        ("1000-VOLUME-LAST-INTERNAL", "0.65000", "0.65000", "1000", 240, 240),
        ("1000-VOLUME-LAST-INTERNAL", "0.65020", "0.65020", "1000", 300, 300),
        ("1000-VOLUME-LAST-INTERNAL", "0.65020", "0.65020", "1000", 300, 300),
        ("1000-VOLUME-LAST-INTERNAL", "0.65020", "0.65020", "1000", 300, 300),
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", 240, 240),
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
    ],
    &[
        ("1-MINUTE-LAST-INTERNAL", "0.65020", "0.65020", "3000", 300, 300),
        ("1000-VOLUME-LAST-INTERNAL", "0.65020", "0.65020", "1000", 300, 300),
        ("1000-VOLUME-LAST-INTERNAL", "0.65020", "0.65020", "1000", 300, 300),
        ("1000-VOLUME-LAST-INTERNAL", "0.65020", "0.65020", "1000", 300, 300),
        ("5-MINUTE-LAST-INTERNAL", "0.65000", "0.65020", "4000", 300, 300),
    ]
)]
fn test_update_subscriptions_request_closes_time_source_behind_other_bars_live(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] bar_types: &'static [&'static str],
    #[case] cached: &'static [ExpectedBar],
    #[case] published: &'static [ExpectedBar],
) {
    let _ = stub_msgbus;
    let case = WarmupToLive {
        config: coverage_config(false),
        bar_types,
        route: Route::Client,
        requested: 250,
        end: None,
        warmup: &[("0.65000", "1000", 220)],
        steps: &[
            (250, LiveStep::Respond),
            (250, LiveStep::Subscribe(0)),
            (250, LiveStep::Subscribe(1)),
            (250, LiveStep::Subscribe(2)),
            (255, LiveStep::Trade("0.65020", "3000")),
            (300, LiveStep::FireFiveMinuteFirst),
        ],
        until: 300,
        cached,
        published,
    };

    assert_warmup_to_live(&case, audusd_sim, client_id, venue);
}

#[rstest]
#[case::nothing_replayed(None, true)]
#[case::middle_replayed(Some("1-TICK-LAST-INTERNAL"), false)]
#[case::source_replayed(Some("1-MINUTE-LAST-INTERNAL"), false)]
fn test_right_open_time_bar_behind_other_bars_closes_before_data(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] replayed: Option<&str>,
    #[case] closes_before_data: bool,
) {
    let _ = stub_msgbus;
    let now = UnixNanos::from(boundary_ts(5));
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    clock.borrow_mut().set_time(now);
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let config = DataEngineConfig {
        time_bars_interval_type: RightOpen,
        ..Default::default()
    };
    let mut data_engine = DataEngine::new(
        Rc::<RefCell<VirtualClock>>::clone(&clock),
        Rc::clone(&cache),
        Some(config),
    );
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_types: Vec<BarType> = [
        "5-MINUTE-LAST-INTERNAL@1-TICK-INTERNAL",
        "1-TICK-LAST-INTERNAL@1-MINUTE-INTERNAL",
        "1-MINUTE-LAST-INTERNAL",
    ]
    .iter()
    .map(|spec| BarType::from(format!("{instrument_id}-{spec}").as_str()))
    .collect();

    for bar_type in &bar_types {
        data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
            SubscribeBars::new(
                *bar_type,
                Some(client_id),
                Some(venue),
                UUID4::new(),
                now,
                None,
                None,
            ),
        )));
    }

    let replayed = replayed.map(|spec| BarType::from(format!("{instrument_id}-{spec}").as_str()));
    let close = UnixNanos::from(boundary_ts(300));
    let events = clock.borrow_mut().advance_time(close, true);
    let five_minute = format!("{instrument_id}-5-MINUTE-LAST-INTERNAL");
    let handler = clock
        .borrow()
        .match_handlers(events)
        .into_iter()
        .find(|handler| {
            handler.event.ts_event == close && handler.event.name.ends_with(&five_minute)
        })
        .unwrap();

    assert_eq!(
        data_engine.is_time_bar_close_before_data(&handler, |bar_type| Some(bar_type) == replayed),
        closes_before_data,
    );
}

// Runs a warmup request with `update_subscriptions` through `case` and asserts the bars
fn assert_warmup_to_live(
    case: &WarmupToLive,
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
) {
    let requested = UnixNanos::from(boundary_ts(case.requested));
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    clock.borrow_mut().set_time(requested);
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(
        Rc::<RefCell<VirtualClock>>::clone(&clock),
        Rc::clone(&cache),
        Some(case.config.clone()),
    );
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_types: Vec<BarType> = case
        .bar_types
        .iter()
        .map(|spec| BarType::from(format!("{instrument_id}-{spec}").as_str()))
        .collect();
    let (handler, published) = get_typed_message_saving_handler::<Bar>(None);

    for bar_type in &bar_types {
        let topic = switchboard::get_bars_topic(bar_type.standard());
        // Records each bar before any aggregator reacts to it
        msgbus::subscribe_bars(topic.into(), handler.clone(), Some(10));
    }

    #[cfg(feature = "streaming")]
    let _catalog_dir = match case.route {
        Route::Catalog(stored) => Some(register_trade_catalog(
            &mut data_engine,
            instrument_id,
            stored,
        )),
        Route::Client | Route::Pipeline | Route::ShortPipeline | Route::PointPipeline => None,
    };

    let mut params = json!({
        "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "update_subscriptions": true,
    });

    let duration = match case.route {
        Route::Pipeline => Some(1_000),
        Route::ShortPipeline | Route::PointPipeline => Some(100),
        _ => None,
    };

    if let Some(duration) = duration {
        params["time_range_generator"] = json!("");
        params["durations_seconds"] = json!([duration]);
        params["point_data"] = json!(matches!(case.route, Route::PointPipeline));
    }

    let params: Params = serde_json::from_value(params).unwrap();
    let request_id = UUID4::new();
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_id,
            duration.map(|_| UnixNanos::from(boundary_ts(-200)).to_datetime_utc()),
            case.end
                .map(|secs| UnixNanos::from(boundary_ts(secs)).to_datetime_utc()),
            None,
            Some(client_id),
            request_id,
            requested,
            Some(params.clone()),
        ),
    )));

    // A pipeline waits on its latest child request
    let response_id = || {
        if matches!(case.route, Route::Client) {
            return request_id;
        }

        recorder
            .borrow()
            .iter()
            .rev()
            .find_map(|command| match command {
                DataCommand::Request(RequestCommand::Trades(child)) => Some(child.request_id),
                _ => None,
            })
            .unwrap()
    };
    let advance = |secs: i64| {
        let now = clock.borrow().timestamp_ns().as_u64();
        advance_clock_and_dispatch(&clock, boundary_ts(secs) - now);
    };
    // The command carries no time, the engine dates the subscription by its own clock
    let subscribe = |data_engine: &mut DataEngine, bar_type: BarType| {
        data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
            SubscribeBars::new(
                bar_type,
                Some(client_id),
                Some(venue),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ),
        )));
    };

    for (at, step) in case.steps {
        if !matches!(step, LiveStep::FireFiveMinuteFirst) {
            advance(*at);
        }

        let now = UnixNanos::from(boundary_ts(*at));
        let respond = |warmup: &[(&str, &str, i64)]| {
            let trades: Vec<TradeTick> = warmup
                .iter()
                .map(|(price, size, secs)| {
                    make_boundary_trade(instrument_id, price, size, boundary_ts(*secs))
                })
                .collect();
            DataResponse::Trades(TradesResponse::new(
                response_id(),
                client_id,
                instrument_id,
                trades,
                None,
                None,
                now,
                Some(params.clone()),
            ))
        };

        match *step {
            LiveStep::FireFiveMinuteFirst => {
                let events = clock.borrow_mut().advance_time(now, true);
                let mut handlers = clock.borrow().match_handlers(events);
                handlers.sort_by_key(|handler| !handler.event.name.contains("-5-MINUTE-"));

                for handler in handlers {
                    handler.run();
                }
            }
            LiveStep::Respond => data_engine.response(respond(case.warmup)),
            LiveStep::RespondPartial => {
                let partial = DataResponseEnvelope::new(respond(case.warmup), false, None);
                data_engine.response_envelope(partial);
            }
            LiveStep::RespondEmpty => data_engine.response(respond(&[])),
            LiveStep::Fail => data_engine.request_failed(DataRequestFailed {
                request_id: response_id(),
                reason: "Request timed out".to_owned(),
                response: Some(respond(case.warmup)),
            }),
            LiveStep::Subscribe(index) => subscribe(&mut data_engine, bar_types[index]),
            LiveStep::SubscribeUnrequested => subscribe(
                &mut data_engine,
                BarType::from(format!("{instrument_id}-1-MINUTE-BID-INTERNAL").as_str()),
            ),
            LiveStep::Unsubscribe(index) => {
                // The engine keeps an aggregator while its topic has other subscribers
                let topic = switchboard::get_bars_topic(bar_types[index].standard());
                msgbus::unsubscribe_bars(topic.into(), &handler);
                data_engine.execute(DataCommand::Unsubscribe(UnsubscribeCommand::Bars(
                    UnsubscribeBars::new(
                        bar_types[index],
                        Some(client_id),
                        Some(venue),
                        UUID4::new(),
                        now,
                        None,
                        None,
                    ),
                )));
                msgbus::subscribe_bars(topic.into(), handler.clone(), Some(10));
            }
            LiveStep::Stop => data_engine.stop(),
            LiveStep::Start => data_engine.start(),
            LiveStep::Trade(price, size) => {
                data_engine.process_data(Data::Trade(make_boundary_trade(
                    instrument_id,
                    price,
                    size,
                    now.as_u64(),
                )));
            }
        }
    }
    advance(case.until);

    let cached: Vec<Bar> = bar_types
        .iter()
        .flat_map(|bar_type| {
            let cache = cache.borrow();
            let mut series = cache.bars(&bar_type.standard()).unwrap_or_default();
            series.reverse();
            series
        })
        .collect();

    assert_eq!(cached, boundary_bars(instrument_id, case.cached));
    assert_eq!(
        published.get_messages(),
        boundary_bars(instrument_id, case.published)
    );
}

#[cfg(feature = "streaming")]
fn register_trade_catalog(
    data_engine: &mut DataEngine,
    instrument_id: InstrumentId,
    stored: &[(&str, &str, i64)],
) -> CatalogTempDir {
    let catalog_dir = CatalogTempDir::new("warmup-to-live");
    let catalog = ParquetDataCatalog::builder()
        .uri(catalog_dir.path())
        .build()
        .unwrap();
    let trades: Vec<TradeTick> = stored
        .iter()
        .map(|(price, size, secs)| {
            make_boundary_trade(instrument_id, price, size, boundary_ts(*secs))
        })
        .collect();

    // The file covers all time up to its last trade, so the client serves what follows
    if let Some(last) = trades.last() {
        catalog
            .write_to_parquet(
                &trades,
                Some(UnixNanos::default()),
                Some(last.ts_init),
                None,
            )
            .unwrap();
    }

    data_engine.register_catalog(Box::new(catalog), None);
    catalog_dir
}

#[rstest]
#[case::merges_into_next_bar(
    false,
    &[
        ("1-MINUTE-LAST-INTERNAL", "0.65000", "0.65000", "1000", -60, -60),
        ("1-MINUTE-LAST-INTERNAL", "0.65010", "0.65020", "5000", 60, 60),
        ("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120),
    ],
)]
#[case::skips_partial_interval_again(
    true,
    &[("1-MINUTE-LAST-INTERNAL", "0.65030", "0.65030", "4000", 120, 120)],
)]
fn test_engine_start_keeps_interval_left_open_by_stop(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] skip_first_non_full_bar: bool,
    #[case] expected: &[ExpectedBar],
) {
    let _ = stub_msgbus;
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    clock
        .borrow_mut()
        .set_time(UnixNanos::from(boundary_ts(-100)));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let config = DataEngineConfig {
        time_bars_build_with_no_updates: false,
        time_bars_skip_first_non_full_bar: skip_first_non_full_bar,
        ..Default::default()
    };
    let mut data_engine = DataEngine::new(
        Rc::<RefCell<VirtualClock>>::clone(&clock),
        Rc::clone(&cache),
        Some(config),
    );
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-MINUTE-LAST-INTERNAL").as_str());
    let (handler, published) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler, None);
    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
        SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));

    let trade = |data_engine: &mut DataEngine, price: &str, size: &str, secs: i64| {
        let ts = boundary_ts(secs);
        let now = clock.borrow().timestamp_ns().as_u64();
        advance_clock_and_dispatch(&clock, ts - now);
        data_engine.process_data(Data::Trade(make_boundary_trade(
            instrument_id,
            price,
            size,
            ts,
        )));
    };
    trade(&mut data_engine, "0.65000", "1000", -90);
    trade(&mut data_engine, "0.65010", "2000", -30);

    data_engine.stop();
    clock.borrow_mut().set_time(UnixNanos::from(boundary_ts(5)));
    let published_before_start = published.get_messages();
    data_engine.start();
    let published_at_start = published.get_messages();

    trade(&mut data_engine, "0.65020", "3000", 10);
    trade(&mut data_engine, "0.65030", "4000", 70);
    advance_clock_and_dispatch(&clock, 50 * SEC);

    let expected = boundary_bars(instrument_id, expected);
    assert_eq!(published_at_start, published_before_start);
    assert_eq!(published.get_messages(), expected);
}

#[rstest]
#[case::live_subscription_retained(false)]
#[case::live_subscription_released(true)]
fn test_request_bar_aggregation_after_unsubscribe(
    #[case] unsubscribe_before_response: bool,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    const SECOND: u64 = 1_000_000_000;

    // Zero timer starts mean now, so use a nonzero five-minute boundary
    let open_ns = 1_700_000_100 * SECOND;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument = equity_aapl();
    let venue = instrument.id().venue;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::Equity(instrument))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let source_type = BarType::from("AAPL.XNAS-1-MINUTE-LAST-EXTERNAL");
    let composite = BarType::from("AAPL.XNAS-5-MINUTE-LAST-INTERNAL@1-MINUTE-EXTERNAL");
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [composite.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    let (response_handler, response_saver) =
        get_typed_message_saving_handler::<DataResponseEnvelope>(None);
    msgbus::register_response_handler(&request_id, response_handler);
    data_engine
        .execute_request(RequestCommand::Bars(RequestBars::new(
            source_type,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        )))
        .unwrap();

    let (handler, live_saver) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(composite.standard());
    msgbus::subscribe_bars(topic.into(), handler.clone(), None);
    data_engine
        .execute_subscribe(SubscribeCommand::Bars(SubscribeBars::new(
            composite,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )))
        .unwrap();

    let unsubscribe = UnsubscribeCommand::Bars(UnsubscribeBars::new(
        composite,
        Some(client_id),
        Some(venue),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    ));

    if unsubscribe_before_response {
        // Release the exact-topic handler before the command, as DataActorCore does
        msgbus::unsubscribe_bars(topic.into(), &handler);
        data_engine.execute_unsubscribe(&unsubscribe).unwrap();
    }

    let subscriptions_before_response = data_engine.subscribed_bars();
    let source_unsubscribed = recorder.borrow().iter().any(|command| {
        matches!(
            command,
            DataCommand::Unsubscribe(UnsubscribeCommand::Bars(cmd))
                if cmd.single_bar_type().ok() == Some(source_type)
        )
    });
    let source: Vec<_> = (0..5)
        .map(|minute| {
            let close_time = UnixNanos::from(open_ns + (minute + 1) * 60 * SECOND);
            Bar::new(
                source_type,
                Price::from(format!("{}.00", 100 + minute).as_str()),
                Price::from(format!("{}.00", 102 + minute).as_str()),
                Price::from(format!("{}.00", 99 + minute).as_str()),
                Price::from(format!("{}.00", 101 + minute).as_str()),
                Quantity::from("10"),
                close_time,
                close_time,
            )
        })
        .collect();
    data_engine.response(DataResponse::Bars(BarsResponse::new(
        request_id,
        client_id,
        source_type,
        source.clone(),
        None,
        None,
        UnixNanos::from(open_ns + 300 * SECOND),
        Some(params),
    )));

    // Capture the results before normal teardown can affect their observability
    let cached_source = cache.borrow().bars(&source_type).unwrap_or_default();
    let aggregated = cache
        .borrow()
        .bars(&composite.standard())
        .unwrap_or_default();
    let responses = response_saver.get_messages();
    let handler_consumed = stub_msgbus
        .borrow()
        .get_response_handler(&request_id)
        .is_none();
    let subscriptions_after_response = data_engine.subscribed_bars();

    if !unsubscribe_before_response {
        msgbus::unsubscribe_bars(topic.into(), &handler);
        data_engine.execute_unsubscribe(&unsubscribe).unwrap();
    }
    data_engine.stop();
    data_engine.dispose();

    assert_eq!(source_unsubscribed, unsubscribe_before_response);
    assert_eq!(cached_source.len(), source.len());
    assert!(source.iter().all(|bar| cached_source.contains(bar)));
    assert_eq!(responses.len(), 1);
    assert!(responses[0].completed());
    assert!(responses[0].failure_reason().is_none());
    let Some(DataResponse::Bars(response)) = responses[0].response() else {
        panic!("Expected the original historical bars response");
    };
    assert_eq!(response.data.as_ref(), source.as_slice());
    assert!(handler_consumed);
    assert!(live_saver.get_messages().is_empty());

    if unsubscribe_before_response {
        assert!(subscriptions_before_response.is_empty());
        assert!(subscriptions_after_response.is_empty());
    } else {
        assert!(subscriptions_before_response.contains(&composite.standard()));
        assert!(subscriptions_after_response.contains(&composite.standard()));
    }

    assert_eq!(
        aggregated,
        vec![Bar::new(
            composite.standard(),
            Price::from("100.00"),
            Price::from("106.00"),
            Price::from("99.00"),
            Price::from("105.00"),
            Quantity::from("50"),
            UnixNanos::from(1_700_000_400_000_000_000),
            UnixNanos::from(1_700_000_400_000_000_000),
        )],
    );
}

/// The fork's twin of `test_request_bar_aggregation_after_unsubscribe`: a kept request builds
/// 5-MINUTE bars from five trades while their subscription is retained or released before its
/// answer. Its answer builds the one bar either way; a retained subscription takes the builder
/// over at the end, with nothing to publish; a released one leaves it to the request.
#[rstest]
#[case::live_subscription_retained(false)]
#[case::live_subscription_released(true)]
fn test_kept_five_minute_bars_after_unsubscribe_build_from_trades(
    #[case] unsubscribe_before_response: bool,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    const SECOND: u64 = 1_000_000_000;

    // Zero timer starts mean now, so use a nonzero five-minute boundary; the engine clock reads
    // the window's end
    let open_ns = 1_700_000_100 * SECOND;
    let end_ns = open_ns + 300 * SECOND;
    let clock = data_engine_clock_at(end_ns);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument = equity_aapl();
    let instrument_id = instrument.id();
    let venue = instrument_id.venue;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::Equity(instrument))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let five_minute = BarType::from("AAPL.XNAS-5-MINUTE-LAST-INTERNAL");
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [five_minute.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    let (response_handler, response_saver) =
        get_typed_message_saving_handler::<DataResponseEnvelope>(None);
    msgbus::register_response_handler(&request_id, response_handler);
    data_engine
        .execute_request(RequestCommand::Trades(RequestTrades::new(
            instrument_id,
            Some(UnixNanos::from(open_ns).to_datetime_utc()),
            Some(UnixNanos::from(end_ns).to_datetime_utc()),
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        )))
        .unwrap();

    let (handler, live_saver) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(five_minute);
    msgbus::subscribe_bars(topic.into(), handler.clone(), None);
    data_engine
        .execute_subscribe(SubscribeCommand::Bars(SubscribeBars::new(
            five_minute,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )))
        .unwrap();

    let unsubscribe = UnsubscribeCommand::Bars(UnsubscribeBars::new(
        five_minute,
        Some(client_id),
        Some(venue),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    ));

    if unsubscribe_before_response {
        // Release the exact-topic handler before the command, as DataActorCore does
        msgbus::unsubscribe_bars(topic.into(), &handler);
        data_engine.execute_unsubscribe(&unsubscribe).unwrap();
    }

    let subscriptions_before_response = data_engine.subscribed_bars();
    let source_unsubscribed = recorder.borrow().iter().any(|command| {
        matches!(
            command,
            DataCommand::Unsubscribe(UnsubscribeCommand::Trades(_))
        )
    });
    let trades: Vec<_> = (0..5)
        .map(|minute| {
            make_trade(
                instrument_id,
                &format!("{}.00", 100 + minute),
                10,
                &format!("history-{minute}"),
                open_ns + (minute + 1) * 60 * SECOND,
            )
        })
        .collect();
    data_engine.response_envelope(DataResponseEnvelope::new(
        DataResponse::Trades(TradesResponse::new(
            request_id,
            client_id,
            instrument_id,
            trades.clone(),
            None,
            None,
            UnixNanos::from(end_ns),
            Some(params),
        )),
        true,
        None,
    ));

    // Capture the results before normal teardown can affect their observability
    let cached_trades = cache.borrow().trades(&instrument_id).unwrap_or_default();
    let aggregated = cache.borrow().bars(&five_minute).unwrap_or_default();
    let responses = response_saver.get_messages();
    let handler_consumed = stub_msgbus
        .borrow()
        .get_response_handler(&request_id)
        .is_none();
    let subscriptions_after_response = data_engine.subscribed_bars();

    if !unsubscribe_before_response {
        msgbus::unsubscribe_bars(topic.into(), &handler);
        data_engine.execute_unsubscribe(&unsubscribe).unwrap();
    }
    data_engine.stop();
    data_engine.dispose();

    assert_eq!(source_unsubscribed, unsubscribe_before_response);
    assert_eq!(cached_trades.len(), trades.len());
    assert!(trades.iter().all(|trade| cached_trades.contains(trade)));
    assert_eq!(responses.len(), 1);
    assert!(responses[0].completed());
    assert!(responses[0].failure_reason().is_none());
    let Some(DataResponse::Trades(response)) = responses[0].response() else {
        panic!("Expected the original historical trades response");
    };
    assert_eq!(response.data.as_ref(), trades.as_slice());
    assert!(handler_consumed);
    assert!(live_saver.get_messages().is_empty());

    if unsubscribe_before_response {
        assert!(subscriptions_before_response.is_empty());
        assert!(subscriptions_after_response.is_empty());
    } else {
        assert!(subscriptions_before_response.contains(&five_minute));
        assert!(subscriptions_after_response.contains(&five_minute));
    }

    assert_eq!(
        aggregated,
        vec![Bar::new(
            five_minute,
            Price::from("100.00"),
            Price::from("104.00"),
            Price::from("100.00"),
            Price::from("104.00"),
            Quantity::from("50"),
            UnixNanos::from(end_ns),
            UnixNanos::from(end_ns),
        )],
    );
}

/// A kept request's trades answer whose source had data only up to `E` (it carries
/// `available_end` and ends the instant before it) drains the kept builder through `E`, not
/// through the request's end: no bar that would close between them is built. The requester gets
/// that end and the last trade's exchange time. An answer without `available_end` drains
/// through the request's end, as before.
#[rstest]
#[case::clamped(true)]
#[case::not_clamped(false)]
fn test_kept_builders_drain_through_a_trades_answers_real_end(
    #[case] clamped: bool,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    use nautilus_common::messages::data::{PARAMS_AVAILABLE_END, PARAMS_LAST_TRADE_EXCHANGE_TS};

    const SECOND: u64 = 1_000_000_000;

    let _ = stub_msgbus;
    let open_ns = 1_700_000_100 * SECOND;
    let end_ns = open_ns + 300 * SECOND;
    let available_end = open_ns + 150 * SECOND;
    let last_trade_exchange_ts = open_ns + 90 * SECOND - 5_000_000;
    let clock = data_engine_clock_at(end_ns);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument = equity_aapl();
    let instrument_id = instrument.id();
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::Equity(instrument))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        instrument_id.venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let one_minute = BarType::from("AAPL.XNAS-1-MINUTE-LAST-INTERNAL");
    let request_id = UUID4::new();
    let request_params = json!({
        "bar_types": [one_minute.to_string()],
        "update_subscriptions": true,
    });
    let (response_handler, response_saver) =
        get_typed_message_saving_handler::<DataResponseEnvelope>(None);
    msgbus::register_response_handler(&request_id, response_handler);
    data_engine
        .execute_request(RequestCommand::Trades(RequestTrades::new(
            instrument_id,
            Some(UnixNanos::from(open_ns).to_datetime_utc()),
            Some(UnixNanos::from(end_ns).to_datetime_utc()),
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(serde_json::from_value(request_params.clone()).unwrap()),
        )))
        .unwrap();

    let trades = vec![
        make_trade(
            instrument_id,
            "100.00",
            10,
            "history-0",
            open_ns + 30 * SECOND,
        ),
        make_trade(
            instrument_id,
            "101.00",
            10,
            "history-1",
            open_ns + 90 * SECOND,
        ),
    ];
    let mut answer_params = request_params;
    answer_params[PARAMS_LAST_TRADE_EXCHANGE_TS] = json!(last_trade_exchange_ts);
    let answer_end = if clamped {
        answer_params[PARAMS_AVAILABLE_END] = json!(available_end);
        available_end - 1
    } else {
        end_ns
    };
    let answer_params: Params = serde_json::from_value(answer_params).unwrap();
    data_engine.response_envelope(DataResponseEnvelope::new(
        DataResponse::Trades(TradesResponse::new(
            request_id,
            client_id,
            instrument_id,
            trades.clone(),
            Some(UnixNanos::from(open_ns)),
            Some(UnixNanos::from(answer_end)),
            UnixNanos::from(end_ns),
            Some(answer_params.clone()),
        )),
        true,
        None,
    ));

    let closes: Vec<u64> = cache
        .borrow()
        .bars(&one_minute)
        .unwrap_or_default()
        .iter()
        .rev()
        .map(|bar| (bar.ts_init.as_u64() - open_ns) / SECOND)
        .collect();
    let responses = response_saver.get_messages();
    data_engine.stop();
    data_engine.dispose();

    if clamped {
        assert_eq!(closes, [60, 120]);
    } else {
        assert_eq!(closes, [60, 120, 180, 240, 300]);
    }
    assert_eq!(responses.len(), 1);
    assert!(responses[0].completed());
    let Some(DataResponse::Trades(response)) = responses[0].response() else {
        panic!("Expected the historical trades response");
    };
    assert_eq!(response.data.as_ref(), trades.as_slice());
    assert_eq!(response.end, Some(UnixNanos::from(answer_end)));
    assert_eq!(response.params.as_ref(), Some(&answer_params));
}

#[rstest]
fn test_request_bar_aggregation_after_resubscribe(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    data_engine
        .execute_request(RequestCommand::Trades(RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        )))
        .unwrap();
    let subscribe = || {
        SubscribeCommand::Bars(SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
    };
    let unsubscribe = || {
        UnsubscribeCommand::Bars(UnsubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
    };
    let make_trade = |ts: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from("0.65000"),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };
    let (handler, saver) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler.clone(), None);
    data_engine.execute_subscribe(subscribe()).unwrap();

    // The released subscription's buffered trade must not reappear after resubscribing
    data_engine.process_data(Data::Trade(make_trade(2_000, "released-live")));
    msgbus::unsubscribe_bars(topic.into(), &handler);
    data_engine.execute_unsubscribe(&unsubscribe()).unwrap();
    let released_subscriptions = data_engine.subscribed_bars();

    msgbus::subscribe_bars(topic.into(), handler.clone(), None);
    data_engine.execute_subscribe(subscribe()).unwrap();
    let resubscribed = data_engine.subscribed_bars();
    data_engine.process_data(Data::Trade(make_trade(2_500, "new-buffered-live")));
    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![make_trade(1_000, "historical")],
        None,
        None,
        UnixNanos::from(1_000),
        Some(params),
    )));
    let historical_bars = cache.borrow().bars(&bar_type).unwrap_or_default();
    let historical_messages = saver.get_messages();
    let active_after_response = data_engine.subscribed_bars();
    data_engine.process_data(Data::Trade(make_trade(3_000, "resubscribed-live")));
    let live_messages = saver.get_messages();

    msgbus::unsubscribe_bars(topic.into(), &handler);
    data_engine.execute_unsubscribe(&unsubscribe()).unwrap();
    data_engine.stop();
    data_engine.dispose();

    let historical_bar = Bar::new(
        bar_type,
        Price::from("0.65000"),
        Price::from("0.65000"),
        Price::from("0.65000"),
        Price::from("0.65000"),
        Quantity::from("1000"),
        UnixNanos::from(1_000),
        UnixNanos::from(1_000),
    );
    assert!(released_subscriptions.is_empty());
    assert!(resubscribed.contains(&bar_type));
    assert!(active_after_response.contains(&bar_type));
    assert_eq!(historical_bars.len(), 2);
    assert!(historical_bars.contains(&historical_bar));
    assert!(historical_bars.contains(&Bar {
        ts_event: UnixNanos::from(2_500),
        ts_init: UnixNanos::from(2_500),
        ..historical_bar
    }));
    assert!(historical_messages.is_empty());
    assert_eq!(
        live_messages,
        vec![Bar {
            ts_event: UnixNanos::from(3_000),
            ts_init: UnixNanos::from(3_000),
            ..historical_bar
        }]
    );
}

#[rstest]
fn test_request_bar_aggregation_failure_after_unsubscribe(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    let request = |request_id| {
        RequestCommand::Trades(RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ))
    };
    let failed_id = UUID4::new();
    let (response_handler, response_saver) =
        get_typed_message_saving_handler::<DataResponseEnvelope>(None);
    msgbus::register_response_handler(&failed_id, response_handler.clone());
    data_engine.execute_request(request(failed_id)).unwrap();
    let (handler, _) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler.clone(), None);
    data_engine
        .execute_subscribe(SubscribeCommand::Bars(SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )))
        .unwrap();
    msgbus::unsubscribe_bars(topic.into(), &handler);
    data_engine
        .execute_unsubscribe(&UnsubscribeCommand::Bars(UnsubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )))
        .unwrap();
    let subscriptions_before_failure = data_engine.subscribed_bars();
    data_engine.request_failed(DataRequestFailed {
        request_id: failed_id,
        reason: "Historical data unavailable".to_owned(),
        response: None,
    });
    let failed_responses = response_saver.get_messages();
    let subscriptions_after_failure = data_engine.subscribed_bars();
    let bars_after_failure = cache.borrow().bar_count(&bar_type);

    // A new request for the same bar type must still complete after the failure
    let next_id = UUID4::new();
    msgbus::register_response_handler(&next_id, response_handler);
    data_engine.execute_request(request(next_id)).unwrap();
    let trade = TradeTick::new(
        instrument_id,
        Price::from("0.65000"),
        Quantity::from("1000"),
        AggressorSide::Buy,
        TradeId::new("next-history"),
        UnixNanos::from(1_000),
        UnixNanos::from(1_000),
    );
    data_engine.response(DataResponse::Trades(TradesResponse::new(
        next_id,
        client_id,
        instrument_id,
        vec![trade],
        None,
        None,
        UnixNanos::from(1_000),
        Some(params),
    )));
    let responses = response_saver.get_messages();
    let bars = cache.borrow().bars(&bar_type).unwrap_or_default();
    data_engine.stop();
    data_engine.dispose();

    assert!(subscriptions_before_failure.is_empty());
    assert!(subscriptions_after_failure.is_empty());
    assert_eq!(bars_after_failure, 0);
    assert_eq!(failed_responses.len(), 1);
    assert_eq!(failed_responses[0].correlation_id(), &failed_id);
    assert!(failed_responses[0].completed());
    assert_eq!(
        failed_responses[0].failure_reason(),
        Some("Historical data unavailable")
    );
    assert!(failed_responses[0].response().is_none());
    assert_eq!(responses.len(), 2);
    assert_eq!(responses[1].correlation_id(), &next_id);
    assert!(responses[1].completed());
    assert!(responses[1].failure_reason().is_none());
    assert_eq!(
        bars,
        vec![Bar::new(
            bar_type,
            Price::from("0.65000"),
            Price::from("0.65000"),
            Price::from("0.65000"),
            Price::from("0.65000"),
            Quantity::from("1000"),
            UnixNanos::from(1_000),
            UnixNanos::from(1_000),
        )]
    );
}

#[rstest]
fn test_request_bar_aggregation_chain_after_unsubscribe(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    const SECOND: u64 = 1_000_000_000;
    let _ = stub_msgbus;

    // Both historical intervals start at the same nonzero ten-minute boundary
    let open_ns = 1_700_000_400 * SECOND;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument = equity_aapl();
    let venue = instrument.id().venue;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::Equity(instrument))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let source_type = BarType::from("AAPL.XNAS-1-MINUTE-LAST-EXTERNAL");
    let five_minute = BarType::from("AAPL.XNAS-5-MINUTE-LAST-INTERNAL@1-MINUTE-EXTERNAL");
    let ten_minute = BarType::from("AAPL.XNAS-10-MINUTE-LAST-INTERNAL@5-MINUTE-INTERNAL");
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [five_minute.to_string(), ten_minute.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    let (response_handler, response_saver) =
        get_typed_message_saving_handler::<DataResponseEnvelope>(None);
    msgbus::register_response_handler(&request_id, response_handler);
    data_engine
        .execute_request(RequestCommand::Bars(RequestBars::new(
            source_type,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        )))
        .unwrap();
    let (handler, live_saver) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(ten_minute.standard());
    msgbus::subscribe_bars(topic.into(), handler.clone(), None);

    for bar_type in [five_minute, ten_minute] {
        data_engine
            .execute_subscribe(SubscribeCommand::Bars(SubscribeBars::new(
                bar_type,
                Some(client_id),
                Some(venue),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            )))
            .unwrap();
    }

    // Releasing the only public consumer also releases its internal live source
    msgbus::unsubscribe_bars(topic.into(), &handler);
    data_engine
        .execute_unsubscribe(&UnsubscribeCommand::Bars(UnsubscribeBars::new(
            ten_minute,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )))
        .unwrap();
    let subscriptions_before_response = data_engine.subscribed_bars();
    let source_unsubscribed = recorder.borrow().iter().any(|command| {
        matches!(
            command,
            DataCommand::Unsubscribe(UnsubscribeCommand::Bars(cmd))
                if cmd.single_bar_type().ok() == Some(source_type)
        )
    });
    let source: Vec<_> = (0..10)
        .map(|minute| {
            let close_time = UnixNanos::from(open_ns + (minute + 1) * 60 * SECOND);
            Bar::new(
                source_type,
                Price::from(format!("{}.00", 100 + minute).as_str()),
                Price::from(format!("{}.00", 102 + minute).as_str()),
                Price::from(format!("{}.00", 99 + minute).as_str()),
                Price::from(format!("{}.00", 101 + minute).as_str()),
                Quantity::from("10"),
                close_time,
                close_time,
            )
        })
        .collect();
    data_engine.response(DataResponse::Bars(BarsResponse::new(
        request_id,
        client_id,
        source_type,
        source.clone(),
        None,
        None,
        UnixNanos::from(open_ns + 600 * SECOND),
        Some(params),
    )));
    let cached_source = cache.borrow().bars(&source_type).unwrap_or_default();
    let five_minute_bars = cache
        .borrow()
        .bars(&five_minute.standard())
        .unwrap_or_default();
    let ten_minute_bars = cache
        .borrow()
        .bars(&ten_minute.standard())
        .unwrap_or_default();
    let subscriptions_after_response = data_engine.subscribed_bars();
    let responses = response_saver.get_messages();
    data_engine.stop();
    data_engine.dispose();

    let expected_bar = |bar_type, prices: [&str; 4], volume: &str, timestamp: u64| {
        Bar::new(
            bar_type,
            Price::from(prices[0]),
            Price::from(prices[1]),
            Price::from(prices[2]),
            Price::from(prices[3]),
            Quantity::from(volume),
            UnixNanos::from(timestamp),
            UnixNanos::from(timestamp),
        )
    };
    assert!(subscriptions_before_response.is_empty());
    assert!(subscriptions_after_response.is_empty());
    assert!(source_unsubscribed);
    assert_eq!(cached_source.len(), 10);
    assert!(source.iter().all(|bar| cached_source.contains(bar)));
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0].correlation_id(), &request_id);
    assert!(responses[0].completed());
    assert!(responses[0].failure_reason().is_none());
    let Some(DataResponse::Bars(response)) = responses[0].response() else {
        panic!("Expected the original historical bars response");
    };
    assert_eq!(response.data.as_ref(), source.as_slice());
    assert!(live_saver.get_messages().is_empty());
    assert_eq!(five_minute_bars.len(), 2);
    assert!(five_minute_bars.contains(&expected_bar(
        five_minute.standard(),
        ["100.00", "106.00", "99.00", "105.00"],
        "50",
        1_700_000_700_000_000_000,
    )));
    assert!(five_minute_bars.contains(&expected_bar(
        five_minute.standard(),
        ["105.00", "111.00", "104.00", "110.00"],
        "50",
        1_700_001_000_000_000_000,
    )));
    assert_eq!(
        ten_minute_bars,
        vec![expected_bar(
            ten_minute.standard(),
            ["100.00", "111.00", "99.00", "110.00"],
            "100",
            1_700_001_000_000_000_000,
        )]
    );
}

#[rstest]
#[case::trades(PriceType::Last)]
#[case::quotes(PriceType::Bid)]
fn test_request_bar_aggregation_after_batch_unsubscribe(
    #[case] price_type: PriceType,
    #[values(false, true)] resubscribe_before_response: bool,
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let source = BarType::from(format!("{instrument_id}-1-TICK-{price_type}-INTERNAL").as_str());
    let composite = BarType::from(
        format!("{instrument_id}-2-TICK-{price_type}-INTERNAL@1-TICK-INTERNAL").as_str(),
    );
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [source.to_string(), composite.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    let (response_handler, response_saver) =
        get_typed_message_saving_handler::<DataResponseEnvelope>(None);
    msgbus::register_response_handler(&request_id, response_handler);
    let request = if price_type == PriceType::Last {
        RequestCommand::Trades(RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ))
    } else {
        RequestCommand::Quotes(RequestQuotes::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ))
    };
    data_engine.execute_request(request).unwrap();

    let (bar_handler, bar_saver) = get_typed_message_saving_handler::<Bar>(None);

    for bar_type in [source, composite] {
        let topic = switchboard::get_bars_topic(bar_type.standard());
        msgbus::subscribe_bars(topic.into(), bar_handler.clone(), None);
    }
    let subscribe_bars = || {
        SubscribeCommand::Bars(SubscribeBars::new(
            vec![source, composite],
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
    };
    data_engine.execute_subscribe(subscribe_bars()).unwrap();

    let (trade_handler, trade_saver) =
        get_typed_message_saving_handler::<TradeTick>(Some(Ustr::from("remaining-consumer")));
    let (quote_handler, quote_saver) =
        get_typed_message_saving_handler::<QuoteTick>(Some(Ustr::from("remaining-consumer")));
    let subscribe = if price_type == PriceType::Last {
        let topic = switchboard::get_trades_topic(instrument_id);
        msgbus::subscribe_trades(topic.into(), trade_handler.clone(), None);
        SubscribeCommand::Trades(SubscribeTrades::new(
            instrument_id,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
    } else {
        let topic = switchboard::get_quotes_topic(instrument_id);
        msgbus::subscribe_quotes(topic.into(), quote_handler.clone(), None);
        SubscribeCommand::Quotes(SubscribeQuotes::new(
            instrument_id,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
    };
    data_engine.execute_subscribe(subscribe).unwrap();
    let subscribe_count = recorder
        .borrow()
        .iter()
        .filter(|command| {
            matches!(
                command,
                DataCommand::Subscribe(SubscribeCommand::Trades(_) | SubscribeCommand::Quotes(_))
            )
        })
        .count();
    let unsubscribe_count = || {
        recorder
            .borrow()
            .iter()
            .filter(|command| {
                matches!(
                    command,
                    DataCommand::Unsubscribe(
                        UnsubscribeCommand::Trades(_) | UnsubscribeCommand::Quotes(_)
                    )
                )
            })
            .count()
    };

    // The actor releases both bar handlers before its composite-first batch command
    for bar_type in [composite, source] {
        let topic = switchboard::get_bars_topic(bar_type.standard());
        msgbus::unsubscribe_bars(topic.into(), &bar_handler);
    }
    let unsubscribe_bars = || {
        UnsubscribeCommand::Bars(UnsubscribeBars::new(
            vec![composite, source],
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
    };
    data_engine
        .execute_unsubscribe(&unsubscribe_bars())
        .unwrap();

    if resubscribe_before_response {
        for bar_type in [source, composite] {
            let topic = switchboard::get_bars_topic(bar_type.standard());
            msgbus::subscribe_bars(topic.into(), bar_handler.clone(), None);
        }
        data_engine.execute_subscribe(subscribe_bars()).unwrap();

        for bar_type in [composite, source] {
            let topic = switchboard::get_bars_topic(bar_type.standard());
            msgbus::unsubscribe_bars(topic.into(), &bar_handler);
        }
        data_engine
            .execute_unsubscribe(&unsubscribe_bars())
            .unwrap();
    }

    let releases_before_response = unsubscribe_count();
    let feed_before_response = if price_type == PriceType::Last {
        data_engine.subscribed_trades()
    } else {
        data_engine.subscribed_quotes()
    };
    let bars_before_response = data_engine.subscribed_bars();
    let make_trade = |ts: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from("0.65000"),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };
    let make_quote = |ts: u64| {
        QuoteTick::new(
            instrument_id,
            Price::from("0.65000"),
            Price::from("0.65020"),
            Quantity::from("1000"),
            Quantity::from("1000"),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };
    let historical_trades = vec![
        make_trade(1_000, "history-1"),
        make_trade(2_000, "history-2"),
    ];
    let historical_quotes = vec![make_quote(1_000), make_quote(2_000)];
    let live_trade = make_trade(3_000, "remaining-live");
    let live_quote = make_quote(3_000);
    let response = if price_type == PriceType::Last {
        data_engine.process_data(Data::Trade(live_trade));
        DataResponse::Trades(TradesResponse::new(
            request_id,
            client_id,
            instrument_id,
            historical_trades.clone(),
            None,
            None,
            UnixNanos::from(2_000),
            Some(params),
        ))
    } else {
        data_engine.process_data(Data::Quote(live_quote));
        DataResponse::Quotes(QuotesResponse::new(
            request_id,
            client_id,
            instrument_id,
            historical_quotes.clone(),
            None,
            None,
            UnixNanos::from(2_000),
            Some(params),
        ))
    };
    data_engine.response(response);
    let source_bars = cache.borrow().bars(&source).unwrap_or_default();
    let composite_bars = cache
        .borrow()
        .bars(&composite.standard())
        .unwrap_or_default();
    let responses = response_saver.get_messages();
    let handler_consumed = stub_msgbus
        .borrow()
        .get_response_handler(&request_id)
        .is_none();
    let feed_after_response = if price_type == PriceType::Last {
        data_engine.subscribed_trades()
    } else {
        data_engine.subscribed_quotes()
    };
    let bars_after_response = data_engine.subscribed_bars();
    let releases_after_response = unsubscribe_count();
    let trades_received = trade_saver.get_messages();
    let quotes_received = quote_saver.get_messages();

    let unsubscribe = if price_type == PriceType::Last {
        let topic = switchboard::get_trades_topic(instrument_id);
        msgbus::unsubscribe_trades(topic.into(), &trade_handler);
        UnsubscribeCommand::Trades(UnsubscribeTrades::new(
            instrument_id,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
    } else {
        let topic = switchboard::get_quotes_topic(instrument_id);
        msgbus::unsubscribe_quotes(topic.into(), &quote_handler);
        UnsubscribeCommand::Quotes(UnsubscribeQuotes::new(
            instrument_id,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
    };
    data_engine.execute_unsubscribe(&unsubscribe).unwrap();
    let final_release_count = unsubscribe_count();
    let final_feed = if price_type == PriceType::Last {
        data_engine.subscribed_trades()
    } else {
        data_engine.subscribed_quotes()
    };
    data_engine.stop();
    data_engine.dispose();

    assert_eq!(subscribe_count, 1);
    assert_eq!(releases_before_response, 0);
    assert_eq!(releases_after_response, 0);
    assert_eq!(feed_before_response, vec![instrument_id]);
    assert_eq!(feed_after_response, vec![instrument_id]);
    assert!(bars_before_response.is_empty());
    assert!(bars_after_response.is_empty());

    if price_type == PriceType::Last {
        assert_eq!(trades_received, vec![live_trade]);
        assert!(quotes_received.is_empty());
    } else {
        assert_eq!(quotes_received, vec![live_quote]);
        assert!(trades_received.is_empty());
    }
    assert!(bar_saver.get_messages().is_empty());
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0].correlation_id(), &request_id);
    assert!(responses[0].completed());
    assert!(responses[0].failure_reason().is_none());
    assert!(handler_consumed);

    match responses[0].response() {
        Some(DataResponse::Trades(response)) if price_type == PriceType::Last => {
            assert_eq!(response.data.as_ref(), historical_trades.as_slice());
        }
        Some(DataResponse::Quotes(response)) if price_type == PriceType::Bid => {
            assert_eq!(response.data.as_ref(), historical_quotes.as_slice());
        }
        _ => panic!("Expected the original historical tick response"),
    }
    let historical_bar = Bar::new(
        source,
        Price::from("0.65000"),
        Price::from("0.65000"),
        Price::from("0.65000"),
        Price::from("0.65000"),
        Quantity::from("1000"),
        UnixNanos::from(1_000),
        UnixNanos::from(1_000),
    );
    assert_eq!(source_bars.len(), 2);
    assert!(source_bars.contains(&historical_bar));
    assert!(source_bars.contains(&Bar {
        ts_event: UnixNanos::from(2_000),
        ts_init: UnixNanos::from(2_000),
        ..historical_bar
    }));
    assert_eq!(
        composite_bars,
        vec![Bar {
            bar_type: composite.standard(),
            volume: Quantity::from("2000"),
            ts_event: UnixNanos::from(2_000),
            ts_init: UnixNanos::from(2_000),
            ..historical_bar
        }]
    );
    assert_eq!(final_release_count, 1);
    assert!(final_feed.is_empty());
}

#[rstest]
fn test_update_subscriptions_request_aggregator_replays_live_quotes_after_response(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    const SEC: u64 = 1_000_000_000;
    let t0 = 1_700_000_040 * SEC;

    let _ = stub_msgbus;
    let virtual_clock = Rc::new(RefCell::new(VirtualClock::new()));
    virtual_clock
        .borrow_mut()
        .set_time(UnixNanos::from(t0 + 30 * SEC));
    let clock: Rc<RefCell<dyn Clock>> = virtual_clock;
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-MINUTE-MID-INTERNAL").as_str());
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();

    data_engine.execute(DataCommand::Request(RequestCommand::Quotes(
        RequestQuotes::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::from(t0 + 30 * SEC),
            Some(params.clone()),
        ),
    )));
    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
        SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::from(t0 + 30 * SEC),
            None,
            None,
        ),
    )));

    let make_quote = |ts: u64, bid: &str, ask: &str| {
        QuoteTick::new(
            instrument_id,
            Price::from(bid),
            Price::from(ask),
            Quantity::from("1000"),
            Quantity::from("1000"),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    // A stale quote and a quote after the history end arrive while the response is in flight
    data_engine.process_data(Data::Quote(make_quote(t0 - 2 * SEC, "0.64000", "0.64010")));
    data_engine.process_data(Data::Quote(make_quote(t0 + 29 * SEC, "0.66000", "0.66010")));
    assert!(cache.borrow().bar(&bar_type).is_none());

    let history: Vec<QuoteTick> = (1..=30)
        .map(|i| make_quote(t0 - 300 * SEC + i * 10 * SEC - 1, "0.65000", "0.65010"))
        .collect();
    data_engine.response(DataResponse::Quotes(QuotesResponse::new(
        request_id,
        client_id,
        instrument_id,
        history,
        None,
        None,
        UnixNanos::from(t0 + 30 * SEC),
        Some(params),
    )));

    // The held quote closes the last historical bar and the stale quote is not applied
    let cache_ref = cache.borrow();
    let bars = cache_ref.bars(&bar_type).unwrap();
    assert_eq!(bars.len(), 5);
    assert_eq!(bars[0].ts_event, UnixNanos::from(t0));
    assert_eq!(bars[0].close, Price::from("0.65005"));
    assert_eq!(bars[0].low, Price::from("0.65005"));
}

#[rstest]
fn test_update_subscriptions_request_aggregator_replays_live_trades_after_response(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-2-TICK-LAST-INTERNAL").as_str());
    let (handler, saver) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler, None);

    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();

    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ),
    )));
    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
        SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));

    let make_trade = |ts: u64, price: &str, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from(price),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    // A live trade arrives while the response is in flight and must not displace the history
    data_engine.process_data(Data::Trade(make_trade(5_000, "0.67000", "live-1")));
    assert!(cache.borrow().bar(&bar_type).is_none());
    assert!(saver.get_messages().is_empty());

    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![
            make_trade(1_000, "0.65000", "historical-1"),
            make_trade(2_000, "0.65010", "historical-2"),
            make_trade(3_000, "0.65020", "historical-3"),
            make_trade(4_000, "0.65030", "historical-4"),
        ],
        None,
        None,
        UnixNanos::from(5_000),
        Some(params),
    )));

    {
        let cache_ref = cache.borrow();
        let bars = cache_ref.bars(&bar_type).unwrap();
        assert_eq!(bars.len(), 2);
        assert_eq!(bars[0].close, Price::from("0.65030"));
        assert_eq!(bars[1].close, Price::from("0.65010"));
    }
    assert!(saver.get_messages().is_empty());

    // The held live trade opens the next bar, which completes with the next live trade
    data_engine.process_data(Data::Trade(make_trade(6_000, "0.67010", "live-2")));

    let messages = saver.get_messages();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].open, Price::from("0.67000"));
    assert_eq!(messages[0].close, Price::from("0.67010"));
    assert_eq!(messages[0].ts_event, UnixNanos::from(6_000));
}

#[rstest]
#[case::composite_first(true)]
#[case::source_first(false)]
fn test_update_subscriptions_request_chain_replays_live_quotes_before_dependents_go_live(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] composite_first: bool,
) {
    const SEC: u64 = 1_000_000_000;
    // Aligned to a 5-minute boundary
    let boundary = 1_700_000_100 * SEC;

    let _ = stub_msgbus;
    let virtual_clock = Rc::new(RefCell::new(VirtualClock::new()));
    virtual_clock
        .borrow_mut()
        .set_time(UnixNanos::from(boundary + 10 * SEC));
    let clock: Rc<RefCell<dyn Clock>> = virtual_clock;
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let source = BarType::from(format!("{instrument_id}-1-MINUTE-MID-INTERNAL").as_str());
    let composite =
        BarType::from(format!("{instrument_id}-5-MINUTE-MID-INTERNAL@1-MINUTE-INTERNAL").as_str());
    let bar_types = if composite_first {
        vec![composite, source]
    } else {
        vec![source, composite]
    };

    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "update_subscriptions": true,
    }))
    .unwrap();

    data_engine.execute(DataCommand::Request(RequestCommand::Quotes(
        RequestQuotes::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::from(boundary + 10 * SEC),
            Some(params.clone()),
        ),
    )));

    for bar_type in bar_types {
        data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
            SubscribeBars::new(
                bar_type,
                Some(client_id),
                Some(venue),
                UUID4::new(),
                UnixNanos::from(boundary + 10 * SEC),
                None,
                None,
            ),
        )));
    }

    let make_quote = |ts: u64| {
        QuoteTick::new(
            instrument_id,
            Price::from("0.65000"),
            Price::from("0.65010"),
            Quantity::from("1000"),
            Quantity::from("1000"),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    // Two live quotes straddling the 5-minute boundary arrive while the response is in flight
    data_engine.process_data(Data::Quote(make_quote(boundary - 30 * SEC)));
    data_engine.process_data(Data::Quote(make_quote(boundary + 5 * SEC)));
    assert!(cache.borrow().bar(&composite.standard()).is_none());

    data_engine.response(DataResponse::Quotes(QuotesResponse::new(
        request_id,
        client_id,
        instrument_id,
        Vec::new(),
        None,
        None,
        UnixNanos::from(boundary + 10 * SEC),
        Some(params),
    )));

    // The held quotes replay through the source before the composite goes live
    let cache_ref = cache.borrow();
    let source_bar = cache_ref.bar(&source.standard()).unwrap();
    assert_eq!(source_bar.ts_event, UnixNanos::from(boundary));
    let composite_bar = cache_ref.bar(&composite.standard()).unwrap();
    assert_eq!(composite_bar.ts_event, UnixNanos::from(boundary));
    assert_eq!(composite_bar.close, Price::from("0.65005"));
}

#[rstest]
fn test_request_bar_aggregation_rejects_running_update_subscription_aggregator(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
        SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));

    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        Some(params),
    );

    let result = data_engine.execute_request(RequestCommand::Trades(request));

    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("already running"));
}

#[rstest]
fn test_request_bar_aggregation_rejects_external_bar_type(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-EXTERNAL").as_str());
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
    }))
    .unwrap();

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        Some(params),
    );

    let result = data_engine.execute_request(RequestCommand::Trades(request));

    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("must be internally aggregated")
    );
}

#[rstest]
fn test_request_bar_aggregation_cleans_up_after_dispatch_failure(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": false,
    }))
    .unwrap();

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params.clone()),
    );

    let result = data_engine.execute_request(RequestCommand::Trades(request.clone()));

    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("no client found"));

    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    data_engine
        .execute_request(RequestCommand::Trades(request))
        .unwrap();

    let trade = TradeTick::new(
        instrument_id,
        Price::from("0.65000"),
        Quantity::from("1000"),
        AggressorSide::Buy,
        TradeId::new("historical-1"),
        UnixNanos::from(1_000),
        UnixNanos::from(1_000),
    );
    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![trade],
        None,
        None,
        UnixNanos::from(1_000),
        Some(params),
    )));

    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(1_000)),
    );
}

#[rstest]
fn test_request_bar_aggregation_reset_clears_pending_aggregators(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());

    let params = || -> Params {
        serde_json::from_value(json!({
            "bar_types": [bar_type.to_string()],
            "update_subscriptions": false,
        }))
        .unwrap()
    };

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        Some(params()),
    );
    data_engine
        .execute_request(RequestCommand::Trades(request))
        .unwrap();

    data_engine.reset();

    let request_id = UUID4::new();

    let request = RequestTrades::new(
        instrument_id,
        None,
        None,
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params()),
    );
    data_engine
        .execute_request(RequestCommand::Trades(request))
        .unwrap();

    let trade = TradeTick::new(
        instrument_id,
        Price::from("0.65000"),
        Quantity::from("1000"),
        AggressorSide::Buy,
        TradeId::new("historical-1"),
        UnixNanos::from(1_000),
        UnixNanos::from(1_000),
    );
    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![trade],
        None,
        None,
        UnixNanos::from(1_000),
        Some(params()),
    )));

    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(1_000)),
    );
}

#[rstest]
fn test_execute_request_data(
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    data_engine: Rc<RefCell<DataEngine>>,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let req = RequestCustomData {
        client_id,
        data_type: DataType::new("X", None, None),
        start: None,
        end: None,
        limit: None,
        request_id: UUID4::new(),
        ts_init: UnixNanos::default(),
        params: None,
    };

    let cmd = DataCommand::Request(RequestCommand::Data(req));
    data_engine.execute(cmd.clone());

    assert_eq!(recorder.borrow()[0], cmd);
}

#[rstest]
fn test_execute_request_instrument(
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    data_engine: Rc<RefCell<DataEngine>>,
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let req = RequestInstrument::new(
        audusd_sim.id,
        None,
        None,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        None,
    );
    let cmd = DataCommand::Request(RequestCommand::Instrument(req));
    data_engine.execute(cmd.clone());

    assert_eq!(recorder.borrow()[0], cmd);
}

#[rstest]
fn test_execute_request_instruments(
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    data_engine: Rc<RefCell<DataEngine>>,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let req = RequestInstruments::new(
        None,
        None,
        Some(client_id),
        Some(venue),
        UUID4::new(),
        UnixNanos::default(),
        None,
    );
    let cmd = DataCommand::Request(RequestCommand::Instruments(req));
    data_engine.execute(cmd.clone());

    assert_eq!(recorder.borrow()[0], cmd);
}

#[rstest]
fn test_execute_request_book_snapshot(
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    data_engine: Rc<RefCell<DataEngine>>,
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let req = RequestBookSnapshot::new(
        audusd_sim.id,
        None, // depth
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        None, // params
    );
    let cmd = DataCommand::Request(RequestCommand::BookSnapshot(req));
    data_engine.execute(cmd.clone());

    assert_eq!(recorder.borrow()[0], cmd);
}

#[rstest]
fn test_execute_request_quotes(
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    data_engine: Rc<RefCell<DataEngine>>,
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let req = RequestQuotes::new(
        audusd_sim.id,
        None, // start
        None, // end
        None, // limit
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        None, // params
    );
    let cmd = DataCommand::Request(RequestCommand::Quotes(req));
    data_engine.execute(cmd.clone());

    assert_eq!(recorder.borrow()[0], cmd);
}

#[rstest]
fn test_execute_request_trades(
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    data_engine: Rc<RefCell<DataEngine>>,
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let req = RequestTrades::new(
        audusd_sim.id,
        None, // start
        None, // end
        None, // limit
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        None, // params
    );
    let cmd = DataCommand::Request(RequestCommand::Trades(req));
    data_engine.execute(cmd.clone());

    assert_eq!(recorder.borrow()[0], cmd);
}

#[rstest]
fn test_execute_request_funding_rates(
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    data_engine: Rc<RefCell<DataEngine>>,
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let req = RequestFundingRates::new(
        audusd_sim.id,
        None, // start
        None, // end
        None, // limit
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        None, // params
    );
    let cmd = DataCommand::Request(RequestCommand::FundingRates(req));
    data_engine.execute(cmd.clone());

    assert_eq!(recorder.borrow()[0], cmd);
}

#[rstest]
fn test_execute_request_bars(
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    data_engine: Rc<RefCell<DataEngine>>,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let req = RequestBars::new(
        BarType::from("AUD/USD.SIM-1-MINUTE-LAST-INTERNAL"),
        None, // start
        None, // end
        None, // limit
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        None, // params
    );
    let cmd = DataCommand::Request(RequestCommand::Bars(req));
    data_engine.execute(cmd.clone());

    assert_eq!(recorder.borrow()[0], cmd);
}

#[rstest]
fn test_execute_request_order_book_depth(
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    data_engine: Rc<RefCell<DataEngine>>,
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let req = RequestBookDepth::new(
        audusd_sim.id,
        None,                                 // start
        None,                                 // end
        None,                                 // limit
        Some(NonZeroUsize::new(10).unwrap()), // depth
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        None, // params
    );
    let cmd = DataCommand::Request(RequestCommand::BookDepth(req));
    data_engine.execute(cmd.clone());

    assert_eq!(recorder.borrow()[0], cmd);
}

#[cfg(feature = "defi")]
#[rstest]
fn test_execute_defi_request_pool_snapshot(
    data_engine: Rc<RefCell<DataEngine>>,
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let instrument_id =
        InstrumentId::from("0x11b815efB8f581194ae79006d24E0d814B7697F6.Arbitrum:UniswapV3");

    let request = RequestPoolSnapshot::new(
        instrument_id,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        None,
    );

    let cmd = DataCommand::DefiRequest(DefiRequestCommand::PoolSnapshot(request));
    data_engine.execute(cmd.clone());

    // Verify command was forwarded to the client
    assert_eq!(recorder.borrow().len(), 1);
    assert_eq!(recorder.borrow().as_slice(), std::slice::from_ref(&cmd));
}

#[cfg(feature = "defi")]
#[rstest]
fn test_setup_pool_updater_requests_snapshot(
    data_engine: Rc<RefCell<DataEngine>>,
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    client_id: ClientId,
    venue: Venue,
) {
    let mut data_engine = data_engine.borrow_mut();
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let instrument_id =
        InstrumentId::from("0x11b815efB8f581194ae79006d24E0d814B7697F6.Arbitrum:UniswapV3");

    let subscribe_pool = SubscribePool::new(
        instrument_id,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        None,
    );

    let cmd = DataCommand::DefiSubscribe(DefiSubscribeCommand::Pool(subscribe_pool));
    data_engine.execute(cmd.clone());

    // Verify two commands were recorded:
    // 1. The SubscribePool command (forwarded to client first)
    // 2. The RequestPoolSnapshot command (automatically sent by setup_pool_updater after)
    let recorded = recorder.borrow();
    assert_eq!(
        recorded.len(),
        2,
        "Expected 2 commands (SubscribePool and RequestPoolSnapshot)"
    );

    // First command should be the SubscribePool (forwarded before snapshot request)
    assert_eq!(recorded[0], cmd);

    // Second command should be RequestPoolSnapshot
    match &recorded[1] {
        DataCommand::DefiRequest(DefiRequestCommand::PoolSnapshot(request)) => {
            assert_eq!(request.instrument_id, instrument_id);
            assert_eq!(request.client_id, Some(client_id));
        }
        _ => panic!(
            "Expected second command to be RequestPoolSnapshot, was: {:?}",
            recorded[1]
        ),
    }
}

#[cfg(feature = "defi")]
#[rstest]
fn test_pool_snapshot_request_routing_by_client_id(
    data_engine: Rc<RefCell<DataEngine>>,
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
) {
    let mut data_engine = data_engine.borrow_mut();

    // Register two clients
    let client_id_1 = ClientId::from("CLIENT1");
    let venue_1 = Venue::from("VENUE1");
    let recorder_1: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::clone(&clock),
        Rc::clone(&cache),
        client_id_1,
        venue_1,
        None,
        &recorder_1,
        &mut data_engine,
    );

    let client_id_2 = ClientId::from("CLIENT2");
    let venue_2 = Venue::from("VENUE2");
    let recorder_2: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        cache,
        client_id_2,
        venue_2,
        None,
        &recorder_2,
        &mut data_engine,
    );

    let instrument_id =
        InstrumentId::from("0x11b815efB8f581194ae79006d24E0d814B7697F6.Arbitrum:UniswapV3");

    // Request snapshot with specific client_id
    let request = RequestPoolSnapshot::new(
        instrument_id,
        Some(client_id_1),
        UUID4::new(),
        UnixNanos::default(),
        None,
    );

    let cmd = DataCommand::DefiRequest(DefiRequestCommand::PoolSnapshot(request));
    data_engine.execute(cmd.clone());

    // Verify request was routed to CLIENT1 only
    assert_eq!(recorder_1.borrow().len(), 1);
    assert_eq!(recorder_1.borrow()[0], cmd);
    assert_eq!(recorder_2.borrow().len(), 0);
}

#[rstest]
fn test_unsubscribe_book_snapshots_removes_only_requested_interval(
    audusd_sim: CurrencyPair,
    clock: Rc<RefCell<VirtualClock>>,
    cache: Rc<RefCell<Cache>>,
    client_id: ClientId,
    venue: Venue,
) {
    let data_engine = create_snapshot_test_engine(Rc::clone(&clock), Rc::clone(&cache));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::clone(&clock),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine.borrow_mut(),
    );

    let _ = cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim.clone()));

    let fast_interval_ms = NonZeroUsize::new(100).unwrap();
    let slow_interval_ms = NonZeroUsize::new(200).unwrap();
    let fast_topic = switchboard::get_book_snapshots_topic(audusd_sim.id, fast_interval_ms);
    let slow_topic = switchboard::get_book_snapshots_topic(audusd_sim.id, slow_interval_ms);
    let (fast_handler, fast_saver) = get_typed_message_saving_handler::<OrderBook>(None);
    let (slow_handler, slow_saver) = get_typed_message_saving_handler::<OrderBook>(None);
    msgbus::subscribe_book_snapshots(fast_topic.into(), fast_handler, None);
    msgbus::subscribe_book_snapshots(slow_topic.into(), slow_handler, None);

    execute_book_snapshot_subscribe(
        &data_engine,
        audusd_sim.id,
        client_id,
        venue,
        fast_interval_ms,
    );
    execute_book_snapshot_subscribe(
        &data_engine,
        audusd_sim.id,
        client_id,
        venue,
        slow_interval_ms,
    );
    process_book_delta(&data_engine, audusd_sim.id);
    advance_clock_and_dispatch(&clock, 500_000_000);

    let fast_count = fast_saver.get_messages().len();
    let slow_count = slow_saver.get_messages().len();

    execute_book_snapshot_unsubscribe(
        &data_engine,
        audusd_sim.id,
        client_id,
        venue,
        fast_interval_ms,
    );

    assert_eq!(recorder.borrow().len(), 1);

    process_book_delta(&data_engine, audusd_sim.id);
    advance_clock_and_dispatch(&clock, 500_000_000);

    assert_eq!(fast_saver.get_messages().len(), fast_count);
    assert!(slow_saver.get_messages().len() > slow_count);

    execute_book_snapshot_unsubscribe(
        &data_engine,
        audusd_sim.id,
        client_id,
        venue,
        slow_interval_ms,
    );

    let recorded = recorder.borrow();
    assert_eq!(recorded.len(), 2);
    assert!(matches!(
        &recorded[1],
        DataCommand::Unsubscribe(UnsubscribeCommand::BookDeltas(cmd)) if cmd.single_instrument_id().unwrap() == audusd_sim.id
    ));
    drop(recorded);

    let slow_count = slow_saver.get_messages().len();
    process_book_delta(&data_engine, audusd_sim.id);
    advance_clock_and_dispatch(&clock, 500_000_000);
    assert_eq!(slow_saver.get_messages().len(), slow_count);
}

#[cfg(feature = "streaming")]
#[rstest]
fn test_request_trades_with_bar_types_param_sets_up_aggregation_through_streaming_path(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let instrument_id = audusd_sim.id;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    advance_clock_to(&clock, 10_000_000_000);
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);

    let _catalog_dir = register_trade_catalog_with_trades(
        &mut data_engine,
        "agg-trades",
        &[split_trade(instrument_id, 2_000, "agg-1")],
        Some((1_000, 2_000)),
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": false,
    }))
    .unwrap();

    let parent_id = UUID4::new();
    let req = RequestCommand::Trades(RequestTrades::new(
        instrument_id,
        Some(UnixNanos::from(1_000).to_datetime_utc()),
        Some(UnixNanos::from(2_000).to_datetime_utc()),
        None,
        Some(client_id),
        parent_id,
        UnixNanos::default(),
        Some(params),
    ));
    data_engine.execute_request(req).unwrap();

    assert_eq!(
        cache.borrow().bar(&bar_type).map(|bar| bar.ts_event),
        Some(UnixNanos::from(2_000)),
        "request-scoped aggregator must consume the catalog-sourced trade",
    );
    assert_eq!(data_engine.request_pipeline_count(), 0);
}

#[derive(Debug, PartialEq)]
enum ResponsePart {
    Trades(UUID4, Vec<TradeId>),
    Bars(UUID4, BarType, Vec<UnixNanos>),
}

/// Registers a response handler for `request_id` that records every trades and bars part.
fn record_response_parts(request_id: UUID4) -> Rc<RefCell<Vec<ResponsePart>>> {
    let parts = Rc::new(RefCell::new(Vec::new()));
    let recorded = Rc::clone(&parts);
    let handler = TypedHandler::from(move |envelope: &DataResponseEnvelope| {
        if let Some(DataResponse::Trades(resp)) = envelope.response() {
            let trade_ids = resp.data.iter().map(|trade| trade.trade_id).collect();
            recorded
                .borrow_mut()
                .push(ResponsePart::Trades(resp.correlation_id, trade_ids));
        } else if let Some(DataResponse::Bars(resp)) = envelope.response() {
            let bar_ts = resp.data.iter().map(|bar| bar.ts_event).collect();
            recorded.borrow_mut().push(ResponsePart::Bars(
                resp.correlation_id,
                resp.bar_type,
                bar_ts,
            ));
        }
    });
    msgbus::register_response_handler(&request_id, handler);
    parts
}

/// Requests trades aggregated into a `RANGE_INCLUSIVE` and a `RANGE` bar type, answers with four
/// trades (the third completes a bar of each type) and returns the recorded response parts.
fn respond_to_range_aggregation_request(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
    interleave: Option<bool>,
) -> (Vec<ResponsePart>, UUID4, [BarType; 2], Rc<RefCell<Cache>>) {
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let range_inclusive =
        BarType::from(format!("{instrument_id}-10-RANGE_INCLUSIVE-LAST-INTERNAL").as_str());
    let range = BarType::from(format!("{instrument_id}-10-RANGE-LAST-INTERNAL").as_str());
    let mut params = json!({
        "bar_types": [range_inclusive.to_string(), range.to_string()],
        "update_subscriptions": false,
    });
    if let Some(interleave) = interleave {
        params["interleave"] = json!(interleave);
    }
    let params: Params = serde_json::from_value(params).unwrap();

    let request_id = UUID4::new();
    let parts = record_response_parts(request_id);
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ),
    )));

    let make_trade = |price: &str, ts: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from(price),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };
    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![
            make_trade("0.65000", 1_000, "t1"),
            make_trade("0.65009", 2_000, "t2"),
            make_trade("0.65011", 3_000, "t3"),
            make_trade("0.65012", 4_000, "t4"),
        ],
        None,
        None,
        UnixNanos::from(4_000),
        Some(params),
    )));

    let parts = parts.take();
    (parts, request_id, [range_inclusive, range], cache)
}

fn trade_ids(ids: &[&str]) -> Vec<TradeId> {
    ids.iter().map(|id| TradeId::new(*id)).collect()
}

#[rstest]
fn test_interleaved_trades_request_orders_parts_by_bar_convention(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;

    let (parts, request_id, [range_inclusive, range], cache) =
        respond_to_range_aggregation_request(audusd_sim, client_id, venue, Some(true));

    let completed = vec![UnixNanos::from(3_000)];
    assert_eq!(
        parts,
        vec![
            ResponsePart::Trades(request_id, trade_ids(&["t1", "t2"])),
            ResponsePart::Bars(request_id, range, completed.clone()),
            ResponsePart::Trades(request_id, trade_ids(&["t3"])),
            ResponsePart::Bars(request_id, range_inclusive, completed),
            ResponsePart::Trades(request_id, trade_ids(&["t4"])),
        ]
    );
    assert_eq!(
        cache.borrow().bar(&range_inclusive).map(|bar| bar.ts_event),
        Some(UnixNanos::from(3_000))
    );
    assert_eq!(
        cache.borrow().bar(&range).map(|bar| bar.ts_event),
        Some(UnixNanos::from(3_000))
    );
}

#[rstest]
#[case::absent(None)]
#[case::disabled(Some(false))]
fn test_trades_request_without_interleave_sends_one_response(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] interleave: Option<bool>,
) {
    let _ = stub_msgbus;

    let (parts, request_id, _, _) =
        respond_to_range_aggregation_request(audusd_sim, client_id, venue, interleave);

    assert_eq!(
        parts,
        vec![ResponsePart::Trades(
            request_id,
            trade_ids(&["t1", "t2", "t3", "t4"])
        )]
    );
}

/// What a subscriber is given, in order: a trade or a bar, each with the number of bars of every
/// watched bar type the cache holds at its callback.
#[derive(Clone, Debug, PartialEq)]
enum OrderedDelivery {
    Trade(TradeId, Vec<usize>),
    Bar(BarType, UnixNanos, Vec<usize>),
}

fn cached_bars(cache: &Rc<RefCell<Cache>>, watched: &[BarType]) -> Vec<usize> {
    watched
        .iter()
        .map(|bar_type| cache.borrow().bar_count(bar_type))
        .collect()
}

fn order_engine(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
) -> (DataEngine, Rc<RefCell<Cache>>) {
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let test_clock: Rc<RefCell<VirtualClock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        test_clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );
    (data_engine, cache)
}

/// The order tests' trades: (price, `ts_init`, size, trade ID), a second after the epoch (a
/// timer started at the epoch itself takes the clock's time as its start). With a 10-increment
/// range, the third and the fifth each complete a `RANGE_INCLUSIVE` bar; the third, of 3,000,
/// completes two 1,500-`VOLUME` bars; 1-ms time bars close before the third, the fifth and the
/// sixth.
const ORDER_TAPE: [(&str, u64, u64, &str); 6] = [
    ("0.65000", 1_000_450_000, 1_000, "t1"),
    ("0.65009", 1_000_900_000, 1_000, "t2"),
    ("0.65011", 1_001_350_000, 3_000, "t3"),
    ("0.65011", 1_001_800_000, 1_000, "t4"),
    ("0.65021", 1_002_250_000, 1_000, "t5"),
    ("0.65022", 1_004_700_000, 1_000, "t6"),
];

fn order_tape(instrument_id: InstrumentId) -> Vec<TradeTick> {
    ORDER_TAPE
        .into_iter()
        .map(|(price, ts, size, trade_id)| make_trade(instrument_id, price, size, trade_id, ts))
        .collect()
}

/// Subscribes `bar_types` live, then processes the order tape live, each trade after the engine
/// clock's timers due by its `ts_init` (as a node's event loop runs them), and returns what a
/// subscriber to its trades and to every bar type, at the default priority as an actor, is given.
fn live_deliveries(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
    bar_types: &[BarType],
) -> Vec<OrderedDelivery> {
    let instrument_id = audusd_sim.id;
    let (mut data_engine, cache) = order_engine(audusd_sim, client_id, venue);
    for bar_type in bar_types {
        data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
            SubscribeBars::new(
                *bar_type,
                Some(client_id),
                Some(venue),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ),
        )));
    }

    let delivered = Rc::new(RefCell::new(Vec::new()));
    let trade_delivered = Rc::clone(&delivered);
    let trade_cache = Rc::clone(&cache);
    let watched = bar_types.to_vec();
    let trade_watched = watched.clone();
    let trade_handler = TypedHandler::from(move |trade: &TradeTick| {
        let cached = cached_bars(&trade_cache, &trade_watched);
        trade_delivered
            .borrow_mut()
            .push(OrderedDelivery::Trade(trade.trade_id, cached));
    });
    let trades_topic = switchboard::get_trades_topic(instrument_id);
    msgbus::subscribe_trades(trades_topic.into(), trade_handler, None);

    for bar_type in bar_types {
        let bar_delivered = Rc::clone(&delivered);
        let bar_cache = Rc::clone(&cache);
        let bar_watched = watched.clone();
        let bar_handler = TypedHandler::from(move |bar: &Bar| {
            let cached = cached_bars(&bar_cache, &bar_watched);
            bar_delivered.borrow_mut().push(OrderedDelivery::Bar(
                bar.bar_type,
                bar.ts_event,
                cached,
            ));
        });
        let bars_topic = switchboard::get_bars_topic(bar_type.standard());
        msgbus::subscribe_bars(bars_topic.into(), bar_handler, None);
    }

    for trade in order_tape(instrument_id) {
        let clock = Rc::clone(data_engine.clock());
        let handlers = {
            let mut clock = clock.borrow_mut();
            let clock = clock.as_any_mut().downcast_mut::<VirtualClock>().unwrap();
            let events = clock.advance_time(trade.ts_init, true);
            clock.match_handlers(events)
        };
        for handler in handlers {
            handler.callback.call(handler.event);
        }
        data_engine.process_data(Data::Trade(trade));
    }

    delivered.take()
}

/// How the history engine answers an interleaving request with the order tape.
#[derive(Clone, Copy, Debug)]
enum HistoryAnswer {
    /// The client answers it directly, in one envelope.
    Client,
    /// A catalog holding the tape answers it, as the one leg of its date-range plan.
    #[cfg(feature = "streaming")]
    Catalog,
}

/// Every way of [`HistoryAnswer`] this build serves.
fn history_answers() -> Vec<HistoryAnswer> {
    #[cfg(feature = "streaming")]
    let answers = vec![HistoryAnswer::Client, HistoryAnswer::Catalog];
    #[cfg(not(feature = "streaming"))]
    let answers = vec![HistoryAnswer::Client];
    answers
}

/// Answers an interleaving trades request for `bar_types` with the order tape, the way `answer`
/// says, and returns what its requester is given, part by part.
fn interleaved_deliveries(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
    bar_types: &[BarType],
    answer: HistoryAnswer,
) -> Vec<OrderedDelivery> {
    let instrument_id = audusd_sim.id;
    let (mut data_engine, cache) = order_engine(audusd_sim, client_id, venue);
    let params: Params = serde_json::from_value(json!({
        "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "update_subscriptions": false,
        "interleave": true,
    }))
    .unwrap();

    let request_id = UUID4::new();
    let delivered = Rc::new(RefCell::new(Vec::new()));
    let recorded = Rc::clone(&delivered);
    let watched = bar_types.to_vec();
    let handler = TypedHandler::from(move |envelope: &DataResponseEnvelope| {
        if let Some(DataResponse::Trades(resp)) = envelope.response() {
            for trade in resp.data.iter() {
                let cached = cached_bars(&cache, &watched);
                recorded
                    .borrow_mut()
                    .push(OrderedDelivery::Trade(trade.trade_id, cached));
            }
        } else if let Some(DataResponse::Bars(resp)) = envelope.response() {
            for bar in resp.data.iter() {
                let cached = cached_bars(&cache, &watched);
                recorded.borrow_mut().push(OrderedDelivery::Bar(
                    bar.bar_type,
                    bar.ts_event,
                    cached,
                ));
            }
        }
    });
    msgbus::register_response_handler(&request_id, handler);

    let tape = order_tape(instrument_id);
    let (first, last) = (tape[0].ts_init, tape[tape.len() - 1].ts_init);
    #[cfg(not(feature = "streaming"))]
    let _ = first;
    let request = |start: Option<UnixNanos>, end: Option<UnixNanos>| {
        DataCommand::Request(RequestCommand::Trades(RequestTrades::new(
            instrument_id,
            start.as_ref().map(UnixNanos::to_datetime_utc),
            end.as_ref().map(UnixNanos::to_datetime_utc),
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        )))
    };

    match answer {
        HistoryAnswer::Client => {
            data_engine.execute(request(None, None));
            data_engine.response(DataResponse::Trades(TradesResponse::new(
                request_id,
                client_id,
                instrument_id,
                tape,
                None,
                None,
                last,
                Some(params.clone()),
            )));
        }
        #[cfg(feature = "streaming")]
        HistoryAnswer::Catalog => {
            advance_clock_to(data_engine.clock(), 2 * NANOSECONDS_IN_SECOND);
            let _catalog_dir = register_trade_catalog_with_trades(
                &mut data_engine,
                "interleave-order",
                &tape,
                Some((first.as_u64(), last.as_u64())),
            );
            data_engine.execute(request(Some(first), Some(last)));
            assert_eq!(data_engine.request_pipeline_count(), 0);
        }
    }

    delivered.take()
}

fn delivered_trade(trade_id: &str, cached: &[usize]) -> OrderedDelivery {
    OrderedDelivery::Trade(TradeId::new(trade_id), cached.to_vec())
}

fn delivered_bar(bar_type: BarType, ts: u64, cached: &[usize]) -> OrderedDelivery {
    OrderedDelivery::Bar(bar_type.standard(), UnixNanos::from(ts), cached.to_vec())
}

#[rstest]
#[case::tick("2-TICK")]
#[case::volume("1500-VOLUME")]
#[case::value("1000-VALUE")]
#[case::tick_imbalance("2-TICK_IMBALANCE")]
#[case::tick_runs("2-TICK_RUNS")]
#[case::volume_imbalance("2000-VOLUME_IMBALANCE")]
#[case::volume_runs("2000-VOLUME_RUNS")]
#[case::value_imbalance("1000-VALUE_IMBALANCE")]
#[case::value_runs("1000-VALUE_RUNS")]
#[case::renko("5-RENKO")]
#[case::range("10-RANGE")]
#[case::range_inclusive("10-RANGE_INCLUSIVE")]
#[case::time("1-MILLISECOND")]
fn test_interleaved_bars_of_each_trade_fed_aggregation_reach_handlers_and_cache_as_live(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] spec: &str,
) {
    let _ = stub_msgbus;
    let bar_type = BarType::from(format!("{}-{spec}-LAST-INTERNAL", audusd_sim.id).as_str());

    let live = live_deliveries(audusd_sim.clone(), client_id, venue, &[bar_type]);

    assert!(
        live.iter()
            .any(|delivered| matches!(delivered, OrderedDelivery::Bar(..))),
        "the tape completes a {bar_type} bar: {live:?}"
    );
    for answer in history_answers() {
        let history =
            interleaved_deliveries(audusd_sim.clone(), client_id, venue, &[bar_type], answer);
        assert_eq!(history, live, "{answer:?}");
    }
}

#[rstest]
fn test_interleaved_trade_completing_two_bars_of_one_type_delivers_them_one_at_a_time_as_live(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let volume = BarType::from(format!("{}-1500-VOLUME-LAST-INTERNAL", audusd_sim.id).as_str());
    // t3, of 3,000, completes two bars: the first one's handler does not find the second cached
    let expected = vec![
        delivered_trade("t1", &[0]),
        delivered_bar(volume, 1_000_900_000, &[1]),
        delivered_trade("t2", &[1]),
        delivered_bar(volume, 1_001_350_000, &[2]),
        delivered_bar(volume, 1_001_350_000, &[3]),
        delivered_trade("t3", &[3]),
        delivered_bar(volume, 1_001_800_000, &[4]),
        delivered_trade("t4", &[4]),
        delivered_trade("t5", &[4]),
        delivered_bar(volume, 1_004_700_000, &[5]),
        delivered_trade("t6", &[5]),
    ];

    let live = live_deliveries(audusd_sim.clone(), client_id, venue, &[volume]);

    assert_eq!(live, expected);
    for answer in history_answers() {
        let history =
            interleaved_deliveries(audusd_sim.clone(), client_id, venue, &[volume], answer);
        assert_eq!(history, live, "{answer:?}");
    }
}

#[rstest]
fn test_interleaved_trade_handler_finds_in_the_cache_only_the_bars_live_has_cached(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let range_inclusive = BarType::from(format!("{id}-10-RANGE_INCLUSIVE-LAST-INTERNAL").as_str());
    let range = BarType::from(format!("{id}-10-RANGE-LAST-INTERNAL").as_str());
    let bar_types = [range_inclusive, range];
    // t3 completes a bar of each type: neither is in the cache for t1 and t2, and the
    // `RANGE_INCLUSIVE` one, which contains t3, follows it
    let expected = vec![
        delivered_trade("t1", &[0, 0]),
        delivered_trade("t2", &[0, 0]),
        delivered_bar(range, 1_001_350_000, &[0, 1]),
        delivered_trade("t3", &[0, 1]),
        delivered_bar(range_inclusive, 1_001_350_000, &[1, 1]),
        delivered_trade("t4", &[1, 1]),
        delivered_trade("t5", &[1, 1]),
        delivered_bar(range_inclusive, 1_002_250_000, &[2, 1]),
        delivered_bar(range, 1_004_700_000, &[2, 2]),
        delivered_trade("t6", &[2, 2]),
    ];

    let live = live_deliveries(audusd_sim.clone(), client_id, venue, &bar_types);

    assert_eq!(live, expected);
    for answer in history_answers() {
        let history =
            interleaved_deliveries(audusd_sim.clone(), client_id, venue, &bar_types, answer);
        assert_eq!(history, live, "{answer:?}");
    }
}

struct JoinFixture {
    engine: Rc<RefCell<DataEngine>>,
    recorder: Rc<RefCell<Vec<DataCommand>>>,
    instrument_id: InstrumentId,
    bar_type: BarType,
    client_id: ClientId,
}

/// An engine whose clock reads `now_ns`, with a recording mock client.
fn join_fixture(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
    now_ns: u64,
) -> JoinFixture {
    join_fixture_with_config(audusd_sim, client_id, venue, now_ns, None)
}

/// An engine with `config` whose clock reads `now_ns`, with a recording mock client.
fn join_fixture_with_config(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
    now_ns: u64,
    config: Option<DataEngineConfig>,
) -> JoinFixture {
    let mut virtual_clock = VirtualClock::new();
    let _ = virtual_clock.advance_time(UnixNanos::from(now_ns), true);
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(virtual_clock));
    join_fixture_on(audusd_sim, client_id, venue, clock, config)
}

/// An engine with `config` on `clock`, with a recording mock client.
fn join_fixture_on(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
    clock: Rc<RefCell<dyn Clock>>,
    config: Option<DataEngineConfig>,
) -> JoinFixture {
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));

    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();

    let engine = Rc::new(RefCell::new(DataEngine::new(
        clock,
        Rc::clone(&cache),
        config,
    )));
    DataEngine::register_msgbus_handlers(&engine);
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut engine.borrow_mut(),
    );

    JoinFixture {
        engine,
        recorder,
        instrument_id,
        bar_type: BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str()),
        client_id,
    }
}

/// A trades request with `params`. A joined request (`session_opens`) starts at its first session
/// open: its builders are kept by request, which needs a `start`.
fn trades_request(
    instrument_ids: Vec<InstrumentId>,
    end: Option<u64>,
    client_id: ClientId,
    params: Value,
) -> RequestCommand {
    let start = params["session_opens"][0]
        .as_u64()
        .map(|start| UnixNanos::from(start).to_datetime_utc());
    RequestCommand::Trades(RequestTrades::new(
        instrument_ids,
        start,
        end.map(|end| UnixNanos::from(end).to_datetime_utc()),
        None,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        Some(serde_json::from_value(params).unwrap()),
    ))
}

// More made-up trading-day opens and times for the join's plan
const NY_2026_11_12_2000: u64 = 1_794_531_600_000_000_000;

/// One envelope the bus delivered for a request: its payload, as the parts recorder sees it,
/// and its completion and reason.
#[derive(Debug, PartialEq)]
struct Delivered {
    part: Option<ResponsePart>,
    completed: bool,
    failure: Option<String>,
}

fn part(part: ResponsePart) -> Delivered {
    Delivered {
        part: Some(part),
        completed: false,
        failure: None,
    }
}

fn terminal(part: Option<ResponsePart>, failure: Option<&str>) -> Delivered {
    Delivered {
        part,
        completed: true,
        failure: failure.map(str::to_owned),
    }
}

/// Records every response envelope the bus delivers, terminals included: the bus drops a
/// request's handler at its first terminal, so only a tap sees a second one.
#[derive(Default)]
struct ResponseTap(RefCell<Vec<(UUID4, Delivered)>>);

impl BusTap for ResponseTap {
    fn on_publish(&self, _topic: MStr<Topic>, _message: &dyn Any) {}

    fn on_send(&self, _endpoint: MStr<Endpoint>, _message: &dyn Any) {}

    fn on_response(&self, correlation_id: &UUID4, message: &dyn Any) {
        let Some(envelope) = message.downcast_ref::<DataResponseEnvelope>() else {
            return;
        };
        let id = *correlation_id;
        let part = match envelope.response() {
            Some(DataResponse::Trades(resp)) => Some(ResponsePart::Trades(
                id,
                resp.data.iter().map(|trade| trade.trade_id).collect(),
            )),
            Some(DataResponse::Bars(resp)) => Some(ResponsePart::Bars(
                id,
                resp.bar_type,
                resp.data.iter().map(|bar| bar.ts_event).collect(),
            )),
            _ => None,
        };
        self.0.borrow_mut().push((
            id,
            Delivered {
                part,
                completed: envelope.completed(),
                failure: envelope.failure_reason().map(str::to_owned),
            },
        ));
    }
}

/// A [`ResponseTap`] installed on this thread's bus until dropped.
struct TappedResponses(Rc<ResponseTap>);

impl TappedResponses {
    fn install() -> Self {
        let tap = Rc::new(ResponseTap::default());
        msgbus::set_bus_tap(Rc::clone(&tap) as Rc<dyn BusTap>);
        Self(tap)
    }

    /// Takes what was delivered for `request_id` so far, in order.
    fn take(&self, request_id: UUID4) -> Vec<Delivered> {
        let all = std::mem::take(&mut *self.0.0.borrow_mut());
        let (taken, kept): (Vec<_>, Vec<_>) =
            all.into_iter().partition(|(id, _)| *id == request_id);
        *self.0.0.borrow_mut() = kept;
        taken.into_iter().map(|(_, delivered)| delivered).collect()
    }
}

impl Drop for TappedResponses {
    fn drop(&mut self) {
        msgbus::clear_bus_tap();
    }
}

const SECOND_NS: u64 = NANOSECONDS_IN_SECOND;

fn second_bars(instrument_id: InstrumentId) -> BarType {
    BarType::from(format!("{instrument_id}-1-SECOND-LAST-INTERNAL").as_str())
}

/// Executes an interleaved trades request for `instrument_id` aggregated into `bar_types`.
fn execute_interleaved(
    fixture: &JoinFixture,
    instrument_id: InstrumentId,
    bar_types: &[BarType],
) -> UUID4 {
    let params = json!({
        "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "update_subscriptions": false,
        "interleave": true,
    });
    let request = trades_request(vec![instrument_id], None, fixture.client_id, params);
    let request_id = *request.request_id();
    fixture
        .engine
        .borrow_mut()
        .execute_request(request)
        .unwrap();
    request_id
}

/// Executes an interleaved trades request like [`execute_interleaved`], without
/// `update_subscriptions` and with an `end`: at a completed answer its replay fires the closes up
/// to `end`, not up to the fixture's engine clock, years later.
fn execute_interleaved_until(
    fixture: &JoinFixture,
    instrument_id: InstrumentId,
    bar_types: &[BarType],
    end: u64,
) -> UUID4 {
    let params = json!({
        "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "update_subscriptions": false,
        "interleave": true,
    });
    let request = trades_request(vec![instrument_id], Some(end), fixture.client_id, params);
    let request_id = *request.request_id();
    fixture
        .engine
        .borrow_mut()
        .execute_request(request)
        .unwrap();
    request_id
}

/// Answers `request_id` with trades (`ts`, trade ID) of `instrument_id` in one envelope.
fn answer_trades(
    fixture: &JoinFixture,
    request_id: UUID4,
    instrument_id: InstrumentId,
    trades: &[(u64, &str)],
    completed: bool,
) -> DataResponseEnvelope {
    let trades: Vec<_> = trades
        .iter()
        .map(|(ts, id)| make_trade(instrument_id, "1.0000", 1, id, *ts))
        .collect();
    DataResponseEnvelope::new(
        DataResponse::Trades(TradesResponse::new(
            request_id,
            fixture.client_id,
            instrument_id,
            trades,
            None,
            None,
            UnixNanos::default(),
            None,
        )),
        completed,
        None,
    )
}

fn at_ns(ts: &[u64]) -> Vec<UnixNanos> {
    ts.iter().copied().map(UnixNanos::from).collect()
}

#[rstest]
fn test_interleaved_answer_keeps_its_failure_reason_on_its_one_terminal(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let id = fixture.instrument_id;
    let tick = fixture.bar_type;
    let tap = TappedResponses::install();

    let request_id = execute_interleaved(&fixture, id, &[tick]);
    let failed = answer_trades(&fixture, request_id, id, &[(1, "t1"), (2, "t2")], true)
        .with_failure("the source stopped".to_owned());
    fixture.engine.borrow_mut().response_envelope(failed);

    assert_eq!(
        tap.take(request_id),
        vec![
            part(ResponsePart::Bars(request_id, tick, at_ns(&[1]))),
            part(ResponsePart::Trades(request_id, trade_ids(&["t1"]))),
            part(ResponsePart::Bars(request_id, tick, at_ns(&[2]))),
            terminal(
                Some(ResponsePart::Trades(request_id, trade_ids(&["t2"]))),
                Some("the source stopped"),
            ),
        ]
    );
}

#[rstest]
fn test_interleaved_completion_delivers_its_clean_up_bars_then_one_terminal(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let id = fixture.instrument_id;
    let seconds = second_bars(id);
    let tap = TappedResponses::install();

    let request_id = execute_interleaved_until(&fixture, id, &[seconds], 2 * SECOND_NS);
    let answer = answer_trades(
        &fixture,
        request_id,
        id,
        &[(SECOND_NS / 5, "a1"), (SECOND_NS + SECOND_NS / 5, "a2")],
        true,
    );
    fixture.engine.borrow_mut().response_envelope(answer);

    // The bar closing at a2's instant fires after a2, at the end of the answer's coverage
    assert_eq!(
        tap.take(request_id),
        vec![
            part(ResponsePart::Trades(request_id, trade_ids(&["a1", "a2"]))),
            part(ResponsePart::Bars(
                request_id,
                seconds,
                at_ns(&[SECOND_NS + SECOND_NS / 5])
            )),
            terminal(Some(ResponsePart::Trades(request_id, Vec::new())), None),
        ]
    );
}

#[rstest]
fn test_two_interleaved_requests_one_after_the_other_each_get_their_own_bars(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let id = fixture.instrument_id;
    let seconds = second_bars(id);
    let tap = TappedResponses::install();

    let first = execute_interleaved_until(&fixture, id, &[seconds], 2 * SECOND_NS);
    let answer = answer_trades(
        &fixture,
        first,
        id,
        &[(SECOND_NS / 5, "a1"), (SECOND_NS + SECOND_NS / 5, "a2")],
        true,
    );
    fixture.engine.borrow_mut().response_envelope(answer);
    // The same trades again: each request's aggregators are its own
    let second = execute_interleaved_until(&fixture, id, &[seconds], 2 * SECOND_NS);
    let answer = answer_trades(
        &fixture,
        second,
        id,
        &[(SECOND_NS / 5, "b1"), (SECOND_NS + SECOND_NS / 5, "b2")],
        true,
    );
    fixture.engine.borrow_mut().response_envelope(answer);

    assert_eq!(
        tap.take(first),
        vec![
            part(ResponsePart::Trades(first, trade_ids(&["a1", "a2"]))),
            part(ResponsePart::Bars(
                first,
                seconds,
                at_ns(&[SECOND_NS + SECOND_NS / 5])
            )),
            terminal(Some(ResponsePart::Trades(first, Vec::new())), None),
        ]
    );
    assert_eq!(
        tap.take(second),
        vec![
            part(ResponsePart::Trades(second, trade_ids(&["b1", "b2"]))),
            part(ResponsePart::Bars(
                second,
                seconds,
                at_ns(&[SECOND_NS + SECOND_NS / 5])
            )),
            terminal(Some(ResponsePart::Trades(second, Vec::new())), None),
        ]
    );
}

#[rstest]
fn test_two_interleaved_requests_at_the_same_time_for_different_instruments_each_get_their_own_bars(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let gbpusd = gbpusd_sim();
    let (aud, gbp) = (fixture.instrument_id, gbpusd.id);
    fixture
        .engine
        .borrow()
        .cache()
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(gbpusd))
        .unwrap();
    let (aud_seconds, gbp_seconds) = (second_bars(aud), second_bars(gbp));
    let tap = TappedResponses::install();

    let first = execute_interleaved(&fixture, aud, &[aud_seconds]);
    let second = execute_interleaved_until(&fixture, gbp, &[gbp_seconds], 3 * SECOND_NS);
    let (a1, a2) = (SECOND_NS / 5, SECOND_NS + SECOND_NS / 5);
    let (b1, b2, b3) = (
        SECOND_NS / 4,
        SECOND_NS + SECOND_NS / 4,
        2 * SECOND_NS + SECOND_NS / 4,
    );
    let answer = answer_trades(&fixture, first, aud, &[(a1, "a1"), (a2, "a2")], false);
    fixture.engine.borrow_mut().response_envelope(answer);
    let answer = answer_trades(&fixture, second, gbp, &[(b1, "b1"), (b2, "b2")], false);
    fixture.engine.borrow_mut().response_envelope(answer);
    fixture
        .engine
        .borrow_mut()
        .response_envelope(DataResponseEnvelope::terminal(
            first,
            Some("the source stopped".to_owned()),
        ));
    let answer = answer_trades(&fixture, second, gbp, &[(b3, "b3")], true);
    fixture.engine.borrow_mut().response_envelope(answer);

    // A bar closing at a trade's instant fires before the next trade, or at the end of coverage
    assert_eq!(
        tap.take(second),
        vec![
            part(ResponsePart::Trades(second, trade_ids(&["b1", "b2"]))),
            part(ResponsePart::Bars(second, gbp_seconds, at_ns(&[b2]))),
            part(ResponsePart::Trades(second, trade_ids(&["b3"]))),
            part(ResponsePart::Bars(second, gbp_seconds, at_ns(&[b3]))),
            terminal(Some(ResponsePart::Trades(second, Vec::new())), None),
        ]
    );
    // A failure fires no close after the last trade
    assert_eq!(
        tap.take(first),
        vec![
            part(ResponsePart::Trades(first, trade_ids(&["a1", "a2"]))),
            terminal(None, Some("the source stopped")),
        ]
    );
}

#[rstest]
fn test_interleaved_request_routes_three_partial_envelopes_to_its_entry_until_the_completed_one(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let id = fixture.instrument_id;
    let seconds = second_bars(id);
    let tap = TappedResponses::install();

    let request_id =
        execute_interleaved_until(&fixture, id, &[seconds], 2 * SECOND_NS + SECOND_NS / 2);
    for (index, trade_id) in ["a1", "a2", "a3"].into_iter().enumerate() {
        let ts = index as u64 * SECOND_NS + SECOND_NS / 5;
        let answer = answer_trades(&fixture, request_id, id, &[(ts, trade_id)], false);
        fixture.engine.borrow_mut().response_envelope(answer);
    }
    let answer = answer_trades(&fixture, request_id, id, &[], true);
    fixture.engine.borrow_mut().response_envelope(answer);

    // A bar closing at a trade's instant fires before the next trade, or at the end of coverage
    let bars = |ts: u64| part(ResponsePart::Bars(request_id, seconds, at_ns(&[ts])));
    let trades = |id: &str| part(ResponsePart::Trades(request_id, trade_ids(&[id])));
    assert_eq!(
        tap.take(request_id),
        vec![
            trades("a1"),
            trades("a2"),
            bars(SECOND_NS + SECOND_NS / 5),
            trades("a3"),
            bars(2 * SECOND_NS + SECOND_NS / 5),
            terminal(Some(ResponsePart::Trades(request_id, Vec::new())), None),
        ]
    );
}

/// What one envelope of a `quotes` request carried: its quotes (by `ts_init`), its trades (by
/// trade ID) or its bars (by `ts_event`), with its completion and reason.
#[cfg(feature = "streaming")]
#[derive(Debug, PartialEq)]
enum QuotedPart {
    Quotes(Vec<u64>),
    Trades(Vec<TradeId>),
    Bars(Vec<UnixNanos>),
    Nothing,
}

#[cfg(feature = "streaming")]
#[derive(Debug, PartialEq)]
struct QuotedDelivery {
    part: QuotedPart,
    completed: bool,
    failure: Option<String>,
}

#[cfg(feature = "streaming")]
fn quoted(part: QuotedPart) -> QuotedDelivery {
    QuotedDelivery {
        part,
        completed: false,
        failure: None,
    }
}

#[cfg(feature = "streaming")]
fn quoted_end(part: QuotedPart, failure: Option<&str>) -> QuotedDelivery {
    QuotedDelivery {
        part,
        completed: true,
        failure: failure.map(str::to_owned),
    }
}

/// Records every response envelope the bus delivers for one request, terminals included: what
/// each carried, and each whole envelope serialized.
#[cfg(feature = "streaming")]
struct QuotedTap {
    request_id: UUID4,
    delivered: RefCell<Vec<QuotedDelivery>>,
    envelopes: RefCell<Vec<Value>>,
}

#[cfg(feature = "streaming")]
impl BusTap for QuotedTap {
    fn on_publish(&self, _topic: MStr<Topic>, _message: &dyn Any) {}

    fn on_send(&self, _endpoint: MStr<Endpoint>, _message: &dyn Any) {}

    fn on_response(&self, correlation_id: &UUID4, message: &dyn Any) {
        let Some(envelope) = message.downcast_ref::<DataResponseEnvelope>() else {
            return;
        };

        if *correlation_id != self.request_id {
            return;
        }
        let part = match envelope.response() {
            Some(DataResponse::Quotes(resp)) => QuotedPart::Quotes(
                resp.data
                    .iter()
                    .map(|quote| quote.ts_init.as_u64())
                    .collect(),
            ),
            Some(DataResponse::Trades(resp)) => {
                QuotedPart::Trades(resp.data.iter().map(|trade| trade.trade_id).collect())
            }
            Some(DataResponse::Bars(resp)) => {
                QuotedPart::Bars(resp.data.iter().map(|bar| bar.ts_event).collect())
            }
            _ => QuotedPart::Nothing,
        };
        self.delivered.borrow_mut().push(QuotedDelivery {
            part,
            completed: envelope.completed(),
            failure: envelope.failure_reason().map(str::to_owned),
        });
        self.envelopes
            .borrow_mut()
            .push(serde_json::to_value(envelope).unwrap());
    }
}

/// A [`QuotedTap`] for `request_id` installed on this thread's bus until dropped.
#[cfg(feature = "streaming")]
struct QuotedResponses(Rc<QuotedTap>);

#[cfg(feature = "streaming")]
impl QuotedResponses {
    fn install(request_id: UUID4) -> Self {
        let tap = Rc::new(QuotedTap {
            request_id,
            delivered: RefCell::new(Vec::new()),
            envelopes: RefCell::new(Vec::new()),
        });
        msgbus::set_bus_tap(Rc::clone(&tap) as Rc<dyn BusTap>);
        Self(tap)
    }

    fn take(&self) -> Vec<QuotedDelivery> {
        self.0.delivered.take()
    }
}

#[cfg(feature = "streaming")]
impl Drop for QuotedResponses {
    fn drop(&mut self) {
        msgbus::clear_bus_tap();
    }
}

/// A print without an aggressor (the side the quote in force decides).
#[cfg(feature = "streaming")]
fn unsided_trade(instrument_id: InstrumentId, ts: u64, price: &str, trade_id: &str) -> TradeTick {
    TradeTick::new(
        instrument_id,
        Price::from(price),
        Quantity::from(1),
        AggressorSide::NoAggressor,
        TradeId::new(trade_id),
        UnixNanos::from(ts),
        UnixNanos::from(ts),
    )
}

/// One catalog run of a quoted catalog: its file interval, its quotes (`ts`, bid, ask) and its
/// trades (`ts`, trade ID).
#[cfg(feature = "streaming")]
struct QuotedRun<'a> {
    interval: (u64, u64),
    quotes: &'a [(u64, &'a str, &'a str)],
    trades: &'a [(u64, &'a str)],
}

/// Registers a made-up catalog holding quotes and trades, one file of each per run (a run with
/// no rows of a kind writes no file of it).
#[cfg(feature = "streaming")]
fn register_quoted_catalog(
    fixture: &JoinFixture,
    label: &str,
    runs: &[QuotedRun],
) -> CatalogTempDir {
    let catalog_dir = CatalogTempDir::new(label);
    let catalog = ParquetDataCatalog::new(catalog_dir.path(), None, None, None, None);

    for run in runs {
        let (start, end) = (
            Some(UnixNanos::from(run.interval.0)),
            Some(UnixNanos::from(run.interval.1)),
        );
        let quotes: Vec<_> = run
            .quotes
            .iter()
            .map(|(ts, bid, ask)| make_quote(fixture.instrument_id, bid, ask, *ts))
            .collect();

        if !quotes.is_empty() {
            catalog.write_to_parquet(&quotes, start, end, None).unwrap();
        }

        // Each print is at the ask of the quote in force before it
        let trades: Vec<_> = run
            .trades
            .iter()
            .map(|(ts, id)| unsided_trade(fixture.instrument_id, *ts, "1.0002", id))
            .collect();

        if !trades.is_empty() {
            catalog.write_to_parquet(&trades, start, end, None).unwrap();
        }
    }
    fixture
        .engine
        .borrow_mut()
        .register_catalog(Box::new(catalog), None);
    catalog_dir
}

/// The quote counterexample's catalog: changing quotes, prints without an aggressor, a quote
/// and a trade at equal stamps, over two runs spliced at 2 000 ns (a quote and a trade at the
/// splice).
#[cfg(feature = "streaming")]
const COUNTEREXAMPLE: [QuotedRun<'static>; 2] = [
    QuotedRun {
        interval: (1_000, 1_999),
        quotes: &[(1_000, "1.0000", "1.0002"), (1_500, "1.0002", "1.0004")],
        trades: &[(1_000, "t1"), (1_200, "t2"), (1_500, "t3")],
    },
    QuotedRun {
        interval: (2_000, 2_999),
        quotes: &[(2_000, "1.0001", "1.0002"), (2_500, "1.0002", "1.0003")],
        trades: &[(2_000, "t4"), (2_700, "t5")],
    },
];

/// An ordinary trades request for the window `[start, end]` with `params`.
#[cfg(feature = "streaming")]
fn windowed_trades_request(
    fixture: &JoinFixture,
    (start, end): (u64, u64),
    params: Value,
) -> RequestCommand {
    RequestCommand::Trades(RequestTrades::new(
        vec![fixture.instrument_id],
        Some(UnixNanos::from(start).to_datetime_utc()),
        Some(UnixNanos::from(end).to_datetime_utc()),
        None,
        Some(fixture.client_id),
        UUID4::new(),
        UnixNanos::default(),
        Some(serde_json::from_value(params).unwrap()),
    ))
}

/// `request`, a trades request, routed to a client no engine registers.
#[cfg(feature = "streaming")]
fn without_a_client(request: RequestCommand) -> RequestCommand {
    let RequestCommand::Trades(mut cmd) = request else {
        panic!("a trades request: {request:?}");
    };
    cmd.client_id = Some(ClientId::new("ABSENT"));
    RequestCommand::Trades(cmd)
}

/// The failure reason of a `quotes` request whose window's part from `start` to `end` no
/// catalog file holds for `feeds` and no client resolves.
#[cfg(feature = "streaming")]
fn uncovered_part(start: u64, end: u64, feeds: &str) -> String {
    format!(
        "No source covers {} to {} of the request's window: no catalog file holds its {feeds} \
         and no client resolves",
        UnixNanos::from(start).to_datetime_utc(),
        UnixNanos::from(end).to_datetime_utc(),
    )
}

/// Executes `request` and returns every envelope its requester was sent.
#[cfg(feature = "streaming")]
fn run_quoted(fixture: &JoinFixture, request: RequestCommand) -> Vec<QuotedDelivery> {
    let tap = QuotedResponses::install(*request.request_id());
    fixture
        .engine
        .borrow_mut()
        .execute_request(request)
        .unwrap();
    tap.take()
}

/// How a request of the quote tests builds bars.
#[cfg(feature = "streaming")]
#[derive(Clone, Copy, Debug)]
enum QuotedBars {
    None,
    Ticks,
    InterleavedTicks,
}

#[cfg(feature = "streaming")]
fn quoted_params(fixture: &JoinFixture, bars: QuotedBars, quotes: Option<bool>) -> Value {
    let mut params = match bars {
        QuotedBars::None => json!({}),
        QuotedBars::Ticks => json!({
            "bar_types": [fixture.bar_type.to_string()],
            "update_subscriptions": false,
        }),
        QuotedBars::InterleavedTicks => json!({
            "bar_types": [fixture.bar_type.to_string()],
            "update_subscriptions": false,
            "interleave": true,
        }),
    };

    if let Some(quotes) = quotes {
        params["quotes"] = json!(quotes);
    }
    params
}

#[cfg(feature = "streaming")]
fn quotes_at(ts: &[u64]) -> QuotedPart {
    QuotedPart::Quotes(ts.to_vec())
}

#[cfg(feature = "streaming")]
fn trades_of(ids: &[&str]) -> QuotedPart {
    QuotedPart::Trades(trade_ids(ids))
}

#[cfg(feature = "streaming")]
fn bars_at(ts: &[u64]) -> QuotedPart {
    QuotedPart::Bars(at_ns(ts))
}

#[cfg(feature = "streaming")]
#[rstest]
#[case::builds_no_bars(QuotedBars::None)]
#[case::builds_tick_bars(QuotedBars::Ticks)]
#[case::interleaves_tick_bars(QuotedBars::InterleavedTicks)]
fn test_quotes_request_answers_quotes_and_trades_in_one_time_order_quote_first_on_a_tie(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] bars: QuotedBars,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let _catalog_dir = register_quoted_catalog(&fixture, "quotes-counterexample", &COUNTEREXAMPLE);
    let params = quoted_params(&fixture, bars, Some(true));
    let request = windowed_trades_request(&fixture, (1_000, 2_999), params);

    let delivered = run_quoted(&fixture, request);

    let expected = match bars {
        QuotedBars::None | QuotedBars::Ticks => vec![
            quoted(quotes_at(&[1_000])),
            quoted(trades_of(&["t1", "t2"])),
            quoted(quotes_at(&[1_500])),
            quoted(trades_of(&["t3"])),
            quoted(quotes_at(&[2_000])),
            quoted(trades_of(&["t4"])),
            quoted(quotes_at(&[2_500])),
            quoted_end(trades_of(&["t5"]), None),
        ],
        // A tick bar goes out before the trade that completes it; quotes build no LAST bar
        QuotedBars::InterleavedTicks => vec![
            quoted(quotes_at(&[1_000])),
            quoted(bars_at(&[1_000])),
            quoted(trades_of(&["t1"])),
            quoted(bars_at(&[1_200])),
            quoted(trades_of(&["t2"])),
            quoted(quotes_at(&[1_500])),
            quoted(bars_at(&[1_500])),
            quoted(trades_of(&["t3"])),
            quoted(quotes_at(&[2_000])),
            quoted(bars_at(&[2_000])),
            quoted(trades_of(&["t4"])),
            quoted(quotes_at(&[2_500])),
            quoted(bars_at(&[2_700])),
            quoted_end(trades_of(&["t5"]), None),
        ],
    };
    assert_eq!(delivered, expected);
    assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
}

/// Every print of the counterexample is unsided and comes after a quote, so a request that keeps
/// only the quotes its unsided trades read is given every part the whole answer has.
#[cfg(feature = "streaming")]
#[rstest]
#[case::builds_no_bars(QuotedBars::None)]
#[case::interleaves_tick_bars(QuotedBars::InterleavedTicks)]
fn test_quotes_at_unsided_trades_keeps_every_quote_an_unsided_print_reads(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] bars: QuotedBars,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let _catalog_dir = register_quoted_catalog(&fixture, "quotes-at-unsided", &COUNTEREXAMPLE);
    let mut params = quoted_params(&fixture, bars, Some(true));
    params["quotes_at"] = json!("unsided_trades");
    let request = windowed_trades_request(&fixture, (1_000, 2_999), params);

    let delivered = run_quoted(&fixture, request);

    let expected = match bars {
        QuotedBars::None | QuotedBars::Ticks => vec![
            quoted(quotes_at(&[1_000])),
            quoted(trades_of(&["t1", "t2"])),
            quoted(quotes_at(&[1_500])),
            quoted(trades_of(&["t3"])),
            quoted(quotes_at(&[2_000])),
            quoted(trades_of(&["t4"])),
            quoted(quotes_at(&[2_500])),
            quoted_end(trades_of(&["t5"]), None),
        ],
        QuotedBars::InterleavedTicks => vec![
            quoted(quotes_at(&[1_000])),
            quoted(bars_at(&[1_000])),
            quoted(trades_of(&["t1"])),
            quoted(bars_at(&[1_200])),
            quoted(trades_of(&["t2"])),
            quoted(quotes_at(&[1_500])),
            quoted(bars_at(&[1_500])),
            quoted(trades_of(&["t3"])),
            quoted(quotes_at(&[2_000])),
            quoted(bars_at(&[2_000])),
            quoted(trades_of(&["t4"])),
            quoted(quotes_at(&[2_500])),
            quoted(bars_at(&[2_700])),
            quoted_end(trades_of(&["t5"]), None),
        ],
    };
    assert_eq!(delivered, expected);
    assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
}

#[cfg(feature = "streaming")]
const QUOTES_AT_REFUSED: &str = "Cannot keep only the quotes a `quotes_at` request reads";

/// A request that sets `quotes_at` is refused before anything of it is dispatched, with one
/// terminal naming the reason: a value it does not know, a request that does not set `quotes`,
/// or a bar type its builder prices from quotes.
#[cfg(feature = "streaming")]
#[rstest]
#[case::unknown_value(json!({"quotes": true, "quotes_at": "every_trade"}), "`quotes_at` must be \"unsided_trades\", received \"every_trade\"")]
#[case::not_a_string(json!({"quotes": true, "quotes_at": true}), "`quotes_at` must be \"unsided_trades\", received true")]
#[case::without_quotes(json!({"quotes_at": "unsided_trades"}), "only a trades request that sets `quotes` can set `quotes_at`")]
#[case::quotes_false(json!({"quotes": false, "quotes_at": "unsided_trades"}), "only a trades request that sets `quotes` can set `quotes_at`")]
#[case::bid_bar_type(json!({"quotes": true, "quotes_at": "unsided_trades", "bar_types": ["AUD/USD.SIM-1-TICK-LAST-INTERNAL", "AUD/USD.SIM-1-MINUTE-BID-INTERNAL"], "update_subscriptions": false}), "its bar type AUD/USD.SIM-1-MINUTE-BID-INTERNAL is not priced from `LAST`, so its builder reads every quote")]
fn test_quotes_at_request_is_refused_before_dispatch(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] params: Value,
    #[case] reason: &str,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let _catalog_dir = register_quoted_catalog(&fixture, "quotes-at-refused", &COUNTEREXAMPLE);
    let request = windowed_trades_request(&fixture, (1_000, 2_999), params);
    let tap = QuotedResponses::install(*request.request_id());

    let result = fixture.engine.borrow_mut().execute_request(request);

    let reason = format!("{QUOTES_AT_REFUSED}: {reason}");
    assert_eq!(result.map_err(|e| e.to_string()), Err(reason.clone()));
    assert_eq!(
        tap.take(),
        vec![quoted_end(QuotedPart::Nothing, Some(&reason))]
    );
    assert!(fixture.recorder.borrow().is_empty());
    assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
}

/// A request that sets `quotes_at` with no `start` is refused the same way: its bar clock would
/// start at the answer's first record, which may be a quote it leaves out.
#[cfg(feature = "streaming")]
#[rstest]
fn test_quotes_at_without_a_start_is_refused_before_dispatch(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let _catalog_dir = register_quoted_catalog(&fixture, "quotes-at-no-start", &COUNTEREXAMPLE);
    let mut params = quoted_params(&fixture, QuotedBars::InterleavedTicks, Some(true));
    params["quotes_at"] = json!("unsided_trades");
    let RequestCommand::Trades(mut cmd) = windowed_trades_request(&fixture, (1_000, 2_999), params)
    else {
        unreachable!("a trades request");
    };
    cmd.start = None;
    let request_id = cmd.request_id;
    let tap = QuotedResponses::install(request_id);

    let result = fixture
        .engine
        .borrow_mut()
        .execute_request(RequestCommand::Trades(cmd));

    let reason = format!(
        "{QUOTES_AT_REFUSED}: it has no `start`, so its bar clock would start at the answer's \
         first record, which may be a quote it leaves out"
    );
    assert_eq!(result.map_err(|e| e.to_string()), Err(reason.clone()));
    assert_eq!(
        tap.take(),
        vec![quoted_end(QuotedPart::Nothing, Some(&reason))]
    );
    assert!(fixture.recorder.borrow().is_empty());
    assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
}

/// A quotes request that sets `quotes_at` is refused the same way.
#[cfg(feature = "streaming")]
#[rstest]
fn test_quotes_at_on_a_quotes_request_is_refused_before_dispatch(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let request_id = UUID4::new();
    let request = RequestCommand::Quotes(RequestQuotes::new(
        vec![fixture.instrument_id],
        Some(UnixNanos::from(1_000).to_datetime_utc()),
        Some(UnixNanos::from(2_999).to_datetime_utc()),
        None,
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(serde_json::from_value(json!({"quotes_at": "unsided_trades"})).unwrap()),
    ));
    let tap = QuotedResponses::install(request_id);

    let result = fixture.engine.borrow_mut().execute_request(request);

    let reason = format!(
        "{QUOTES_AT_REFUSED}: only a trades request that sets `quotes` can set `quotes_at`"
    );
    assert_eq!(result.map_err(|e| e.to_string()), Err(reason.clone()));
    assert_eq!(
        tap.take(),
        vec![quoted_end(QuotedPart::Nothing, Some(&reason))]
    );
    assert!(fixture.recorder.borrow().is_empty());
}

/// A catalog run outside every window of the tests that register it.
#[cfg(feature = "streaming")]
const OUTSIDE_THE_WINDOW: [QuotedRun<'static>; 1] = [QuotedRun {
    interval: (5_000, 5_999),
    quotes: &[(5_000, "1.0000", "1.0002")],
    trades: &[(5_100, "t1")],
}];

const INTERLEAVE_REFUSED: &str = "Cannot answer an `interleave` request in live order";

/// A request that sets `interleave` and aggregates no bars.
#[derive(Clone, Copy, Debug)]
enum BarlessShape {
    /// A trades request whose `bar_types` is an empty list.
    EmptyBarTypes,
    /// A trades request without `bar_types` whose `interleave` is not a boolean.
    NotBoolean,
    /// A quotes request.
    QuotesRequest,
    /// A bars request.
    BarsRequest,
    /// A trades request for an external client.
    ExternalClient,
    /// A trades request nested in a time-range pipeline.
    TimeRange,
    /// A trades request for two instruments.
    Batch,
    /// A trades request a `RequestJoin` sent before it takes as a leg.
    JoinLeg,
}

/// What executing a request shows: its result, what its requester was given, the number of
/// commands its client received, and the request and time-range pipelines left open.
#[derive(Debug, PartialEq)]
struct Executed {
    result: Result<(), String>,
    delivered: Vec<Delivered>,
    dispatched: usize,
    pipelines: (usize, usize),
}

/// Executes the request `request_id` of `shape` on an engine of its own, with `interleave` set
/// to `interleave` or absent, and returns what it shows.
fn execute_barless(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
    shape: BarlessShape,
    interleave: Option<Value>,
    request_id: UUID4,
) -> Executed {
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let id = fixture.instrument_id;
    let mut params = json!({ "update_subscriptions": false });
    let mut instrument_ids = vec![id];
    match shape {
        BarlessShape::EmptyBarTypes => params["bar_types"] = json!([]),
        BarlessShape::ExternalClient => {
            let engine = fixture.engine.borrow();
            engine
                .cache()
                .borrow_mut()
                .add_external_data_client(client_id);
        }
        BarlessShape::TimeRange => {
            params["time_range_generator"] = json!("");
            params["durations_seconds"] = json!([1]);
        }
        BarlessShape::Batch => instrument_ids.push(InstrumentId::from("GBP/USD.SIM")),
        BarlessShape::JoinLeg => {
            let join = RequestJoin::new(
                vec![request_id],
                Some(UnixNanos::from(1_000).to_datetime_utc()),
                Some(UnixNanos::from(2_999).to_datetime_utc()),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            );
            fixture
                .engine
                .borrow_mut()
                .execute_request(RequestCommand::Join(join))
                .unwrap();
        }
        BarlessShape::NotBoolean | BarlessShape::QuotesRequest | BarlessShape::BarsRequest => {}
    }
    if let Some(value) = interleave {
        params["interleave"] = value;
    }
    let (start, end) = (
        Some(UnixNanos::from(1_000).to_datetime_utc()),
        Some(UnixNanos::from(2_999).to_datetime_utc()),
    );
    let params = Some(serde_json::from_value(params).unwrap());
    let request = match shape {
        BarlessShape::QuotesRequest => RequestCommand::Quotes(RequestQuotes::new(
            instrument_ids,
            start,
            end,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            params,
        )),
        BarlessShape::BarsRequest => RequestCommand::Bars(RequestBars::new(
            fixture.bar_type,
            start,
            end,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            params,
        )),
        _ => RequestCommand::Trades(RequestTrades::new(
            instrument_ids,
            start,
            end,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            params,
        )),
    };
    let tap = TappedResponses::install();

    let result = fixture.engine.borrow_mut().execute_request(request);

    let engine = fixture.engine.borrow();
    Executed {
        result: result.map_err(|e| e.to_string()),
        delivered: tap.take(request_id),
        dispatched: fixture.recorder.borrow().len(),
        pipelines: (
            engine.request_pipeline_count(),
            engine.time_range_pipeline_count(),
        ),
    }
}

#[rstest]
#[case::empty_bar_types(BarlessShape::EmptyBarTypes, json!(true))]
#[case::not_boolean(BarlessShape::NotBoolean, json!("true"))]
#[case::quotes_request(BarlessShape::QuotesRequest, json!(true))]
#[case::bars_request(BarlessShape::BarsRequest, json!(true))]
#[case::external_client(BarlessShape::ExternalClient, json!(true))]
#[case::time_range(BarlessShape::TimeRange, json!(true))]
#[case::batch(BarlessShape::Batch, json!(true))]
#[case::join_leg(BarlessShape::JoinLeg, json!(true))]
fn test_interleave_request_without_bar_types_is_answered_as_without_the_parameter(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] shape: BarlessShape,
    #[case] interleave: Value,
) {
    let _ = stub_msgbus;
    let request_id = UUID4::new();

    let with = execute_barless(
        audusd_sim.clone(),
        client_id,
        venue,
        shape,
        Some(interleave),
        request_id,
    );
    let without = execute_barless(audusd_sim, client_id, venue, shape, None, request_id);

    assert!(
        with.result
            .as_ref()
            .err()
            .is_none_or(|error| !error.starts_with(INTERLEAVE_REFUSED)),
        "{with:?}"
    );
    assert_eq!(with, without);
}

/// Whether, between two trades of `delivered`, bars of two types come in another order than
/// they have in `bar_types`.
fn completes_two_types_out_of_order(delivered: &[OrderedDelivery], bar_types: &[BarType]) -> bool {
    delivered
        .split(|delivery| matches!(delivery, OrderedDelivery::Trade(..)))
        .any(|run| {
            let positions: Vec<usize> = run
                .iter()
                .filter_map(|delivery| match delivery {
                    OrderedDelivery::Bar(bar_type, ..) => bar_types
                        .iter()
                        .position(|candidate| candidate.standard() == *bar_type),
                    OrderedDelivery::Trade(..) => None,
                })
                .collect();
            positions.windows(2).any(|pair| pair[0] > pair[1])
        })
}

// Each pair is named out of live's order, and one trade of the order tape completes a bar of each:
// t3 the two `RANGE` bars and the `RANGE` and `VOLUME` bars, t5 the two `RANGE_INCLUSIVE` bars,
// and the 2-ms bar closes at 4 ms, just before t6 completes a `VOLUME` bar
#[rstest]
#[case::two_ranges(&["9-RANGE", "10-RANGE"])]
#[case::two_ranges_inclusive(&["9-RANGE_INCLUSIVE", "10-RANGE_INCLUSIVE"])]
#[case::volume_and_range(&["1500-VOLUME", "10-RANGE"])]
#[case::volume_and_time(&["1500-VOLUME", "2-MILLISECOND"])]
fn test_interleaved_bars_of_two_types_one_trade_completes_come_in_live_order_whatever_the_request_order(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] specs: &[&str],
) {
    let _ = stub_msgbus;
    let bar_types: Vec<BarType> = specs
        .iter()
        .map(|spec| BarType::from(format!("{}-{spec}-LAST-INTERNAL", audusd_sim.id).as_str()))
        .collect();

    let live = live_deliveries(audusd_sim.clone(), client_id, venue, &bar_types);

    assert!(
        completes_two_types_out_of_order(&live, &bar_types),
        "one trade completes bars of both types, which live gives in the other order: {live:?}"
    );
    for answer in history_answers() {
        let history =
            interleaved_deliveries(audusd_sim.clone(), client_id, venue, &bar_types, answer);
        assert_eq!(history, live, "{answer:?}");
    }
}

/// What the requester of an interleaving request with its own replay (no `update_subscriptions`)
/// is given, in order: each trade, and each bar with its volume, with the number of bars of
/// every watched bar type the cache holds at its callback; then the request's end, with its
/// failure reason.
#[derive(Clone, Debug, PartialEq)]
enum Replayed {
    Trade(TradeId, Vec<usize>),
    Bar(BarType, UnixNanos, Quantity, Vec<usize>),
    End(Option<String>),
}

fn traded(trade_id: &str, cached: &[usize]) -> Replayed {
    Replayed::Trade(TradeId::new(trade_id), cached.to_vec())
}

fn closed(bar_type: BarType, ts: u64, volume: u64, cached: &[usize]) -> Replayed {
    Replayed::Bar(
        bar_type.standard(),
        UnixNanos::from(ts),
        Quantity::from(volume),
        cached.to_vec(),
    )
}

/// The instant of a made-up civil time in New York, e.g. `2024-01-08T16:59:58`.
fn new_york(civil: &str) -> u64 {
    let zoned: jiff::Zoned = format!("{civil}[America/New_York]").parse().unwrap();
    u64::try_from(zoned.timestamp().as_nanosecond()).unwrap()
}

/// The instant of a made-up UTC time, e.g. `2024-01-08T10:00:00Z`.
fn utc_ns(value: &str) -> u64 {
    u64::try_from(value.parse::<jiff::Timestamp>().unwrap().as_nanosecond()).unwrap()
}

fn bar_type_of(instrument_id: InstrumentId, spec: &str) -> BarType {
    BarType::from(format!("{instrument_id}-{spec}-LAST-INTERNAL").as_str())
}

/// An interleaving trades request without `update_subscriptions`, as the engine clock reads
/// `dispatched` when it is dispatched.
#[derive(Clone, Copy, Default)]
struct ReplaySpec {
    dispatched: u64,
    start: Option<u64>,
    end: Option<u64>,
    limit: Option<usize>,
    time_zone: Option<&'static str>,
}

/// An engine configured by `config` with a mock client; its requester's deliveries.
struct ReplayFixture {
    engine: DataEngine,
    instrument_id: InstrumentId,
    client_id: ClientId,
    request_id: UUID4,
    delivered: Rc<RefCell<Vec<Replayed>>>,
}

impl ReplayFixture {
    /// Dispatches the request of `spec` for `bar_types` and records what its requester is
    /// given, watching the cache's bars of `bar_types`.
    fn execute(
        audusd_sim: CurrencyPair,
        client_id: ClientId,
        venue: Venue,
        config: DataEngineConfig,
        bar_types: &[BarType],
        spec: ReplaySpec,
    ) -> Self {
        let instrument_id = audusd_sim.id;
        let mut clock = VirtualClock::new();
        let _ = clock.advance_time(UnixNanos::from(spec.dispatched), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
            .unwrap();
        let mut engine = DataEngine::new(clock, Rc::clone(&cache), Some(config));
        let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
        register_mock_client(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            client_id,
            venue,
            None,
            &recorder,
            &mut engine,
        );

        let mut params = json!({
            "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "interleave": true,
        });
        if let Some(time_zone) = spec.time_zone {
            params["time_zone"] = json!(time_zone);
        }
        let params: Params = serde_json::from_value(params).unwrap();
        let request_id = UUID4::new();

        let delivered = Rc::new(RefCell::new(Vec::new()));
        let recorded = Rc::clone(&delivered);
        let watched = bar_types.to_vec();
        let handler = TypedHandler::from(move |envelope: &DataResponseEnvelope| {
            match envelope.response() {
                Some(DataResponse::Trades(resp)) => {
                    for trade in resp.data.iter() {
                        let cached = cached_bars(&cache, &watched);
                        recorded
                            .borrow_mut()
                            .push(Replayed::Trade(trade.trade_id, cached));
                    }
                }
                Some(DataResponse::Bars(resp)) => {
                    for bar in resp.data.iter() {
                        let cached = cached_bars(&cache, &watched);
                        recorded.borrow_mut().push(Replayed::Bar(
                            bar.bar_type,
                            bar.ts_event,
                            bar.volume,
                            cached,
                        ));
                    }
                }
                _ => {}
            }

            if envelope.completed() {
                recorded
                    .borrow_mut()
                    .push(Replayed::End(envelope.failure_reason().map(str::to_owned)));
            }
        });
        msgbus::register_response_handler(&request_id, handler);

        let at = |ns: Option<u64>| ns.map(|ns| UnixNanos::from(ns).to_datetime_utc());
        engine
            .execute_request(RequestCommand::Trades(RequestTrades::new(
                instrument_id,
                at(spec.start),
                at(spec.end),
                spec.limit.map(|limit| NonZeroUsize::new(limit).unwrap()),
                Some(client_id),
                request_id,
                UnixNanos::from(spec.dispatched),
                Some(params),
            )))
            .unwrap();

        Self {
            engine,
            instrument_id,
            client_id,
            request_id,
            delivered,
        }
    }

    /// Answers the request in one envelope with trades (`ts`, size, trade ID) at one price.
    fn answer(&mut self, trades: &[(u64, u64, &str)], completed: bool, failure: Option<&str>) {
        let trades: Vec<_> = trades
            .iter()
            .map(|(ts, size, trade_id)| {
                make_trade(self.instrument_id, "1.00000", *size, trade_id, *ts)
            })
            .collect();
        let envelope = DataResponseEnvelope::new(
            DataResponse::Trades(TradesResponse::new(
                self.request_id,
                self.client_id,
                self.instrument_id,
                trades,
                None,
                None,
                UnixNanos::default(),
                None,
            )),
            completed,
            None,
        );
        let envelope = match failure {
            Some(reason) => envelope.with_failure(reason.to_owned()),
            None => envelope,
        };
        self.engine.response_envelope(envelope);
    }

    fn delivered(&self) -> Vec<Replayed> {
        self.delivered.borrow().clone()
    }
}

fn without_flat_bars() -> DataEngineConfig {
    DataEngineConfig {
        time_bars_build_with_no_updates: false,
        ..DataEngineConfig::default()
    }
}

#[rstest]
fn test_replayed_request_delivers_the_closes_after_its_last_trade_through_its_end(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (five, range) = (bar_type_of(id, "5-MINUTE"), bar_type_of(id, "10-RANGE"));
    let spec = ReplaySpec {
        dispatched: new_york("2024-01-08T20:00:00"),
        start: Some(new_york("2024-01-08T16:50:00")),
        end: Some(new_york("2024-01-08T18:00:00") + 1),
        ..ReplaySpec::default()
    };
    let mut fixture = ReplayFixture::execute(
        audusd_sim,
        client_id,
        venue,
        with_new_york_session(without_flat_bars()),
        &[five, range],
        spec,
    );

    fixture.answer(
        &[
            (new_york("2024-01-08T16:52:00"), 1, "t1"),
            (new_york("2024-01-08T16:57:00"), 2, "t2"),
            (new_york("2024-01-08T16:59:58"), 3, "t3"),
        ],
        true,
        None,
    );

    // The 17:00 bar closes and the 18:00 boundary completes the range bar after the last trade
    assert_eq!(
        fixture.delivered(),
        vec![
            traded("t1", &[0, 0]),
            closed(five, new_york("2024-01-08T16:55:00"), 1, &[1, 0]),
            traded("t2", &[1, 0]),
            traded("t3", &[1, 0]),
            closed(five, new_york("2024-01-08T17:00:00"), 5, &[2, 0]),
            closed(range, new_york("2024-01-08T18:00:00"), 6, &[2, 1]),
            Replayed::End(None),
        ]
    );
}

#[rstest]
fn test_replayed_trade_at_a_close_is_in_the_closing_bar_and_at_the_boundary_completes_the_range_bar(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (five, range) = (bar_type_of(id, "5-MINUTE"), bar_type_of(id, "10-RANGE"));
    let spec = ReplaySpec {
        dispatched: new_york("2024-01-08T20:00:00"),
        start: Some(new_york("2024-01-08T17:50:00")),
        end: Some(new_york("2024-01-08T18:02:00")),
        ..ReplaySpec::default()
    };
    let mut fixture = ReplayFixture::execute(
        audusd_sim,
        client_id,
        venue,
        with_new_york_session(without_flat_bars()),
        &[five, range],
        spec,
    );

    fixture.answer(
        &[
            (new_york("2024-01-08T17:52:00"), 1, "a"),
            (new_york("2024-01-08T17:55:00"), 2, "b"),
            (new_york("2024-01-08T18:00:00"), 4, "c"),
            (new_york("2024-01-08T18:01:00"), 8, "d"),
        ],
        true,
        None,
    );

    // b is in the bar closing at its instant, which comes after it; c's own update completes the
    // range bar at the boundary, before c, and c is in the 5-minute bar closing at 18:00
    assert_eq!(
        fixture.delivered(),
        vec![
            traded("a", &[0, 0]),
            traded("b", &[0, 0]),
            closed(five, new_york("2024-01-08T17:55:00"), 3, &[1, 0]),
            closed(range, new_york("2024-01-08T18:00:00"), 3, &[1, 1]),
            traded("c", &[1, 1]),
            closed(five, new_york("2024-01-08T18:00:00"), 4, &[2, 1]),
            traded("d", &[2, 1]),
            Replayed::End(None),
        ]
    );
}

#[rstest]
fn test_replayed_time_bars_whose_closes_interleave_come_in_close_order_ties_by_timer_name(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (two, three) = (bar_type_of(id, "2-MINUTE"), bar_type_of(id, "3-MINUTE"));
    let spec = ReplaySpec {
        dispatched: utc_ns("2024-01-08T12:00:00Z"),
        start: Some(utc_ns("2024-01-08T10:00:00Z")),
        end: Some(utc_ns("2024-01-08T10:07:59Z")),
        ..ReplaySpec::default()
    };
    let mut fixture = ReplayFixture::execute(
        audusd_sim,
        client_id,
        venue,
        DataEngineConfig::default(),
        &[three, two],
        spec,
    );

    fixture.answer(
        &[
            (utc_ns("2024-01-08T10:00:30Z"), 1, "t1"),
            (utc_ns("2024-01-08T10:07:30Z"), 2, "t2"),
        ],
        true,
        None,
    );

    // Named out of order: the bars come in close order, the 10:06 tie in timer name order
    assert_eq!(
        fixture.delivered(),
        vec![
            traded("t1", &[0, 0]),
            closed(two, utc_ns("2024-01-08T10:02:00Z"), 1, &[0, 1]),
            closed(three, utc_ns("2024-01-08T10:03:00Z"), 1, &[1, 1]),
            closed(two, utc_ns("2024-01-08T10:04:00Z"), 0, &[1, 2]),
            closed(two, utc_ns("2024-01-08T10:06:00Z"), 0, &[1, 3]),
            closed(three, utc_ns("2024-01-08T10:06:00Z"), 0, &[2, 3]),
            traded("t2", &[2, 3]),
            Replayed::End(None),
        ]
    );
}

#[rstest]
fn test_replayed_range_boundary_and_time_close_at_one_instant_come_range_then_time(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (five, range) = (bar_type_of(id, "5-MINUTE"), bar_type_of(id, "10-RANGE"));
    let spec = ReplaySpec {
        dispatched: new_york("2024-01-08T20:00:00"),
        start: Some(new_york("2024-01-08T17:56:00")),
        end: Some(new_york("2024-01-08T18:04:00")),
        ..ReplaySpec::default()
    };
    let mut fixture = ReplayFixture::execute(
        audusd_sim,
        client_id,
        venue,
        with_new_york_session(without_flat_bars()),
        &[five, range],
        spec,
    );

    fixture.answer(
        &[
            (new_york("2024-01-08T17:58:00"), 1, "t1"),
            (new_york("2024-01-08T18:03:00"), 2, "t2"),
        ],
        true,
        None,
    );

    // No record at 18:00: the clock's order, `RANGE_BAR_` before `TIME_BAR_`
    assert_eq!(
        fixture.delivered(),
        vec![
            traded("t1", &[0, 0]),
            closed(range, new_york("2024-01-08T18:00:00"), 1, &[0, 1]),
            closed(five, new_york("2024-01-08T18:00:00"), 1, &[1, 1]),
            traded("t2", &[1, 1]),
            Replayed::End(None),
        ]
    );
}

#[rstest]
fn test_replayed_right_open_time_bar_closes_before_a_trade_at_its_close_as_a_subscription_does(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let five = bar_type_of(audusd_sim.id, "5-MINUTE");
    let config = DataEngineConfig {
        time_bars_interval_type: BarIntervalType::RightOpen,
        ..without_flat_bars()
    };
    let spec = ReplaySpec {
        dispatched: utc_ns("2024-01-08T12:00:00Z"),
        start: Some(utc_ns("2024-01-08T10:00:00Z")),
        end: Some(utc_ns("2024-01-08T10:10:00Z")),
        ..ReplaySpec::default()
    };
    let mut fixture = ReplayFixture::execute(audusd_sim, client_id, venue, config, &[five], spec);

    fixture.answer(
        &[
            (utc_ns("2024-01-08T10:01:00Z"), 1, "a"),
            (utc_ns("2024-01-08T10:05:00Z"), 2, "b"),
            (utc_ns("2024-01-08T10:06:00Z"), 4, "c"),
        ],
        true,
        None,
    );

    // b, stamped at the close of a's bar, ends that bar before it is added and opens the next,
    // as a backtest runs it; each bar is stamped at its close
    assert_eq!(
        fixture.delivered(),
        vec![
            traded("a", &[0]),
            closed(five, utc_ns("2024-01-08T10:05:00Z"), 1, &[1]),
            traded("b", &[1]),
            traded("c", &[1]),
            closed(five, utc_ns("2024-01-08T10:10:00Z"), 6, &[2]),
            Replayed::End(None),
        ]
    );
}

#[rstest]
#[case::flat_bars(true)]
#[case::no_flat_bars(false)]
fn test_replayed_weekend_completes_the_range_bar_once_at_friday_18_00(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] build_with_no_updates: bool,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (hour, range) = (bar_type_of(id, "1-HOUR"), bar_type_of(id, "10-RANGE"));
    let config = with_new_york_session(DataEngineConfig {
        time_bars_build_with_no_updates: build_with_no_updates,
        ..DataEngineConfig::default()
    });
    let spec = ReplaySpec {
        dispatched: new_york("2024-01-15T09:00:00"),
        start: Some(new_york("2024-01-12T16:00:00")),
        end: Some(new_york("2024-01-14T18:00:00") + 1),
        ..ReplaySpec::default()
    };
    let mut fixture =
        ReplayFixture::execute(audusd_sim, client_id, venue, config, &[hour, range], spec);

    fixture.answer(
        &[
            (new_york("2024-01-12T16:30:00"), 1, "t1"),
            (new_york("2024-01-12T16:59:58"), 2, "t2"),
        ],
        true,
        None,
    );

    let friday_18_00 = new_york("2024-01-12T18:00:00");
    let mut expected = vec![
        traded("t1", &[0, 0]),
        traded("t2", &[0, 0]),
        closed(hour, new_york("2024-01-12T17:00:00"), 3, &[1, 0]),
        closed(range, friday_18_00, 3, &[1, 1]),
    ];
    if build_with_no_updates {
        // Every hour from Friday 18:00 to Sunday 18:00, after the range bar at a tie
        for (index, cached) in (0..=48).zip(2..) {
            let ts = friday_18_00 + index * 3_600 * NANOSECONDS_IN_SECOND;
            expected.push(closed(hour, ts, 0, &[cached, 1]));
        }
    }
    expected.push(Replayed::End(None));
    assert_eq!(fixture.delivered(), expected);
}

#[rstest]
fn test_replayed_two_day_grid_starts_at_the_request_start_not_at_the_first_trade(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let two_days = bar_type_of(audusd_sim.id, "2-DAY");
    let spec = ReplaySpec {
        dispatched: utc_ns("2024-01-11T00:00:00Z"),
        start: Some(utc_ns("2024-01-08T12:00:00Z")),
        end: Some(utc_ns("2024-01-10T02:00:00Z")),
        ..ReplaySpec::default()
    };
    let mut fixture = ReplayFixture::execute(
        audusd_sim,
        client_id,
        venue,
        DataEngineConfig::default(),
        &[two_days],
        spec,
    );

    fixture.answer(
        &[
            (utc_ns("2024-01-09T01:00:00Z"), 1, "t1"),
            (utc_ns("2024-01-10T01:00:00Z"), 2, "t2"),
        ],
        true,
        None,
    );

    // Anchored on Monday, the start: the bar closes Wednesday 00:00, not Thursday
    assert_eq!(
        fixture.delivered(),
        vec![
            traded("t1", &[0]),
            closed(two_days, utc_ns("2024-01-10T00:00:00Z"), 1, &[1]),
            traded("t2", &[1]),
            Replayed::End(None),
        ]
    );
}

#[rstest]
fn test_replayed_day_bars_follow_new_york_midnight_across_a_daylight_saving_change(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let day = bar_type_of(audusd_sim.id, "1-DAY");
    let spec = ReplaySpec {
        dispatched: new_york("2024-03-12T00:00:00"),
        start: Some(new_york("2024-03-08T12:00:00")),
        end: Some(new_york("2024-03-11T10:00:00")),
        time_zone: Some("America/New_York"),
        ..ReplaySpec::default()
    };
    let mut fixture = ReplayFixture::execute(
        audusd_sim,
        client_id,
        venue,
        DataEngineConfig::default(),
        &[day],
        spec,
    );

    fixture.answer(
        &[
            (new_york("2024-03-08T13:00:00"), 1, "t1"),
            (new_york("2024-03-11T09:00:00"), 2, "t2"),
        ],
        true,
        None,
    );

    // Daylight saving starts 2024-03-10 02:00: that day lasts 23 hours
    assert_eq!(
        fixture.delivered(),
        vec![
            traded("t1", &[0]),
            closed(day, new_york("2024-03-09T00:00:00"), 1, &[1]),
            closed(day, new_york("2024-03-10T00:00:00"), 0, &[2]),
            closed(day, new_york("2024-03-11T00:00:00"), 0, &[3]),
            traded("t2", &[3]),
            Replayed::End(None),
        ]
    );
    assert_eq!(
        new_york("2024-03-11T00:00:00") - new_york("2024-03-10T00:00:00"),
        23 * 3_600 * NANOSECONDS_IN_SECOND
    );
}

/// Each watched bar type's bars in the cache, oldest first, as (close stamp, volume).
type CachedBars = Vec<Vec<(u64, u64)>>;

/// A request that builds bars without `interleave` or `update_subscriptions` (the plain path),
/// dispatched as the engine clock reads `dispatched`: the bars of the watched bar types that
/// reach the cache, and the failure reason of each terminal its requester is given.
struct PlainFixture {
    engine: DataEngine,
    cache: Rc<RefCell<Cache>>,
    recorder: Rc<RefCell<Vec<DataCommand>>>,
    client_id: ClientId,
    watched: Vec<BarType>,
    ends: Rc<RefCell<Vec<Option<String>>>>,
}

impl PlainFixture {
    fn new(
        instruments: Vec<InstrumentAny>,
        client_id: ClientId,
        venue: Venue,
        config: DataEngineConfig,
        dispatched: u64,
        watched: &[BarType],
    ) -> Self {
        let clock = data_engine_clock_at(dispatched);
        let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
        for instrument in instruments {
            cache.borrow_mut().add_instrument(instrument).unwrap();
        }
        let mut engine = DataEngine::new(clock, Rc::clone(&cache), Some(config));
        let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
        register_mock_client(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            client_id,
            venue,
            None,
            &recorder,
            &mut engine,
        );

        Self {
            engine,
            cache,
            recorder,
            client_id,
            watched: watched.iter().map(BarType::standard).collect(),
            ends: Rc::new(RefCell::new(Vec::new())),
        }
    }

    /// Executes `request`, recording the failure reason of each terminal its requester is given.
    fn execute(&mut self, request: RequestCommand) {
        let ends = Rc::clone(&self.ends);
        let handler = TypedHandler::from(move |envelope: &DataResponseEnvelope| {
            if envelope.completed() {
                ends.borrow_mut()
                    .push(envelope.failure_reason().map(str::to_owned));
            }
        });
        msgbus::register_response_handler(request.request_id(), handler);
        self.engine.execute_request(request).unwrap();
    }

    /// Sends `response` in one envelope and returns the watched bars in the cache after it.
    fn answer(
        &mut self,
        response: DataResponse,
        completed: bool,
        failure: Option<&str>,
    ) -> CachedBars {
        let envelope = DataResponseEnvelope::new(response, completed, None);
        let envelope = match failure {
            Some(reason) => envelope.with_failure(reason.to_owned()),
            None => envelope,
        };
        self.engine.response_envelope(envelope);
        self.cached()
    }

    fn cached(&self) -> CachedBars {
        self.watched
            .iter()
            .map(|bar_type| {
                let mut bars: Vec<_> = self
                    .cache
                    .borrow()
                    .bars(bar_type)
                    .unwrap_or_default()
                    .iter()
                    .map(|bar| (bar.ts_event.as_u64(), bar.volume.as_f64() as u64))
                    .collect();
                bars.reverse();
                bars
            })
            .collect()
    }

    /// The trades requests the engine dispatched to the client, in order (a pipeline's
    /// children).
    fn trades_requests(&self) -> Vec<RequestTrades> {
        self.recorder
            .borrow()
            .iter()
            .filter_map(|command| match command {
                DataCommand::Request(RequestCommand::Trades(request)) => Some(request.clone()),
                _ => None,
            })
            .collect()
    }

    fn ends(&self) -> Vec<Option<String>> {
        self.ends.borrow().clone()
    }
}

fn plain_params(bar_types: &[BarType], extra: Value) -> Params {
    let mut params = json!({
        "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
    });
    if let Value::Object(extra) = extra {
        for (key, value) in extra {
            params[key] = value;
        }
    }
    serde_json::from_value(params).unwrap()
}

fn timestamp_of(ns: Option<u64>) -> Option<jiff::Timestamp> {
    ns.map(|ns| UnixNanos::from(ns).to_datetime_utc())
}

/// A trades request for `instrument_id` with `params`, in the window `start`..`end`.
fn plain_trades_request(
    instrument_id: InstrumentId,
    client_id: ClientId,
    request_id: UUID4,
    window: (Option<u64>, Option<u64>),
    limit: Option<usize>,
    params: Params,
) -> RequestCommand {
    RequestCommand::Trades(RequestTrades::new(
        instrument_id,
        timestamp_of(window.0),
        timestamp_of(window.1),
        limit.map(|limit| NonZeroUsize::new(limit).unwrap()),
        Some(client_id),
        request_id,
        UnixNanos::default(),
        Some(params),
    ))
}

/// An answer of trades (`ts`, price, size) under `request_id`.
fn trades_answer(
    request_id: UUID4,
    client_id: ClientId,
    instrument_id: InstrumentId,
    trades: &[(u64, &str, u64)],
) -> DataResponse {
    let trades: Vec<_> = trades
        .iter()
        .map(|(ts, price, size)| make_trade(instrument_id, price, *size, &format!("t{ts}"), *ts))
        .collect();
    DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        trades,
        None,
        None,
        UnixNanos::default(),
        None,
    ))
}

/// The example: a plain trades request whose last trade is at 16:59:58 and whose end is just past
/// the 18:00 range boundary. Each trade comes in a partial envelope of its own, so the cache is
/// read after each record.
#[rstest]
fn test_plain_request_delivers_the_closes_after_its_last_trade_through_its_end(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (five, range) = (bar_type_of(id, "5-MINUTE"), bar_type_of(id, "10-RANGE"));
    let mut fixture = PlainFixture::new(
        vec![InstrumentAny::CurrencyPair(audusd_sim)],
        client_id,
        venue,
        with_new_york_session(without_flat_bars()),
        new_york("2024-01-08T20:00:00"),
        &[five, range],
    );
    let request_id = UUID4::new();
    fixture.execute(plain_trades_request(
        id,
        client_id,
        request_id,
        (
            Some(new_york("2024-01-08T16:50:00")),
            Some(new_york("2024-01-08T18:00:00") + 1),
        ),
        None,
        plain_params(&[five, range], json!({})),
    ));

    let mut steps = Vec::new();
    for (ts, size) in [
        (new_york("2024-01-08T16:52:00"), 1),
        (new_york("2024-01-08T16:57:00"), 2),
        (new_york("2024-01-08T16:59:58"), 3),
    ] {
        let answer = trades_answer(request_id, client_id, id, &[(ts, "1.00000", size)]);
        steps.push(fixture.answer(answer, false, None));
    }
    let answer = trades_answer(request_id, client_id, id, &[]);
    steps.push(fixture.answer(answer, true, None));

    // The 16:55 close fires before the 16:57 trade; after the last trade the end of the answer
    // fires the 17:00 close and then the 18:00 boundary, whose range bar holds every trade
    let five_minute = |civil: &str, volume| (new_york(civil), volume);
    assert_eq!(
        steps,
        vec![
            vec![vec![], vec![]],
            vec![vec![five_minute("2024-01-08T16:55:00", 1)], vec![]],
            vec![vec![five_minute("2024-01-08T16:55:00", 1)], vec![]],
            vec![
                vec![
                    five_minute("2024-01-08T16:55:00", 1),
                    five_minute("2024-01-08T17:00:00", 5),
                ],
                vec![five_minute("2024-01-08T18:00:00", 6)],
            ],
        ]
    );
    assert_eq!(fixture.ends(), vec![None]);
}

/// A 15-MINUTE bar built from the request's own 5-MINUTE bar, listed after or before it.
#[rstest]
#[case::source_first(false)]
#[case::dependent_first(true)]
fn test_plain_request_bar_built_from_its_own_bar_holds_the_source_bar_closing_with_it(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] dependent_first: bool,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let five = bar_type_of(id, "5-MINUTE");
    let fifteen = BarType::from(format!("{id}-15-MINUTE-LAST-INTERNAL@5-MINUTE-INTERNAL").as_str());
    let listed = if dependent_first {
        [fifteen, five]
    } else {
        [five, fifteen]
    };
    let mut fixture = PlainFixture::new(
        vec![InstrumentAny::CurrencyPair(audusd_sim)],
        client_id,
        venue,
        without_flat_bars(),
        utc_ns("2024-01-08T12:00:00Z"),
        &[five, fifteen],
    );
    let request_id = UUID4::new();
    fixture.execute(plain_trades_request(
        id,
        client_id,
        request_id,
        (
            Some(utc_ns("2024-01-08T10:00:00Z")),
            Some(utc_ns("2024-01-08T10:20:00Z")),
        ),
        None,
        plain_params(&listed, json!({})),
    ));

    let answer = trades_answer(
        request_id,
        client_id,
        id,
        &[
            (utc_ns("2024-01-08T10:01:00Z"), "1.00000", 1),
            (utc_ns("2024-01-08T10:06:00Z"), "1.00000", 2),
            (utc_ns("2024-01-08T10:11:00Z"), "1.00000", 4),
            (utc_ns("2024-01-08T10:16:00Z"), "1.00000", 8),
        ],
    );
    let cached = fixture.answer(answer, true, None);

    // At 10:15 the source closes first, so its bar (4) is in the 15-minute bar
    assert_eq!(
        cached,
        vec![
            vec![
                (utc_ns("2024-01-08T10:05:00Z"), 1),
                (utc_ns("2024-01-08T10:10:00Z"), 2),
                (utc_ns("2024-01-08T10:15:00Z"), 4),
                (utc_ns("2024-01-08T10:20:00Z"), 8),
            ],
            vec![(utc_ns("2024-01-08T10:15:00Z"), 7)],
        ]
    );
}

/// A time-range pipeline over 10:00 to 10:06 in two 3-minute children: the first ends inside
/// the 5-minute interval that closes at 10:05.
fn time_range_fixture(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
    bar_type: BarType,
) -> (PlainFixture, UUID4) {
    let id = audusd_sim.id;
    let mut fixture = PlainFixture::new(
        vec![InstrumentAny::CurrencyPair(audusd_sim)],
        client_id,
        venue,
        without_flat_bars(),
        utc_ns("2024-01-08T12:00:00Z"),
        &[bar_type],
    );
    let request_id = UUID4::new();
    fixture.execute(plain_trades_request(
        id,
        client_id,
        request_id,
        (
            Some(utc_ns("2024-01-08T10:00:00Z")),
            Some(utc_ns("2024-01-08T10:06:00Z")),
        ),
        None,
        plain_params(
            &[bar_type],
            json!({ "time_range_generator": "", "durations_seconds": [180] }),
        ),
    ));
    (fixture, request_id)
}

#[rstest]
fn test_time_range_pipeline_runs_one_replay_across_its_children_and_ends_it_once(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let five = bar_type_of(id, "5-MINUTE");
    let (mut fixture, _) = time_range_fixture(audusd_sim, client_id, venue, five);

    let first = fixture.trades_requests()[0].request_id;
    let answer = trades_answer(
        first,
        client_id,
        id,
        &[
            (utc_ns("2024-01-08T10:01:00Z"), "1.00000", 1),
            (utc_ns("2024-01-08T10:02:00Z"), "1.00000", 2),
        ],
    );
    let after_first = fixture.answer(answer, true, None);
    let children = fixture.trades_requests();
    let second = children[1].request_id;
    let answer = trades_answer(
        second,
        client_id,
        id,
        &[(utc_ns("2024-01-08T10:04:00Z"), "1.00000", 4)],
    );
    let after_second = fixture.answer(answer, true, None);

    // Nothing closes at the first child's end; the parent's end (10:06) fires the 10:05 close
    // once, after the last child, and its bar holds both children's trades
    assert_eq!(children.len(), 2);
    assert_eq!(
        (children[0].end, children[1].start),
        (
            timestamp_of(Some(utc_ns("2024-01-08T10:03:00Z"))),
            timestamp_of(Some(utc_ns("2024-01-08T10:03:00Z") + 1)),
        )
    );
    assert_eq!(after_first, vec![vec![]]);
    assert_eq!(
        after_second,
        vec![vec![(utc_ns("2024-01-08T10:05:00Z"), 7)]]
    );
    assert_eq!(fixture.trades_requests().len(), 2);
    assert_eq!(fixture.ends(), vec![None]);
}

/// A plain answer that completes with a failure reason fires no close after its last record.
#[rstest]
fn test_plain_request_failed_answer_fires_no_end_of_coverage(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let five = bar_type_of(id, "5-MINUTE");
    let mut fixture = PlainFixture::new(
        vec![InstrumentAny::CurrencyPair(audusd_sim)],
        client_id,
        venue,
        without_flat_bars(),
        utc_ns("2024-01-08T12:00:00Z"),
        &[five],
    );
    let request_id = UUID4::new();
    fixture.execute(plain_trades_request(
        id,
        client_id,
        request_id,
        (
            Some(utc_ns("2024-01-08T10:00:00Z")),
            Some(utc_ns("2024-01-08T10:10:00Z")),
        ),
        None,
        plain_params(&[five], json!({})),
    ));

    let answer = trades_answer(
        request_id,
        client_id,
        id,
        &[
            (utc_ns("2024-01-08T10:01:00Z"), "1.00000", 1),
            (utc_ns("2024-01-08T10:06:00Z"), "1.00000", 2),
        ],
    );
    let cached = fixture.answer(answer, true, Some("the source stopped"));

    assert_eq!(cached, vec![vec![(utc_ns("2024-01-08T10:05:00Z"), 1)]]);
    assert_eq!(fixture.ends(), vec![Some("the source stopped".to_owned())]);
}

/// A continuous-future request across two segments (ESH24 to 10:03, then ESM24): one replay
/// clock runs across them. A segment change only sets the aggregator's price adjustment, which
/// applies to each record as it is fed, so the bar open at the change continues.
#[rstest]
fn test_continuous_future_request_runs_one_replay_across_its_segments(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let target = BarType::from("ES.GLBX-5-MINUTE-LAST-INTERNAL");
    let mut fixture = PlainFixture::new(
        Vec::new(),
        client_id,
        Venue::from("GLBX"),
        DataEngineConfig::default(),
        utc_ns("2024-01-08T11:00:00Z"),
        &[target],
    );
    let esh = add_es_contract(&fixture.cache, "ESH24.GLBX", "ESH24");
    let esm = add_es_contract(&fixture.cache, "ESM24.GLBX", "ESM24");
    let params = params_from_json(json!({
        "continuous_future_adjustment_mode": "BACKWARD_SPREAD",
        "continuous_future_transitions": [{
            "transition_time_ns": utc_ns("2024-01-08T10:03:00Z"),
            "pre_instrument_id": esh.to_string(),
            "post_instrument_id": esm.to_string(),
            "pre_price": "100.00",
            "post_price": "95.00"
        }]
    }));
    fixture.execute(RequestCommand::Bars(RequestBars::new(
        target,
        timestamp_of(Some(utc_ns("2024-01-08T10:00:00Z"))),
        timestamp_of(Some(utc_ns("2024-01-08T10:10:00Z"))),
        None,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        Some(params),
    )));

    let first = fixture.trades_requests()[0].clone();
    let answer = trades_answer(
        first.request_id,
        fixture.client_id,
        esh,
        &[(utc_ns("2024-01-08T10:01:00Z"), "100.00", 1)],
    );
    let after_first = fixture.answer(answer, true, None);
    let second = fixture.trades_requests()[1].clone();
    let answer = trades_answer(
        second.request_id,
        fixture.client_id,
        esm,
        &[
            (utc_ns("2024-01-08T10:04:00Z"), "96.00", 2),
            (utc_ns("2024-01-08T10:06:00Z"), "97.00", 4),
        ],
    );
    let after_second = fixture.answer(answer, true, None);

    assert_eq!(
        (first.instrument_ids, second.instrument_ids),
        (vec![esh], vec![esm]),
        "one child per segment"
    );
    assert_eq!(after_first, vec![vec![]]);
    assert_eq!(
        after_second,
        vec![vec![
            (utc_ns("2024-01-08T10:05:00Z"), 3),
            (utc_ns("2024-01-08T10:10:00Z"), 4),
        ]]
    );
    // The 10:05 bar, closed before the 10:06 trade
    let bar = fixture.cache.borrow().bars(&target).unwrap()[1];
    assert_eq!(
        (bar.open, bar.high, bar.low, bar.close),
        (
            Price::from("95.00"),
            Price::from("96.00"),
            Price::from("95.00"),
            Price::from("96.00"),
        ),
        "ESH24 adjusted by -5.00, ESM24 as is"
    );
    assert_eq!(fixture.ends(), vec![None]);
}

/// A plain request with a `limit` fires no close after its last trade.
#[rstest]
fn test_plain_request_with_a_limit_fires_no_end_of_coverage(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let five = bar_type_of(id, "5-MINUTE");
    let mut fixture = PlainFixture::new(
        vec![InstrumentAny::CurrencyPair(audusd_sim)],
        client_id,
        venue,
        without_flat_bars(),
        utc_ns("2024-01-08T12:00:00Z"),
        &[five],
    );
    let request_id = UUID4::new();
    fixture.execute(plain_trades_request(
        id,
        client_id,
        request_id,
        (
            Some(utc_ns("2024-01-08T10:00:00Z")),
            Some(utc_ns("2024-01-08T10:10:00Z")),
        ),
        Some(100),
        plain_params(&[five], json!({})),
    ));

    let answer = trades_answer(
        request_id,
        client_id,
        id,
        &[
            (utc_ns("2024-01-08T10:01:00Z"), "1.00000", 1),
            (utc_ns("2024-01-08T10:06:00Z"), "1.00000", 2),
        ],
    );
    let cached = fixture.answer(answer, true, None);

    assert_eq!(cached, vec![vec![(utc_ns("2024-01-08T10:05:00Z"), 1)]]);
    assert_eq!(fixture.ends(), vec![None]);
}

/// A plain request with no `end`: its answer covers up to the engine clock's time when it was
/// dispatched (10:07:30), and nothing after it fires.
#[rstest]
fn test_plain_request_without_an_end_fires_nothing_after_its_dispatch_time(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let one = bar_type_of(id, "1-MINUTE");
    let mut fixture = PlainFixture::new(
        vec![InstrumentAny::CurrencyPair(audusd_sim)],
        client_id,
        venue,
        DataEngineConfig::default(),
        utc_ns("2024-01-08T10:07:30Z"),
        &[one],
    );
    let request_id = UUID4::new();
    fixture.execute(plain_trades_request(
        id,
        client_id,
        request_id,
        (Some(utc_ns("2024-01-08T10:00:00Z")), None),
        None,
        plain_params(&[one], json!({})),
    ));

    let answer = trades_answer(
        request_id,
        client_id,
        id,
        &[(utc_ns("2024-01-08T10:01:30Z"), "1.00000", 1)],
    );
    let cached = fixture.answer(answer, true, None);

    // Flat bars after the trade, the last at 10:07
    let flat = |civil: &str| (utc_ns(civil), 0);
    assert_eq!(
        cached,
        vec![vec![
            (utc_ns("2024-01-08T10:02:00Z"), 1),
            flat("2024-01-08T10:03:00Z"),
            flat("2024-01-08T10:04:00Z"),
            flat("2024-01-08T10:05:00Z"),
            flat("2024-01-08T10:06:00Z"),
            flat("2024-01-08T10:07:00Z"),
        ]]
    );
}

/// What the requester of an interleaving `quotes` request with its own replay is given, part by
/// part: a quotes part (its quotes' `ts_init`), a trades part (its trade IDs) or a bars part
/// (its bar, with its volume), each with what the cache holds at its callback (the bars of
/// every watched bar type, then the instrument's quotes); then the request's end, with its
/// failure reason.
#[cfg(feature = "streaming")]
#[derive(Clone, Debug, PartialEq)]
enum Merged {
    Quotes(Vec<UnixNanos>, Vec<usize>),
    Trades(Vec<TradeId>, Vec<usize>),
    Bar(BarType, UnixNanos, Quantity, Vec<usize>),
    End(Option<String>),
}

#[cfg(feature = "streaming")]
fn merged_quotes(ts: &[u64], cached: &[usize]) -> Merged {
    Merged::Quotes(at_ns(ts), cached.to_vec())
}

#[cfg(feature = "streaming")]
fn merged_trades(ids: &[&str], cached: &[usize]) -> Merged {
    Merged::Trades(trade_ids(ids), cached.to_vec())
}

#[cfg(feature = "streaming")]
fn merged_bar(bar_type: BarType, ts: u64, volume: u64, cached: &[usize]) -> Merged {
    Merged::Bar(
        bar_type.standard(),
        UnixNanos::from(ts),
        Quantity::from(volume),
        cached.to_vec(),
    )
}

/// One catalog run over `window` holding quotes at `quotes` (one bid and ask) and `trades`.
#[cfg(feature = "streaming")]
fn merged_run<'a>(
    window: (u64, u64),
    quotes: &'a [(u64, &'a str, &'a str)],
    trades: &'a [(u64, &'a str)],
) -> QuotedRun<'a> {
    QuotedRun {
        interval: window,
        quotes,
        trades,
    }
}

/// Executes an interleaving `quotes` trades request for `bar_types` over `window` (no
/// `update_subscriptions`), answered by a made-up catalog of `runs`, and returns what its
/// requester was given.
#[cfg(feature = "streaming")]
fn run_merged(
    fixture: &JoinFixture,
    label: &str,
    bar_types: &[BarType],
    window: (u64, u64),
    runs: &[QuotedRun],
) -> Vec<Merged> {
    let _catalog_dir = register_quoted_catalog(fixture, label, runs);
    let params = json!({
        "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "update_subscriptions": false,
        "interleave": true,
        "quotes": true,
    });
    let request = windowed_trades_request(fixture, window, params);
    let delivered = tap_merged(fixture, *request.request_id(), bar_types);

    fixture
        .engine
        .borrow_mut()
        .execute_request(request)
        .unwrap();
    assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
    delivered.take()
}

/// Records, as [`Merged`], every part the requester of `request_id` is sent.
#[cfg(feature = "streaming")]
fn tap_merged(
    fixture: &JoinFixture,
    request_id: UUID4,
    bar_types: &[BarType],
) -> Rc<RefCell<Vec<Merged>>> {
    let cache = Rc::clone(fixture.engine.borrow().cache());
    let instrument_id = fixture.instrument_id;
    let watched = bar_types.to_vec();
    let delivered = Rc::new(RefCell::new(Vec::new()));
    let recorded = Rc::clone(&delivered);
    let handler = TypedHandler::from(move |envelope: &DataResponseEnvelope| {
        let mut cached = cached_bars(&cache, &watched);
        cached.push(cache.borrow().quote_count(&instrument_id));

        match envelope.response() {
            Some(DataResponse::Quotes(resp)) => recorded.borrow_mut().push(Merged::Quotes(
                resp.data.iter().map(|quote| quote.ts_init).collect(),
                cached,
            )),
            Some(DataResponse::Trades(resp)) => recorded.borrow_mut().push(Merged::Trades(
                resp.data.iter().map(|trade| trade.trade_id).collect(),
                cached,
            )),
            Some(DataResponse::Bars(resp)) => {
                for bar in resp.data.iter() {
                    recorded.borrow_mut().push(Merged::Bar(
                        bar.bar_type,
                        bar.ts_event,
                        bar.volume,
                        cached.clone(),
                    ));
                }
            }
            _ => {}
        }

        if envelope.completed() {
            recorded
                .borrow_mut()
                .push(Merged::End(envelope.failure_reason().map(str::to_owned)));
        }
    });
    msgbus::register_response_handler(&request_id, handler);
    delivered
}

/// A quote at one bid and ask, stamped `ts`.
#[cfg(feature = "streaming")]
const fn quote_at(ts: u64) -> (u64, &'static str, &'static str) {
    (ts, "1.0000", "1.0002")
}

#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_answer_sends_a_bar_before_the_first_quote_after_its_close(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let minute = bar_type_of(fixture.instrument_id, "1-MINUTE");
    let t = |time: &str| utc_ns(&format!("2024-01-08T{time}Z"));
    let window = (t("09:59:00"), t("10:01:00"));

    let delivered = run_merged(
        &fixture,
        "merged-bar-before-quote",
        &[minute],
        window,
        &[merged_run(
            window,
            &[
                quote_at(t("09:59:10")),
                quote_at(t("10:00:01")),
                quote_at(t("10:00:03")),
            ],
            &[(t("09:59:30"), "t1"), (t("10:00:06"), "t2")],
        )],
    );

    // A continuous run delivers the 10:00 bar, then the 10:00:01 quote, then t2; the quote run
    // has no close between its quotes, so it stays one part; each quote enters the cache with
    // its part
    assert_eq!(
        delivered,
        vec![
            merged_quotes(&[t("09:59:10")], &[0, 1]),
            merged_trades(&["t1"], &[0, 1]),
            merged_bar(minute, t("10:00:00"), 1, &[1, 1]),
            merged_quotes(&[t("10:00:01"), t("10:00:03")], &[1, 3]),
            merged_trades(&["t2"], &[1, 3]),
            merged_bar(minute, t("10:01:00"), 1, &[2, 3]),
            merged_trades(&[], &[2, 3]),
            Merged::End(None),
        ]
    );
}

#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_answer_quote_at_a_close_comes_before_the_closing_bar(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let minute = bar_type_of(fixture.instrument_id, "1-MINUTE");
    let t = |time: &str| utc_ns(&format!("2024-01-08T{time}Z"));
    let window = (t("09:59:00"), t("10:00:30"));

    let delivered = run_merged(
        &fixture,
        "merged-quote-at-a-close",
        &[minute],
        window,
        &[merged_run(
            window,
            &[quote_at(t("10:00:00")), quote_at(t("10:00:02"))],
            &[(t("09:59:30"), "t1"), (t("10:00:06"), "t2")],
        )],
    );

    // The close at the quote's own stamp stays armed: the quote, then the bar, before the next
    // later record (the 10:00:02 quote), so the run of quotes is split there
    assert_eq!(
        delivered,
        vec![
            merged_trades(&["t1"], &[0, 0]),
            merged_quotes(&[t("10:00:00")], &[0, 1]),
            merged_bar(minute, t("10:00:00"), 1, &[1, 1]),
            merged_quotes(&[t("10:00:02")], &[1, 2]),
            merged_trades(&["t2"], &[1, 2]),
            Merged::End(None),
        ]
    );
}

#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_answer_quote_at_the_range_boundary_comes_before_the_range_then_the_time_bar(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture_with_config(
        audusd_sim,
        client_id,
        venue,
        NY_2026_11_12_2000,
        Some(with_new_york_session(DataEngineConfig::default())),
    );
    let id = fixture.instrument_id;
    let (five, range) = (bar_type_of(id, "5-MINUTE"), bar_type_of(id, "10-RANGE"));
    let t = |time: &str| new_york(&format!("2024-01-08T{time}"));
    let window = (t("17:50:00"), t("18:02:00"));

    let delivered = run_merged(
        &fixture,
        "merged-quote-at-the-boundary",
        &[five, range],
        window,
        &[merged_run(
            window,
            &[quote_at(t("18:00:00")), quote_at(t("18:01:00"))],
            &[
                (t("17:52:00"), "a"),
                (t("17:56:00"), "b"),
                (t("18:01:30"), "c"),
            ],
        )],
    );

    // No trade at 18:00: the quote stamped there, then the range bar its boundary completes, then
    // the 5-minute bar closing at the same instant (timer name order), then the next quote
    assert_eq!(
        delivered,
        vec![
            merged_trades(&["a"], &[0, 0, 0]),
            merged_bar(five, t("17:55:00"), 1, &[1, 0, 0]),
            merged_trades(&["b"], &[1, 0, 0]),
            merged_quotes(&[t("18:00:00")], &[1, 0, 1]),
            merged_bar(range, t("18:00:00"), 2, &[1, 1, 1]),
            merged_bar(five, t("18:00:00"), 1, &[2, 1, 1]),
            merged_quotes(&[t("18:01:00")], &[2, 1, 2]),
            merged_trades(&["c"], &[2, 1, 2]),
            Merged::End(None),
        ]
    );
}

#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_answer_splits_a_run_of_quotes_at_each_close_of_two_time_bar_types(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let id = fixture.instrument_id;
    let (two, three) = (bar_type_of(id, "2-MINUTE"), bar_type_of(id, "3-MINUTE"));
    let t = |time: &str| utc_ns(&format!("2024-01-08T{time}Z"));
    let window = (t("10:00:00"), t("10:07:30"));

    let delivered = run_merged(
        &fixture,
        "merged-run-across-closes",
        &[three, two],
        window,
        &[merged_run(
            window,
            &[
                quote_at(t("10:01:30")),
                quote_at(t("10:02:30")),
                quote_at(t("10:03:30")),
                quote_at(t("10:04:30")),
                quote_at(t("10:06:30")),
            ],
            &[(t("10:00:30"), "t1"), (t("10:07:00"), "t2")],
        )],
    );

    // One run of quotes, split at each close where it falls: 2-MINUTE 10:02, 3-MINUTE 10:03,
    // 2-MINUTE 10:04 (flat), and at 10:06 both, 2-MINUTE first (timer name order)
    assert_eq!(
        delivered,
        vec![
            merged_trades(&["t1"], &[0, 0, 0]),
            merged_quotes(&[t("10:01:30")], &[0, 0, 1]),
            merged_bar(two, t("10:02:00"), 1, &[0, 1, 1]),
            merged_quotes(&[t("10:02:30")], &[0, 1, 2]),
            merged_bar(three, t("10:03:00"), 1, &[1, 1, 2]),
            merged_quotes(&[t("10:03:30")], &[1, 1, 3]),
            merged_bar(two, t("10:04:00"), 0, &[1, 2, 3]),
            merged_quotes(&[t("10:04:30")], &[1, 2, 4]),
            merged_bar(two, t("10:06:00"), 0, &[1, 3, 4]),
            merged_bar(three, t("10:06:00"), 0, &[2, 3, 4]),
            merged_quotes(&[t("10:06:30")], &[2, 3, 5]),
            merged_trades(&["t2"], &[2, 3, 5]),
            Merged::End(None),
        ]
    );
}

#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_answer_quotes_before_the_first_trade_start_no_bar_and_keep_the_start_grid(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let id = fixture.instrument_id;
    let (day, two_day) = (bar_type_of(id, "1-DAY"), bar_type_of(id, "2-DAY"));
    let t = |civil: &str| utc_ns(&format!("2024-01-{civil}Z"));
    let window = (t("08T00:00:00"), t("10T12:00:00"));

    let delivered = run_merged(
        &fixture,
        "merged-quotes-before-the-first-trade",
        &[day, two_day],
        window,
        &[merged_run(
            window,
            &[
                quote_at(t("08T10:00:00")),
                quote_at(t("09T10:00:00")),
                quote_at(t("10T00:00:01")),
            ],
            &[(t("09T12:00:00"), "t1"), (t("10T01:00:00"), "t2")],
        )],
    );

    // Monday's quotes and Tuesday's first quote cross the 1-DAY close of Tuesday 00:00 before
    // any trade: no bar. The 2-DAY grid starts at the request's start (Monday), so both bars
    // close Wednesday 00:00, before Wednesday's quote, 1-DAY first (timer name order)
    assert_eq!(
        delivered,
        vec![
            merged_quotes(&[t("08T10:00:00"), t("09T10:00:00")], &[0, 0, 2]),
            merged_trades(&["t1"], &[0, 0, 2]),
            merged_bar(day, t("10T00:00:00"), 1, &[1, 0, 2]),
            merged_bar(two_day, t("10T00:00:00"), 1, &[1, 1, 2]),
            merged_quotes(&[t("10T00:00:01")], &[1, 1, 3]),
            merged_trades(&["t2"], &[1, 1, 3]),
            Merged::End(None),
        ]
    );
}

#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_answer_quotes_after_the_last_trade_take_their_bars_and_the_end_fires_the_rest(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let minute = bar_type_of(fixture.instrument_id, "1-MINUTE");
    let t = |time: &str| utc_ns(&format!("2024-01-08T{time}Z"));
    let window = (t("10:00:00"), t("10:04:00"));

    let delivered = run_merged(
        &fixture,
        "merged-quotes-after-the-last-trade",
        &[minute],
        window,
        &[merged_run(
            window,
            &[quote_at(t("10:01:30")), quote_at(t("10:02:30"))],
            &[(t("10:00:30"), "t1")],
        )],
    );

    // Each quote after t1 comes after the bars due before it; the end (10:04) fires the 10:03
    // and 10:04 closes after the last quote, before the empty last trades part
    assert_eq!(
        delivered,
        vec![
            merged_trades(&["t1"], &[0, 0]),
            merged_bar(minute, t("10:01:00"), 1, &[1, 0]),
            merged_quotes(&[t("10:01:30")], &[1, 1]),
            merged_bar(minute, t("10:02:00"), 0, &[2, 1]),
            merged_quotes(&[t("10:02:30")], &[2, 2]),
            merged_bar(minute, t("10:03:00"), 0, &[3, 2]),
            merged_bar(minute, t("10:04:00"), 0, &[4, 2]),
            merged_trades(&[], &[4, 2]),
            Merged::End(None),
        ]
    );
}

#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_answer_that_fails_fires_no_end_of_coverage_and_ends_once(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let minute = bar_type_of(fixture.instrument_id, "1-MINUTE");
    let t = |time: &str| utc_ns(&format!("2024-01-08T{time}Z"));
    let window = (t("10:00:00"), t("10:04:00"));

    // The trades cover the window; the quotes miss 10:02:00 to 10:02:59; no client resolves
    let _catalog_dir = register_quoted_catalog(
        &fixture,
        "merged-failed",
        &[
            merged_run(window, &[], &[(t("10:00:30"), "t1"), (t("10:03:30"), "t2")]),
            merged_run(
                (t("10:00:00"), t("10:02:00") - 1),
                &[quote_at(t("10:01:30"))],
                &[],
            ),
            merged_run(
                (t("10:03:00"), t("10:04:00")),
                &[quote_at(t("10:03:10"))],
                &[],
            ),
        ],
    );
    let params = json!({
        "bar_types": [minute.to_string()],
        "update_subscriptions": false,
        "interleave": true,
        "quotes": true,
    });
    let request = without_a_client(windowed_trades_request(&fixture, window, params));
    let delivered = tap_merged(&fixture, *request.request_id(), &[minute]);
    fixture
        .engine
        .borrow_mut()
        .execute_request(request)
        .unwrap();

    // The records the catalog holds, the closes before the last of them, no bar of the end
    // (10:04), and one terminal naming the gap
    let reason = uncovered_part(t("10:02:00"), t("10:03:00") - 1, "quotes");
    assert_eq!(
        delivered.take(),
        vec![
            merged_trades(&["t1"], &[0, 0]),
            merged_bar(minute, t("10:01:00"), 1, &[1, 0]),
            merged_quotes(&[t("10:01:30")], &[1, 1]),
            merged_bar(minute, t("10:02:00"), 0, &[2, 1]),
            merged_bar(minute, t("10:03:00"), 0, &[3, 1]),
            merged_quotes(&[t("10:03:10")], &[3, 2]),
            merged_trades(&["t2"], &[3, 2]),
            Merged::End(Some(reason)),
        ]
    );
    assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
}

/// The stamps of a run of 25,000 rows of one type, one a millisecond from 10:00:45.0015 on
/// 2024-01-08: the 1-MINUTE close of 10:01 falls between the 14,999th and the 15,000th.
#[cfg(feature = "streaming")]
fn long_run_stamps() -> Vec<u64> {
    let first = utc_ns("2024-01-08T10:00:45.0015Z");
    (0..25_000).map(|row| first + row * 1_000_000).collect()
}

#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_answer_sends_a_run_of_trades_over_ten_thousand_as_parts_of_at_most_ten_thousand(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let minute = bar_type_of(fixture.instrument_id, "1-MINUTE");
    let t = |time: &str| utc_ns(&format!("2024-01-08T{time}Z"));
    let window = (t("10:00:00"), t("10:02:00"));
    let stamps = long_run_stamps();
    let ids: Vec<_> = (1..=stamps.len()).map(|row| format!("t{row}")).collect();
    let ids: Vec<_> = ids.iter().map(String::as_str).collect();
    let trades: Vec<_> = stamps.iter().copied().zip(ids.iter().copied()).collect();

    let delivered = run_merged(
        &fixture,
        "merged-long-trades",
        &[minute],
        window,
        &[merged_run(window, &[quote_at(t("10:00:10"))], &trades)],
    );

    // After the quote the session is one run of 25,000 trades: cut at 10,000 rows, and split
    // at the 10:01 close as any run is; the last part completes the answer after the end's bar
    let trades_part = |rows: &[&str], bars| Merged::Trades(trade_ids(rows), vec![bars, 1]);
    assert_eq!(
        delivered,
        vec![
            merged_quotes(&[t("10:00:10")], &[0, 1]),
            trades_part(&ids[..10_000], 0),
            trades_part(&ids[10_000..14_999], 0),
            merged_bar(minute, t("10:01:00"), 14_999, &[1, 1]),
            trades_part(&ids[14_999..20_000], 1),
            trades_part(&ids[20_000..], 1),
            merged_bar(minute, t("10:02:00"), 10_001, &[2, 1]),
            merged_trades(&[], &[2, 1]),
            Merged::End(None),
        ]
    );
}

/// 2024-01-08 (UTC): `time` that day, to the nanosecond.
#[cfg(feature = "streaming")]
fn edge_ns(time: &str) -> u64 {
    utc_ns(&format!("2024-01-08T{time}Z"))
}

/// The edge example's window, 09:59 to 10:01: its catalog holds trades t1 at 09:59:30 and t2 at
/// 10:00:06 and quotes at 09:59:00.010, 10:00:01 and 10:00:59.990.
#[cfg(feature = "streaming")]
fn edge_window() -> (u64, u64) {
    (edge_ns("09:59:00"), edge_ns("10:01:00"))
}

/// Registers the edge example's catalog: one trade file over `trade_file`, and the quote files
/// over `quote_files`, each holding the example's quotes it covers.
#[cfg(feature = "streaming")]
fn register_edge_catalog(
    fixture: &JoinFixture,
    label: &str,
    trade_file: (u64, u64),
    quote_files: &[(u64, u64)],
) -> CatalogTempDir {
    let trades = [(edge_ns("09:59:30"), "t1"), (edge_ns("10:00:06"), "t2")];
    let quotes = [
        quote_at(edge_ns("09:59:00.010")),
        quote_at(edge_ns("10:00:01")),
        quote_at(edge_ns("10:00:59.990")),
    ];
    let held: Vec<Vec<_>> = quote_files
        .iter()
        .map(|&(first, last)| {
            quotes
                .iter()
                .copied()
                .filter(|(ts, _, _)| (first..=last).contains(ts))
                .collect()
        })
        .collect();
    let mut runs = vec![merged_run(trade_file, &[], &trades)];
    runs.extend(
        quote_files
            .iter()
            .zip(&held)
            .map(|(&file, quotes)| merged_run(file, quotes, &[])),
    );
    register_quoted_catalog(fixture, label, &runs)
}

/// An interleaving `quotes` trades request for 1-MINUTE bars over the edge example's window.
#[cfg(feature = "streaming")]
fn edge_request(fixture: &JoinFixture, minute: BarType) -> RequestCommand {
    let params = json!({
        "bar_types": [minute.to_string()],
        "update_subscriptions": false,
        "interleave": true,
        "quotes": true,
    });
    windowed_trades_request(fixture, edge_window(), params)
}

/// What the edge example's requester is given when every record of its window is the catalog's
/// and nothing fails: the bar of 10:00 before the 10:00:01 quote, the end firing 10:01.
#[cfg(feature = "streaming")]
fn edge_answer(minute: BarType) -> Vec<Merged> {
    let t = edge_ns;
    vec![
        merged_quotes(&[t("09:59:00.010")], &[0, 1]),
        merged_trades(&["t1"], &[0, 1]),
        merged_bar(minute, t("10:00:00"), 1, &[1, 1]),
        merged_quotes(&[t("10:00:01")], &[1, 2]),
        merged_trades(&["t2"], &[1, 2]),
        merged_quotes(&[t("10:00:59.990")], &[1, 3]),
        merged_bar(minute, t("10:01:00"), 1, &[2, 3]),
        merged_trades(&[], &[2, 3]),
        Merged::End(None),
    ]
}

/// The legs a client received, in order: each one's kind, window and request ID.
#[cfg(feature = "streaming")]
fn client_legs(fixture: &JoinFixture) -> Vec<(&'static str, u64, u64, UUID4)> {
    let at = |ts: Option<jiff::Timestamp>| {
        u64::try_from(ts.expect("a bounded leg").as_nanosecond()).unwrap()
    };
    fixture
        .recorder
        .borrow()
        .iter()
        .map(|command| match command {
            DataCommand::Request(RequestCommand::Trades(cmd)) => {
                ("trades", at(cmd.start), at(cmd.end), cmd.request_id)
            }
            DataCommand::Request(RequestCommand::Quotes(cmd)) => {
                ("quotes", at(cmd.start), at(cmd.end), cmd.request_id)
            }
            command => panic!("a trades or quotes leg: {command:?}"),
        })
        .collect()
}

/// The kinds and windows of `legs`.
#[cfg(feature = "streaming")]
fn leg_windows(legs: &[(&'static str, u64, u64, UUID4)]) -> Vec<(&'static str, u64, u64)> {
    legs.iter()
        .map(|&(kind, start, end, _)| (kind, start, end))
        .collect()
}

/// Answers the client leg `request_id` in one completed envelope: `quotes` (stamps) on a quotes
/// leg, `trades` (stamp, trade ID) on a trades leg.
#[cfg(feature = "streaming")]
fn answer_leg(
    fixture: &JoinFixture,
    (kind, _, _, request_id): (&'static str, u64, u64, UUID4),
    quotes: &[u64],
    trades: &[(u64, &str)],
) {
    let instrument_id = fixture.instrument_id;
    let ts_init = UnixNanos::from(NY_2026_11_12_2000);
    let response = if kind == "quotes" {
        let quotes: Vec<_> = quotes
            .iter()
            .map(|&ts| {
                let (ts, bid, ask) = quote_at(ts);
                make_quote(instrument_id, bid, ask, ts)
            })
            .collect();
        DataResponse::Quotes(QuotesResponse::new(
            request_id,
            fixture.client_id,
            instrument_id,
            quotes,
            None,
            None,
            ts_init,
            None,
        ))
    } else {
        let trades: Vec<_> = trades
            .iter()
            .map(|&(ts, id)| unsided_trade(instrument_id, ts, "1.0002", id))
            .collect();
        DataResponse::Trades(TradesResponse::new(
            request_id,
            fixture.client_id,
            instrument_id,
            trades,
            None,
            None,
            ts_init,
            None,
        ))
    };
    fixture
        .engine
        .borrow_mut()
        .response_envelope(DataResponseEnvelope::new(response, true, None));
}

/// A merged request whose trade file starts 31 ms after its window's start and ends 13 ms before
/// its end, and whose quote file starts 5 ms after and ends 2 ms before: at each edge its client
/// is asked each feed over that feed's own gap; the answers, empty or not, are merged at their place, and once all
/// four have answered the end fires the 10:01 close.
#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_request_asks_its_client_both_feeds_over_each_part_its_files_miss(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[values(false, true)] client_rows: bool,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let minute = bar_type_of(fixture.instrument_id, "1-MINUTE");
    let t = edge_ns;
    let _catalog_dir = register_edge_catalog(
        &fixture,
        "merged-edges",
        (t("09:59:00.031"), t("10:00:59.987")),
        &[(t("09:59:00.005"), t("10:00:59.998"))],
    );
    let request = edge_request(&fixture, minute);
    let delivered = tap_merged(&fixture, *request.request_id(), &[minute]);
    fixture
        .engine
        .borrow_mut()
        .execute_request(request)
        .unwrap();

    let legs = client_legs(&fixture);
    assert_eq!(
        leg_windows(&legs),
        vec![
            ("trades", t("09:59:00"), t("09:59:00.031") - 1),
            ("quotes", t("09:59:00"), t("09:59:00.005") - 1),
            ("trades", t("10:00:59.987") + 1, t("10:01:00")),
            ("quotes", t("10:00:59.998") + 1, t("10:01:00")),
        ]
    );
    // Nothing goes out before every leg has answered
    assert!(delivered.borrow().is_empty());

    if client_rows {
        answer_leg(
            &fixture,
            legs[1],
            &[t("09:59:00.002"), t("09:59:00.020")],
            &[],
        );
        answer_leg(&fixture, legs[0], &[], &[(t("09:59:00.025"), "c1")]);
    } else {
        answer_leg(&fixture, legs[1], &[], &[]);
        answer_leg(&fixture, legs[0], &[], &[]);
    }
    answer_leg(&fixture, legs[3], &[], &[]);
    assert!(delivered.borrow().is_empty());
    answer_leg(&fixture, legs[2], &[], &[]);

    let expected = if client_rows {
        // The client's quote before the quote file and its trade before the trade file at their
        // place, around the catalog's quote; its quote at 09:59:00.020, which the quote file
        // covers, is not kept
        vec![
            merged_quotes(&[t("09:59:00.002"), t("09:59:00.010")], &[0, 2]),
            merged_trades(&["c1", "t1"], &[0, 2]),
            merged_bar(minute, t("10:00:00"), 2, &[1, 2]),
            merged_quotes(&[t("10:00:01")], &[1, 3]),
            merged_trades(&["t2"], &[1, 3]),
            merged_quotes(&[t("10:00:59.990")], &[1, 4]),
            merged_bar(minute, t("10:01:00"), 1, &[2, 4]),
            merged_trades(&[], &[2, 4]),
            Merged::End(None),
        ]
    } else {
        edge_answer(minute)
    };
    assert_eq!(delivered.take(), expected);
    assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
}

/// The review's example with catalog write-back (`update_catalog`): trades covered through 10:01,
/// quotes missing from 10:00 to 10:00:30, and the catalog's trade t2 at 10:00:06. The client is
/// asked quotes alone over that part (a client holding t2 would answer it to a trades ask), so
/// only its quote is written back: a second request over the window is answered by the catalog
/// alone, t2 once and its 10:01 bar of volume 1, not 2.
#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_request_with_update_catalog_writes_back_only_the_feed_its_catalog_lacks(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let minute = bar_type_of(fixture.instrument_id, "1-MINUTE");
    let t = edge_ns;
    let _catalog_dir = register_edge_catalog(
        &fixture,
        "merged-client-overlap",
        edge_window(),
        &[
            (t("09:59:00"), t("10:00:00") - 1),
            (t("10:00:30"), t("10:01:00")),
        ],
    );
    let request = || {
        let params = json!({
            "bar_types": [minute.to_string()],
            "update_subscriptions": false,
            "interleave": true,
            "quotes": true,
            "update_catalog": true,
        });
        windowed_trades_request(&fixture, edge_window(), params)
    };
    let without_counts = |delivered: Vec<Merged>| -> Vec<Merged> {
        delivered
            .into_iter()
            .map(|merged| match merged {
                Merged::Quotes(ts, _) => Merged::Quotes(ts, Vec::new()),
                Merged::Trades(ids, _) => Merged::Trades(ids, Vec::new()),
                Merged::Bar(bar_type, ts, volume, _) => {
                    Merged::Bar(bar_type, ts, volume, Vec::new())
                }
                Merged::End(reason) => Merged::End(reason),
            })
            .collect()
    };

    let first = request();
    let first_delivered = tap_merged(&fixture, *first.request_id(), &[minute]);
    fixture.engine.borrow_mut().execute_request(first).unwrap();
    let legs = client_legs(&fixture);
    for &leg in &legs {
        answer_leg(&fixture, leg, &[t("10:00:01")], &[(t("10:00:06"), "t2")]);
    }
    let second = request();
    let second_delivered = tap_merged(&fixture, *second.request_id(), &[minute]);
    fixture.engine.borrow_mut().execute_request(second).unwrap();

    assert_eq!(
        leg_windows(&legs),
        vec![("quotes", t("10:00:00"), t("10:00:30") - 1)]
    );
    assert_eq!(first_delivered.take(), edge_answer(minute));
    assert_eq!(client_legs(&fixture).len(), legs.len());
    assert_eq!(
        without_counts(second_delivered.take()),
        without_counts(edge_answer(minute))
    );
    assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
}

/// Quote file A (30,000 quotes a millisecond apart from 09:59), quote file B right after it (one
/// quote, to 10:00:30), and the client asked the quotes after B: its empty answer extends B's
/// name to the window's end (`update_catalog`) while the catalog leg's quotes session has listed
/// B and not opened it (its first chunk is A's). The write-back waits until the session has been
/// read: the answer is whole, and the catalog then holds B under its extended name.
#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_request_with_update_catalog_extends_a_file_its_open_session_lists_after_reading_it(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let t = edge_ns;
    let (start, end) = edge_window();
    let file_a = (start, t("10:00:00") - 1);
    let file_b = (t("10:00:00"), t("10:00:30") - 1);
    let a_stamps: Vec<u64> = (0..30_000).map(|row| start + row * 1_000_000).collect();
    let a_quotes: Vec<_> = a_stamps.iter().copied().map(quote_at).collect();
    let b_quotes = [quote_at(t("10:00:01"))];
    let trades = [(t("09:59:30"), "t1"), (t("10:00:06"), "t2")];
    let catalog_dir = register_quoted_catalog(
        &fixture,
        "merged-deferred-write-back",
        &[
            merged_run((start, end), &[], &trades),
            merged_run(file_a, &a_quotes, &[]),
            merged_run(file_b, &b_quotes, &[]),
        ],
    );
    let request = windowed_trades_request(
        &fixture,
        (start, end),
        json!({"quotes": true, "update_catalog": true}),
    );
    let delivered = tap_merged(&fixture, *request.request_id(), &[]);
    fixture
        .engine
        .borrow_mut()
        .execute_request(request)
        .unwrap();

    let legs = client_legs(&fixture);
    assert_eq!(leg_windows(&legs), vec![("quotes", t("10:00:30"), end)]);
    answer_leg(&fixture, legs[0], &[], &[]);

    // The cache keeps the last 10,000 quotes
    let cached = [10_000];
    assert_eq!(
        delivered.take(),
        vec![
            merged_quotes(&a_stamps[..10_000], &cached),
            merged_quotes(&a_stamps[10_000..20_000], &cached),
            merged_quotes(&a_stamps[20_000..], &cached),
            merged_trades(&["t1"], &cached),
            merged_quotes(&[t("10:00:01")], &cached),
            merged_trades(&["t2"], &cached),
            Merged::End(None),
        ]
    );
    let catalog = ParquetDataCatalog::new(catalog_dir.path(), None, None, None, None);
    let quotes = nautilus_persistence::catalog::types::CatalogDataType::Data(
        nautilus_model::data::NautilusDataType::QuoteTick,
    );
    let identifier = fixture.instrument_id.to_string();
    assert_eq!(
        catalog.get_intervals(&quotes, Some(&identifier)).unwrap(),
        vec![file_a, (file_b.0, end)]
    );
    assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
}

/// A merged request whose catalog covers none of its window (its files hold another window) is
/// served by its client alone: a trades and a quotes leg over the whole window, their rows
/// merged by `ts_init`, a quote before a trade at one stamp (10:00:06), and once both have
/// answered the end fires the 10:01 close. With no client it fails naming the window and both
/// feeds.
#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_request_its_catalog_covers_none_of_is_served_by_its_client_alone(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[values(true, false)] with_client: bool,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let minute = bar_type_of(fixture.instrument_id, "1-MINUTE");
    let t = edge_ns;
    let _catalog_dir =
        register_quoted_catalog(&fixture, "merged-client-alone", &OUTSIDE_THE_WINDOW);
    let request = edge_request(&fixture, minute);
    let request = if with_client {
        request
    } else {
        without_a_client(request)
    };
    let delivered = tap_merged(&fixture, *request.request_id(), &[minute]);
    fixture
        .engine
        .borrow_mut()
        .execute_request(request)
        .unwrap();

    let (start, end) = edge_window();
    if !with_client {
        assert!(fixture.recorder.borrow().is_empty());
        assert_eq!(
            delivered.take(),
            vec![Merged::End(Some(uncovered_part(
                start,
                end,
                "trades and quotes"
            )))]
        );
        assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
        return;
    }

    let legs = client_legs(&fixture);
    assert_eq!(
        leg_windows(&legs),
        vec![("trades", start, end), ("quotes", start, end)]
    );
    answer_leg(
        &fixture,
        legs[1],
        &[
            t("09:59:00.010"),
            t("10:00:01"),
            t("10:00:06"),
            t("10:00:59.990"),
        ],
        &[],
    );
    assert!(delivered.borrow().is_empty());
    answer_leg(
        &fixture,
        legs[0],
        &[],
        &[(t("09:59:30"), "t1"), (t("10:00:06"), "t2")],
    );

    assert_eq!(
        delivered.take(),
        vec![
            merged_quotes(&[t("09:59:00.010")], &[0, 1]),
            merged_trades(&["t1"], &[0, 1]),
            merged_bar(minute, t("10:00:00"), 1, &[1, 1]),
            merged_quotes(&[t("10:00:01"), t("10:00:06")], &[1, 3]),
            merged_trades(&["t2"], &[1, 3]),
            merged_quotes(&[t("10:00:59.990")], &[1, 4]),
            merged_bar(minute, t("10:01:00"), 1, &[2, 4]),
            merged_trades(&[], &[2, 4]),
            Merged::End(None),
        ]
    );
    assert_eq!(fixture.engine.borrow().request_pipeline_count(), 0);
}

/// The gap example on 2024-01-08 (UTC): a request over 09:56 to 10:05 whose catalog file ends at
/// 09:59:59.999999999 and holds trades at 09:56:30, 09:57:30 and 09:58:30.
#[cfg(feature = "streaming")]
const GAP_WINDOW: (&str, &str) = ("09:56:00", "10:05:00");

#[cfg(feature = "streaming")]
fn gap_ns(time: &str) -> u64 {
    utc_ns(&format!("2024-01-08T{time}Z"))
}

/// Registers the gap example's catalog on `engine`, its file ending at `file_end`.
#[cfg(feature = "streaming")]
fn register_gap_catalog(
    engine: &mut DataEngine,
    instrument_id: InstrumentId,
    label: &str,
    file_end: u64,
) -> CatalogTempDir {
    let trades: Vec<_> = [("09:56:30", "t1"), ("09:57:30", "t2"), ("09:58:30", "t3")]
        .into_iter()
        .map(|(time, id)| split_trade(instrument_id, gap_ns(time), id))
        .collect();
    register_trade_catalog_with_trades(
        engine,
        label,
        &trades,
        Some((gap_ns(GAP_WINDOW.0), file_end)),
    )
}

/// A trades request over the gap example's window, routed to `client_id`.
#[cfg(feature = "streaming")]
fn gap_request(instrument_id: InstrumentId, client_id: ClientId, params: Value) -> RequestCommand {
    RequestCommand::Trades(RequestTrades::new(
        instrument_id,
        timestamp_of(Some(gap_ns(GAP_WINDOW.0))),
        timestamp_of(Some(gap_ns(GAP_WINDOW.1))),
        None,
        Some(client_id),
        UUID4::new(),
        UnixNanos::default(),
        Some(serde_json::from_value(params).unwrap()),
    ))
}

/// The failure reason of the gap example: no source covers 10:00 to 10:05.
#[cfg(feature = "streaming")]
const GAP_REASON: &str = "No source covers 2024-01-08T10:00:00Z to 2024-01-08T10:05:00Z of the \
                          request's window: no catalog file holds it and no client resolves";

/// The gap example's engine, dispatched at 12:00, with a client the requests below may name.
#[cfg(feature = "streaming")]
fn gap_fixture(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
    watched: &[BarType],
) -> PlainFixture {
    PlainFixture::new(
        vec![InstrumentAny::CurrencyPair(audusd_sim)],
        client_id,
        venue,
        without_flat_bars(),
        gap_ns("12:00:00"),
        watched,
    )
}

/// A plain request over a part of its window no catalog file holds and no client resolves:
/// its answer fails naming that part, delivers the catalog's records, fires the closes before
/// its last record and nothing after it, and ends once.
#[cfg(feature = "streaming")]
#[rstest]
fn test_plain_request_over_a_gap_no_client_resolves_fails_and_closes_nothing_after_it(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let minute = bar_type_of(id, "1-MINUTE");
    let mut fixture = gap_fixture(audusd_sim, client_id, venue, &[minute]);
    let _catalog_dir =
        register_gap_catalog(&mut fixture.engine, id, "gap-plain", gap_ns("10:00:00") - 1);

    let params = json!({ "bar_types": [minute.to_string()] });
    fixture.execute(gap_request(id, ClientId::new("ABSENT"), params));

    // Without the failure the end (10:05) would fire the 09:59 close holding t3
    assert_eq!(
        fixture.cached(),
        vec![vec![(gap_ns("09:57:00"), 1), (gap_ns("09:58:00"), 1)]]
    );
    assert_eq!(fixture.ends(), vec![Some(GAP_REASON.to_owned())]);
    assert_eq!(fixture.cache.borrow().trade_count(&id), 3);
    assert!(fixture.trades_requests().is_empty());
}

/// With a client, the part no catalog file holds goes to it; its answer, here empty and bare,
/// is a source: nothing fails, and the end fires the closes through 10:05.
#[cfg(feature = "streaming")]
#[rstest]
fn test_plain_request_over_a_gap_its_client_answers_empty_fires_the_end_of_coverage(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let minute = bar_type_of(id, "1-MINUTE");
    let mut fixture = gap_fixture(audusd_sim, client_id, venue, &[minute]);
    let _catalog_dir = register_gap_catalog(
        &mut fixture.engine,
        id,
        "gap-client",
        gap_ns("10:00:00") - 1,
    );

    let params = json!({ "bar_types": [minute.to_string()] });
    fixture.execute(gap_request(id, client_id, params));
    let before = fixture.cached();
    let legs = fixture.trades_requests();
    fixture
        .engine
        .response(trades_answer(legs[0].request_id, client_id, id, &[]));

    assert_eq!(legs.len(), 1);
    assert_eq!(
        (legs[0].start, legs[0].end),
        (
            timestamp_of(Some(gap_ns("10:00:00"))),
            timestamp_of(Some(gap_ns("10:05:00")))
        )
    );
    // The catalog leg's records wait in the pipeline for the client leg
    assert_eq!(before, vec![vec![]]);
    assert_eq!(
        fixture.cached(),
        vec![vec![
            (gap_ns("09:57:00"), 1),
            (gap_ns("09:58:00"), 1),
            (gap_ns("09:59:00"), 1),
        ]]
    );
    assert_eq!(fixture.ends(), vec![None]);
}

/// A request that builds no bars, over the same gap with no client, completes as before: the
/// catalog's records and no failure.
#[cfg(feature = "streaming")]
#[rstest]
fn test_request_without_bars_over_a_gap_no_client_resolves_completes_as_before(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let mut fixture = gap_fixture(audusd_sim, client_id, venue, &[]);
    let _catalog_dir = register_gap_catalog(
        &mut fixture.engine,
        id,
        "gap-no-bars",
        gap_ns("10:00:00") - 1,
    );

    fixture.execute(gap_request(id, ClientId::new("ABSENT"), json!({})));

    assert_eq!(fixture.ends(), vec![None]);
    assert_eq!(fixture.cache.borrow().trade_count(&id), 3);
}

/// How a plain request's window is left not wholly known.
#[derive(Clone, Copy, Debug)]
enum NotWhole {
    /// It names a filter expression.
    Filter,
    /// Its client answers with a bare response.
    Bare,
}

/// A request that names a filter, or is answered by a bare response, completes with no failure,
/// fires the closes before its last record, and nothing after it.
#[rstest]
#[case::filter(NotWhole::Filter)]
#[case::bare_response(NotWhole::Bare)]
fn test_plain_request_whose_window_is_not_wholly_known_fires_no_end_of_coverage(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] not_whole: NotWhole,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (five, range) = (bar_type_of(id, "5-MINUTE"), bar_type_of(id, "10-RANGE"));
    let mut fixture = PlainFixture::new(
        vec![InstrumentAny::CurrencyPair(audusd_sim)],
        client_id,
        venue,
        without_flat_bars(),
        new_york("2024-01-08T20:00:00"),
        &[five, range],
    );
    let extra = match not_whole {
        NotWhole::Filter => json!({ "filter_expr": "size > 0" }),
        NotWhole::Bare => json!({}),
    };
    let request_id = UUID4::new();
    fixture.execute(plain_trades_request(
        id,
        client_id,
        request_id,
        (
            Some(new_york("2024-01-08T16:50:00")),
            Some(new_york("2024-01-08T18:00:00") + 1),
        ),
        None,
        plain_params(&[five, range], extra),
    ));

    let answer = trades_answer(
        request_id,
        client_id,
        id,
        &[
            (new_york("2024-01-08T16:52:00"), "1.00000", 1),
            (new_york("2024-01-08T16:57:00"), "1.00000", 2),
            (new_york("2024-01-08T16:59:58"), "1.00000", 3),
        ],
    );
    let cached = match not_whole {
        NotWhole::Filter => fixture.answer(answer, true, None),
        NotWhole::Bare => {
            fixture.engine.response(answer);
            fixture.cached()
        }
    };

    // The 16:55 close fires before the 16:57 trade; neither 17:00 nor the 18:00 boundary fires
    assert_eq!(
        cached,
        vec![vec![(new_york("2024-01-08T16:55:00"), 1)], vec![]]
    );
    assert_eq!(fixture.ends(), vec![None]);
}

/// What a kept request's requester and the subscribers are given, in order, each with the
/// number of bars of every watched bar type the cache holds at its callback: the trades and
/// bars of the answer of the `n`th request and its end; a live trade on the trades topic; a
/// bar published to the subscribers of its bar type.
#[derive(Clone, Debug, PartialEq)]
enum Kept {
    Trade(usize, TradeId, Vec<usize>),
    Bar(usize, BarType, UnixNanos, Quantity, Vec<usize>),
    End(usize, Option<String>),
    Live(TradeId, Vec<usize>),
    Published(BarType, UnixNanos, Quantity, Vec<usize>),
}

fn kept_trade(request: usize, trade_id: &str, cached: &[usize]) -> Kept {
    Kept::Trade(request, TradeId::new(trade_id), cached.to_vec())
}

fn kept_bar(request: usize, bar_type: BarType, ts: u64, volume: u64, cached: &[usize]) -> Kept {
    Kept::Bar(
        request,
        bar_type.standard(),
        UnixNanos::from(ts),
        Quantity::from(volume),
        cached.to_vec(),
    )
}

fn live_trade(trade_id: &str, cached: &[usize]) -> Kept {
    Kept::Live(TradeId::new(trade_id), cached.to_vec())
}

fn published(bar_type: BarType, ts: u64, volume: u64, cached: &[usize]) -> Kept {
    Kept::Published(
        bar_type.standard(),
        UnixNanos::from(ts),
        Quantity::from(volume),
        cached.to_vec(),
    )
}

/// An interleaving trades request whose builders are kept by request (`update_subscriptions`);
/// with `plain`, one that does not interleave.
#[derive(Clone, Copy, Default)]
struct KeptSpec {
    start: Option<u64>,
    end: Option<u64>,
    limit: Option<usize>,
    time_zone: Option<&'static str>,
    filter_expr: Option<&'static str>,
    /// A time-range pipeline of 5-minute children that ask only the instant each starts at.
    point_data: bool,
    plain: bool,
    /// A quotes request, not a trades request.
    quotes: bool,
}

/// The window from `start` to just before `next`, the next request's start.
fn kept_window(start: u64, next: u64) -> KeptSpec {
    KeptSpec {
        start: Some(start),
        end: Some(next - 1),
        ..KeptSpec::default()
    }
}

/// An engine without flat bars whose clock reads `now`, with a mock client; what the requesters
/// of its kept requests and the subscribers of `watched` and of the instrument's trades are
/// given, in one order.
struct KeptFixture {
    engine: DataEngine,
    clock: Rc<RefCell<VirtualClock>>,
    instrument_id: InstrumentId,
    client_id: ClientId,
    venue: Venue,
    watched: Vec<BarType>,
    requests: Vec<UUID4>,
    cache: Rc<RefCell<Cache>>,
    delivered: Rc<RefCell<Vec<Kept>>>,
}

impl KeptFixture {
    fn new(
        audusd_sim: CurrencyPair,
        client_id: ClientId,
        venue: Venue,
        now: u64,
        watched: &[BarType],
    ) -> Self {
        Self::with_config(
            audusd_sim,
            client_id,
            venue,
            without_flat_bars(),
            now,
            watched,
        )
    }

    fn with_config(
        audusd_sim: CurrencyPair,
        client_id: ClientId,
        venue: Venue,
        config: DataEngineConfig,
        now: u64,
        watched: &[BarType],
    ) -> Self {
        let instrument_id = audusd_sim.id;
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let _ = clock.borrow_mut().advance_time(UnixNanos::from(now), true);
        let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
            .unwrap();
        let mut engine = DataEngine::new(
            Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
            Rc::clone(&cache),
            Some(config),
        );
        let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
        register_mock_client(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            client_id,
            venue,
            None,
            &recorder,
            &mut engine,
        );

        let delivered = Rc::new(RefCell::new(Vec::new()));
        for bar_type in watched {
            let recorded = Rc::clone(&delivered);
            let cache = Rc::clone(&cache);
            let watched = watched.to_vec();
            let handler = TypedHandler::from(move |bar: &Bar| {
                let cached = cached_bars(&cache, &watched);
                recorded.borrow_mut().push(Kept::Published(
                    bar.bar_type,
                    bar.ts_event,
                    bar.volume,
                    cached,
                ));
            });
            msgbus::subscribe_bars(
                switchboard::get_bars_topic(bar_type.standard()).into(),
                handler,
                None,
            );
        }
        let recorded = Rc::clone(&delivered);
        let trades_cache = Rc::clone(&cache);
        let trades_watched = watched.to_vec();
        msgbus::subscribe_trades(
            switchboard::get_trades_topic(instrument_id).into(),
            TypedHandler::from(move |trade: &TradeTick| {
                let cached = cached_bars(&trades_cache, &trades_watched);
                recorded
                    .borrow_mut()
                    .push(Kept::Live(trade.trade_id, cached));
            }),
            None,
        );

        Self {
            engine,
            clock,
            instrument_id,
            client_id,
            venue,
            watched: watched.to_vec(),
            requests: Vec::new(),
            cache,
            delivered,
        }
    }

    /// Executes the kept request of `spec` for `bar_types`; returns its index, or the error
    /// that refused it (also its one terminal).
    fn request(&mut self, bar_types: &[BarType], spec: KeptSpec) -> Result<usize, String> {
        let index = self.requests.len();
        let request_id = UUID4::new();
        self.requests.push(request_id);

        let mut params = json!({
            "bar_types": bar_types.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "update_subscriptions": true,
            "interleave": !spec.plain,
        });
        if let Some(time_zone) = spec.time_zone {
            params["time_zone"] = json!(time_zone);
        }
        if let Some(filter_expr) = spec.filter_expr {
            params["filter_expr"] = json!(filter_expr);
        }
        if spec.point_data {
            params["time_range_generator"] = json!("");
            params["durations_seconds"] = json!([300]);
            params["point_data"] = json!(true);
        }

        let recorded = Rc::clone(&self.delivered);
        let cache = Rc::clone(&self.cache);
        let watched = self.watched.clone();
        let handler = TypedHandler::from(move |envelope: &DataResponseEnvelope| {
            match envelope.response() {
                Some(DataResponse::Trades(resp)) => {
                    for trade in resp.data.iter() {
                        let cached = cached_bars(&cache, &watched);
                        recorded
                            .borrow_mut()
                            .push(Kept::Trade(index, trade.trade_id, cached));
                    }
                }
                Some(DataResponse::Bars(resp)) => {
                    for bar in resp.data.iter() {
                        let cached = cached_bars(&cache, &watched);
                        recorded.borrow_mut().push(Kept::Bar(
                            index,
                            bar.bar_type,
                            bar.ts_event,
                            bar.volume,
                            cached,
                        ));
                    }
                }
                _ => {}
            }

            if envelope.completed() {
                let reason = envelope.failure_reason().map(str::to_owned);
                recorded.borrow_mut().push(Kept::End(index, reason));
            }
        });
        msgbus::register_response_handler(&request_id, handler);

        let at = |ns: Option<u64>| ns.map(|ns| UnixNanos::from(ns).to_datetime_utc());
        let now = self.clock.borrow().timestamp_ns();
        let (start, end) = (at(spec.start), at(spec.end));
        let limit = spec.limit.map(|limit| NonZeroUsize::new(limit).unwrap());
        let params = Some(serde_json::from_value(params).unwrap());
        let client_id = Some(self.client_id);
        let request = if spec.quotes {
            RequestCommand::Quotes(RequestQuotes::new(
                self.instrument_id,
                start,
                end,
                limit,
                client_id,
                request_id,
                now,
                params,
            ))
        } else {
            RequestCommand::Trades(RequestTrades::new(
                self.instrument_id,
                start,
                end,
                limit,
                client_id,
                request_id,
                now,
                params,
            ))
        };
        self.engine
            .execute_request(request)
            .map(|()| index)
            .map_err(|e| e.to_string())
    }

    /// Answers the `request`th request with trades (`ts`, size, trade ID) at one price in one
    /// completed envelope, with `failure` as its reason.
    fn answer(&mut self, request: usize, trades: &[(u64, u64, &str)], failure: Option<&str>) {
        let resp = self.trades_response(request, trades);
        let envelope = DataResponseEnvelope::new(DataResponse::Trades(resp), true, None);
        let envelope = match failure {
            Some(reason) => envelope.with_failure(reason.to_owned()),
            None => envelope,
        };
        self.engine.response_envelope(envelope);
    }

    fn trades_response(&self, request: usize, trades: &[(u64, u64, &str)]) -> TradesResponse {
        let trades: Vec<TradeTick> = trades
            .iter()
            .map(|(ts, size, trade_id)| {
                make_trade(self.instrument_id, "1.00000", *size, trade_id, *ts)
            })
            .collect();
        TradesResponse::new(
            self.requests[request],
            self.client_id,
            self.instrument_id,
            trades,
            None,
            None,
            self.clock.borrow().timestamp_ns(),
            None,
        )
    }

    /// Subscribes `bar_type` as an actor does, with `time_zone` as its parameter.
    fn subscribe(&mut self, bar_type: BarType, time_zone: Option<&str>) {
        let params = time_zone
            .map(|zone| serde_json::from_value::<Params>(json!({ "time_zone": zone })).unwrap());
        let now = self.clock.borrow().timestamp_ns();
        self.engine
            .execute(DataCommand::Subscribe(SubscribeCommand::Bars(
                SubscribeBars::new(
                    bar_type,
                    Some(self.client_id),
                    Some(self.venue),
                    UUID4::new(),
                    now,
                    None,
                    params,
                ),
            )));
    }

    /// Processes a live trade (`ts`, size, trade ID).
    fn live(&mut self, ts: u64, size: u64, trade_id: &str) {
        let trade = make_trade(self.instrument_id, "1.00000", size, trade_id, ts);
        self.engine.process_data(Data::Trade(trade));
    }

    /// Moves the engine clock to `to`, running each timer due by then in time order, one at a
    /// time, as a backtest's event loop runs them.
    fn advance(&self, to: u64) {
        loop {
            let handlers = {
                let mut clock = self.clock.borrow_mut();
                let Some(deadline) = clock
                    .timer_names()
                    .into_iter()
                    .filter_map(|name| clock.next_time_ns(name))
                    .filter(|deadline| deadline.as_u64() <= to)
                    .min()
                else {
                    break;
                };
                let events = clock.advance_time(deadline, true);
                clock.match_handlers(events)
            };
            for handler in handlers {
                handler.callback.call(handler.event);
            }
        }
        let _ = self
            .clock
            .borrow_mut()
            .advance_time(UnixNanos::from(to), true);
    }

    fn delivered(&self) -> Vec<Kept> {
        self.delivered.borrow().clone()
    }
}

/// 2024-01-08, a Monday: New York civil `time` that day.
fn monday(time: &str) -> u64 {
    new_york(&format!("2024-01-08T{time}"))
}

#[rstest]
fn test_kept_request_continues_its_replay_with_every_handler_on_the_new_answer(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (five, tick) = (bar_type_of(id, "5-MINUTE"), bar_type_of(id, "3-TICK"));
    let mut fixture = KeptFixture::new(
        audusd_sim,
        client_id,
        venue,
        monday("12:00:00"),
        &[five, tick],
    );

    let first = fixture
        .request(
            &[five, tick],
            kept_window(monday("10:00:00"), monday("10:08:00")),
        )
        .unwrap();
    fixture.answer(
        first,
        &[(monday("10:01:00"), 1, "a1"), (monday("10:06:00"), 2, "a2")],
        None,
    );
    let second = fixture
        .request(
            &[tick, five],
            kept_window(monday("10:08:00"), monday("10:15:00")),
        )
        .unwrap();
    fixture.answer(
        second,
        &[(monday("10:09:00"), 4, "b1"), (monday("10:12:00"), 8, "b2")],
        None,
    );

    // b1 completes the tick bar a1 and a2 opened; then the 10:10 close, a2's and b1's, fires
    // before b2 into the second answer, though no trade of it completes the 5-MINUTE bar
    assert_eq!(
        fixture.delivered(),
        vec![
            kept_trade(0, "a1", &[0, 0]),
            kept_bar(0, five, monday("10:05:00"), 1, &[1, 0]),
            kept_trade(0, "a2", &[1, 0]),
            Kept::End(0, None),
            kept_bar(1, tick, monday("10:09:00"), 7, &[1, 1]),
            kept_trade(1, "b1", &[1, 1]),
            kept_bar(1, five, monday("10:10:00"), 6, &[2, 1]),
            kept_trade(1, "b2", &[2, 1]),
            Kept::End(1, None),
        ]
    );
}

/// Runs kept requests for a 3-TICK and a 2-DAY New York bar from Monday 00:00 over `windows`
/// (each next starts where the one before ended plus 1 ns) at Friday 00:00, answering each
/// with the trades of its window; returns what is delivered, without the requests' indices and
/// ends.
fn run_kept_windows(
    audusd_sim: CurrencyPair,
    client_id: ClientId,
    venue: Venue,
    windows: &[(u64, u64)],
) -> Vec<Kept> {
    let id = audusd_sim.id;
    let (tick, two_days) = (bar_type_of(id, "3-TICK"), bar_type_of(id, "2-DAY"));
    let now = new_york("2024-01-12T00:00:00");
    let mut fixture = KeptFixture::new(audusd_sim, client_id, venue, now, &[tick, two_days]);
    let trades = [
        (new_york("2024-01-08T10:00:00"), 1, "m1"),
        (new_york("2024-01-09T09:00:00"), 2, "t1"),
        (new_york("2024-01-09T15:00:00"), 4, "t2"),
        (new_york("2024-01-10T09:00:00"), 8, "w1"),
        (new_york("2024-01-11T09:00:00"), 16, "h1"),
    ];

    for &(start, next) in windows {
        let spec = KeptSpec {
            time_zone: Some("America/New_York"),
            ..kept_window(start, next)
        };
        let request = fixture.request(&[tick, two_days], spec).unwrap();
        let answered: Vec<_> = trades
            .iter()
            .copied()
            .filter(|(ts, ..)| (start..next).contains(ts))
            .collect();
        fixture.answer(request, &answered, None);
    }

    fixture
        .delivered()
        .into_iter()
        .filter_map(|kept| match kept {
            Kept::Trade(_, trade_id, cached) => Some(Kept::Trade(0, trade_id, cached)),
            Kept::Bar(_, bar_type, ts, volume, cached) => {
                Some(Kept::Bar(0, bar_type, ts, volume, cached))
            }
            Kept::End(..) => None,
            other => Some(other),
        })
        .collect()
}

#[rstest]
fn test_kept_requests_across_two_windows_build_the_tick_and_two_day_bars_of_one_request(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (tick, two_days) = (bar_type_of(id, "3-TICK"), bar_type_of(id, "2-DAY"));
    let (monday_open, split, end) = (
        new_york("2024-01-08T00:00:00"),
        new_york("2024-01-09T12:00:00"),
        new_york("2024-01-11T12:00:00"),
    );

    let one = run_kept_windows(audusd_sim.clone(), client_id, venue, &[(monday_open, end)]);
    let two = run_kept_windows(
        audusd_sim,
        client_id,
        venue,
        &[(monday_open, split), (split, end)],
    );

    // t2 completes the tick bar m1 and t1 opened in the first window; the 2-DAY bar keeps
    // Monday's grid and closes Wednesday 00:00 with the trades of both windows
    assert_eq!(two, one);
    assert_eq!(
        one,
        vec![
            kept_trade(0, "m1", &[0, 0]),
            kept_trade(0, "t1", &[0, 0]),
            kept_bar(0, tick, new_york("2024-01-09T15:00:00"), 7, &[1, 0]),
            kept_trade(0, "t2", &[1, 0]),
            kept_bar(0, two_days, new_york("2024-01-10T00:00:00"), 7, &[1, 1]),
            kept_trade(0, "w1", &[1, 1]),
            kept_trade(0, "h1", &[1, 1]),
        ]
    );
}

#[rstest]
fn test_subscription_after_a_kept_answer_publishes_the_range_bar_at_the_boundary_before_the_next_trade(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (five, range) = (bar_type_of(id, "5-MINUTE"), bar_type_of(id, "10-RANGE"));
    let mut fixture = KeptFixture::with_config(
        audusd_sim,
        client_id,
        venue,
        with_new_york_session(without_flat_bars()),
        monday("17:00:00"),
        &[five, range],
    );
    // The answer ends at now minus 1 ns; its range bar is open since 16:59:40
    let request = fixture
        .request(
            &[five, range],
            kept_window(monday("16:50:00"), monday("17:00:00")),
        )
        .unwrap();
    fixture.answer(request, &[(monday("16:59:40"), 1, "t1")], None);

    fixture.subscribe(five, None);
    fixture.subscribe(range, None);
    fixture.live(monday("17:00:00"), 2, "t2");
    fixture.advance(monday("17:00:00"));
    fixture.advance(monday("17:30:00"));
    // Past the 17:30 close the clock already ran: a trade stamped at it would be in no time bar
    fixture.live(monday("17:30:00") + 1, 4, "t3");
    fixture.advance(monday("18:00:05"));
    fixture.live(monday("18:00:05"), 8, "t4");

    // The 17:00 close, at now, fires once on the engine clock, after t2 stamped then; the
    // range bar the answer opened completes once, at 18:00, before t4
    assert_eq!(
        fixture.delivered(),
        vec![
            kept_trade(0, "t1", &[0, 0]),
            Kept::End(0, None),
            live_trade("t2", &[0, 0]),
            published(five, monday("17:00:00"), 3, &[1, 0]),
            live_trade("t3", &[1, 0]),
            published(five, monday("17:35:00"), 4, &[2, 0]),
            published(range, monday("18:00:00"), 7, &[2, 1]),
            live_trade("t4", &[2, 1]),
        ]
    );
}

/// The owner's example through the engine: a kept request for 5-MINUTE and 10-RANGE bars from
/// 16:55 to 16:59:59, its last trade t1 (3) at 16:59:58, answered at 16:59:59 with both
/// subscriptions held back. Nothing is published at the hand-over; at 17:00 the 5-minute bar
/// holding t1 is published once, and at 18:00 the range bar is closed by the clock once.
#[rstest]
fn test_kept_builders_handed_over_before_their_pending_closes_publish_each_once_on_the_engine_clock(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let id = audusd_sim.id;
    let (five, range) = (bar_type_of(id, "5-MINUTE"), bar_type_of(id, "10-RANGE"));
    let mut fixture = KeptFixture::with_config(
        audusd_sim,
        client_id,
        venue,
        with_new_york_session(without_flat_bars()),
        monday("16:59:59"),
        &[five, range],
    );
    let spec = KeptSpec {
        start: Some(monday("16:55:00")),
        end: Some(monday("16:59:59")),
        ..KeptSpec::default()
    };
    let request = fixture.request(&[five, range], spec).unwrap();
    fixture.subscribe(five, None);
    fixture.subscribe(range, None);
    fixture.answer(request, &[(monday("16:59:58"), 3, "t1")], None);
    let at_hand_over = fixture.delivered();
    fixture.advance(monday("18:10:00"));

    assert_eq!(
        at_hand_over,
        vec![kept_trade(0, "t1", &[0, 0]), Kept::End(0, None)]
    );
    assert_eq!(
        fixture.delivered(),
        vec![
            kept_trade(0, "t1", &[0, 0]),
            Kept::End(0, None),
            published(five, monday("17:00:00"), 3, &[1, 0]),
            published(range, monday("18:00:00"), 3, &[1, 1]),
        ]
    );
}

/// A merged, interleaved `quotes` trades request that sets `client_schema` and
/// `client_ts_event_source` is planned as one without them: the catalog (trades and quotes
/// through 09:59:59.999999999) serves what it holds, and the client is asked a trades leg and a
/// quotes leg over the rest of the window, each carrying `schema` and `ts_event_source` = the
/// values, where without them they carry neither. The same with `hold_live`
/// (on a live clock, the session's close given). The requester's answer is the same either way.
#[cfg(feature = "streaming")]
#[rstest]
#[case::kept(false)]
#[case::held_live(true)]
fn test_client_schema_reaches_each_client_leg_of_a_planned_request(
    #[case] hold_live: bool,
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let t = edge_ns;
    let run = |client_schema: Option<&str>| {
        let clock: Rc<RefCell<dyn Clock>> = if hold_live {
            let mut clock = super::live_tail::LiveStandIn(VirtualClock::new());
            let _ = clock
                .0
                .advance_time(UnixNanos::from(NY_2026_11_12_2000), true);
            Rc::new(RefCell::new(clock))
        } else {
            data_engine_clock_at(NY_2026_11_12_2000)
        };
        let fixture = join_fixture_on(audusd_sim.clone(), client_id, venue, clock, None);
        let minute = bar_type_of(fixture.instrument_id, "1-MINUTE");
        let held = (t("09:59:00"), t("10:00:00") - 1);
        let _catalog_dir = register_quoted_catalog(
            &fixture,
            &format!("client-schema-{hold_live}-{client_schema:?}"),
            &[merged_run(
                held,
                &[quote_at(t("09:59:00.010"))],
                &[(t("09:59:30"), "t1")],
            )],
        );
        let mut params = json!({
            "bar_types": [minute.to_string()],
            "update_subscriptions": true,
            "interleave": true,
            "quotes": true,
            "quotes_at": "unsided_trades",
        });
        if let Some(schema) = client_schema {
            params["client_schema"] = json!(schema);
            params["client_ts_event_source"] = json!("exchange");
        }
        if hold_live {
            params["hold_live"] = json!(true);
            params["hold_live_close"] = json!(t("10:01:00"));
        }
        let request = windowed_trades_request(&fixture, edge_window(), params);
        let delivered = tap_merged(&fixture, *request.request_id(), &[minute]);
        fixture
            .engine
            .borrow_mut()
            .execute_request(request)
            .unwrap();

        let legs = client_legs(&fixture);
        let schemas: Vec<(Option<String>, Option<String>)> = fixture
            .recorder
            .borrow()
            .iter()
            .map(|command| {
                let params = match command {
                    DataCommand::Request(RequestCommand::Trades(cmd)) => cmd.params.as_ref(),
                    DataCommand::Request(RequestCommand::Quotes(cmd)) => cmd.params.as_ref(),
                    _ => None,
                };
                let leg_param = |key| {
                    params
                        .and_then(|params| params.get_str(key))
                        .map(str::to_owned)
                };
                (leg_param("schema"), leg_param("ts_event_source"))
            })
            .collect();
        for &leg in &legs {
            answer_leg(&fixture, leg, &[t("10:00:01")], &[(t("10:00:06"), "t2")]);
        }
        (leg_windows(&legs), schemas, delivered.take())
    };

    let (windows, schemas, delivered) = run(Some("tbbo"));
    let (plain_windows, plain_schemas, plain_delivered) = run(None);
    let rest = (t("10:00:00"), t("10:01:00"));

    assert_eq!(
        windows,
        vec![("trades", rest.0, rest.1), ("quotes", rest.0, rest.1)]
    );
    assert_eq!(
        schemas,
        vec![(Some("tbbo".to_owned()), Some("exchange".to_owned())); 2]
    );
    assert_eq!(plain_windows, windows);
    assert_eq!(plain_schemas, vec![(None, None); 2]);
    assert_eq!(delivered, plain_delivered);
    assert!(
        delivered.iter().any(|merged| matches!(
            merged,
            Merged::Trades(ids, _) if ids.contains(&TradeId::new("t1"))
        )),
        "{delivered:?}"
    );
    assert_eq!(delivered.last(), Some(&Merged::End(None)));
}

/// `schema` on a `quotes` request keeps its refusal, `client_schema` beside it or not; a
/// `client_schema` that is not a string, and a `client_ts_event_source` other than `"exchange"`,
/// are refused before dispatch.
#[cfg(feature = "streaming")]
#[rstest]
#[case::schema(json!({"schema": "tbbo"}), "Cannot answer the quotes of a `quotes` request: its `schema` sends it to its client, so its plan has no catalog leg")]
#[case::both(json!({"schema": "tbbo", "client_schema": "tbbo"}), "Cannot answer the quotes of a `quotes` request: its `schema` sends it to its client, so its plan has no catalog leg")]
#[case::not_a_string(json!({"client_schema": 1}), "Cannot plan the client legs of a request: `client_schema` must be a string")]
#[case::ts_event_receive(json!({"client_ts_event_source": "receive"}), "Cannot plan the client legs of a request: `client_ts_event_source` must be \"exchange\"")]
#[case::ts_event_not_a_string(json!({"client_ts_event_source": true}), "Cannot plan the client legs of a request: `client_ts_event_source` must be \"exchange\"")]
fn test_schema_params_refused_before_dispatch(
    #[case] extra: Value,
    #[case] reason: &str,
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let minute = bar_type_of(fixture.instrument_id, "1-MINUTE");
    let t = edge_ns;
    let _catalog_dir = register_quoted_catalog(
        &fixture,
        "schema-refused",
        &[merged_run(
            edge_window(),
            &[quote_at(t("09:59:00.010"))],
            &[],
        )],
    );
    let mut params = json!({
        "bar_types": [minute.to_string()],
        "update_subscriptions": false,
        "interleave": true,
        "quotes": true,
    });
    for (key, value) in extra.as_object().unwrap() {
        params[key] = value.clone();
    }
    let request = windowed_trades_request(&fixture, edge_window(), params);

    let error = fixture
        .engine
        .borrow_mut()
        .execute_request(request)
        .unwrap_err();

    assert_eq!(error.to_string(), reason);
    assert!(fixture.recorder.borrow().is_empty());
}

/// How a client trades leg of [`test_planned_answer_carries_where_its_client_legs_really_ended`]
/// answers: its rows (stamp, trade ID), the exchange time of its last trade, and the available
/// end `E` its source clamped it to (its `end` then `E` minus 1 ns).
#[cfg(feature = "streaming")]
#[derive(Clone, Copy)]
struct ClientTradesLeg {
    trades: &'static [(&'static str, &'static str)],
    last_trade_exchange: Option<&'static str>,
    available_end: Option<&'static str>,
}

/// A `hold_live` request planned on a catalog (trades and quotes through 09:59:59.999999999, its
/// trade t1 at 09:59:30) and a client asked the rest of the window, its trades leg answered as
/// `leg`. The answer the admission sees (its terminal part carries it) ends at the client leg's
/// real end and carries its available end when it was clamped, and the exchange time of the
/// answer's last trade: the client leg's when that trade is its last, the catalog trade's
/// `ts_event` when the client leg came back empty. With no trade held and the venue's close
/// given, a clamped answer is refused when `E` is before the close and admitted from it on, or
/// unclamped; with trades held, an answer whose last trade's exchange time reaches the first is
/// admitted and the held trades at or before it are cut.
#[cfg(feature = "streaming")]
#[rstest]
#[case::clamped_before_the_close(
    Some("10:00:50"),
    &[],
    ClientTradesLeg { trades: &[("10:00:06", "t2")], last_trade_exchange: Some("10:00:05.900"), available_end: Some("10:00:30") },
    Some("no trade is held and its available end is before the venue's close"),
)]
#[case::clamped_at_the_close(
    Some("10:00:30"),
    &[],
    ClientTradesLeg { trades: &[("10:00:06", "t2")], last_trade_exchange: Some("10:00:05.900"), available_end: Some("10:00:30") },
    None,
)]
#[case::unclamped(
    Some("10:00:50"),
    &[],
    ClientTradesLeg { trades: &[("10:00:06", "t2")], last_trade_exchange: Some("10:00:05.900"), available_end: None },
    None,
)]
#[case::overlapping_held_trades(
    None,
    &[("10:00:05.800", "live-a"), ("10:00:20", "live-b")],
    ClientTradesLeg { trades: &[("10:00:06", "t2")], last_trade_exchange: Some("10:00:05.900"), available_end: Some("10:00:30") },
    None,
)]
#[case::empty_client_leg(
    Some("10:00:00"),
    &[],
    ClientTradesLeg { trades: &[], last_trade_exchange: None, available_end: Some("10:00:10") },
    None,
)]
fn test_planned_answer_carries_where_its_client_legs_really_ended(
    #[case] close: Option<&str>,
    #[case] held: &[(&str, &str)],
    #[case] leg: ClientTradesLeg,
    #[case] refusal: Option<&str>,
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    use nautilus_common::messages::data::{
        PARAMS_AVAILABLE_END, PARAMS_LAST_TRADE_EXCHANGE_TS, PARAMS_LIVE_TAIL,
    };

    let _ = stub_msgbus;
    let t = edge_ns;
    let mut clock = super::live_tail::LiveStandIn(VirtualClock::new());
    let _ = clock
        .0
        .advance_time(UnixNanos::from(NY_2026_11_12_2000), true);
    let fixture = join_fixture_on(
        audusd_sim,
        client_id,
        Venue::test_default(),
        Rc::new(RefCell::new(clock)),
        None,
    );
    let instrument_id = fixture.instrument_id;
    let minute = bar_type_of(instrument_id, "1-MINUTE");
    let _catalog_dir = register_quoted_catalog(
        &fixture,
        "planned-real-end",
        &[merged_run(
            (t("09:59:00"), t("10:00:00") - 1),
            &[quote_at(t("09:59:00.010"))],
            &[(t("09:59:30"), "t1")],
        )],
    );
    let mut params = json!({
        "bar_types": [minute.to_string()],
        "update_subscriptions": true,
        "interleave": true,
        "quotes": true,
        "quotes_at": "unsided_trades",
        "client_schema": "tbbo",
        "hold_live": true,
    });
    if let Some(close) = close {
        params["hold_live_close"] = json!(t(close));
    }
    let request = windowed_trades_request(&fixture, edge_window(), params);
    let request_id = *request.request_id();
    let (handler, saver) = get_typed_message_saving_handler::<DataResponseEnvelope>(None);
    msgbus::register_response_handler(&request_id, handler);
    fixture
        .engine
        .borrow_mut()
        .execute_request(request)
        .unwrap();

    for &(ts, id) in held {
        let trade = unsided_trade(instrument_id, t(ts), "1.0002", id);
        fixture.engine.borrow_mut().process_data(Data::Trade(trade));
    }

    let ts_init = UnixNanos::from(NY_2026_11_12_2000);
    for (kind, start, end, leg_id) in client_legs(&fixture) {
        let response = if kind == "quotes" {
            let (ts, bid, ask) = quote_at(t("10:00:01"));
            DataResponse::Quotes(QuotesResponse::new(
                leg_id,
                client_id,
                instrument_id,
                vec![make_quote(instrument_id, bid, ask, ts)],
                Some(UnixNanos::from(start)),
                Some(UnixNanos::from(end)),
                ts_init,
                None,
            ))
        } else {
            let mut leg_params = json!({});
            if let Some(exchange) = leg.last_trade_exchange {
                leg_params[PARAMS_LAST_TRADE_EXCHANGE_TS] = json!(t(exchange));
            }
            let leg_end = match leg.available_end {
                Some(available_end) => {
                    leg_params[PARAMS_AVAILABLE_END] = json!(t(available_end));
                    t(available_end) - 1
                }
                None => end,
            };
            let trades: Vec<_> = leg
                .trades
                .iter()
                .map(|&(ts, id)| unsided_trade(instrument_id, t(ts), "1.0002", id))
                .collect();
            DataResponse::Trades(TradesResponse::new(
                leg_id,
                client_id,
                instrument_id,
                trades,
                Some(UnixNanos::from(start)),
                Some(UnixNanos::from(leg_end)),
                ts_init,
                Some(params_from_json(leg_params)),
            ))
        };
        fixture
            .engine
            .borrow_mut()
            .response_envelope(DataResponseEnvelope::new(response, true, None));
    }

    let envelopes = saver.get_messages();
    let terminal = envelopes.last().unwrap();
    let Some(DataResponse::Trades(answer)) = terminal.response() else {
        panic!("expected a trades terminal: {terminal:?}");
    };
    let answer_params = answer.params.as_ref().unwrap();
    let expected_exchange = leg.last_trade_exchange.unwrap_or("09:59:30");

    assert!(terminal.completed());
    assert_eq!(
        answer.end,
        Some(UnixNanos::from(
            leg.available_end.map_or(edge_window().1, |end| t(end) - 1)
        )),
    );
    assert_eq!(
        answer_params.get_u64(PARAMS_AVAILABLE_END),
        leg.available_end.map(t),
    );
    assert_eq!(
        answer_params.get_u64(PARAMS_LAST_TRADE_EXCHANGE_TS),
        Some(t(expected_exchange)),
    );
    match refusal {
        Some(why) => {
            let reason = terminal.failure_reason().unwrap();
            assert!(reason.contains(why), "{reason}");
        }
        None => assert_eq!(terminal.failure_reason(), None),
    }

    // The held trades delivered as the live tail: those after the last trade's exchange time
    let tail: Vec<String> = envelopes
        .iter()
        .filter_map(|envelope| match envelope.response() {
            Some(DataResponse::Trades(r))
                if r.params
                    .as_ref()
                    .is_some_and(|params| params.get_bool(PARAMS_LIVE_TAIL) == Some(true)) =>
            {
                Some(r.data.iter().map(|trade| trade.trade_id.to_string()))
            }
            _ => None,
        })
        .flatten()
        .collect();
    let expected_tail: Vec<String> = held
        .iter()
        .filter(|&&(ts, _)| t(ts) > t(expected_exchange))
        .map(|&(_, id)| id.to_owned())
        .collect();
    assert_eq!(tail, expected_tail);
}

/// A merged answer whose last record is a quote completes with an empty trades part (its trades
/// went out as earlier parts): that part is logged at debug, not warned of as an empty response.
#[cfg(feature = "streaming")]
#[rstest]
fn test_merged_answer_ending_on_a_quote_does_not_warn_of_its_empty_closing_part(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    use log::Level;

    let _ = stub_msgbus;
    super::clients::capture_engine_logs();
    let fixture = join_fixture(audusd_sim, client_id, venue, NY_2026_11_12_2000);
    let t = edge_ns;
    let window = (t("09:59:00"), t("10:00:00") - 1);
    let delivered = run_merged(
        &fixture,
        "merged-ends-on-a-quote",
        &[bar_type_of(fixture.instrument_id, "1-MINUTE")],
        window,
        &[merged_run(
            window,
            &[quote_at(t("09:59:10")), quote_at(t("09:59:50"))],
            &[(t("09:59:30"), "t1")],
        )],
    );

    let [.., closing, end] = delivered.as_slice() else {
        panic!("a closing part and an end: {delivered:?}");
    };
    assert!(
        matches!(closing, Merged::Trades(ids, _) if ids.is_empty()),
        "{closing:?}"
    );
    assert!(matches!(end, Merged::End(None)), "{end:?}");
    let logs = super::clients::take_engine_logs();
    assert!(
        !logs
            .iter()
            .any(|(level, line)| *level == Level::Warn && line.starts_with("Received empty")),
        "{logs:?}",
    );
    assert!(
        logs.iter().any(|(level, line)| *level == Level::Debug
            && line.starts_with("Received the empty closing trades part of the merged answer")),
        "{logs:?}",
    );
}

/// A `hold_live` request planned on a catalog that holds trades and quotes through
/// 09:59:59.999999999, on a live stand-in clock at 10:00:30: its window 09:59:00 to 10:00:20,
/// `quotes` and `extra` params, its catalog's trade files made unreadable when `unreadable`.
#[cfg(feature = "streaming")]
struct HeldOnCatalog {
    fixture: JoinFixture,
    _catalog_dir: CatalogTempDir,
    request_id: UUID4,
    saver: TypedMessageSavingHandler<DataResponseEnvelope>,
}

#[cfg(feature = "streaming")]
impl HeldOnCatalog {
    fn new(
        audusd_sim: CurrencyPair,
        client_id: ClientId,
        label: &str,
        extra: &Value,
        unreadable: bool,
    ) -> Self {
        let t = edge_ns;
        let clock = Rc::new(RefCell::new(super::live_tail::LiveStandIn(
            VirtualClock::new(),
        )));
        let _ = clock
            .borrow_mut()
            .0
            .advance_time(UnixNanos::from(t("10:00:30")), true);
        let fixture = join_fixture_on(
            audusd_sim,
            client_id,
            Venue::test_default(),
            clock as Rc<RefCell<dyn Clock>>,
            None,
        );
        let catalog_dir = register_quoted_catalog(
            &fixture,
            label,
            &[merged_run(
                (t("09:59:00"), t("10:00:00") - 1),
                &[quote_at(t("09:59:00.010"))],
                &[(t("09:59:30"), "t1")],
            )],
        );
        if unreadable {
            overwrite_trade_files(catalog_dir.path());
        }

        let mut params = json!({
            "bar_types": [bar_type_of(fixture.instrument_id, "1-MINUTE").to_string()],
            "update_subscriptions": true,
            "interleave": true,
            "quotes": true,
            "client_schema": "tbbo",
            "hold_live": true,
        });
        for (key, value) in extra.as_object().unwrap() {
            params[key] = value.clone();
        }
        let request = windowed_trades_request(&fixture, (t("09:59:00"), t("10:00:20")), params);
        let request_id = *request.request_id();
        let (handler, saver) = get_typed_message_saving_handler::<DataResponseEnvelope>(None);
        msgbus::register_response_handler(&request_id, handler);
        let _ = fixture.engine.borrow_mut().execute_request(request);

        Self {
            fixture,
            _catalog_dir: catalog_dir,
            request_id,
            saver,
        }
    }

    fn live_quote(&self, time: &str) {
        let (ts, bid, ask) = quote_at(edge_ns(time));
        let quote = make_quote(self.fixture.instrument_id, bid, ask, ts);
        self.fixture
            .engine
            .borrow_mut()
            .process_data(Data::Quote(quote));
    }

    fn live_trade(&self, time: &str, id: &str) {
        let trade = unsided_trade(self.fixture.instrument_id, edge_ns(time), "1.0002", id);
        self.fixture
            .engine
            .borrow_mut()
            .process_data(Data::Trade(trade));
    }

    /// Whether each client leg sent asks `hold_live_to_completion`, in order.
    fn legs_to_completion(&self) -> Vec<bool> {
        self.fixture
            .recorder
            .borrow()
            .iter()
            .map(|command| {
                let DataCommand::Request(request) = command else {
                    panic!("a request: {command:?}");
                };
                leg_params(request).and_then(|params| params.get_bool("hold_live_to_completion"))
                    == Some(true)
            })
            .collect()
    }

    /// Answers the client leg `leg_id` as a Databento leg read to its replay's completion: its
    /// rows through `replay_end` (none of its records is past where they reach), with its own
    /// params plus that reach and its last trade's exchange time, its window its request's.
    fn answer_leg(&self, leg_id: UUID4, rows: LegRows, replay_end: u64) {
        use nautilus_common::messages::data::{PARAMS_LAST_TRADE_EXCHANGE_TS, PARAMS_REPLAY_END};

        let t = edge_ns;
        let recorder = self.fixture.recorder.borrow();
        let request = recorder
            .iter()
            .find_map(|command| match command {
                DataCommand::Request(request) if *request.request_id() == leg_id => Some(request),
                _ => None,
            })
            .expect("a leg sent");
        let mut params = serde_json::to_value(leg_params(request).unwrap()).unwrap();
        params[PARAMS_REPLAY_END] = json!(replay_end);
        let reached = |time: &str| t(time) <= replay_end;
        if let LegRows::Trades(trades) = rows
            && let Some((last, _)) = trades.iter().rev().find(|(time, _)| reached(time))
        {
            params[PARAMS_LAST_TRADE_EXCHANGE_TS] = json!(t(last));
        }
        let params = Some(params_from_json(params));
        let (start, end) = (
            Some(UnixNanos::from(t("10:00:00"))),
            Some(UnixNanos::from(t("10:00:20"))),
        );
        let instrument_id = self.fixture.instrument_id;
        let ts_init = UnixNanos::from(t("10:00:47"));
        let response = match rows {
            LegRows::Quotes(stamps) => DataResponse::Quotes(QuotesResponse::new(
                leg_id,
                self.fixture.client_id,
                instrument_id,
                stamps
                    .iter()
                    .filter(|time| reached(time))
                    .map(|time| {
                        let (ts, bid, ask) = quote_at(t(time));
                        make_quote(instrument_id, bid, ask, ts)
                    })
                    .collect::<Vec<_>>(),
                start,
                end,
                ts_init,
                params,
            )),
            LegRows::Trades(trades) => DataResponse::Trades(TradesResponse::new(
                leg_id,
                self.fixture.client_id,
                instrument_id,
                trades
                    .iter()
                    .filter(|(time, _)| reached(time))
                    .map(|(time, id)| unsided_trade(instrument_id, t(time), "1.0002", id))
                    .collect::<Vec<_>>(),
                start,
                end,
                ts_init,
                params,
            )),
        };
        drop(recorder);
        self.fixture
            .engine
            .borrow_mut()
            .response_envelope(DataResponseEnvelope::new(response, true, None));
    }
}

/// The params of `request`, a trades or quotes leg.
#[cfg(feature = "streaming")]
fn leg_params(request: &RequestCommand) -> Option<&Params> {
    match request {
        RequestCommand::Trades(cmd) => cmd.params.as_ref(),
        RequestCommand::Quotes(cmd) => cmd.params.as_ref(),
        request => panic!("a trades or quotes leg: {request:?}"),
    }
}

/// The rows a client leg answers: quotes (their times) or trades (their times and IDs).
#[cfg(feature = "streaming")]
#[derive(Clone, Copy)]
enum LegRows {
    Quotes(&'static [&'static str]),
    Trades(&'static [(&'static str, &'static str)]),
}

/// Overwrites every trade file under `dir` with bytes that are not Parquet.
#[cfg(feature = "streaming")]
fn overwrite_trade_files(dir: &Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            overwrite_trade_files(&path);
        } else if path.to_string_lossy().contains("trade") {
            std::fs::write(&path, b"not a parquet file").unwrap();
        }
    }
}

/// The client legs of a `hold_live` request in an open session, planned on a catalog, wait:
/// nothing goes to its client and its requester gets nothing until its hold's first live
/// record, here a quote (10:00:39). Then its trades and its quotes legs go out over the part the
/// catalog lacks (10:00:00 to 10:00:20), each asking `hold_live_to_completion`. Each answers
/// past the request's end, as a Databento leg read to its replay's completion does, reporting
/// where its records reach (`replay_end`): the trades 10:00:45 and the quotes 10:00:43.5, or the
/// other way round. The answer ends at the earlier, 10:00:43.5, for both feeds: its requester
/// first gets one payload-free part under the request's ID carrying that end, which does not
/// complete it, and only one; then the catalog's and the legs' rows through it, none after (the
/// trades at 10:00:44 and 10:00:50, the quotes at 10:00:44.5 and 10:00:46). Its last trade
/// (10:00:42) is at or after the first held trade (10:00:41, received before the real end), so
/// it is admitted: the tail keeps the held trade after it.
#[cfg(feature = "streaming")]
#[rstest]
#[case::quotes_end_first("10:00:45", "10:00:43.500")]
#[case::trades_end_first("10:00:43.500", "10:00:45")]
fn test_held_request_sends_its_client_legs_at_its_first_live_record_and_ends_where_they_reach(
    #[case] trades_end: &str,
    #[case] quotes_end: &str,
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    use nautilus_common::messages::data::{PARAMS_LIVE_TAIL, PARAMS_PLANNED_END};

    let _ = stub_msgbus;
    let t = edge_ns;
    let held = HeldOnCatalog::new(audusd_sim, client_id, "held-gate", &json!({}), false);
    assert!(held.fixture.recorder.borrow().is_empty());
    assert!(held.saver.get_messages().is_empty());

    held.live_quote("10:00:39");

    let legs = client_legs(&held.fixture);
    assert_eq!(
        leg_windows(&legs),
        [
            ("trades", t("10:00:00"), t("10:00:20")),
            ("quotes", t("10:00:00"), t("10:00:20")),
        ],
    );
    assert_eq!(held.legs_to_completion(), [true, true]);
    assert!(held.saver.get_messages().is_empty());

    held.live_trade("10:00:41", "live-a");
    held.live_trade("10:00:44", "live-b");
    assert_eq!(client_legs(&held.fixture).len(), 2);

    for (kind, _, _, leg_id) in legs {
        if kind == "trades" {
            held.answer_leg(
                leg_id,
                LegRows::Trades(&[
                    ("10:00:06", "t2"),
                    ("10:00:41", "replayed-a"),
                    ("10:00:42", "replayed-b"),
                    ("10:00:44", "replayed-c"),
                    ("10:00:50", "replayed-d"),
                ]),
                t(trades_end),
            );
        } else {
            held.answer_leg(
                leg_id,
                LegRows::Quotes(&["10:00:01", "10:00:43", "10:00:44.500", "10:00:46"]),
                t(quotes_end),
            );
        }
    }

    let envelopes = held.saver.get_messages();
    let first = &envelopes[0];
    assert!(!first.completed());
    assert_eq!(*first.correlation_id(), held.request_id);
    let Some(DataResponse::Trades(planned)) = first.response() else {
        panic!("a trades part: {first:?}");
    };
    assert!(planned.data.is_empty());
    assert_eq!(
        planned.params.as_ref().unwrap().get_u64(PARAMS_PLANNED_END),
        Some(t("10:00:43.500")),
    );
    let planned_parts = envelopes
        .iter()
        .filter(|envelope| match envelope.response() {
            Some(DataResponse::Trades(r)) => r
                .params
                .as_ref()
                .is_some_and(|params| params.contains_key(PARAMS_PLANNED_END)),
            _ => false,
        })
        .count();
    assert_eq!(planned_parts, 1);

    let marked = |params: Option<&Params>| {
        params.is_some_and(|p| p.get_bool(PARAMS_LIVE_TAIL) == Some(true))
    };
    let (mut answer_trades, mut answer_quotes, mut tail_trades) = (vec![], vec![], vec![]);
    for envelope in &envelopes[1..] {
        match envelope.response() {
            Some(DataResponse::Trades(r)) => {
                let ids = r.data.iter().map(|trade| trade.trade_id.to_string());
                if marked(r.params.as_ref()) {
                    tail_trades.extend(ids);
                } else {
                    answer_trades.extend(ids);
                }
            }
            Some(DataResponse::Quotes(r)) if !marked(r.params.as_ref()) => {
                answer_quotes.extend(r.data.iter().map(|quote| quote.ts_init.as_u64()));
            }
            _ => {}
        }
    }
    assert_eq!(answer_trades, ["t1", "t2", "replayed-a", "replayed-b"]);
    assert_eq!(
        answer_quotes,
        [t("09:59:00.010"), t("10:00:01"), t("10:00:43")],
    );
    assert_eq!(tail_trades, ["live-b"]);
    let terminal = envelopes.last().unwrap();
    assert!(terminal.completed());
    assert_eq!(terminal.failure_reason(), None);
}

/// Answers the client legs of `held` as Databento legs read to their replay's completion at
/// 10:00:43.5: its trades `trades` and one quote at 10:00:01.
#[cfg(feature = "streaming")]
fn answer_held_legs(held: &HeldOnCatalog, trades: &'static [(&'static str, &'static str)]) {
    for (kind, _, _, leg_id) in client_legs(&held.fixture) {
        let rows = if kind == "trades" {
            LegRows::Trades(trades)
        } else {
            LegRows::Quotes(&["10:00:01"])
        };
        held.answer_leg(leg_id, rows, edge_ns("10:00:43.500"));
    }
}

/// The records of `held`'s live tail, in order: `T<id>` for a trade, `Q<ts_init>` for a quote.
#[cfg(feature = "streaming")]
fn tail_records(held: &HeldOnCatalog) -> Vec<String> {
    use nautilus_common::messages::data::PARAMS_LIVE_TAIL;

    let marked = |params: Option<&Params>| {
        params.is_some_and(|params| params.get_bool(PARAMS_LIVE_TAIL) == Some(true))
    };
    let mut records = Vec::new();
    for envelope in held.saver.get_messages() {
        match envelope.response() {
            Some(DataResponse::Trades(r)) if marked(r.params.as_ref()) => {
                records.extend(r.data.iter().map(|trade| format!("T{}", trade.trade_id)));
            }
            Some(DataResponse::Quotes(r)) if marked(r.params.as_ref()) => {
                records.extend(
                    r.data
                        .iter()
                        .map(|quote| format!("Q{}", quote.ts_init.as_u64())),
                );
            }
            _ => {}
        }
    }
    records
}

/// The one seam line among `logs` of `held`'s request.
#[cfg(feature = "streaming")]
fn seam_line(held: &HeldOnCatalog, logs: &[(log::Level, String)]) -> String {
    let prefix = format!(
        "Live tail seam of {} for the request {}",
        held.fixture.instrument_id, held.request_id
    );
    let lines: Vec<&String> = logs
        .iter()
        .filter(|(_, line)| line.starts_with(&prefix))
        .map(|(_, line)| line)
        .collect();
    let [line] = lines.as_slice() else {
        panic!("one seam line: {lines:?}");
    };
    (*line).clone()
}

/// An open session's held request whose legs report where their records reach (10:00:43.5):
/// its answer's quotes run to that end, so its held quotes the answer covers are cut. The held
/// records arrive as a quote (10:00:39, the first, opening the gate), a trade (10:00:40), a quote
/// (10:00:40.5), a trade (10:00:41), a quote (10:00:41.5), a trade (10:00:44) and a quote
/// (10:00:44.5); the answer's last trade (10:00:42) cuts the held trades at 10:00:40 and
/// 10:00:41. Only the held quotes after the last of them go out, in order with the kept trade;
/// the seam line counts the quotes delivered and dropped.
#[cfg(feature = "streaming")]
#[rstest]
fn test_held_request_whose_legs_report_their_reach_cuts_the_quotes_before_the_last_dropped_trade(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    super::clients::capture_engine_logs();
    let t = edge_ns;
    let held = HeldOnCatalog::new(audusd_sim, client_id, "held-quotes-cut", &json!({}), false);

    held.live_quote("10:00:39");
    held.live_trade("10:00:40", "live-a");
    held.live_quote("10:00:40.500");
    held.live_trade("10:00:41", "live-b");
    held.live_quote("10:00:41.500");
    held.live_trade("10:00:44", "live-c");
    held.live_quote("10:00:44.500");
    answer_held_legs(
        &held,
        &[
            ("10:00:06", "t2"),
            ("10:00:40", "replayed-a"),
            ("10:00:41", "replayed-b"),
            ("10:00:42", "replayed-c"),
        ],
    );

    let terminal = held.saver.get_messages().last().cloned().unwrap();
    assert!(terminal.completed());
    assert_eq!(terminal.failure_reason(), None);
    assert_eq!(
        tail_records(&held),
        [
            format!("Q{}", t("10:00:41.500")),
            "Tlive-c".to_owned(),
            format!("Q{}", t("10:00:44.500")),
        ],
    );
    let seam = seam_line(&held, &super::clients::take_engine_logs());
    assert!(
        seam.contains("the cut dropped 2 held trades and kept 1, the first kept ")
            && seam.contains("; 2 held quotes delivered and 2 dropped;"),
        "{seam}"
    );
}

/// An open session's held request whose legs report where their records reach (10:00:43.5),
/// with no held trade received by then (one at 10:00:45): admitted with no trade overlap, and as
/// the cut dropped no held trade, its held quotes received at or before that end (10:00:39,
/// 10:00:43) are cut and the later one (10:00:46) goes out after the held trade.
#[cfg(feature = "streaming")]
#[rstest]
fn test_held_request_admitted_without_overlap_cuts_the_quotes_through_its_real_end(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    super::clients::capture_engine_logs();
    let t = edge_ns;
    let held = HeldOnCatalog::new(audusd_sim, client_id, "held-no-overlap", &json!({}), false);

    held.live_quote("10:00:39");
    held.live_quote("10:00:43");
    held.live_trade("10:00:45", "live-a");
    held.live_quote("10:00:46");
    answer_held_legs(&held, &[("10:00:06", "t2"), ("10:00:42", "replayed-b")]);

    let terminal = held.saver.get_messages().last().cloned().unwrap();
    assert!(terminal.completed());
    assert_eq!(terminal.failure_reason(), None);
    assert_eq!(
        tail_records(&held),
        ["Tlive-a".to_owned(), format!("Q{}", t("10:00:46"))],
    );
    let logs = super::clients::take_engine_logs();
    assert!(
        logs.iter()
            .any(|(_, line)| line.contains("no trade overlap")),
        "{logs:?}"
    );
    let seam = seam_line(&held, &logs);
    assert!(
        seam.contains("the cut dropped 0 held trades and kept 1, the first kept ")
            && seam.contains("; 1 held quotes delivered and 2 dropped;"),
        "{seam}"
    );
}

/// A `hold_live` request with `hold_live_close` (a closed session), planned on a catalog, sends
/// its client legs at once, as before, without `hold_live_to_completion`.
#[cfg(feature = "streaming")]
#[rstest]
fn test_closed_session_held_request_sends_its_client_legs_at_once(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let t = edge_ns;
    let held = HeldOnCatalog::new(
        audusd_sim,
        client_id,
        "held-closed",
        &json!({ "hold_live_close": t("09:30:00") }),
        false,
    );

    assert_eq!(
        leg_windows(&client_legs(&held.fixture)),
        [
            ("trades", t("10:00:00"), t("10:00:20")),
            ("quotes", t("10:00:00"), t("10:00:20")),
        ],
    );
    assert_eq!(held.legs_to_completion(), [false, false]);
    assert!(held.saver.get_messages().is_empty());
}

/// A `hold_live` request in an open session that sets `update_catalog` is refused before anything
/// is dispatched: its answer can end after its `end`, so a write-back would claim its window.
#[cfg(feature = "streaming")]
#[rstest]
fn test_held_request_in_an_open_session_refuses_update_catalog(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let held = HeldOnCatalog::new(
        audusd_sim,
        client_id,
        "held-update-catalog",
        &json!({ "update_catalog": true }),
        false,
    );

    let envelopes = held.saver.get_messages();
    let [terminal] = envelopes.as_slice() else {
        panic!("one terminal: {envelopes:?}");
    };
    assert!(terminal.completed());
    assert_eq!(
        terminal.failure_reason(),
        Some(
            "Cannot hold the live data of a `hold_live` request: in an open session its answer \
             can end after its `end`, so it cannot set `update_catalog`"
        ),
    );
    held.live_quote("10:00:39");
    assert!(held.fixture.recorder.borrow().is_empty());
}

/// A `hold_live` request in an open session whose catalog leg fails while its client legs wait
/// for its hold's first live record (its trade files unreadable) sends no client leg: its hold is
/// dropped, its client legs end unsent, and it fails with one terminal through the ordinary
/// path, naming the catalog's failure and the legs not sent. A live record after it sends
/// nothing and is no longer held.
#[cfg(feature = "streaming")]
#[rstest]
fn test_held_request_failing_before_its_first_live_record_sends_no_client_leg(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let held = HeldOnCatalog::new(audusd_sim, client_id, "held-fails", &json!({}), true);

    let envelopes = held.saver.get_messages();
    let [terminal] = envelopes.as_slice() else {
        panic!("one terminal: {envelopes:?}");
    };
    assert!(terminal.completed());
    let reason = terminal.failure_reason().unwrap();
    assert!(
        reason.ends_with(&format!(
            "; Did not send the 2 client legs of the request {}: it ended before its hold's \
             first live record",
            held.request_id,
        )),
        "{reason}"
    );

    held.live_trade("10:00:41", "live-a");
    assert!(held.fixture.recorder.borrow().is_empty());
    let cache = Rc::clone(held.fixture.engine.borrow().cache());
    let cached = cache
        .borrow()
        .trades(&held.fixture.instrument_id)
        .unwrap_or_default()
        .iter()
        .map(|trade| trade.trade_id.to_string())
        .collect::<Vec<_>>();
    assert_eq!(cached, ["live-a"]);
}

const TRADE_HISTORY: &[(u64, u64, &str)] = &[(1_000, 1_000, "trade-1"), (2_000, 2_000, "trade-2")];
const TIME_BAR_TRADE_HISTORY: &[(u64, u64, &str)] = &[
    (500_000_000, 500_000_000, "trade-1"),
    (1_000_000_000, 1_000_000_000, "trade-2"),
];
const LIVE_TRADES_AT_CLOSE: &[(u64, u64, &str)] = &[
    (1_000_000_000, 1_500_000_000, "trade-2"),
    (1_250_000_000, 1_500_000_000, "trade-3"),
    (1_700_000_000, 1_800_000_000, "trade-4"),
    (2_600_000_000, 2_600_000_000, "trade-5"),
];

#[rstest]
#[case::live_copy_of_history_end(("1-TICK", LeftOpen), TRADE_HISTORY, &[(2_000, 2_500, "trade-2")], &[(1_000, 1_000), (2_000, 1_000)])]
#[case::live_copy_of_earlier_history(("1-TICK", LeftOpen), TRADE_HISTORY, &[(1_000, 2_500, "trade-1")], &[(1_000, 1_000), (2_000, 1_000)])]
#[case::distinct_trade_at_history_end(
    ("1-TICK", LeftOpen),
    TRADE_HISTORY,
    &[(2_000, 2_500, "trade-3")],
    &[(1_000, 1_000), (2_000, 1_000), (2_500, 1_000)],
)]
#[case::late_print_before_history_end(
    ("1-TICK", LeftOpen),
    TRADE_HISTORY,
    &[(1_500, 2_500, "trade-0")],
    &[(1_000, 1_000), (2_000, 1_000), (2_500, 1_000)],
)]
#[case::stale_trade_after_live_copy(
    ("1-TICK", LeftOpen),
    TRADE_HISTORY,
    &[(2_000, 3_000, "trade-2"), (2_250, 2_500, "trade-3"), (3_500, 3_500, "trade-4")],
    &[(1_000, 1_000), (2_000, 1_000), (3_500, 1_000)],
)]
// The aggregator skips the history's trade-2 as stale, so its live copy is the one counted
#[case::live_copy_of_stale_history(
    ("1-TICK", LeftOpen),
    &[(1_000, 1_000, "trade-1"), (3_000, 3_000, "trade-3"), (2_000, 2_000, "trade-2")],
    &[(2_000, 3_500, "trade-2")],
    &[(1_000, 1_000), (3_000, 1_000), (3_500, 1_000)],
)]
// The bar opens at the history's first trade, and the copy of its second trade is the only update
// past the close.
#[case::live_copies_in_time_bar(
    ("1-SECOND", LeftOpen),
    TIME_BAR_TRADE_HISTORY,
    &[(500_000_000, 1_200_000_000, "trade-1"), (1_000_000_000, 1_700_000_000, "trade-2")],
    &[(1_500_000_000, 2_000)],
)]
#[case::live_copy_at_left_open_close(
    ("1-SECOND", LeftOpen), TIME_BAR_TRADE_HISTORY, LIVE_TRADES_AT_CLOSE,
    &[(1_500_000_000, 3_000), (2_500_000_000, 1_000)],
)]
#[case::live_copy_at_right_open_close(
    ("1-SECOND", RightOpen), TIME_BAR_TRADE_HISTORY, LIVE_TRADES_AT_CLOSE,
    &[(1_500_000_000, 2_000), (2_500_000_000, 2_000)],
)]
fn test_update_subscriptions_request_aggregator_skips_live_copies_of_counted_history(
    #[case] aggregation: (&str, BarIntervalType),
    #[case] history: &[(u64, u64, &str)],
    #[case] live: &[(u64, u64, &str)],
    #[case] expected_bars: &[(u64, u64)],
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let (bar_spec, interval_type) = aggregation;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
    let instrument_id = audusd_sim.id;
    let venue = instrument_id.venue;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    let config = DataEngineConfig::builder()
        .time_bars_interval_type(interval_type)
        .build();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), Some(config));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-{bar_spec}-LAST-INTERNAL").as_str());
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ),
    )));
    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
        SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));

    let make_trade = |ts_event: u64, ts_init: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from("0.65000"),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts_event),
            UnixNanos::from(ts_init),
        )
    };

    for (ts_event, ts_init, trade_id) in live {
        data_engine.process_data(Data::Trade(make_trade(*ts_event, *ts_init, trade_id)));
    }
    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        history
            .iter()
            .map(|(ts_event, ts_init, trade_id)| make_trade(*ts_event, *ts_init, trade_id))
            .collect::<Vec<_>>(),
        None,
        None,
        UnixNanos::from(10_000),
        Some(params),
    )));

    let mut bars: Vec<(u64, Quantity)> = cache
        .borrow()
        .bars(&bar_type)
        .unwrap_or_default()
        .iter()
        .map(|bar| (bar.ts_event.as_u64(), bar.volume))
        .collect();
    bars.reverse();
    let expected_bars: Vec<(u64, Quantity)> = expected_bars
        .iter()
        .map(|(ts_event, volume)| (*ts_event, Quantity::from(*volume)))
        .collect();
    assert_eq!(bars, expected_bars);
}

#[rstest]
fn test_update_subscriptions_request_aggregator_skips_live_data_delivered_before_subscribe(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ),
    )));

    let make_trade = |ts_event: u64, ts_init: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from("0.65000"),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts_event),
            UnixNanos::from(ts_init),
        )
    };

    // The history arrives before the live subscription, and the request completes with no more data
    data_engine.response_envelope(DataResponseEnvelope::new(
        DataResponse::Trades(TradesResponse::new(
            request_id,
            client_id,
            instrument_id,
            vec![
                make_trade(1_000, 1_000, "trade-1"),
                make_trade(2_000, 2_000, "trade-2"),
            ],
            None,
            None,
            UnixNanos::from(10_000),
            Some(params),
        )),
        false,
        None,
    ));
    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
        SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));
    data_engine.process_data(Data::Trade(make_trade(1_000, 2_500, "trade-1")));
    data_engine.process_data(Data::Trade(make_trade(2_000, 2_500, "trade-2")));
    data_engine.process_data(Data::Trade(make_trade(3_000, 3_000, "trade-3")));
    data_engine.response_envelope(DataResponseEnvelope::terminal(request_id, None));

    let mut bar_times: Vec<u64> = cache
        .borrow()
        .bars(&bar_type)
        .unwrap_or_default()
        .iter()
        .map(|bar| bar.ts_event.as_u64())
        .collect();
    bar_times.reverse();
    assert_eq!(bar_times, [1_000, 2_000, 3_000]);
}

#[rstest]
fn test_update_subscriptions_request_aggregator_skips_copy_replayed_after_resubscribe(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-LAST-INTERNAL").as_str());
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ),
    )));
    let subscribe = || {
        DataCommand::Subscribe(SubscribeCommand::Bars(SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )))
    };

    let make_trade = |ts_event: u64, ts_init: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from("0.65000"),
            Quantity::from("1000"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts_event),
            UnixNanos::from(ts_init),
        )
    };

    // The stream replays trade-2 on each subscribe, before and after the history arrives
    data_engine.execute(subscribe());
    data_engine.process_data(Data::Trade(make_trade(2_000, 2_500, "trade-2")));
    data_engine.response_envelope(DataResponseEnvelope::new(
        DataResponse::Trades(TradesResponse::new(
            request_id,
            client_id,
            instrument_id,
            vec![
                make_trade(1_000, 1_000, "trade-1"),
                make_trade(2_000, 2_000, "trade-2"),
            ],
            None,
            None,
            UnixNanos::from(10_000),
            Some(params),
        )),
        false,
        None,
    ));
    data_engine.execute(DataCommand::Unsubscribe(UnsubscribeCommand::Bars(
        UnsubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));
    data_engine.execute(subscribe());
    data_engine.process_data(Data::Trade(make_trade(2_000, 2_600, "trade-2")));
    data_engine.process_data(Data::Trade(make_trade(3_000, 3_000, "trade-3")));
    data_engine.response_envelope(DataResponseEnvelope::terminal(request_id, None));

    let mut bar_times: Vec<u64> = cache
        .borrow()
        .bars(&bar_type)
        .unwrap_or_default()
        .iter()
        .map(|bar| bar.ts_event.as_u64())
        .collect();
    bar_times.reverse();
    assert_eq!(bar_times, [1_000, 2_000, 3_000]);
}

#[rstest]
fn test_update_subscriptions_request_quote_aggregator_replays_held_quotes(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
    let instrument_id = audusd_sim.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let bar_type = BarType::from(format!("{instrument_id}-1-TICK-BID-INTERNAL").as_str());
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    data_engine.execute(DataCommand::Request(RequestCommand::Quotes(
        RequestQuotes::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ),
    )));
    let subscribe = || {
        DataCommand::Subscribe(SubscribeCommand::Bars(SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )))
    };
    data_engine.execute(subscribe());

    let make_quote = |bid: &str, ts_event: u64, ts_init: u64| {
        QuoteTick::new(
            instrument_id,
            Price::from(bid),
            Price::from("0.65010"),
            Quantity::from("1000"),
            Quantity::from("1000"),
            UnixNanos::from(ts_event),
            UnixNanos::from(ts_init),
        )
    };

    // A live quote with the fields of the history's last quote and a new quote arrive while the
    // request is pending, and neither is dropped, as quotes carry no venue identity.
    data_engine.process_data(Data::Quote(make_quote("0.65001", 2_000, 2_500)));
    data_engine.process_data(Data::Quote(make_quote("0.65002", 3_000, 3_000)));
    data_engine.response(DataResponse::Quotes(QuotesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![
            make_quote("0.65000", 1_000, 1_000),
            make_quote("0.65001", 2_000, 2_000),
        ],
        None,
        None,
        UnixNanos::from(10_000),
        Some(params),
    )));

    let mut bar_times: Vec<u64> = cache
        .borrow()
        .bars(&bar_type)
        .unwrap_or_default()
        .iter()
        .map(|bar| bar.ts_event.as_u64())
        .collect();
    bar_times.reverse();
    assert_eq!(bar_times, [1_000, 2_000, 2_500, 3_000]);
}

const MINUTE: u64 = 60_000_000_000;

#[rstest]
// A live copy of the history's last source bar, then a new one
#[case::live_copy_of_history_end(
    "2-TICK", &[1, 2, 3, 4], &[(4, 4 * MINUTE + 1), (5, 5 * MINUTE)],
    &[(2 * MINUTE, 6), (4 * MINUTE, 14)],
)]
// The composite skips the history's minute-3 bar as stale, so its live copy is the one counted
#[case::live_copy_of_stale_history(
    "2-TICK", &[1, 2, 4, 3], &[(3, 4 * MINUTE + 1)],
    &[(2 * MINUTE, 6), (4 * MINUTE + 1, 14)],
)]
#[case::live_copy_at_composite_close(
    "2-MINUTE", &[1], &[(1, 3 * MINUTE), (2, 3 * MINUTE), (3, 5 * MINUTE)],
    &[(3 * MINUTE, 2), (5 * MINUTE, 10)],
)]
fn test_update_subscriptions_request_composite_skips_live_copies_of_counted_history(
    #[case] bar_spec: &str,
    #[case] history_minutes: &[u64],
    #[case] live: &[(u64, u64)],
    #[case] expected_bars: &[(u64, u64)],
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument = equity_aapl();
    let venue = instrument.id().venue;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::Equity(instrument))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let source_type = BarType::from("AAPL.XNAS-1-MINUTE-LAST-EXTERNAL");
    let composite =
        BarType::from(format!("AAPL.XNAS-{bar_spec}-LAST-INTERNAL@1-MINUTE-EXTERNAL").as_str());
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [composite.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    data_engine
        .execute_request(RequestCommand::Bars(RequestBars::new(
            source_type,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        )))
        .unwrap();
    data_engine
        .execute_subscribe(SubscribeCommand::Bars(SubscribeBars::new(
            composite,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )))
        .unwrap();

    let source_bar = |minute: u64, ts_init: u64| {
        Bar::new(
            source_type,
            Price::from("100.00"),
            Price::from("101.00"),
            Price::from("99.00"),
            Price::from("100.50"),
            Quantity::from(minute * 2),
            UnixNanos::from(minute * MINUTE),
            UnixNanos::from(ts_init),
        )
    };

    for (minute, ts_init) in live {
        data_engine.process_data(Data::Bar(source_bar(*minute, *ts_init)));
    }
    data_engine.response(DataResponse::Bars(BarsResponse::new(
        request_id,
        client_id,
        source_type,
        history_minutes
            .iter()
            .map(|minute| source_bar(*minute, minute * MINUTE))
            .collect::<Vec<_>>(),
        None,
        None,
        UnixNanos::from(10 * MINUTE),
        Some(params),
    )));

    let mut bars: Vec<(u64, Quantity)> = cache
        .borrow()
        .bars(&composite.standard())
        .unwrap_or_default()
        .iter()
        .map(|bar| (bar.ts_event.as_u64(), bar.volume))
        .collect();
    bars.reverse();
    let expected_bars: Vec<(u64, Quantity)> = expected_bars
        .iter()
        .map(|(ts_event, volume)| (*ts_event, Quantity::from(*volume)))
        .collect();
    assert_eq!(bars, expected_bars);
}

#[rstest]
fn test_update_subscriptions_request_composite_holds_live_trades_of_plain_subscription(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
) {
    let _ = stub_msgbus;
    let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
    let cache = Rc::new(RefCell::new(Cache::default()));
    let instrument = equity_aapl();
    let instrument_id = instrument.id();
    let venue = instrument_id.venue;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::Equity(instrument))
        .unwrap();
    let mut data_engine = DataEngine::new(clock, Rc::clone(&cache), None);
    let recorder = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    // The request warms the bar type from source bars, the subscription feeds it trades
    let source_type = BarType::from("AAPL.XNAS-1-MINUTE-LAST-EXTERNAL");
    let composite = BarType::from("AAPL.XNAS-2-TICK-LAST-INTERNAL@1-MINUTE-EXTERNAL");
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [composite.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    data_engine
        .execute_request(RequestCommand::Bars(RequestBars::new(
            source_type,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        )))
        .unwrap();
    data_engine
        .execute_subscribe(SubscribeCommand::Bars(SubscribeBars::new(
            composite.standard(),
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )))
        .unwrap();

    let source_bar = |minute: u64| {
        Bar::new(
            source_type,
            Price::from("100.00"),
            Price::from("101.00"),
            Price::from("99.00"),
            Price::from("100.50"),
            Quantity::from("10"),
            UnixNanos::from(minute * MINUTE),
            UnixNanos::from(minute * MINUTE),
        )
    };

    for minute in [5, 6] {
        data_engine.process_data(Data::Trade(TradeTick::new(
            instrument_id,
            Price::from("100.00"),
            Quantity::from("1"),
            AggressorSide::Buy,
            TradeId::new(format!("trade-{minute}")),
            UnixNanos::from(minute * MINUTE),
            UnixNanos::from(minute * MINUTE),
        )));
    }
    data_engine.response(DataResponse::Bars(BarsResponse::new(
        request_id,
        client_id,
        source_type,
        vec![source_bar(1), source_bar(2), source_bar(3), source_bar(4)],
        None,
        None,
        UnixNanos::from(10 * MINUTE),
        Some(params),
    )));

    let mut bar_times: Vec<u64> = cache
        .borrow()
        .bars(&composite.standard())
        .unwrap_or_default()
        .iter()
        .map(|bar| bar.ts_event.as_u64())
        .collect();
    bar_times.reverse();
    assert_eq!(bar_times, [2 * MINUTE, 4 * MINUTE, 6 * MINUTE]);
}

#[rstest]
fn test_time_bar_close_order_uses_subscription_source_after_warmup(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    #[values(false, true)] subscribe_to_ticks: bool,
) {
    let _ = stub_msgbus;
    let instrument = equity_aapl();
    let instrument_id = instrument.id();
    let venue = instrument_id.venue;
    let cache = Rc::new(RefCell::new(Cache::default()));
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::Equity(instrument))
        .unwrap();
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let now = UnixNanos::from(3_500_000_000);
    let close = UnixNanos::from(4_000_000_000);
    clock.borrow_mut().set_time(now);

    let config = DataEngineConfig {
        time_bars_interval_type: RightOpen,
        ..Default::default()
    };

    let mut engine = DataEngine::new(
        Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
        Rc::clone(&cache),
        Some(config),
    );

    let recorder = Rc::default();
    register_mock_client(
        Rc::clone(&clock),
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut engine,
    );

    let source = BarType::from("AAPL.XNAS-1-SECOND-LAST-EXTERNAL");
    let composite = BarType::from("AAPL.XNAS-2-SECOND-LAST-INTERNAL@1-SECOND-EXTERNAL");
    let standard = composite.standard();
    let (requested, subscribed) = if subscribe_to_ticks {
        (composite, standard)
    } else {
        (standard, composite)
    };

    let request_id = UUID4::new();
    let params = params_from_json(json!({
        "bar_types": [requested.to_string()],
        "update_subscriptions": true,
    }));
    let history_time = UnixNanos::from(3_000_000_000);

    let (request, response) = if subscribe_to_ticks {
        (
            RequestCommand::Bars(RequestBars::new(
                source,
                None,
                None,
                None,
                Some(client_id),
                request_id,
                now,
                Some(params.clone()),
            )),
            DataResponse::Bars(BarsResponse::new(
                request_id,
                client_id,
                source,
                vec![Bar::new(
                    source,
                    Price::from("100.00"),
                    Price::from("101.00"),
                    Price::from("99.00"),
                    Price::from("100.50"),
                    Quantity::from(2),
                    history_time,
                    history_time,
                )],
                None,
                None,
                now,
                Some(params),
            )),
        )
    } else {
        (
            RequestCommand::Trades(RequestTrades::new(
                instrument_id,
                None,
                None,
                None,
                Some(client_id),
                request_id,
                now,
                Some(params.clone()),
            )),
            DataResponse::Trades(TradesResponse::new(
                request_id,
                client_id,
                instrument_id,
                vec![make_trade(
                    instrument_id,
                    "100.50",
                    2,
                    "history",
                    history_time.as_u64(),
                )],
                None,
                None,
                now,
                Some(params),
            )),
        )
    };

    engine.execute_request(request).unwrap();
    engine
        .execute_subscribe(SubscribeCommand::Bars(SubscribeBars::new(
            subscribed,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            now,
            None,
            None,
        )))
        .unwrap();
    engine.response(response);

    let events = clock.borrow_mut().advance_time(close, true);
    let [handler]: [_; 1] = clock.borrow().match_handlers(events).try_into().unwrap();
    assert_eq!(handler.event.ts_event, close);
    assert_eq!(
        engine.is_time_bar_close_before_data(&handler, |_| false),
        subscribe_to_ticks,
    );
}

fn session_windows() -> HashMap<BarAggregation, BarSessionWindow> {
    let window = |time_zone: &str, open, close| BarSessionWindow {
        time_zone: time_zone.to_owned(),
        open: Duration::from_mins(open),
        close: Duration::from_mins(close),
    };
    HashMap::from([
        (
            BarAggregation::SessionNewYork,
            window("America/New_York", 570, 960),
        ),
        (
            BarAggregation::SessionLondon,
            window("Europe/London", 480, 990),
        ),
        (BarAggregation::SessionAsia, window("Asia/Tokyo", 540, 900)),
    ])
}

/// The bars published of `spec` (`(close, volume)`) and the volumes of the open ones published at
/// the takeover: a request left one open with 1000 at 1 s before `close`, its live subscription took
/// the builder over at `taken_over` and one live trade of 2000 came 2 s after `close`; through
/// `until`, all from `close` in milliseconds.
fn bars_taken_over(
    (instrument, client_id, venue): (CurrencyPair, ClientId, Venue),
    (spec, close): (&str, u64),
    (taken_over, until): (i64, i64),
    delay_micros: u64,
) -> (Vec<(u64, Quantity)>, Vec<Quantity>) {
    let at = |ms: i64| close.checked_add_signed(ms * 1_000_000).unwrap();
    let instrument_id = instrument.id;
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(instrument))
        .unwrap();
    let mut config = with_new_york_session(DataEngineConfig {
        time_bars_build_with_no_updates: false,
        forming_bar_interval_ms: Some(100),
        time_bars_build_delay: delay_micros,
        ..DataEngineConfig::default()
    });
    config.time_bars_origin_offset.insert(
        BarAggregation::Day,
        Duration::from_secs(18 * 3_600) - Duration::from_nanos(1),
    );
    config.time_bars_session_windows = session_windows();
    let engine_clock = Rc::clone(&clock) as Rc<RefCell<dyn Clock>>;
    let mut data_engine = DataEngine::new(engine_clock, Rc::clone(&cache), Some(config));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        cache,
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );
    let bar_type = BarType::from(format!("{instrument_id}-{spec}-LAST-INTERNAL").as_str());
    let (handler, bars) = get_typed_message_saving_handler::<Bar>(None);
    msgbus::subscribe_bars(switchboard::get_bars_topic(bar_type).into(), handler, None);
    let (handler, forming) = get_typed_message_saving_handler::<Bar>(None);
    let topic = switchboard::get_bars_forming_topic(bar_type);
    msgbus::subscribe_bars(topic.into(), handler, None);
    let advance_to = |ms: i64| {
        let now = clock.borrow().timestamp_ns().as_u64();
        advance_clock_and_dispatch(&clock, at(ms) - now);
    };

    advance_to(-500);
    let request_id = UUID4::new();
    let params: Params = serde_json::from_value(json!({
        "bar_types": [bar_type.to_string()],
        "update_subscriptions": true,
    }))
    .unwrap();
    data_engine.execute(DataCommand::Request(RequestCommand::Trades(
        RequestTrades::new(
            instrument_id,
            None,
            None,
            None,
            Some(client_id),
            request_id,
            UnixNanos::default(),
            Some(params.clone()),
        ),
    )));
    let history = make_trade(instrument_id, "0.65000", 1_000, "historical-1", at(-1_000));
    data_engine.response(DataResponse::Trades(TradesResponse::new(
        request_id,
        client_id,
        instrument_id,
        vec![history],
        None,
        None,
        UnixNanos::from(at(-500)),
        Some(params),
    )));

    advance_to(taken_over);
    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
        SubscribeBars::new(
            bar_type,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));
    let open = forming
        .get_messages()
        .iter()
        .map(|bar| bar.volume)
        .collect();
    advance_to(2_000);
    let live = make_trade(instrument_id, "0.65000", 2_000, "live-1", at(2_000));
    data_engine.process_data(Data::Trade(live));
    advance_to(until);
    let closed = bars
        .get_messages()
        .iter()
        .map(|bar| (bar.ts_init.as_u64(), bar.volume))
        .collect();
    (closed, open)
}

/// A trade a millisecond before New York opens, one as it opens and one at each side of the close: whether its
/// live subscription builds the bar or a request does, only the two inside the session are in it.
#[rstest]
#[case::subscribed(false)]
#[case::requested(true)]
fn test_session_bar_leaves_out_what_trades_outside_its_hours(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] requested: bool,
    #[values(LeftOpen, RightOpen)] interval: BarIntervalType,
) {
    const HOUR: u64 = 3_600_000_000_000;
    let _ = stub_msgbus;
    // 1970-01-02 09:30 and 16:00 in New York
    let (open, close) = (38 * HOUR + HOUR / 2, 45 * HOUR);
    let instrument_id = audusd_sim.id;
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(audusd_sim))
        .unwrap();
    let config = DataEngineConfig {
        time_bars_build_with_no_updates: false,
        time_bars_session_windows: session_windows(),
        time_bars_interval_type: interval,
        ..DataEngineConfig::default()
    };
    let engine_clock = Rc::clone(&clock) as Rc<RefCell<dyn Clock>>;
    let mut data_engine = DataEngine::new(engine_clock, Rc::clone(&cache), Some(config));
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        Rc::new(RefCell::new(VirtualClock::new())),
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );
    let bar_type =
        BarType::from(format!("{instrument_id}-1-SESSION_NEW_YORK-LAST-INTERNAL").as_str());
    let trades = [
        (1_000, open - 1_000_000),
        (2_000, open),
        (4_000, close - 1),
        (8_000, close),
    ]
    .map(|(size, at)| make_trade(instrument_id, "0.65000", size, &at.to_string(), at));

    if requested {
        let request_id = UUID4::new();
        let params: Params = serde_json::from_value(json!({
            "bar_types": [bar_type.to_string()],
            "update_subscriptions": true,
        }))
        .unwrap();
        data_engine.execute(DataCommand::Request(RequestCommand::Trades(
            RequestTrades::new(
                instrument_id,
                None,
                None,
                None,
                Some(client_id),
                request_id,
                UnixNanos::default(),
                Some(params.clone()),
            ),
        )));
        data_engine.response(DataResponse::Trades(TradesResponse::new(
            request_id,
            client_id,
            instrument_id,
            trades.to_vec(),
            None,
            None,
            UnixNanos::from(close),
            Some(params),
        )));
    } else {
        advance_clock_and_dispatch(&clock, open - HOUR);
        data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Bars(
            SubscribeBars::new(
                bar_type,
                Some(client_id),
                Some(venue),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ),
        )));

        for trade in trades {
            let now = clock.borrow().timestamp_ns().as_u64();
            // The final in-session tick reaches the builder before its timer fires.
            advance_clock_and_dispatch(&clock, (trade.ts_init.as_u64() - 1) - now);
            data_engine.process_data(Data::Trade(trade));
        }
    }

    let bars: Vec<_> = cache
        .borrow()
        .bars(&bar_type)
        .unwrap_or_default()
        .iter()
        .map(|bar| (bar.ts_init.as_u64(), bar.volume))
        .collect();
    assert_eq!(bars, [(close - 1, Quantity::from(6_000))]);
}

/// What the takeover publishes as the open bar: the request's, while it is still open; one it has
/// closed is not sent again, and none is sent empty.
fn still_open(open: bool) -> Vec<Quantity> {
    if open {
        vec![Quantity::from(1_000)]
    } else {
        Vec::new()
    }
}

/// A time bar a request left open closes with its own trade alone and is published once, whether
/// its live subscription takes it over before its close or after: a minute, a session day that
/// closes 1 ns before 18:00 New York, and each session of a day in its own zone, which the engine's
/// is not. The minute after it holds the live trade alone, which is in no session.
#[rstest]
#[case::inside_the_minute("1-MINUTE", 3_660_000_000_000, -200, 60_000, &[1_000, 2_000])]
#[case::after_the_minute("1-MINUTE", 3_660_000_000_000, 1_000, 60_000, &[1_000, 2_000])]
#[case::inside_the_day("1-DAY", 169_199_999_999_999, -200, 60_000, &[1_000])]
#[case::after_the_day("1-DAY", 169_199_999_999_999, 1_000, 60_000, &[1_000])]
#[case::inside_new_york("1-SESSION_NEW_YORK", 161_999_999_999_999, -200, 60_000, &[1_000])]
#[case::after_new_york("1-SESSION_NEW_YORK", 161_999_999_999_999, 1_000, 60_000, &[1_000])]
#[case::inside_london("1-SESSION_LONDON", 142_199_999_999_999, -200, 60_000, &[1_000])]
#[case::after_london("1-SESSION_LONDON", 142_199_999_999_999, 1_000, 60_000, &[1_000])]
#[case::inside_asia("1-SESSION_ASIA", 107_999_999_999_999, -200, 60_000, &[1_000])]
#[case::after_asia("1-SESSION_ASIA", 107_999_999_999_999, 1_000, 60_000, &[1_000])]
fn test_time_bar_taken_over_closes_at_its_own_close(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] spec: &str,
    #[case] close: u64,
    #[case] taken_over: i64,
    #[case] until: i64,
    #[case] volumes: &[u64],
) {
    let _ = stub_msgbus;
    let (bars, open) = bars_taken_over(
        (audusd_sim, client_id, venue),
        (spec, close),
        (taken_over, until),
        0,
    );
    let expected: Vec<_> = (0..)
        .zip(volumes)
        .map(|(index, volume)| (close + index * 60_000_000_000, Quantity::from(*volume)))
        .collect();
    assert_eq!(bars, expected);
    assert_eq!(open, still_open(taken_over < 0));
}

#[rstest]
fn test_takeover_during_build_delay_keeps_the_pending_close(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let close = 3_660_000_000_000;
    let (bars, open) = bars_taken_over(
        (audusd_sim, client_id, venue),
        ("1-MINUTE", close),
        (200, 60_500),
        500_000,
    );
    assert_eq!(open, still_open(true));
    assert_eq!(
        bars,
        [
            (close + 500_000_000, Quantity::from(1_000)),
            (close + 60_500_000_000, Quantity::from(2_000)),
        ]
    );
}

/// A range bar has no close to pass: the builder taken over goes on with the live trades, until
/// its daily boundary. The boundary passed before the takeover closes it there.
#[rstest]
#[case::before_the_boundary(3_660_000_000_000, &[])]
#[case::after_the_boundary(169_200_000_000_000, &[1_000])]
fn test_range_bar_taken_over_carries_over_until_its_boundary(
    audusd_sim: CurrencyPair,
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
    #[case] close: u64,
    #[case] volumes: &[u64],
) {
    let _ = stub_msgbus;
    let (bars, open) = bars_taken_over(
        (audusd_sim, client_id, venue),
        ("40-RANGE", close),
        (1_000, 60_000),
        0,
    );
    let expected: Vec<_> = volumes
        .iter()
        .map(|volume| (close, Quantity::from(*volume)))
        .collect();
    assert_eq!(bars, expected);
    assert_eq!(open, still_open(volumes.is_empty()));
}
