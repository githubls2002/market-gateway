use super::*;
use crate::{
    catalog::{Catalog, Contract},
    feed::Source,
    quotes::Snapshot,
    tests::fixture,
    time::{now_ms, quote_time},
    transport::Client,
};
use parking_lot::Mutex as SyncMutex;

fn market_row() -> Contract {
    Contract {
        symbol: "fu2703".into(),
        tq_symbol: "SHFE.fu2703".into(),
        exchange_code: "SHFE".into(),
        price_tick: Some(0.2),
        trading_time_day: vec![["00:00:00".into(), "24:00:00".into()]],
        upper_limit: Some(4000.),
        lower_limit: Some(3000.),
        ..Default::default()
    }
}

fn prepare_market(market: &Market, stamp: i64) {
    let row = market_row();
    *market.catalog.write() =
        Arc::new(Catalog::new(vec![row.clone()], "tqsdk", Some(stamp)).unwrap());
    let mut feed = market.feeds[&Source::Tq].write();
    feed.set_status(true, "test");
    feed.update(Snapshot {
        instrument: row.tq_symbol.clone(),
        updated_at: stamp,
        last_price: Some(3501.),
        upper_limit: row.upper_limit,
        lower_limit: row.lower_limit,
        trading_day: Some("20261224".into()),
        ..Snapshot::default()
    });
    drop(feed);
    market.publish_quote(Source::Auto, &row, stamp).unwrap();
}

fn journal() -> Journal {
    Journal::open(std::path::Path::new(":memory:"), "test".into()).unwrap()
}

fn instrument() -> Value {
    json!({"ExchangeID":"SHFE","InstrumentID":"fu2703","ProductClass":"1","PriceTick":0.2,
      "VolumeMultiple":10,"IsTrading":1,"MinLimitOrderVolume":1,"MaxLimitOrderVolume":50,
      "ExpireDate":"20270225","LongMarginRatio":0.1,"ShortMarginRatio":0.15})
}

fn fields(stamp: i64) -> Value {
    json!({"clientId":"local-order-test-001","source":"auto","symbol":"fu2703",
        "side":"buy","offset":"open","volume":2,"price":3501.2,"quoteTime":stamp,"generation":1})
}

fn order(value: Value) -> LimitOrder {
    serde_json::from_value(value).unwrap()
}

fn report(status: &str, filled: u64) -> Value {
    json!({"FrontID":3,"SessionID":7,"OrderRef":"9","ExchangeID":"SHFE","InstrumentID":"fu2703",
        "VolumeTotalOriginal":2,"VolumeTraded":filled,"InsertTime":"10:02:00","CombOffsetFlag":"0",
        "Direction":"0","LimitPrice":3501.2,"OrderStatus":status,"OrderSubmitStatus":"3",
        "StatusMsg":"","OrderSysID":"  12345"})
}

async fn event(desk: &mut Desk, kind: &str, req: u64, row: Value) {
    desk.event(json!({"event":kind,"req":req,"row":row,"last":true,"code":0}))
        .await
        .unwrap();
}

async fn login_and_confirm(desk: &mut Desk, start: u64) {
    event(desk, "Connected", 0, json!({})).await;
    event(
        desk,
        "Login",
        start + 1,
        json!({"FrontID":3,"SessionID":7,"MaxOrderRef":"  8","TradingDay":"20261224"}),
    )
    .await;
    event(desk, "Confirm", start + 2, json!({})).await;
}

async fn sync(desk: &mut Desk, start: u64) {
    login_and_confirm(desk, start).await;
    for (i, (kind, row)) in [
        ("QueryInstrument", instrument()),
        (
            "QueryTradingAccount",
            json!({"Balance":100000.,"Available":100000,"CurrencyID":"CNY"}),
        ),
        (
            "QueryInvestorPosition",
            json!({"InstrumentID":"fu2703","ExchangeID":"SHFE","Position":3,
            "TodayPosition":2,"PosiDirection":"2","ShortFrozen":1,"LongFrozen":0,"HedgeFlag":"1"}),
        ),
        ("QueryOrder", json!({})),
        ("QueryTrade", json!({})),
    ]
    .into_iter()
    .enumerate()
    {
        tokio::time::advance(Duration::from_millis(1250)).await;
        desk.tick().await.unwrap();
        event(desk, kind, start + 3 + i as u64, row).await;
    }
    assert_eq!(desk.snapshot()["phase"], "ready");
}

#[tokio::test(start_paused = true)]
async fn openctp_contract_query_retries_three_times_during_initial_sync() {
    let calls = Arc::new(SyncMutex::new(Vec::new()));
    let captured = calls.clone();
    let mut desk = Desk::new(Client::stub(move |request| {
        captured.lock().push(request);
        Ok(json!(0))
    }));

    login_and_confirm(&mut desk, 0).await;

    for attempt in 1..=3 {
        tokio::time::advance(Duration::from_millis(1250)).await;
        desk.tick().await.unwrap();
        let request = calls.lock().last().unwrap().clone();
        assert_eq!(request["op"], "QryInstrument", "attempt {attempt}");
        desk.event(
            json!({"event":"QueryInstrument","req":request["req"],"code":7,"last":true,"row":{}}),
        )
        .await
        .unwrap();
    }

    assert_eq!(desk.snapshot()["phase"], "syncing");
    assert_eq!(desk.snapshot()["instrumentCount"], 0);

    for (name, kind, row) in [
        (
            "QryTradingAccount",
            "QueryTradingAccount",
            json!({"Balance":100000.,"Available":100000.,"CurrencyID":"CNY"}),
        ),
        ("QryInvestorPosition", "QueryInvestorPosition", json!({})),
        ("QryOrder", "QueryOrder", report("3", 0)),
        ("QryTrade", "QueryTrade", json!({})),
    ] {
        tokio::time::advance(Duration::from_millis(1250)).await;
        desk.tick().await.unwrap();
        let request = calls.lock().last().unwrap().clone();
        assert_eq!(request["op"], name);
        desk.event(json!({"event":kind,"req":request["req"],"code":0,"last":true,"row":row}))
            .await
            .unwrap();
    }

    let state = desk.snapshot();
    assert_eq!(state["phase"], "ready");
    assert_eq!(state["instrumentCount"], 0);
    assert_eq!(state["canPlace"], false);
    assert!(state["warning"].as_str().unwrap().contains("未能获取"));
    desk.cancel(&Cancel {
        generation: 1,
        client_id: "cancel-during-degradation".into(),
        id: "3:7:9".into(),
    })
    .await
    .unwrap();
    assert_eq!(calls.lock().last().unwrap()["op"], "OrderAction");

    tokio::time::advance(Duration::from_millis(1250)).await;
    desk.tick().await.unwrap();
    assert_eq!(calls.lock().last().unwrap()["op"], "QryTradingAccount");
    assert_eq!(
        calls
            .lock()
            .iter()
            .filter(|request| request["op"] == "QryInstrument")
            .count(),
        3
    );
}

#[tokio::test(start_paused = true)]
async fn instrument_flow_control_empty_results_and_late_responses_are_bounded() {
    let mut desk = Desk::new(Client::stub(|request| {
        Ok(if request["op"] == "QryInstrument" && request["req"] == 3 {
            json!(-3)
        } else {
            json!(0)
        })
    }));
    login_and_confirm(&mut desk, 0).await;
    desk.tick().await.unwrap();
    poll(&mut desk, 4, "QueryInstrument", json!({})).await;
    poll(&mut desk, 5, "QueryInstrument", instrument()).await;
    assert_eq!(desk.snapshot()["instrumentCount"], 1);
    assert_eq!(desk.snapshot()["warning"], "");

    let mut silent = Desk::new(Client::stub(|_| Ok(json!(0))));
    login_and_confirm(&mut silent, 0).await;
    silent.tick().await.unwrap();
    for _ in 0..3 {
        tokio::time::advance(Duration::from_secs(10)).await;
        silent.tick().await.unwrap();
    }
    event(&mut silent, "QueryInstrument", 5, instrument()).await;
    event(
        &mut silent,
        "QueryTradingAccount",
        6,
        json!({"Available":10}),
    )
    .await;
    poll(&mut silent, 7, "QueryInvestorPosition", json!({})).await;
    poll(&mut silent, 8, "QueryOrder", json!({})).await;
    tokio::time::advance(Duration::from_secs(3)).await;
    poll(&mut silent, 9, "QueryTrade", json!({})).await;
    let state = silent.snapshot();
    assert_eq!(state["phase"], "ready");
    assert_eq!(state["instrumentCount"], 0);
    assert_eq!(state["canPlace"], false);
}

#[test]
fn order_must_be_a_fresh_limit_on_an_active_contract() {
    let (_dir, _config, market) = fixture();
    let now = now_ms();
    prepare_market(&market, now);
    assert!(order(fields(now)).check(&market, now).is_ok());
    for (key, bad) in [
        ("source", json!("ctp")),
        ("source", json!("baocheng")),
        ("source", json!("demo")),
        ("price", json!(3501.1)),
        ("price", json!(4000.2)),
        ("volume", json!(100)),
        ("side", json!("long")),
        ("offset", json!("close")),
        ("symbol", json!("SHFE.fu2703")),
        ("quoteTime", json!(now - 31_000)),
        ("quoteTime", json!(now + 5001)),
        ("generation", json!(0)),
        ("clientId", json!("short")),
    ] {
        let mut input = fields(now);
        input[key] = bad;
        assert!(order(input).check(&market, now).is_err(), "{key}");
    }
    for (key, bad) in [
        ("front", json!("other")),
        ("type", json!("market")),
        ("volume", json!(true)),
    ] {
        let mut input = fields(now);
        input[key] = bad;
        assert!(serde_json::from_value::<LimitOrder>(input).is_err());
    }
    assert_eq!(
        order(fields(now + 31000))
            .check(&market, now + 31000)
            .err()
            .unwrap()
            .detail["code"],
        "stale_quote"
    );
    market.feeds[&Source::Tq]
        .write()
        .set_status(false, "offline");
    assert!(order(fields(now)).check(&market, now).is_err());
}

#[test]
fn overnight_and_day_session_endpoints_are_exclusive() {
    let mut row = market_row();
    row.trading_time_day = vec![["09:00:00".into(), "10:15:00".into()]];
    for end in ["02:30:00", "26:30:00"] {
        row.trading_time_night = vec![["21:00:00".into(), end.into()]];
        for (clock, open) in [
            ("10:14:59", true),
            ("10:15:00", false),
            ("21:00:00", true),
            ("02:29:59", true),
            ("02:30:00", false),
        ] {
            let now = quote_time(&format!("2026-12-24 {clock}")).unwrap();
            assert_eq!(orders::in_session(&row, now), open);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn order_trade_and_cancel_state_follow_callbacks_and_cannot_be_replayed() {
    let (_dir, _config, market) = fixture();
    let now = now_ms();
    prepare_market(&market, now);
    let calls = Arc::new(SyncMutex::new(Vec::new()));
    let captured = calls.clone();
    let mut desk = Desk::new(Client::stub(move |request| {
        captured.lock().push(request);
        Ok(json!(0))
    }));
    let ticket = order(fields(now)).check(&market, now).unwrap();
    assert!(desk.place(&ticket).await.is_err());
    sync(&mut desk, 0).await;
    let state = desk.snapshot();
    assert_eq!(state["account"]["Available"], 100000.);
    assert!(state["account"]["Commission"].is_null());
    let submit = || Operation::Place(order(fields(now)));
    execute(&mut desk, &market, submit()).await.unwrap();
    assert_eq!(desk.snapshot()["orders"][0]["status"], "pending");
    assert_eq!(desk.snapshot()["trades"], json!([]));
    let duplicate = execute(&mut desk, &market, submit()).await.unwrap_err();
    assert_eq!(duplicate.detail["code"], "duplicate_action");
    assert_eq!(calls.lock()[7]["values"]["OrderRef"], "9");
    let cancel = Cancel {
        generation: 1,
        id: "3:7:9".into(),
        client_id: "local-cancel-001".into(),
    };
    assert!(desk.cancel(&cancel).await.is_err());
    event(&mut desk, "Order", 0, report("3", 0)).await;
    event(&mut desk, "Order", 0, report("1", 1)).await;
    let trade = json!({"ExchangeID":"SHFE","TradingDay":"20261224","TradeID":"4456","OrderSysID":"  12345",
        "InstrumentID":"fu2703","Direction":"0","OffsetFlag":"0","OrderRef":"9","Volume":1,"Price":3500.,
        "TradeTime":"10:02:01","TradeDate":"20261224"});
    event(&mut desk, "Trade", 0, trade.clone()).await;
    event(&mut desk, "Trade", 0, trade).await;
    assert_eq!(desk.snapshot()["trades"].as_array().unwrap().len(), 1);
    desk.cancel(&cancel).await.unwrap();
    assert_eq!(desk.snapshot()["orders"][0]["canceling"], true);
    assert!(desk.cancel(&cancel).await.is_err());
    assert_eq!(calls.lock()[8]["values"]["OrderSysID"], "  12345");
    event(&mut desk, "Order", 0, report("2", 1)).await;
    event(&mut desk, "Order", 0, report("3", 0)).await;
    assert_eq!(desk.snapshot()["orders"][0]["status"], "partialCanceled");
    assert_eq!(desk.snapshot()["orders"][0]["cancelable"], false);
    event(&mut desk, "Disconnected", 0, json!({})).await;
    assert!(!desk.snapshot()["canPlace"].as_bool().unwrap());
    sync(&mut desk, 9).await;
    assert_eq!(desk.snapshot()["generation"], 2);
    assert!(desk.place(&ticket).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn frozen_positions_reject_excess_close_and_errors_do_not_create_fills() {
    let (_dir, _config, market) = fixture();
    let now = now_ms();
    prepare_market(&market, now);
    let mut desk = Desk::new(Client::stub(|_| Ok(json!(0))));
    sync(&mut desk, 0).await;
    let mut ticket = order(fields(now)).check(&market, now).unwrap();
    ticket.side = "sell".into();
    ticket.offset = "closeToday".into();
    assert!(desk.place(&ticket).await.is_err());
    ticket.volume = 1;
    desk.place(&ticket).await.unwrap();
    desk.event(json!({"event":"InsertError","req":8,"row":{"OrderRef":"9"},"code":42}))
        .await
        .unwrap();
    assert_eq!(desk.snapshot()["orders"][0]["status"], "rejected");
    assert_eq!(desk.snapshot()["trades"], json!([]));
    tokio::time::advance(Duration::from_secs(21)).await;
    assert_eq!(desk.snapshot()["canPlace"], false);
}

#[tokio::test(start_paused = true)]
async fn environments_reject_each_others_tokens_actions_and_logout() {
    let (_dir, _, market) = fixture();
    let intraday = Simulation::new(None, market);
    let replay = intraday.replay();
    let (_events, rx) = mpsc::unbounded_channel();
    let worker = Worker {
        client: Client::stub(|_| Ok(json!(0))),
        task: tokio::spawn(async {}),
    };
    let (active, state) = replay
        .open(worker, rx, "••••725".into(), journal())
        .await
        .unwrap();
    assert_eq!(state["environment"], "openctp-724");
    *replay.session.lock().await = Some(active);
    let token = state["token"].as_str().unwrap().as_bytes();
    for op in [
        Operation::State,
        Operation::Logout,
        Operation::Cancel(Cancel {
            client_id: "cancel-mismatch-01".into(),
            generation: 1,
            id: "3:7:9".into(),
        }),
    ] {
        assert_eq!(
            intraday.act(token, op).await.unwrap_err().status,
            StatusCode::UNAUTHORIZED
        );
    }
    let login: Login = serde_json::from_value(json!({"user":"123","password":"example"})).unwrap();
    assert_eq!(
        intraday.login(login).await.unwrap_err().detail["code"],
        "session_busy"
    );
    assert!(
        replay
            .act(token, Operation::Place(order(fields(now_ms()))))
            .await
            .is_err()
    );
    let response = replay.act(token, Operation::State).await.unwrap();
    assert_eq!(response["accountLabel"], "••••725");
    assert_eq!(response["environment"], "openctp-724");
    assert!(replay.act(token, Operation::Logout).await.is_ok());
    assert!(replay.act(token, Operation::State).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn session_token_and_idle_expiry() {
    let (_dir, _config, market) = fixture();
    let simulation = Simulation::new(None, market);
    let (_events, rx) = mpsc::unbounded_channel();
    let worker = Worker {
        client: Client::stub(|_| Ok(json!(0))),
        task: tokio::spawn(async {}),
    };
    let (active, response) = simulation
        .open(worker, rx, "••••456".into(), journal())
        .await
        .unwrap();
    *simulation.session.lock().await = Some(active);
    let token = response["token"].as_str().unwrap().as_bytes();
    assert!(simulation.act(b"wrong", Operation::State).await.is_err());
    let state = simulation.act(token, Operation::State).await.unwrap();
    assert!(state.get("token").is_none());
    assert_eq!(state["accountLabel"], "••••456");
    tokio::time::advance(Duration::from_secs(121)).await;
    tokio::task::yield_now().await;
    assert!(simulation.act(token, Operation::State).await.is_err());
    simulation.close().await;
}

async fn poll(desk: &mut Desk, req: u64, kind: &str, row: Value) {
    tokio::time::advance(Duration::from_millis(1250)).await;
    desk.tick().await.unwrap();
    event(desk, kind, req, row).await;
}

fn long_today(volume: i64, frozen: i64) -> Value {
    json!({"InstrumentID":"fu2703","ExchangeID":"SHFE","Position":volume,
           "TodayPosition":volume,"PosiDirection":"2","ShortFrozen":frozen,"LongFrozen":0,"HedgeFlag":"1"})
}

#[tokio::test(start_paused = true)]
async fn pending_close_blocks_a_second_send_and_rejection_releases_it() {
    let (_dir, _, market) = fixture();
    let now = now_ms();
    prepare_market(&market, now);
    let calls = Arc::new(SyncMutex::new(Vec::new()));
    let recorded = calls.clone();
    let mut desk = Desk::new(Client::stub(move |v| {
        if v["op"] == "OrderInsert" {
            recorded.lock().push(v);
        }
        Ok(json!(0))
    }));
    sync(&mut desk, 0).await;
    poll(&mut desk, 8, "QueryTradingAccount", json!({"Available":0})).await;
    poll(&mut desk, 9, "QueryInvestorPosition", long_today(1, 0)).await;
    assert!(
        execute(&mut desk, &market, Operation::Place(order(fields(now))))
            .await
            .is_err()
    );
    let close = |id: &str| {
        let mut data = fields(now);
        data["clientId"] = json!(id);
        data["side"] = json!("sell");
        data["offset"] = json!("closeToday");
        data["volume"] = json!(1);
        Operation::Place(order(data))
    };
    execute(&mut desk, &market, close("review-close-01"))
        .await
        .unwrap();
    assert!(
        execute(&mut desk, &market, close("review-close-02"))
            .await
            .is_err()
    );
    assert_eq!(calls.lock().len(), 1);
    desk.event(json!({"event":"InsertError","req":10,"code":42}))
        .await
        .unwrap();
    execute(&mut desk, &market, close("review-close-02"))
        .await
        .unwrap();
    assert_eq!(calls.lock().len(), 2);
    assert_eq!(calls.lock()[1]["values"]["CombOffsetFlag"], "3");
}

#[tokio::test(start_paused = true)]
async fn close_reconciles_after_ack_and_preserves_partial_fills() {
    let (_dir, _, market) = fixture();
    let now = now_ms();
    prepare_market(&market, now);
    let mut desk = Desk::new(Client::stub(|_| Ok(json!(0))));
    sync(&mut desk, 0).await;
    poll(
        &mut desk,
        8,
        "QueryTradingAccount",
        json!({"Available":30000}),
    )
    .await;
    poll(&mut desk, 9, "QueryInvestorPosition", long_today(3, 0)).await;
    let mut ticket = order(fields(now)).check(&market, now).unwrap();
    ticket.side = "sell".into();
    ticket.offset = "closeToday".into();
    desk.place(&ticket).await.unwrap();
    poll(&mut desk, 11, "QueryOrder", json!({})).await;
    poll(&mut desk, 12, "QueryTrade", json!({})).await;
    poll(
        &mut desk,
        13,
        "QueryTradingAccount",
        json!({"Available":30000}),
    )
    .await;
    tokio::time::advance(Duration::from_millis(1250)).await;
    desk.tick().await.unwrap();
    let close_report = |status, filled| {
        let mut row = report(status, filled);
        row["Direction"] = json!("1");
        row["CombOffsetFlag"] = json!("3");
        row
    };
    event(&mut desk, "Order", 0, close_report("3", 0)).await;
    event(&mut desk, "QueryInvestorPosition", 14, long_today(3, 0)).await;
    ticket.client_id = "review-after-ack".into();
    assert!(desk.place(&ticket).await.is_err());
    event(&mut desk, "Order", 0, close_report("2", 1)).await;
    ticket.volume = 3;
    assert!(desk.place(&ticket).await.is_err());
    ticket.volume = 2;
    desk.place(&ticket).await.unwrap();
    let mut confirmed = close_report("3", 0);
    confirmed["OrderRef"] = json!("10");
    event(&mut desk, "Order", 0, confirmed).await;
    poll(&mut desk, 16, "QueryOrder", json!({})).await;
    poll(&mut desk, 17, "QueryTrade", json!({})).await;
    poll(
        &mut desk,
        18,
        "QueryTradingAccount",
        json!({"Available":30000}),
    )
    .await;
    poll(&mut desk, 19, "QueryInvestorPosition", long_today(3, 2)).await;
    ticket.volume = 1;
    ticket.client_id = "review-no-double-count".into();
    desk.place(&ticket).await.unwrap();
    ticket.client_id = "review-overdraw".into();
    assert!(desk.place(&ticket).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn open_requires_funds_rates_and_current_limits() {
    let (_dir, _, market) = fixture();
    let now = now_ms();
    prepare_market(&market, now);
    let mut desk = Desk::new(Client::stub(|_| Ok(json!(0))));
    sync(&mut desk, 0).await;
    let mut ticket = order(fields(now)).check(&market, now).unwrap();
    poll(
        &mut desk,
        8,
        "QueryTradingAccount",
        json!({"Available":7000}),
    )
    .await;
    assert!(desk.place(&ticket).await.is_err());
    ticket.volume = 1;
    desk.place(&ticket).await.unwrap();
    ticket.client_id = "test-second-open".into();
    assert!(desk.place(&ticket).await.is_err());
    assert!(desk.snapshot()["pendingMargin"].as_f64().unwrap() >= 3501.2);
    let row = market_row();
    market.feeds[&Source::Tq].write().update(Snapshot {
        instrument: row.tq_symbol.clone(),
        updated_at: now + 1,
        last_price: Some(3501.),
        trading_day: Some("20261224".into()),
        ..Default::default()
    });
    market.publish_quote(Source::Auto, &row, now + 1).unwrap();
    for p in [3501.2, 9000000.] {
        let mut input = fields(now + 1);
        input["price"] = json!(p);
        assert!(order(input).check(&market, now + 1).is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn rejected_cancel_only_released_by_a_subsequent_query() {
    let mut desk = Desk::new(Client::stub(|_| Ok(json!(0))));
    sync(&mut desk, 0).await;
    event(&mut desk, "Order", 0, report("3", 0)).await;
    poll(
        &mut desk,
        8,
        "QueryTradingAccount",
        json!({"Available":10000}),
    )
    .await;
    poll(&mut desk, 9, "QueryInvestorPosition", json!({})).await;
    tokio::time::advance(Duration::from_millis(1250)).await;
    desk.tick().await.unwrap();
    let mut cancel = Cancel {
        generation: 1,
        id: "3:7:9".into(),
        client_id: "first-cancel-01".into(),
    };
    desk.cancel(&cancel).await.unwrap();
    let mut rejected = report("3", 0);
    rejected["OrderSubmitStatus"] = json!("5");
    rejected["StatusMsg"] = json!("cancel rejected");
    event(&mut desk, "QueryOrder", 10, rejected.clone()).await;
    assert_eq!(desk.snapshot()["orders"][0]["canceling"], true);
    poll(&mut desk, 12, "QueryTrade", json!({})).await;
    poll(
        &mut desk,
        13,
        "QueryTradingAccount",
        json!({"Available":10000}),
    )
    .await;
    poll(&mut desk, 14, "QueryInvestorPosition", json!({})).await;
    poll(&mut desk, 15, "QueryOrder", rejected).await;
    assert_eq!(desk.snapshot()["orders"][0]["canceling"], false);
    cancel.client_id = "second-cancel-02".into();
    desk.cancel(&cancel).await.unwrap();
    desk.event(json!({"event":"CancelError","req":11,"code":1,"row":{"OrderRef":"9"}}))
        .await
        .unwrap();
    assert_eq!(desk.snapshot()["orders"][0]["canceling"], true);
    tokio::time::advance(Duration::from_secs(11)).await;
    assert!(
        desk.snapshot()["warning"]
            .as_str()
            .unwrap()
            .contains("未知")
    );
    poll(&mut desk, 17, "QueryTrade", json!({})).await;
    poll(
        &mut desk,
        18,
        "QueryTradingAccount",
        json!({"Available":10000}),
    )
    .await;
    poll(&mut desk, 19, "QueryInvestorPosition", json!({})).await;
    poll(&mut desk, 20, "QueryOrder", report("3", 0)).await;
    assert_eq!(desk.snapshot()["orders"][0]["canceling"], false);
    assert_eq!(desk.snapshot()["unresolvedActions"], json!([]));
}

#[test]
fn durable_action_ids_survive_restart_and_are_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("actions.db");
    let open = |account: &str, day: &str| {
        let mut j = Journal::open(&path, account.to_owned()).unwrap();
        j.restore(day).unwrap();
        j
    };
    let id = "persist-order-01";
    let key = "3:7:9";
    let mut j = open("openctp-sim:one", "20261224");
    j.reserve(id, key, false).unwrap();
    drop(j);
    let mut j = open("openctp-sim:one", "20261224");
    assert_eq!(
        j.reserve(id, "3:8:10", false).unwrap_err().detail["code"],
        "duplicate_action"
    );
    assert_eq!(j.unresolved().len(), 1);
    assert_eq!(j.max_reference(3, 7), 9);
    j.resolve(key, false, "reported");
    j.reserve("persist-cancel-01", key, true).unwrap();
    drop(j);
    let j = open("openctp-sim:one", "20261224");
    assert_eq!(j.client_id(key), Some(id));
    assert_eq!(j.pending_cancels().collect::<Vec<_>>(), [key]);
    for (account, day) in [
        ("openctp-sim:two", "20261224"),
        ("openctp-724:one", "20261224"),
        ("openctp-sim:one", "20261225"),
    ] {
        open(account, day).reserve(id, key, false).unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn reconnect_rechecks_the_order_then_balance_and_positions_before_new_orders() {
    let (_dir, _, market) = fixture();
    let now = now_ms();
    prepare_market(&market, now);
    let mut desk = Desk::new(Client::stub(|_| Ok(json!(0))));
    sync(&mut desk, 0).await;
    let mut ticket = order(fields(now)).check(&market, now).unwrap();
    desk.place(&ticket).await.unwrap();
    event(&mut desk, "Disconnected", 0, json!({})).await;
    sync(&mut desk, 8).await;
    ticket.generation = 2;
    let state = desk.snapshot();
    assert_eq!(state["unresolvedActions"][0]["clientId"], ticket.client_id);
    assert_eq!(state["canPlace"], false);
    assert!(desk.place(&ticket).await.is_err());
    poll(
        &mut desk,
        16,
        "QueryTradingAccount",
        json!({"Available":100000}),
    )
    .await;
    poll(&mut desk, 17, "QueryInvestorPosition", json!({})).await;
    poll(&mut desk, 18, "QueryOrder", report("3", 0)).await;
    let state = desk.snapshot();
    assert_eq!(state["unresolvedActions"], json!([]));
    assert_eq!(state["orders"][0]["clientId"], ticket.client_id);
    assert_eq!(state["canPlace"], false);
    poll(&mut desk, 19, "QueryTrade", json!({})).await;
    poll(
        &mut desk,
        20,
        "QueryTradingAccount",
        json!({"Available":90000}),
    )
    .await;
    assert_eq!(desk.snapshot()["canPlace"], false);
    poll(&mut desk, 21, "QueryInvestorPosition", json!({})).await;
    assert_eq!(desk.snapshot()["canPlace"], true);
    assert_eq!(
        desk.place(&ticket).await.unwrap_err().detail["code"],
        "duplicate_action"
    );
}

#[tokio::test(start_paused = true)]
async fn tq_requires_published_time_calendar_and_same_connection() {
    let (_dir, _, market) = fixture();
    let now = quote_time("2026-12-25 09:30:00").unwrap();
    let row = market_row();
    *market.catalog.write() =
        Arc::new(Catalog::new(vec![row.clone()], "tqsdk", Some(now)).unwrap());
    let feed = &market.feeds[&Source::Tq];
    let raw = json!({"last_price":3501.0,"datetime":"2026-12-25 09:30:00.000000",
            "upper_limit":4000,"lower_limit":3000});
    feed.write().set_status(true, "test");
    feed.write().tq_quote(&row, &raw);
    market.publish_quote(Source::Auto, &row, now).unwrap();
    assert!(order(fields(now)).check(&market, now).is_err());
    market
        .history
        .calendar
        .write()
        .extend(&["2026-12-25".into(), "2026-12-28".into()]);
    assert!(order(fields(now)).check(&market, now).is_err());
    let quote = market.publish_quote(Source::Auto, &row, now).unwrap();
    assert_eq!(quote["tradingDay"], "20261225");
    assert!(order(fields(now + 4000)).check(&market, now).is_err());
    let ticket = order(fields(now)).check(&market, now).unwrap();
    let mut desk = Desk::new(Client::stub(|_| Ok(json!(0))));
    sync(&mut desk, 0).await;
    assert!(desk.place(&ticket).await.is_err());
    feed.write().set_status(false, "offline");
    feed.write().set_status(true, "online");
    feed.write().tq_quote(&row, &raw);
    assert!(order(fields(now)).check(&market, now).is_err());
    let calendar = market.history.calendar.read();
    for clock in ["2026-12-25 21:00:00", "2026-12-26 00:45:00"] {
        assert_eq!(
            calendar.quote_day(quote_time(clock).unwrap()).as_deref(),
            Some("20261228")
        );
    }
    assert_eq!(
        calendar.quote_day(quote_time("2026-12-26 09:30:00").unwrap()),
        None
    );
}

#[test]
fn auto_quote_confirmation_rejects_provider_switch_and_change_of_limits() {
    let (_dir, _, market) = fixture();
    let now = now_ms();
    prepare_market(&market, now);
    let row = market_row();
    let mut newer = market.feeds[&Source::Tq].read().quotes[&row.tq_symbol].clone();
    newer.updated_at += 1;
    let second = &market.feeds[&Source::SimNow];
    second.write().set_status(true, "online");
    second.write().update(newer.clone());
    assert!(order(fields(now)).check(&market, now + 1).is_err());
    market.publish_quote(Source::Auto, &row, now + 1).unwrap();
    assert!(order(fields(now + 1)).check(&market, now + 1).is_ok());
    newer.updated_at += 1;
    newer.lower_limit = Some(3200.);
    second.write().update(newer);
    assert!(order(fields(now + 1)).check(&market, now + 2).is_err());
}

#[tokio::test(start_paused = true)]
async fn cold_start_uses_openctp_tick_and_margin_without_tq() {
    let (_dir, _, market) = fixture();
    assert_eq!(market.directory(Source::Tq).source, "configured");
    let row = market.defaults.resolve("fu2703").unwrap();
    let now = quote_time("2026-12-24 09:30:00").unwrap();
    let feed = &market.feeds[&Source::Baocheng];
    feed.write().set_status(true, "online");
    feed.write().tick(
        row,
        &json!({"InstrumentID":"fu2703","ActionDay":"20261224","TradingDay":"20261224",
        "UpdateTime":"09:30:00","LastPrice":3501,"UpperLimitPrice":4000,"LowerLimitPrice":3000}),
        false,
        now,
    );
    market.publish_quote(Source::Auto, row, now).unwrap();
    let mut desk = Desk::new(Client::stub(|cmd| {
        if cmd["req"] == 8 {
            assert_eq!(cmd["op"], "QryInstrumentMarginRate");
            return Ok(json!(-2));
        }
        Ok(json!(0))
    }));
    sync(&mut desk, 0).await;
    let ticket = order(fields(now))
        .check_with(&market, now, Environment::Intraday, &desk.rules)
        .unwrap();
    let mut missing = instrument();
    missing["LongMarginRatio"] = Value::Null;
    desk.rules = super::risk::Instrument::decode(&missing)
        .into_iter()
        .collect();
    assert!(desk.place(&ticket).await.is_err());
    tokio::time::advance(Duration::from_millis(1250)).await;
    desk.tick().await.unwrap();
    poll(
        &mut desk,
        9,
        "QueryTradingAccount",
        json!({"Available":20000}),
    )
    .await;
    assert_eq!(desk.snapshot()["account"]["Available"], 20000.);
    poll(
        &mut desk,
        10,
        "QueryInstrumentMarginRate",
        json!({"InstrumentID":"fu2703","ExchangeID":"SHFE",
        "LongMarginRatioByMoney":0.1,"LongMarginRatioByVolume":5.0,"IsRelative":0}),
    )
    .await;
    desk.place(&ticket).await.unwrap();
    assert_eq!(desk.snapshot()["orders"][0]["status"], "pending");
    let estimate = desk.snapshot()["pendingMargin"].as_f64().unwrap();
    assert!((7012.4..=7012.41).contains(&estimate));
}
