use crate::{
    api::Backend,
    bars::{Bar, Period, decode_bars},
    cache::Key,
    catalog::{Catalog, Contract, Filter},
    config::Config,
    error::ApiError,
    feed::{Feed, Source},
    history::{History, Query},
    market::Market,
    quotes::{self, Level, Snapshot},
    signals::{self, Monitor},
    time::{Calendar, DAY, quote_time},
    transport::Client,
};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::ConnectInfo,
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tempfile::TempDir;
use tower::ServiceExt;

pub(crate) fn fixture() -> (TempDir, Config, Arc<Market>) {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let cfg = Config {
        host: "127.0.0.1".parse().unwrap(),
        port: 0,
        api_key: "test-key".into(),
        origins: vec![],
        tq_dir: dir.join("tq"),
        sim_dir: dir.join("sim"),
        ctp_dir: dir.join("ctp"),
        baocheng_dir: dir.join("baocheng"),
        baocheng: false,
        tq: None,
        ctp: None,
        python: dir.join("no-interpreter"),
        simnow: false,
        offline: true,
    };
    cfg.prepare_dirs().unwrap();
    let market = Arc::new(Market::open(&cfg).unwrap());
    (temp, cfg, market)
}

fn stamp() -> i64 {
    quote_time("2026-12-21 09:00:00.000").unwrap()
}

fn frame(i: i64, close: f64) -> Value {
    json!([
        (stamp() + i * 60_000) * 1_000_000,
        i,
        100.0,
        110.0,
        90.0,
        close,
        10.0
    ])
}

fn query(limit: usize, start: Option<i64>, end: Option<i64>) -> Query {
    Query {
        period: Period::Minute1,
        limit,
        start,
        end,
    }
}

fn bars(step: i64) -> Vec<Bar> {
    (0..21)
        .map(|i| Bar {
            time: stamp() + i * step,
            bar_id: Some(i),
            trading_day: Some("2026-12-21".into()),
            open: 100.,
            low: 99.,
            high: if i == 20 { 108. } else { 101. },
            close: if i == 20 { 108. } else { 100. },
            volume: if i == 20 { 20. } else { 10. },
        })
        .collect()
}

async fn request(
    app: &Router,
    method: &str,
    path: &str,
    peer: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .extension(ConnectInfo(peer.parse::<SocketAddr>().unwrap()));
    for &(name, value) in headers {
        req = req.header(name, value);
    }
    let response = app
        .clone()
        .oneshot(req.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    let data = to_bytes(response.into_body(), 4_000_000).await.unwrap();
    (status, serde_json::from_slice(&data).unwrap())
}

const LOCAL: &str = "127.0.0.1:33082";
const KEY: &[(&str, &str)] = &[("X-Gateway-Key", "test-key")];

#[tokio::test]
async fn public_health_and_protected_market_routes() {
    let (_dir, config, market) = fixture();
    let router = Backend::new(&config, market).router(vec![]);
    let (code, body) = request(&router, "GET", "/health", LOCAL, &[], "").await;
    assert_eq!(code, 200);
    assert_eq!(body["ready"], false);
    assert_eq!(body["simulation"], "openctp-sim");
    assert_eq!(body["sources"].as_array().unwrap().len(), 4);
    assert_eq!(body["combined"]["availableHistory"], false);
    assert!(!body.to_string().contains("test-key"));
    let base = "/api/v1/sources/auto/";
    assert_eq!(
        request(&router, "GET", &format!("{base}status"), LOCAL, &[], "")
            .await
            .0,
        401
    );
    let (code, body) = request(
        &router,
        "GET",
        &format!("{base}contracts?favorite=true&limit=2&offset=1"),
        LOCAL,
        KEY,
        "",
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(body["contracts"].as_array().unwrap().len(), 2);
    assert_eq!(body["hasMore"], true);
    assert_eq!(body["status"]["supportsDepth"], true);
    for (path, status) in [
        ("auto/contracts?month=13", 422),
        ("auto/contracts?limit=0", 422),
        ("auto/contracts?offset=-1", 422),
        ("auto/quotes?symbols=,", 422),
        ("auto/candles/fu2703?end=1&start=10", 422),
        ("tqsdk/candles/fu2703?limit=10001", 422),
        ("tqsdk/candles/fu2703?period=hour", 422),
        ("tqsdk/candles/fu2703?end=1798000000000000000", 422),
        ("auto/trades/fu2703?limit=51", 422),
        ("ctp/candles/fu2703?start=1", 200),
        ("baocheng/candles/fu2703?start=1", 200),
        ("auto/signals?strategies=other", 422),
        ("tqsdk/signals?after=-1", 422),
        ("auto/signals?strategies=priceCross", 503),
        ("tqsdk/candles/fu2703", 503),
        ("ctp/quotes/unknown", 404),
        ("unknown/status", 404),
    ] {
        let response = request(
            &router,
            "GET",
            &format!("/api/v1/sources/{path}"),
            LOCAL,
            KEY,
            "",
        )
        .await;
        assert_eq!(response.0, status, "{path}: {}", response.1);
    }
    let long = (0..101)
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let res = request(
        &router,
        "GET",
        &format!("{base}quotes?symbols={long}"),
        LOCAL,
        KEY,
        "",
    )
    .await;
    assert_eq!(res.1["detail"]["code"], "invalid_batch");
}

#[tokio::test]
async fn simulation_restricts_origin_peer_host_and_payload() {
    let (_dir, config, market) = fixture();
    let app = Backend::new(&config, market).router(vec![]);
    let login = "/api/v1/simulation/login";
    let headers = [
        ("host", "127.0.0.1:8767"),
        ("content-type", "application/json"),
        ("X-Simulation-Client", "futures-terminal"),
        ("X-Gateway-Key", "test-key"),
    ];
    let bad = r#"{"user":"123456","password":"private-marker","front":"custom"}"#;
    let mut browser = headers.to_vec();
    browser.push(("Origin", "http://localhost:1000"));
    assert_eq!(
        request(&app, "POST", login, LOCAL, &browser, bad).await.0,
        403
    );
    let mut wrong = headers;
    wrong[0] = ("host", "foreign.example");
    assert_eq!(
        request(&app, "POST", login, LOCAL, &wrong, bad).await.0,
        403
    );
    assert_eq!(
        request(&app, "POST", login, "192.0.2.50:4567", &headers, bad)
            .await
            .0,
        403
    );
    assert_eq!(
        request(&app, "POST", login, LOCAL, &headers[..3], bad)
            .await
            .0,
        401
    );
    let (code, body) = request(&app, "POST", login, LOCAL, &headers, bad).await;
    assert_eq!(code, 422);
    assert!(!body.to_string().contains("private-marker"));
    assert_eq!(
        request(&app, "GET", "/api/v1/simulation/state", LOCAL, &headers, "")
            .await
            .0,
        401
    );
    assert_eq!(
        request(
            &app,
            "POST",
            login,
            LOCAL,
            &headers,
            r#"{"user":"15","password":"abc"}"#
        )
        .await
        .0,
        503
    );
}

#[tokio::test]
async fn replay_routes_are_local_isolated_and_live_is_disabled() {
    let (_dir, cfg, market) = fixture();
    let router = Backend::new(&cfg, market).router(vec![]);
    let headers = [
        ("host", "127.0.0.1:8767"),
        ("content-type", "application/json"),
        ("X-Simulation-Client", "futures-terminal"),
        ("X-Gateway-Key", "test-key"),
    ];
    let replay = r#"{"user":"125","password":"example","environment":"openctp-724"}"#;
    let sim = r#"{"user":"125","password":"example"}"#;
    for (route, body, expected) in [
        ("simulation/login", replay, 422),
        ("replay/login", sim, 422),
        ("replay/login", replay, 503),
        (
            "replay/login",
            r#"{"user":"125","password":"example","environment":"live"}"#,
            422,
        ),
        (
            "replay/login",
            r#"{"user":"125","password":"example","environment":"openctp-724","front":"external"}"#,
            422,
        ),
    ] {
        let (status, data) = request(
            &router,
            "POST",
            &format!("/api/v1/{route}"),
            LOCAL,
            &headers,
            body,
        )
        .await;
        assert_eq!(status, expected, "{route}");
        assert!(!data.to_string().contains("example"));
    }
    let path = "/api/v1/replay/quotes";
    assert_eq!(
        request(&router, "GET", path, LOCAL, &headers, "").await.0,
        503
    );
    assert_eq!(
        request(&router, "GET", path, "192.0.2.100:7654", &headers, "")
            .await
            .0,
        403
    );
    let mut browser = headers.to_vec();
    browser.push(("origin", "http://localhost"));
    assert_eq!(
        request(&router, "GET", path, LOCAL, &browser, "").await.0,
        403
    );
    let spec = crate::openapi::spec();
    assert!(spec["paths"]["/api/v1/live/orders"].is_null());
    let (code, health) = request(&router, "GET", "/health", LOCAL, &[], "").await;
    assert_eq!(code, 200);
    assert_eq!(health["environments"][2]["enabled"], false);
    assert!(health["combined"]["sources"].get("openctp-724").is_none());
    assert!(!health["combined"].to_string().contains(":40011"));
}

#[tokio::test]
async fn cors_local_hosts_must_be_exact() {
    let (_dir, config, market) = fixture();
    let app = Backend::new(&config, market).router(vec!["https://terminal.example".into()]);
    for (origin, allowed) in [
        ("http://localhost:5555", true),
        ("https://terminal.example", true),
        ("http://localhost.invalid", false),
        ("http://remote@localhost", false),
    ] {
        let req = Request::builder()
            .method("OPTIONS")
            .uri("/api/v1/sources/tqsdk/status")
            .header("origin", origin)
            .header("access-control-request-method", "GET")
            .body(Body::empty())
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(
            res.headers().contains_key("access-control-allow-origin"),
            allowed,
            "{origin}"
        );
    }
}

#[test]
fn catalog_aliases_and_czce_rollover() {
    let defaults = Catalog::configured().unwrap();
    let symbols = vec![
        "CZCE.MA703".into(),
        "CZCE.MA705".into(),
        "OTHER.a2703".into(),
    ];
    let details = vec![
        json!({"instrument_id":"CZCE.MA703","delivery_year":2027,"delivery_month":3,"product_id":"MA","price_tick":1}),
        json!({"instrument_id":"CZCE.MA705","delivery_year":2027,"delivery_month":5,"product_id":"MA","instrument_name":"甲醇2705"}),
    ];
    let catalog = Catalog::from_sdk(&defaults, symbols, details).unwrap();
    assert_eq!(catalog.rows.len(), 2);
    for s in ["ma2703", "MA703", "czce.ma703"] {
        assert_eq!(catalog.resolve(s).unwrap().symbol, "MA2703");
    }
    assert_eq!(catalog.resolve("mA2705").unwrap().symbol, "CZCE.MA705");
    let q = Filter {
        query: "甲 醇".into(),
        exchange: "czce".into(),
        month: Some(5),
        product: "ma".into(),
        favorite: Some("false".into()),
        ..Default::default()
    };
    assert_eq!(catalog.page(q, false).unwrap()["total"], 1);
    let reused=Catalog::from_sdk(&defaults,vec!["CZCE.MA703".into()],vec![
        json!({"instrument_id":"CZCE.MA703","delivery_year":2037,"delivery_month":3,"product_id":"MA"})]).unwrap();
    assert!(reused.resolve("MA2703").is_none());
    let row = reused.resolve("MA3703").unwrap();
    assert!(!row.is_favorite);
    assert_eq!(
        row.delivery_floor().unwrap(),
        quote_time("2027-04-01 00:00:00").unwrap()
    );
    assert_eq!(
        defaults
            .resolve("MA2703")
            .unwrap()
            .delivery_floor()
            .unwrap(),
        quote_time("2017-04-01 00:00:00").unwrap(),
    );
}

#[tokio::test]
async fn option_http_uses_the_tq_catalog_quote_and_history_paths() {
    let (_dir, config, market) = fixture();
    let call = "SHFE.au2702C600";
    let put = "SHFE.au2702P600";
    let option = |instrument, side| {
        json!({
            "instrument_id":instrument, "instrument_name":instrument, "ins_class":"OPTION",
            "underlying_symbol":"SHFE.au2702", "option_class":side, "strike_price":600,
            "price_tick":0.02, "exercise_year":2027, "exercise_month":1,
            "expire_datetime":quote_time("2090-01-25 15:00:00").unwrap() / 1000,
        })
    };
    crate::providers::tq_event(
        &market,
        &config.tq_dir,
        json!({
            "event":"options_catalog",
            "symbols":[call, put], "details":[option(call, "CALL"), option(put, "PUT")]
        }),
    );
    crate::providers::tq_event(
        &market,
        &config.tq_dir,
        json!({
            "event":"catalog", "symbols":["SHFE.au2702"],
            "details":[{"instrument_id":"SHFE.au2702", "delivery_year":2027, "delivery_month":2}]
        }),
    );
    let current = crate::time::local(crate::time::now_ms())
        .format("%Y-%m-%d %H:%M:%S%.3f")
        .to_string();
    market.feeds[&Source::Tq].write().set_status(true, "test");
    crate::providers::tq_event(
        &market,
        &config.tq_dir,
        json!({
            "event":"quotes", "data":{(call):{"datetime":current,"bid_price1":2.0,"bid_volume1":6}}
        }),
    );
    market.clients.write().insert(
        Source::Tq,
        Client::stub(move |cmd| {
            assert_eq!(cmd["op"], "recent");
            assert_eq!(cmd["symbol"], call);
            Ok(json!([frame(0, 102.0)]))
        }),
    );

    let router = Backend::new(&config, market).router(vec![]);
    let get = |path| request(&router, "GET", path, LOCAL, KEY, "");
    let (code, futures) = get("/api/v1/sources/auto/contracts").await;
    assert_eq!(code, 200);
    assert_eq!(futures["total"], 1);
    let (code, options) =
        get("/api/v1/sources/auto/contracts?kind=option&underlying=SHFE.au2702").await;
    assert_eq!(code, 200);
    assert_eq!(options["total"], 2);
    assert_eq!(options["status"]["optionCount"], 2);
    let (code, chain) = get("/api/v1/sources/tqsdk/option-chain/SHFE.au2702").await;
    assert_eq!(code, 200);
    let strike = &chain["expirations"][0]["strikes"][0];
    assert_eq!(strike["calls"][0]["symbol"], call);
    assert_eq!(strike["puts"][0]["symbol"], put);
    let (code, quote) = get("/api/v1/sources/auto/quotes/SHFE.au2702C600").await;
    assert_eq!(code, 200);
    assert_eq!(quote["quote"]["quoteSource"], "tqsdk");
    assert_eq!(quote["quote"]["option"]["optionType"], "call");
    assert!(quote["quote"]["lastPrice"].is_null());
    assert_eq!(quote["quote"]["bids"][0]["price"], 2.0);
    let (code, candles) = get("/api/v1/sources/auto/candles/SHFE.au2702C600?period=minute1").await;
    assert_eq!(code, 200);
    assert_eq!(candles["source"], "tqsdk");
    assert_eq!(candles["candles"][0]["close"], 102.0);
    let (code, unsupported) = get("/api/v1/sources/simnow/option-chain/SHFE.au2702").await;
    assert_eq!(code, 422);
    assert_eq!(unsupported["detail"]["code"], "options_source");
    assert_eq!(
        get("/api/v1/sources/simnow/candles/SHFE.au2702C600")
            .await
            .0,
        404
    );
}

#[tokio::test]
async fn extra_quotes_never_modify_defaults_and_stale_depth_disappears() {
    let (_dir, _, market) = fixture();
    let mut rows = market.defaults.rows.clone();
    let mut extra = rows[0].clone();
    extra.symbol = "SHFE.rb2705".into();
    extra.tq_symbol = extra.symbol.clone();
    extra.is_favorite = false;
    let default = rows[0].clone();
    rows.push(extra.clone());
    *market.catalog.write() = Arc::new(Catalog::new(rows, "cache", Some(stamp())).unwrap());
    {
        let mut feed = market.feeds[&Source::Tq].write();
        for row in [&default, &extra] {
            feed.update(Snapshot {
                instrument: row.tq_symbol.clone(),
                last_price: Some(102.),
                previous_close: Some(101.),
                previous_settlement: Some(100.),
                updated_at: stamp(),
                asks: vec![Level {
                    price: Some(103.),
                    volume: Some(2.),
                }],
                ..Default::default()
            });
        }
    }
    let rows = market
        .quotes(
            Source::Tq,
            Some(vec!["RB2705".into(), extra.symbol.clone()]),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["changePercent"], 2.);
    assert_eq!(rows[0]["isStale"], true);
    assert_eq!(rows[0]["asks"], json!([]));
    let defaults = market.quotes(Source::Tq, None).await.unwrap();
    assert_eq!(defaults.len(), 1);
    assert_eq!(defaults[0]["symbol"], default.symbol);
}

#[test]
fn auto_order_book_never_splices_levels_from_a_second_source() {
    let tq = json!({"updatedAt":20,"isStale":false,"asks":[{"price":101}],"bids":[{"price":99}]});
    let md =
        json!({"updatedAt":10,"isStale":false,"asks":[{"price":102},{"price":103},{"price":104}]});
    let stale = json!({"updatedAt":30,"isStale":true,"bids":[{"price":200}]});
    let result = quotes::merge(vec![("simnow", md), ("tqsdk", tq), ("ctp", stale)]).unwrap();
    assert_eq!(result["quoteSource"], "tqsdk");
    assert_eq!(result["asksSources"], json!(["tqsdk"]));
    assert_eq!(result["asks"][0]["price"], 101.);
    assert!(result["asks"][2]["price"].is_null());
    assert_eq!(result["asks"][4], json!({"price":null,"volume":null}));
    assert_eq!(result["bids"][0]["price"], 99.);
}

#[test]
fn depth_rejects_lagged_crossed_and_inverted_books() {
    let now = stamp();
    let row = signal_contract();
    let level = |p| Level {
        price: Some(p),
        volume: Some(5.),
    };
    let current = Snapshot {
        updated_at: now,
        last_price: Some(100.),
        asks: vec![level(101.)],
        bids: vec![level(99.)],
        ..Default::default()
    };
    let mut other = Snapshot {
        updated_at: now - 120_000,
        last_price: Some(80.),
        ..Default::default()
    };
    for i in 1..=5 {
        other.asks.push(level(80. + i as f64));
        other.bids.push(level(80. - i as f64));
    }
    for source in ["baocheng", "simnow", "ctp", "tqsdk"] {
        let result = quotes::merge(vec![
            ("tqsdk", current.payload(&row, true, now)),
            (source, other.payload(&row, true, now)),
        ])
        .unwrap();
        assert_eq!(result["fiveLevels"], false);
        assert_eq!(result["asks"][0]["price"], 101.);
        assert!(result["asks"][1]["price"].is_null());
    }
    other.updated_at = now;
    other.bids[0] = level(82.);
    assert!(!other.has_five_levels(true, now));
    assert_eq!(other.payload(&row, true, now)["asks"], json!([]));
    other.bids[0] = level(79.);
    other.asks.swap(0, 1);
    assert!(!other.has_five_levels(true, now));
}

#[tokio::test]
async fn live_only_pages_use_inclusive_bounds_and_no_overlap() {
    let (_dir, _, market) = fixture();
    let row = market.defaults.resolve("fu2703").unwrap();
    for source in [Source::Baocheng, Source::Ctp, Source::SimNow, Source::Auto] {
        if source != Source::Auto {
            let mut feed = market.feeds[&source].write();
            feed.set_status(true, "ok");
            for t in ["09:00:01", "09:01:01", "09:02:01"] {
                feed.tick(
                    row,
                    &json!({"InstrumentID":"fu2703","ActionDay":"20261221","TradingDay":"20261221",
                          "UpdateTime":t,"LastPrice":3600}),
                    false,
                    stamp(),
                );
            }
        }
        let first = market
            .candles(source, "fu2703", query(2, None, None))
            .await
            .unwrap();
        assert_eq!(first["hasMore"], true);
        let second = market
            .candles(
                source,
                "fu2703",
                query(2, Some(stamp()), first["nextEnd"].as_i64()),
            )
            .await
            .unwrap();
        assert_eq!(second["count"], 1);
        assert_eq!(second["candles"][0]["time"], stamp());
        assert_eq!(second["hasMore"], false);
    }
}

#[test]
fn same_day_volume_rollback_does_not_duplicate_trades() {
    let mut feed = Feed::default();
    let row = signal_contract();
    let mut rows = Vec::new();
    for (i, volume) in [100, 105, 102, 106].into_iter().enumerate() {
        feed.tick(
            &row,
            &json!({"InstrumentID":"fu2703","TradingDay":"20261221","ActionDay":"20261221",
            "UpdateTime":format!("09:00:0{i}"),"Volume":volume,"LastPrice":3501}),
            false,
            stamp(),
        );
        rows.push(json!([
            (stamp() + i as i64 * 1000) * 1_000_000,
            i,
            volume,
            3501,
            100,
            3500,
            3502
        ]));
    }
    let stream = &feed.streams[&row.tq_symbol];
    assert_eq!(
        stream
            .recent_trades(10)
            .iter()
            .map(|t| t.volume)
            .sum::<i64>(),
        6
    );
    assert_eq!(stream.bars(Period::Minute1, 1)[0].volume, 6.);
    let mut calendar = Calendar::default();
    calendar.extend(&["2026-12-21".into()]);
    let ticks = quotes::tick_trades(&rows, &calendar, 0, 10);
    assert_eq!(ticks.iter().map(|t| t.volume).collect::<Vec<_>>(), [1, 5]);
}

#[tokio::test]
async fn auto_signal_cursor_detects_change_of_source_at_the_same_sequence() {
    let (_dir, _, market) = fixture();
    let rules = signals::parse("priceCross").unwrap();
    let generate = |source: Source, name: &str| {
        let mut row = signal_contract();
        row.symbol = name.into();
        let mon = &market.monitors[&source];
        mon.renew(&rules);
        mon.scan(
            &row,
            Period::Minute1,
            &bars(60000),
            stamp() + 21 * 60000 + 6000,
        );
        market.feeds[&source].write().set_status(true, "on");
    };
    generate(Source::Tq, "fu2703");
    let first = market
        .signals(Source::Auto, rules.clone(), None)
        .await
        .unwrap();
    let cursor = first["cursor"].as_i64();
    assert!(cursor.unwrap() <= 9_007_199_254_740_991);
    assert_eq!(
        market
            .signals(Source::Auto, rules.clone(), cursor)
            .await
            .unwrap()["signals"],
        json!([])
    );
    market.feeds[&Source::Tq].write().set_status(false, "off");
    generate(Source::Baocheng, "cu2701");
    let next = market.signals(Source::Auto, rules, cursor).await.unwrap();
    assert_eq!(next["source"], "baocheng");
    assert_eq!(next["cursorReset"], true);
    assert_eq!(next["signals"][0]["symbol"], "cu2701");
    assert_eq!(next["signals"][0]["live"], false);
}

#[tokio::test]
async fn new_bar_does_not_bypass_previous_close_confirmation_delay() {
    let (_dir, _, market) = fixture();
    let mon = &market.monitors[&Source::Tq];
    let row = signal_contract();
    let rules = signals::parse("priceCross").unwrap();
    mon.renew(&rules);
    let mut frames = bars(60000);
    let close = stamp() + 21 * 60000;
    mon.scan(&row, Period::Minute1, &frames, close - 1);
    let mut new_bar = frames.last().unwrap().clone();
    new_bar.time = close;
    new_bar.bar_id = Some(21);
    frames.push(new_bar);
    for elapsed in [100, 4999, 5000] {
        mon.scan(&row, Period::Minute1, &frames, close + elapsed);
        let page = mon
            .page(rules.clone(), Some(0), json!({"connected":true}), vec![])
            .await
            .unwrap();
        assert_eq!(
            page["signals"].as_array().unwrap().len(),
            usize::from(elapsed == 5000)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn rejected_subscription_retries_after_backoff_until_confirmed() {
    let (_dir, _, market) = fixture();
    let src = Source::Baocheng;
    let mut rows = market.defaults.rows.clone();
    let mut extra = signal_contract();
    extra.symbol = "SHFE.rb2705".into();
    extra.tq_symbol = extra.symbol.clone();
    rows.push(extra);
    *market.catalog.write() = Arc::new(Catalog::new(rows, "tqsdk", None).unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let client = Client::stub(move |cmd| {
        assert_eq!(cmd["instruments"], json!(["rb2705"]));
        count.fetch_add(1, Ordering::SeqCst);
        Ok(json!(null))
    });
    market.clients.write().insert(src, client);
    crate::providers::ctp_event(&market, src, json!({"event":"status","connected":true}));
    for r in &market.defaults.rows {
        market.feeds[&src].write().subscription(r, true);
    }
    market
        .quotes(src, Some(vec!["rb2705".into()]))
        .await
        .unwrap();
    crate::providers::ctp_event(
        &market,
        src,
        json!({"event":"subscription","instrument":"rb2705","ok":false}),
    );
    assert!(
        !market.feeds[&src]
            .read()
            .subscriptions
            .contains("SHFE.rb2705")
    );
    assert!(market.feeds[&src].read().failed.contains("rb2705"));
    market.retry_subscriptions(src).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    tokio::time::advance(std::time::Duration::from_secs(3)).await;
    market.retry_subscriptions(src).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    crate::providers::ctp_event(
        &market,
        src,
        json!({"event":"subscription","instrument":"rb2705","ok":true}),
    );
    tokio::time::advance(std::time::Duration::from_secs(11)).await;
    market.retry_subscriptions(src).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let feed = market.feeds[&src].read();
    assert!(feed.subscriptions.contains("SHFE.rb2705"));
    assert!(feed.failed.is_empty());
}

#[test]
fn baocheng_depth_is_kept_together_and_expires_after_disconnect_or_lag() {
    let (_dir, _, market) = fixture();
    let source = Source::Baocheng;
    let row = market.defaults.resolve("fu2703").unwrap();
    let mut raw = json!({"InstrumentID":"fu2703","ExchangeID":"SHFE","ActionDay":"20261221",
       "TradingDay":"20261221","UpdateTime":"09:00:00","LastPrice":3400,"Volume":500});
    for i in 1..=5 {
        raw[format!("AskPrice{i}")] = json!(3400 + i);
        raw[format!("AskVolume{i}")] = json!(i * 10);
        raw[format!("BidPrice{i}")] = json!(3400 - i);
        raw[format!("BidVolume{i}")] = json!(i * 11);
    }
    let emit = |msg| crate::providers::ctp_event(&market, source, msg);
    emit(json!({"event":"status","connected":true}));
    emit(json!({"event":"tick","data":raw}));
    let bc = market.snapshot(source, row, stamp()).unwrap();
    assert_eq!(bc["fiveLevels"], true);
    let mut sim = json!({"updatedAt":stamp()+500,"isStale":false,"asks":[{"price":3410,"volume":4}],"bids":[{"price":3409,"volume":8}]});
    let merged = quotes::merge(vec![("simnow", sim.clone()), ("baocheng", bc.clone())]).unwrap();
    assert_eq!(merged["quoteSource"], "simnow");
    assert_eq!(merged["asksSources"], json!(["baocheng"]));
    assert_eq!(merged["bidsSources"], json!(["baocheng"]));
    assert_eq!(merged["asks"][0]["price"], 3401.);
    assert_eq!(merged["bids"][4]["volume"], 55.);
    assert_eq!(merged["bookUpdatedAt"], stamp());
    sim["updatedAt"] = json!(stamp() + 2000);
    let delayed = quotes::merge(vec![("simnow", sim), ("baocheng", bc)]).unwrap();
    assert_eq!(delayed["fiveLevels"], false);
    assert!(delayed["asks"][4]["price"].is_null());
    raw["AskVolume5"] = json!(0);
    emit(json!({"event":"tick","data":raw}));
    assert_eq!(
        market.snapshot(source, row, stamp()).unwrap()["fiveLevels"],
        false
    );
    emit(json!({"event":"status","connected":false}));
    let offline = market.snapshot(source, row, stamp()).unwrap();
    assert_eq!(offline["asks"], json!([]));
    assert_eq!(offline["isStale"], true);
}

#[test]
fn tick_stream_respects_trading_day_volume_deltas_and_out_of_order_updates() {
    let defaults = Catalog::configured().unwrap();
    let row = defaults.resolve("MA2703").unwrap();
    let mut feed = Feed::default();
    let mut tick = json!({"InstrumentID":"MA703","TradingDay":"20261221","ActionDay":"20261218",
        "UpdateTime":"21:01:02","LastPrice":3000,"Volume":100,"OpenInterest":110,
        "AskPrice1":3001,"AskPrice2":f64::MAX,"BidPrice1":2999,"BidPrice2":0});
    feed.tick(row, &tick, false, stamp());
    assert!(feed.quotes[&row.tq_symbol].asks[1].price.is_none());
    let old = tick.clone();
    tick["UpdateTime"] = json!("21:02:03");
    tick["LastPrice"] = json!(3001);
    tick["Volume"] = json!(105);
    tick["OpenInterest"] = json!(108);
    feed.tick(row, &tick, false, stamp());
    feed.tick(row, &old, false, stamp());
    let stream = &feed.streams[&row.tq_symbol];
    let daily = stream.bars(Period::Daily, 10);
    assert_eq!(daily.len(), 1);
    assert_eq!(daily[0].time, stamp() - 9 * 3_600_000);
    assert_eq!(daily[0].volume, 5.);
    assert_eq!(stream.recent_trades(10)[0].nature, "shortClose");
    let five = stream.bars(Period::Minute5, 10);
    assert_eq!((five[0].open, five[0].close), (3000., 3001.));
    feed.set_status(false, "test");
    tick["Volume"] = json!(1000);
    tick["UpdateTime"] = json!("21:03:00");
    feed.tick(row, &tick, false, stamp());
    assert_eq!(feed.streams[&row.tq_symbol].recent_trades(50).len(), 1);
}

#[test]
fn tick_serial_and_calendar_avoid_false_trades() {
    let mut calendar = Calendar::default();
    calendar.extend(&["2026-12-21".into(), "2026-12-22".into()]);
    let night = quote_time("2026-12-18 21:00:00").unwrap();
    assert_eq!(calendar.trading_day(night).as_deref(), Some("2026-12-21"));
    assert_eq!(calendar.trading_day(stamp() + 365 * DAY), None);
    let rows = vec![
        json!([night * 1_000_000, 10, 100, 100, 50, 99, 101]),
        json!([(night + 1000) * 1_000_000, 11, 103, 101, 53, 99, 101]),
        json!([(night + 2000) * 1_000_000, 13, 106, 100, 54, 99, 101]),
        json!([(stamp() + DAY) * 1_000_000, 14, 120, 100, 55, 99, 101]),
    ];
    let trades = quotes::tick_trades(&rows, &calendar, 0, 20);
    assert_eq!(trades.len(), 1);
    assert_eq!((trades[0].nature, trades[0].volume), ("doubleOpen", 3));
}

#[test]
fn bars_reject_padding_and_invalid_values_and_keep_only_contiguous_signal_tail() {
    let rows = vec![
        json!([0]),
        frame(2, 103.),
        frame(1, 100.),
        frame(1, 101.),
        frame(4, 500.),
        frame(7, 102.),
    ];
    let window = decode_bars(&rows, 0, &Calendar::default(), false);
    assert_eq!(window.rejected, 1);
    assert_eq!(window.bars.len(), 3);
    assert_eq!(window.bars[0].close, 101.);
    assert_eq!(
        decode_bars(&rows, 0, &Calendar::default(), true).bars.len(),
        1
    );
    let mut continuous: Vec<_> = (0..21).map(|i| frame(i, 105.)).collect();
    continuous[7][1] = json!(72);
    assert_eq!(
        decode_bars(&continuous, 0, &Calendar::default(), true)
            .bars
            .len(),
        13
    );
}

#[tokio::test]
async fn history_fills_holes_pages_without_overlap_and_reopens_parquet() {
    let dir = tempfile::tempdir().unwrap();
    let row = Catalog::configured().unwrap().rows[0].clone();
    let history = History::new(dir.path().into());
    history.calendar.write().extend(&["2026-12-21".into()]);
    let client = Client::stub(move |cmd| {
        let data = if cmd["op"] == "recent" {
            vec![frame(2, 102.), frame(4, 104.), frame(5, 105.)]
        } else if cmd["start"] == stamp() {
            vec![frame(0, 100.), frame(1, 101.)]
        } else {
            vec![frame(3, 103.)]
        };
        Ok(json!(data))
    });
    let q = query(3, Some(stamp()), Some(stamp() + 5 * 60_000));
    let first = history.page(Some(&client), &row, q).await.unwrap();
    assert_eq!(first["gapCount"], 0);
    assert_eq!(first["count"], 3);
    assert_eq!(first["hasMore"], true);
    assert_eq!(first["complete"], false);
    let second = history
        .page(
            Some(&client),
            &row,
            query(3, q.start, first["nextEnd"].as_i64()),
        )
        .await
        .unwrap();
    assert_eq!(second["candles"][2]["barId"], 2);
    assert_eq!(first["candles"][0]["barId"], 3);
    assert_eq!(second["complete"], true);
    let restored = History::new(dir.path().into())
        .page(None, &row, q)
        .await
        .unwrap();
    assert_eq!(restored["coverage"], "cache");
    assert_eq!(restored["dataVersion"], first["dataVersion"]);
    assert_eq!(restored["candles"][0]["tradingDay"], "2026-12-21");
    let saved = Key::new(&row, Period::Minute1)
        .unwrap()
        .load(dir.path())
        .unwrap();
    assert_eq!(saved.len(), 6);
}

#[tokio::test]
async fn denied_range_and_rolling_replacement_remain_distinct() {
    let (_dir, config, market) = fixture();
    let row = &market.defaults.rows[0];
    let history = History::new(config.tq_dir);
    let requests = Arc::new(AtomicUsize::new(0));
    let calls = requests.clone();
    let mut close = 99.;
    let client = Client::stub(move |cmd| {
        if cmd["op"] == "range" {
            calls.fetch_add(1, Ordering::SeqCst);
            return Err(ApiError::new(
                StatusCode::FORBIDDEN,
                "history_permission",
                "test",
            ));
        }
        close += 1.;
        Ok(json!([frame(4, close), frame(5, close)]))
    });
    let denied = history
        .page(
            Some(&client),
            row,
            query(3, Some(stamp()), Some(stamp() + 60000)),
        )
        .await
        .unwrap_err();
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    assert_eq!(denied.detail["availableStart"], stamp() + 4 * 60000);
    let partial = history
        .page(Some(&client), row, query(10, Some(stamp()), None))
        .await
        .unwrap();
    let latest = history
        .page(Some(&client), row, query(10, None, None))
        .await
        .unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    assert_eq!(partial["coverage"], "partial");
    assert_eq!(latest["count"], 2);
    assert_ne!(partial["dataVersion"], latest["dataVersion"]);
}

fn signal_contract() -> Contract {
    Contract {
        symbol: "fu2703".into(),
        tq_symbol: "SHFE.fu2703".into(),
        exchange_code: "SHFE".into(),
        exchange: "上期所".into(),
        name: "燃油".into(),
        trading_time_day: vec![["09:00:00".into(), "15:00:00".into()]],
        ..Default::default()
    }
}

#[tokio::test]
async fn signal_cold_start_confirmation_and_pagination_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let monitor = Arc::new(Monitor::new(Source::Tq, dir.path()));
    let rules = signals::parse("maCross").unwrap();
    monitor.renew(&rules);
    let mut data = bars(300_000);
    let start = crate::time::now_ms() - 21 * 300_000 - 6000;
    for (index, bar) in data.iter_mut().enumerate() {
        bar.time = start + index as i64 * 300_000;
    }
    let close = start + 21 * 300_000;
    let status = json!({"connected":true,"source":"tqsdk"});
    let mut row = signal_contract();
    monitor.scan(&row, Period::Minute5, &data, close + 4999);
    let before = monitor
        .page(
            rules.clone(),
            None,
            status.clone(),
            vec![row.symbol.clone()],
        )
        .await
        .unwrap();
    assert_eq!(before["signals"], json!([]));
    monitor.scan(&row, Period::Minute5, &data, close + 5000);
    monitor.scan(&row, Period::Minute5, &data, close + 7000);
    let update = monitor
        .page(
            rules.clone(),
            Some(0),
            status.clone(),
            vec![row.symbol.clone()],
        )
        .await
        .unwrap();
    assert_eq!(update["signals"][0]["live"], true);
    assert_eq!(update["covered"], 1);
    for index in 1..203 {
        row.symbol = format!("f{index}");
        monitor.scan(&row, Period::Minute5, &data, close + 6000);
    }
    let next = monitor
        .page(
            rules.clone(),
            update["cursor"].as_i64(),
            status.clone(),
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(next["signals"].as_array().unwrap().len(), 200);
    assert_eq!(next["hasMore"], true);
    let reopened = Arc::new(Monitor::new(Source::Tq, dir.path()));
    reopened.renew(&rules);
    reopened.scan(&row, Period::Minute5, &data, close + 6000);
    let tail = reopened
        .page(
            rules.clone(),
            next["cursor"].as_i64(),
            status.clone(),
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(tail["signals"].as_array().unwrap().len(), 2);
    let history = reopened.page(rules, None, status, vec![]).await.unwrap();
    let all = history["signals"].as_array().unwrap();
    assert_eq!(all.len(), 203);
    assert!(all.iter().all(|s| s["live"] == false));
}

#[tokio::test]
async fn shared_minute_window_resets_by_trading_day_and_daily_waits_for_close() {
    let dir = tempfile::tempdir().unwrap();
    let monitor = Arc::new(Monitor::new(Source::Tq, dir.path()));
    let rules = signals::parse("priceCross,volumeBreakout,breakout20").unwrap();
    let row = signal_contract();
    let keys = signals::watch_keys(std::iter::once(&row), &rules);
    assert_eq!(keys.len(), 2);
    monitor.renew(&rules);
    let status = json!({"source":"tqsdk","connected":true});
    let mut minute = bars(60_000);
    minute[0].time -= 3 * DAY;
    let now = minute[20].time + 65_000;
    monitor.scan(&row, Period::Minute1, &minute, now);
    let mut daily = bars(DAY);
    for bar in &mut daily {
        bar.time -= 9 * 3_600_000;
    }
    let end = daily.last().unwrap().time + 15 * 3_600_000;
    monitor.scan(&row, Period::Daily, &daily, end);
    let partial = monitor
        .page(
            rules.clone(),
            None,
            status.clone(),
            vec![row.symbol.clone()],
        )
        .await
        .unwrap();
    assert_eq!(
        partial["coverage"],
        json!({"priceCross":1,"volumeBreakout":1,"breakout20":0})
    );
    assert_eq!(partial["signals"].as_array().unwrap().len(), 2);
    monitor.scan(&row, Period::Daily, &daily, end + 5000);
    minute[20].trading_day = Some("20261222".into());
    monitor.scan(&row, Period::Minute1, &minute, now);
    let result = monitor
        .page(rules, None, status, vec![row.symbol])
        .await
        .unwrap();
    assert_eq!(
        result["coverage"],
        json!({"priceCross":0,"volumeBreakout":0,"breakout20":1})
    );
    assert_eq!(result["signals"].as_array().unwrap().len(), 3);
}
