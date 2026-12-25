use super::{Client, Reply, Request, Worker};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};
use tokio::{sync::mpsc, time::Instant};
use tqsdk_rs::{
    Access, AuthSource, ConnectOptions, HistoryRequest, Kline, KlineRequest, MarketClient,
    LiveRef, MarketNotice, Quote, SecretString, SeriesRef, Symbol, Tick, TickKey,
};
use tqsdk_rs::component::SymbolFilter;

pub async fn launch(
    init: Value,
    mut event: impl FnMut(Value) + Send + 'static,
) -> Result<Worker> {
    let (tx, mut rx) = mpsc::channel::<Request>(48);
    let task = tokio::spawn(async move {
        let user = init["user"].as_str().unwrap_or_default().to_owned();
        let password = init["password"].as_str().unwrap_or_default().to_owned();
        let options = ConnectOptions::new(AuthSource::Login(Access::UserPassword {
            user,
            password: SecretString::new(password),
        }));
        let market = match MarketClient::connect(options).await {
            Ok(market) => market,
            Err(error) => {
                event(json!({"event":"status", "connected":false,
                    "reason": classify_error(&error.to_string())}));
                return;
            }
        };
        let mut stream = match market.events().await {
            Ok(stream) => stream,
            Err(error) => {
                event(json!({"event":"status", "connected":false,
                    "reason": classify_error(&error.to_string())}));
                return;
            }
        };
        if let Ok(symbols) = market.query_quotes(SymbolFilter {
            ins_class: Some(vec![tqsdk_rs::InstrumentClass::Future]),
            expired: Some(false),
            ..Default::default()
        }).await {
            if let Ok(details) = market.query_symbol_info(&symbols).await {
                event(json!({"event":"catalog", "symbols":symbols.iter().map(ToString::to_string).collect::<Vec<_>>(), "details":details.iter().map(instrument_value).collect::<Vec<_>>() }));
            }
        }
        if let Some(defaults) = init["defaults"].as_array() {
            let symbols = defaults.iter().filter_map(Value::as_str)
                .filter_map(|value| Symbol::new(value).ok()).collect::<Vec<_>>();
            if !symbols.is_empty() {
                let _ = market.subscribe_quotes(&symbols).await;
            }
        }
        event(json!({"event":"status", "connected":true}));
        let mut klines: HashMap<(String, i64), SeriesRef<Kline>> = HashMap::new();
        let mut ticks: HashMap<String, SeriesRef<Tick>> = HashMap::new();
        let mut quote_refs: HashMap<String, LiveRef<Quote>> = HashMap::new();
        let mut quotes: Vec<Symbol> = Vec::new();
        let mut pending: HashMap<u64, (Instant, Reply)> = HashMap::new();
        let mut watchdog = tokio::time::interval(Duration::from_secs(1));
        let mut quote_poll = tokio::time::interval(Duration::from_millis(250));
        loop {
            tokio::select! {
                next = stream.next_event() => {
                    match next {
                        Ok(Some(notice)) => publish_notice(&mut event, notice),
                        Ok(None) | Err(_) => break,
                    }
                }
                request = rx.recv() => {
                    let Some(request) = request else { break };
                    if request.reply.is_closed() || request.deadline <= Instant::now() { continue; }
                    let result = handle(
                        &market, &mut klines, &mut ticks, &mut quote_refs, &mut quotes, request.body,
                        &mut event,
                    ).await;
                    let _ = request.reply.send(result);
                }
                _ = watchdog.tick() => {
                    pending.retain(|_, (deadline, _)| *deadline > Instant::now());
                }
                _ = quote_poll.tick() => {
                    let mut data = serde_json::Map::new();
                    for (name, quote) in &quote_refs {
                        if quote.is_present() {
                            data.insert(name.clone(), quote_value(&quote.snapshot()));
                        }
                    }
                    if !data.is_empty() { event(json!({"event":"quotes", "data":data})); }
                }
            }
        }
        event(json!({"event":"status", "connected":false, "reason":"provider"}));
        drop(pending);
        let _ = market.close().await;
    });
    Ok(Worker { client: Client(tx), task })
}

async fn handle(
    market: &MarketClient,
    klines: &mut HashMap<(String, i64), SeriesRef<Kline>>,
    ticks: &mut HashMap<String, SeriesRef<Tick>>,
    quote_refs: &mut HashMap<String, LiveRef<Quote>>,
    quotes: &mut Vec<Symbol>,
    body: Value,
    event: &mut (impl FnMut(Value) + Send),
) -> Result<Value, super::ApiError> {
    let op = body["op"].as_str().unwrap_or_default();
    match op {
        "quotes" => {
            let symbols = body["symbols"].as_array().ok_or_else(super::ApiError::query)?
                .iter().filter_map(Value::as_str).map(Symbol::new)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| super::ApiError::query())?;
            market.subscribe_quotes(&symbols).await.map_err(provider)?;
            for symbol in symbols {
                if !quotes.iter().any(|x| x == &symbol) { quotes.push(symbol.clone()); }
                let quote = market.quote(&symbol).await.map_err(provider)?;
                quote_refs.insert(symbol.to_string(), quote);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            let data = quote_refs.iter().filter(|(_, quote)| quote.is_present())
                .map(|(name, quote)| (name.clone(), quote_value(&quote.snapshot())))
                .collect::<serde_json::Map<_, _>>();
            if !data.is_empty() { event(json!({"event":"quotes", "data":data})); }
            Ok(Value::Null)
        }
        "watch" => {
            if let Some(keys) = body["keys"].as_array() {
                for key in keys {
                    let Some(name) = key[0].as_str() else { continue };
                    let Some(seconds) = key[1].as_i64() else { continue };
                    let symbol = Symbol::new(name).map_err(|_| super::ApiError::query())?;
                    let cache_key = (name.to_owned(), seconds);
                    if !klines.contains_key(&cache_key) {
                        let series = market.klines(KlineRequest {
                            symbol, duration: Duration::from_secs(seconds as u64), width: 48,
                        }).await.map_err(provider)?;
                        klines.insert(cache_key, series);
                    }
                }
            }
            Ok(Value::Null)
        }
        "recent" => {
            let symbol = symbol(&body)?;
            let seconds = body["seconds"].as_i64().ok_or_else(super::ApiError::query)?;
            let key = (symbol.to_string(), seconds);
            let series = if let Some(series) = klines.get(&key) { series.clone() } else {
                let series = market.klines(KlineRequest { symbol: symbol.clone(), duration: Duration::from_secs(seconds as u64), width: 10_000 }).await.map_err(provider)?;
                klines.insert(key, series.clone());
                series
            };
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(kline_rows(&series, body["since"].as_i64()))
        }
        "range" => {
            let symbol = symbol(&body)?;
            let seconds = body["seconds"].as_i64().ok_or_else(super::ApiError::query)?;
            let start = body["start"].as_i64().ok_or_else(super::ApiError::query)? * 1_000_000;
            let end = body["end"].as_i64().ok_or_else(super::ApiError::query)? * 1_000_000;
            let slice = market.load_klines(HistoryRequest::klines(
                symbol, Duration::from_secs(seconds as u64), start, end,
            ).map_err(provider)?).await.map_err(|e| map_history_error(&e.to_string()))?;
            Ok((0..slice.len()).map(|i| kline_value(slice.row(i))).collect())
        }
        "ticks" => {
            let symbol = symbol(&body)?;
            let series = if let Some(series) = ticks.get(symbol.as_str()) { series.clone() } else {
                let series = market.ticks(TickKey::new(symbol.clone()), 200).await.map_err(provider)?;
                ticks.insert(symbol.to_string(), series.clone());
                series
            };
            Ok(tick_rows(&series))
        }
        _ => Err(super::ApiError::query()),
    }
}

fn symbol(body: &Value) -> Result<Symbol, super::ApiError> {
    Symbol::new(body["symbol"].as_str().ok_or_else(super::ApiError::query)?).map_err(|_| super::ApiError::query())
}

fn publish_notice(event: &mut impl FnMut(Value), notice: MarketNotice) {
    match notice {
        MarketNotice::Quote { quote, .. } => {
            let q = quote.value();
            let mut data = serde_json::Map::new();
            if let Some(stamp) = q.datetime_ns.and_then(|v| DateTime::<Utc>::from_timestamp_millis(v / 1_000_000)) {
                data.insert("datetime".into(), Value::String(stamp.to_rfc3339()));
            }
            for (key, value) in [
                ("last_price", q.last_price), ("open_interest", q.open_interest),
                ("pre_open_interest", q.pre_open_interest), ("pre_settlement", q.pre_settlement),
                ("pre_close", q.pre_close), ("open", q.open), ("highest", q.highest),
                ("lowest", q.lowest), ("volume", q.volume.map(|v| v as f64)),
                ("upper_limit", q.upper_limit), ("lower_limit", q.lower_limit),
                ("bid_price1", q.bid_price1), ("bid_volume1", q.bid_volume1.map(|v| v as f64)),
                ("ask_price1", q.ask_price1), ("ask_volume1", q.ask_volume1.map(|v| v as f64)),
                ("bid_price2", q.bid_price2), ("bid_volume2", q.bid_volume2.map(|v| v as f64)),
                ("ask_price2", q.ask_price2), ("ask_volume2", q.ask_volume2.map(|v| v as f64)),
                ("bid_price3", q.bid_price3), ("bid_volume3", q.bid_volume3.map(|v| v as f64)),
                ("ask_price3", q.ask_price3), ("ask_volume3", q.ask_volume3.map(|v| v as f64)),
                ("bid_price4", q.bid_price4), ("bid_volume4", q.bid_volume4.map(|v| v as f64)),
                ("ask_price4", q.ask_price4), ("ask_volume4", q.ask_volume4.map(|v| v as f64)),
                ("bid_price5", q.bid_price5), ("bid_volume5", q.bid_volume5.map(|v| v as f64)),
                ("ask_price5", q.ask_price5), ("ask_volume5", q.ask_volume5.map(|v| v as f64)),
            ] { data.insert(key.into(), number(value)); }
            let mut quotes = serde_json::Map::new();
            quotes.insert(q.symbol.to_string(), Value::Object(data));
            event(json!({"event":"quotes", "data": quotes}));
        }
        MarketNotice::Klines { key, series, .. } => {
            let rows = series_rows(&series, None);
            event(json!({"event":"window", "symbol":key.symbol.to_string(), "seconds":key.duration_ns / 1_000_000_000, "rows":rows}));
        }
        _ => {}
    }
}

fn quote_value(q: &tqsdk_rs::Quote) -> Value {
    let mut data = serde_json::Map::new();
    if let Some(stamp) = q.datetime_ns.and_then(|v| DateTime::<Utc>::from_timestamp_millis(v / 1_000_000)) {
        data.insert("datetime".into(), Value::String(stamp.to_rfc3339()));
    }
    for (key, value) in [
        ("last_price", q.last_price), ("open_interest", q.open_interest),
        ("pre_open_interest", q.pre_open_interest), ("pre_settlement", q.pre_settlement),
        ("pre_close", q.pre_close), ("open", q.open), ("highest", q.highest),
        ("lowest", q.lowest), ("volume", q.volume.map(|v| v as f64)),
        ("upper_limit", q.upper_limit), ("lower_limit", q.lower_limit),
        ("bid_price1", q.bid_price1), ("bid_volume1", q.bid_volume1.map(|v| v as f64)),
        ("ask_price1", q.ask_price1), ("ask_volume1", q.ask_volume1.map(|v| v as f64)),
        ("bid_price2", q.bid_price2), ("bid_volume2", q.bid_volume2.map(|v| v as f64)),
        ("ask_price2", q.ask_price2), ("ask_volume2", q.ask_volume2.map(|v| v as f64)),
        ("bid_price3", q.bid_price3), ("bid_volume3", q.bid_volume3.map(|v| v as f64)),
        ("ask_price3", q.ask_price3), ("ask_volume3", q.ask_volume3.map(|v| v as f64)),
        ("bid_price4", q.bid_price4), ("bid_volume4", q.bid_volume4.map(|v| v as f64)),
        ("ask_price4", q.ask_price4), ("ask_volume4", q.ask_volume4.map(|v| v as f64)),
        ("bid_price5", q.bid_price5), ("bid_volume5", q.bid_volume5.map(|v| v as f64)),
        ("ask_price5", q.ask_price5), ("ask_volume5", q.ask_volume5.map(|v| v as f64)),
    ] { data.insert(key.into(), number(value)); }
    Value::Object(data)
}

fn kline_rows(series: &SeriesRef<Kline>, since: Option<i64>) -> Value {
    let rows = series_rows(series, since);
    json!(rows)
}

fn kline_value(k: Kline) -> Value { json!([k.datetime_ns, 0, finite(k.open), finite(k.high), finite(k.low), finite(k.close), k.volume]) }
fn instrument_value(info: &tqsdk_rs::InstrumentInfo) -> Value {
    json!({
        "instrument_id": info.instrument_id.to_string(), "instrument_name": info.instrument_name,
        "delivery_year": info.delivery_year, "delivery_month": info.delivery_month,
        "expire_datetime": info.expire_datetime_ns.map(|v| v as f64 / 1e9),
        "product_id": info.product_id, "price_tick": info.price_tick, "price_decs": info.price_decs,
        "volume_multiple": info.volume_multiple, "trading_time_day": info.trading_time_day,
        "trading_time_night": info.trading_time_night, "upper_limit": info.upper_limit,
        "lower_limit": info.lower_limit, "expired": info.expired
    })
}
fn tick_rows(series: &SeriesRef<Tick>) -> Value { json!((0..series.with_columns(|r| r.len()).unwrap_or(0)).filter_map(|i| series.with_columns(|r| r.row(i)).ok().flatten()).map(|t| json!([t.datetime_ns, 0, t.volume, finite(t.last_price), 0, finite(t.bid_price1), finite(t.ask_price1)])).collect::<Vec<_>>()) }
fn series_rows(series: &SeriesRef<Kline>, since: Option<i64>) -> Vec<Value> {
    (0..series.with_columns(|r| r.len()).unwrap_or(0))
        .filter_map(|i| series.with_columns(|r| r.row(i)).ok().flatten())
        .filter(|r| since.is_none_or(|v| r.datetime_ns >= v * 1_000_000))
        .map(kline_value)
        .collect()
}
fn finite(value: f64) -> Value { if value.is_finite() { json!(value) } else { Value::Null } }
fn number(value: Option<f64>) -> Value { value.map_or(Value::Null, finite) }
fn provider(error: tqsdk_rs::Error) -> super::ApiError { super::ApiError::new(axum::http::StatusCode::BAD_GATEWAY, "provider", &error.to_string()) }
fn map_history_error(message: &str) -> super::ApiError { if message.contains("权限") { super::ApiError::new(axum::http::StatusCode::FORBIDDEN, "history_permission", "天勤账号暂无按日期下载权限") } else { super::ApiError::new(axum::http::StatusCode::BAD_GATEWAY, "provider", message) } }
fn classify_error(message: &str) -> &'static str { if message.contains("认证") || message.contains("密码") || message.contains("账号") { "authentication" } else if message.contains("权限") { "history_permission" } else { "provider" } }
