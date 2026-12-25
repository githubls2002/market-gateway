//! OpenCTP 7x24 uses its own clock and a private in-memory quote book.
//! It deliberately has no Source variant, history writer, or strategy monitor.
use crate::{
    catalog::{Catalog, Contract},
    error::{ApiError, ApiResult},
    feed::Feed,
    quotes::Snapshot,
    time::now_ms,
    transport::{self, Worker},
};
use parking_lot::RwLock;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::Mutex,
    time::{Instant, timeout},
};

pub const ID: &str = "openctp-724";
const MAX_AGE: i64 = 30_000;

struct Record {
    tick: Snapshot,
    received_at: i64,
    published: VecDeque<i64>,
}

impl Record {
    fn fresh(&self, now: i64) -> bool {
        (0..=MAX_AGE).contains(&now.saturating_sub(self.received_at))
    }

    fn publish(&mut self, row: &Contract, now: i64) -> Value {
        if self.fresh(now) && self.published.back() != Some(&self.received_at) {
            self.published.push_back(self.received_at);
            if self.published.len() > 256 {
                self.published.pop_front();
            }
        }
        self.payload(row, now)
    }

    fn payload(&self, row: &Contract, now: i64) -> Value {
        // The exchange timestamp can be days old. It is never the freshness clock.
        let mut value = self
            .tick
            .payload(row, self.fresh(now), self.tick.updated_at);
        value["source"] = json!(ID);
        value["replayTime"] = json!(self.tick.updated_at);
        value["receivedAt"] = json!(self.received_at);
        value["priceTick"] = json!(row.price_tick);
        value["exchangeCode"] = json!(row.exchange_code);
        value
    }
}

#[derive(Default)]
struct Book {
    connected: bool,
    error: Option<i64>,
    rows: HashMap<String, Record>,
}

impl Book {
    fn event(&mut self, catalog: &Catalog, event: Value, now: i64) {
        match event["event"].as_str() {
            Some("status") => {
                self.connected = event["connected"] == true;
                self.rows.clear();
                self.error = event["code"].as_i64().filter(|code| *code != 0);
            }
            Some("error") => self.error = event["code"].as_i64(),
            Some("tick") if self.connected => {
                let raw = &event["data"];
                let Some(row) = raw["InstrumentID"]
                    .as_str()
                    .and_then(|s| catalog.resolve(s))
                    .filter(|row| row.option.is_none())
                else {
                    return;
                };
                if raw["ActionDay"].as_str().is_none_or(str::is_empty)
                    || raw["TradingDay"].as_str().is_none_or(str::is_empty)
                {
                    return;
                }
                // Decode without feeding a monotonic live stream. Replays wrap
                // from the end of a recorded session back to its beginning.
                let mut isolated = Feed::default();
                isolated.tick(row, raw, false, now);
                let Some(tick) = isolated.quotes.remove(&row.tq_symbol) else {
                    return;
                };
                let mut published = VecDeque::new();
                if let Some(previous) = self.rows.remove(&row.tq_symbol)
                    && previous.tick.trading_day == tick.trading_day
                    && previous.tick.updated_at <= tick.updated_at
                    && previous.tick.year == tick.year
                    && previous.tick.upper_limit == tick.upper_limit
                    && previous.tick.lower_limit == tick.lower_limit
                    && previous.fresh(now)
                {
                    published = previous.published;
                    published.retain(|t| (0..=MAX_AGE).contains(&now.saturating_sub(*t)));
                }
                self.rows.insert(
                    row.tq_symbol.clone(),
                    Record {
                        tick,
                        received_at: now,
                        published,
                    },
                );
            }
            _ => {}
        }
    }
}

struct Stream {
    worker: Worker,
    catalog: Arc<Catalog>,
    requested: HashSet<String>,
    last_refresh: Instant,
    touched: Instant,
}

impl Stream {
    async fn close(self) {
        drop(self.worker.client);
        let mut task = self.worker.task;
        if timeout(Duration::from_secs(4), &mut task).await.is_err() {
            task.abort();
            let _ = task.await;
        }
    }
}

pub struct Replay {
    python: Option<PathBuf>,
    book: Arc<RwLock<Book>>,
    stream: Mutex<Option<Stream>>,
}

struct Reset(Arc<RwLock<Book>>);
impl Drop for Reset {
    fn drop(&mut self) {
        *self.0.write() = Book::default();
    }
}

impl Replay {
    pub fn new(python: Option<PathBuf>) -> Self {
        Self {
            python,
            book: Default::default(),
            stream: Mutex::new(None),
        }
    }

    pub fn enabled(&self) -> bool {
        self.python.is_some()
    }

    pub async fn close_if_idle(&self, force: bool) {
        let mut stream = self.stream.lock().await;
        if stream
            .as_ref()
            .is_some_and(|s| force || s.touched.elapsed() >= Duration::from_secs(120))
            && let Some(old) = stream.take()
        {
            old.close().await;
            *self.book.write() = Book::default();
        }
    }

    pub async fn quotes(
        &self,
        catalog: Arc<Catalog>,
        defaults: &Catalog,
        symbol: Option<String>,
    ) -> ApiResult<Value> {
        let python = self
            .python
            .as_ref()
            .ok_or_else(|| ApiError::unavailable("离线模式不可连接 7×24 回放"))?;
        let mut requested: Vec<&Contract> = defaults
            .rows
            .iter()
            .filter_map(|r| catalog.resolve(&r.symbol))
            .filter(|row| row.option.is_none())
            .collect();
        let selected = if let Some(name) = symbol {
            let row = catalog
                .resolve(name.trim())
                .ok_or_else(ApiError::unknown_contract)?;
            if row.option.is_some() {
                return Err(ApiError::invalid(
                    "unsupported_contract_type",
                    "7×24 回放仅提供期货行情",
                ));
            }
            if !requested.iter().any(|r| r.tq_symbol == row.tq_symbol) {
                requested.push(row);
            }
            Some(row.symbol.clone())
        } else {
            None
        };
        let wanted: HashSet<_> = requested
            .iter()
            .map(|r| r.instrument().to_owned())
            .collect();
        let mut guard = self.stream.lock().await;
        if guard.as_ref().is_some_and(|s| {
            s.worker.task.is_finished()
                || s.catalog.source != catalog.source
                || s.catalog.updated_at != catalog.updated_at
        }) && let Some(old) = guard.take()
        {
            old.close().await;
            *self.book.write() = Book::default();
        }
        if let Some(stream) = guard.as_mut() {
            stream.touched = Instant::now();
            if !wanted.is_subset(&stream.requested)
                || stream.last_refresh.elapsed() >= Duration::from_secs(1)
            {
                stream
                    .worker
                    .client
                    .call(json!({"instruments":wanted}), 4)
                    .await?;
                stream.requested.extend(wanted);
                stream.last_refresh = Instant::now();
            }
        } else {
            let book = Reset(self.book.clone());
            let meta = catalog.clone();
            let worker = transport::launch(
                python,
                transport::REPLAY,
                json!({"instruments":wanted}),
                move |event| {
                    let guard = &book;
                    guard.0.write().event(&meta, event, now_ms());
                },
            )
            .await
            .map_err(|_| ApiError::unavailable("无法启动 OpenCTP 7×24 行情适配器"))?;
            *guard = Some(Stream {
                worker,
                catalog: catalog.clone(),
                requested: wanted,
                last_refresh: Instant::now(),
                touched: Instant::now(),
            });
        }
        let now = now_ms();
        let mut book = self.book.write();
        let rows: Vec<_> = requested
            .iter()
            .filter_map(|row| {
                let rec = book.rows.get_mut(&row.tq_symbol)?;
                rec.tick.valid_for(row).then(|| rec.publish(row, now))
            })
            .collect();
        Ok(
            json!({"environment":ID,"connected":book.connected,"errorCode":book.error,
            "selected":selected,"quotes":rows,"serverTime":now}),
        )
    }

    pub fn order_quote(&self, row: &Contract, confirmed: i64, now: i64) -> ApiResult<Value> {
        let book = self.book.read();
        book.rows
            .get(&row.tq_symbol)
            .filter(|r| {
                book.connected
                    && r.fresh(now)
                    && r.tick.valid_for(row)
                    && r.published.contains(&confirmed)
                    && (0..=MAX_AGE).contains(&now.saturating_sub(confirmed))
            })
            .map(|r| r.payload(row, now))
            .ok_or_else(|| {
                ApiError::invalid(
                    "stale_replay",
                    "回放已中断、重置或报价过期，请刷新后重新确认",
                )
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        feed::Source,
        simulation::{Environment, orders::LimitOrder},
        tests::fixture,
        time::quote_time,
    };

    #[test]
    fn old_tick_is_tradeable_only_in_its_current_replay_cycle() {
        let (_dir, _, market) = fixture();
        let now = quote_time("2026-12-26 16:40:00").unwrap();
        let mut contract = market.defaults.resolve("fu2703").unwrap().clone();
        contract.price_tick = Some(1.);
        contract.trading_time_day = vec![["09:00:00".into(), "15:00:00".into()]];
        contract.upper_limit = Some(3700.);
        let catalog = Arc::new(Catalog::new(vec![contract.clone()], "cache", None).unwrap());
        *market.catalog.write() = catalog.clone();
        let event = |v, t| market.replay.book.write().event(&catalog, v, t);
        let publish = |t| {
            market
                .replay
                .book
                .write()
                .rows
                .get_mut(&contract.tq_symbol)
                .unwrap()
                .publish(&contract, t)
        };
        let tick = |stamp| {
            json!({"event":"tick","data":{"InstrumentID":"fu2703","TradingDay":"20261224",
           "ActionDay":"20261224","UpdateTime":stamp,"LastPrice":3500,"UpperLimitPrice":3600,"LowerLimitPrice":3200}})
        };
        event(json!({"event":"status","connected":true}), now);
        event(tick("14:59:55"), now);
        assert!(market.replay.order_quote(&contract, now, now).is_err());
        let quote = publish(now);
        assert_eq!(quote["receivedAt"], now);
        assert_eq!(quote["isStale"], false);
        assert!(quote["replayTime"].as_i64().unwrap() < now - 86_400_000);
        assert!(market.snapshot(Source::Auto, &contract, now).is_none());
        assert!(!market.connected(Source::Auto));
        let order = |time, price| {
            serde_json::from_value::<LimitOrder>(json!({"source":ID,"symbol":"fu2703",
            "clientId":"test-replay-order","generation":1,"price":price,"quoteTime":time,
            "side":"buy","offset":"open","volume":1}))
            .unwrap()
        };
        let check = |t, p| order(t, p).check_in(&market, now + 100, Environment::Replay);
        assert!(check(now, 3501).is_ok());
        assert!(check(now, 3650).is_err());
        assert!(check(now - 1, 3501).is_err());
        assert!(order(now, 3501).check(&market, now).is_err());
        assert!(
            market
                .replay
                .order_quote(&contract, now, now + 30_001)
                .is_err()
        );
        event(tick("14:59:56"), now + 10);
        assert!(check(now, 3501).is_ok());
        assert!(check(now + 10, 3501).is_err());
        let mut adjusted = tick("14:59:57");
        adjusted["data"]["UpperLimitPrice"] = json!(3700);
        event(adjusted, now + 20);
        assert!(check(now, 3501).is_err());
        publish(now + 20);
        assert!(check(now + 20, 3501).is_ok());
        event(tick("14:59:58"), now + 30);
        publish(now + 30);
        assert!(check(now, 3501).is_err());
        event(tick("09:00:01"), now + 50);
        assert!(check(now + 30, 3501).is_err());
        publish(now + 50);
        assert!(check(now, 3501).is_err());
        assert!(check(now + 50, 3501).is_ok());
        event(json!({"event":"status","connected":false}), now + 60);
        assert!(check(now + 50, 3501).is_err());
    }
}
