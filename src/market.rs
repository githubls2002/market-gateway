use crate::{
    baocheng,
    bars::Period,
    cache::{self, Key},
    catalog::{Catalog, Contract},
    config::{Config, SIMNOW_FRONTS},
    error::{ApiError, ApiResult},
    feed::{Feed, Source},
    history::{History, Query},
    quotes::{self, Snapshot, Trade},
    signals::{Monitor, Selection, WINDOW},
    time::now_ms,
    transport::Client,
};
use anyhow::Result;
use axum::http::StatusCode;
use indexmap::IndexSet;
use parking_lot::{Mutex, RwLock};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::Notify, task::JoinHandle, time};

const AUTO_QUOTE_WAIT: Duration = Duration::from_millis(300);
const MAX_QUOTE_QUEUE: usize = 1024;
const QUOTE_BATCH: usize = 100;

#[derive(Default)]
struct QuoteSubscriptions {
    sources: HashMap<Source, QuoteQueue>,
    stopping: bool,
}

#[derive(Default)]
struct QuoteQueue {
    pending: IndexSet<String>,
    active: HashSet<String>,
    task: Option<JoinHandle<()>>,
}

#[derive(PartialEq)]
struct Confirmation {
    provider: Source,
    epoch: u64,
    stamp: i64,
    day: String,
    upper: f64,
    lower: f64,
}

pub struct Market {
    confirmations: parking_lot::Mutex<HashMap<(Source, String), VecDeque<Confirmation>>>,
    pub(crate) action_file: std::path::PathBuf,
    pub replay: crate::replay::Replay,
    pub defaults: Arc<Catalog>,
    pub catalog: RwLock<Arc<Catalog>>,
    pub feeds: HashMap<Source, RwLock<Feed>>,
    pub monitors: HashMap<Source, Arc<Monitor>>,
    pub history: History,
    pub clients: RwLock<HashMap<Source, Client>>,
    quote_subscriptions: Mutex<QuoteSubscriptions>,
    pub(crate) quote_updates: Notify,
}

impl Market {
    pub fn open(config: &Config) -> Result<Self> {
        let defaults = Arc::new(Catalog::configured()?);
        let catalog = Catalog::cached(&config.tq_dir)
            .map(Arc::new)
            .unwrap_or_else(|| defaults.clone());
        let catalog = Catalog::cached_options(&config.tq_dir)
            .and_then(|cached| catalog.with_options(cached.contracts).ok())
            .map_or(catalog, Arc::new);
        let mut feeds = HashMap::new();
        let mut monitors = HashMap::new();
        for (source, dir) in [
            (Source::Tq, &config.tq_dir),
            (Source::SimNow, &config.sim_dir),
            (Source::Ctp, &config.ctp_dir),
            (Source::Baocheng, &config.baocheng_dir),
        ] {
            let mut feed = Feed::default();
            let message = if config.offline {
                "离线模式，使用本机缓存"
            } else {
                match source {
                    Source::Tq if config.tq.is_none() => "缺少 TQ_USERNAME 或 TQ_PASSWORD",
                    Source::Ctp if config.ctp.is_none() => "缺少 CTP 行情前置或行情账号参数",
                    Source::SimNow if !config.simnow => "SimNow 行情已关闭",
                    Source::Baocheng if !config.baocheng => "宝城期货行情已关闭",
                    _ => "等待行情连接",
                }
            };
            feed.set_status(false, message);
            if matches!(source, Source::Tq | Source::SimNow) {
                for snapshot in cache::load_quotes(dir, &catalog, source == Source::SimNow) {
                    feed.update(snapshot);
                }
            }
            if source == Source::Tq {
                for row in defaults
                    .rows
                    .iter()
                    .filter_map(|r| catalog.resolve(&r.symbol))
                {
                    if let Ok(key) = Key::new(row, Period::Minute1)
                        && let Ok(bars) = key.load(dir)
                    {
                        recover(&mut feed, row, &bars);
                    }
                }
            }
            feeds.insert(source, RwLock::new(feed));
            monitors.insert(source, Arc::new(Monitor::new(source, dir)));
        }
        Ok(Self {
            confirmations: Default::default(),
            action_file: config.sim_dir.with_file_name("openctp-actions.sqlite3"),
            replay: crate::replay::Replay::new((!config.offline).then(|| config.python.clone())),
            defaults,
            catalog: RwLock::new(catalog),
            feeds,
            monitors,
            clients: RwLock::default(),
            history: History::new(config.tq_dir.clone()),
            quote_subscriptions: Mutex::default(),
            quote_updates: Notify::new(),
        })
    }

    pub fn directory(&self, source: Source) -> Arc<Catalog> {
        if source == Source::Ctp {
            self.defaults.clone()
        } else {
            self.catalog.read().clone()
        }
    }

    pub fn connected(&self, source: Source) -> bool {
        if source == Source::Auto {
            Source::PROVIDERS
                .iter()
                .any(|s| self.feeds[s].read().connected)
        } else {
            self.feeds[&source].read().connected
        }
    }

    pub fn status(&self, source: Source) -> Value {
        if source == Source::Auto {
            let mut providers = json!({});
            let mut online = Vec::new();
            let mut history = false;
            for item in Source::PROVIDERS {
                let status = self.status(item);
                if status["connected"] == true {
                    online.push(item.name());
                    history |= status["supportsHistory"] == true;
                }
                providers[item.name()] = status;
            }
            return json!({
                "source":"auto","connected":!online.is_empty(),
                "message":format!("自动组合行情，在线 {}/{} 个来源",online.len(),Source::PROVIDERS.len()),
                "onlineSources":online,"sources":providers,
                "supportsQuotes":true,"supportsCandles":true,"supportsHistory":true,
                "supportsDepth":true,"supportsTrades":true,"supportsSignals":true,"supportsContracts":true,
                "supportsOptions":true,"optionCount":providers["tqsdk"]["optionCount"],
                "availableDepth":!online.is_empty(),"availableHistory":history,
            });
        }
        let supports_history =
            source == Source::Tq || (source == Source::SimNow && self.connected(Source::Tq));
        let catalog = self.directory(source);
        let option_count = catalog.option_count();
        let feed = self.feeds[&source].read();
        let mut status = json!({
            "source":source.name(), "connected":feed.connected,"updatedAt":feed.updated_at,
            "message":feed.message, "supportsQuotes":true,"supportsCandles":true,
            "supportsHistory":supports_history, "historySource":supports_history.then_some("tqsdk"),
            "supportsDepth":true,"supportsTrades":true,"supportsSignals":true,"supportsContracts":true,
            "supportsOptions":source.supports_options(),
            "optionCount":if source.supports_options() { option_count } else { 0 },
            "contractCount":catalog.rows.len() - option_count,
            "catalogSource":catalog.source,"catalogUpdatedAt":catalog.updated_at,
        });
        if source == Source::Tq {
            status["recentLimit"] = json!(10000);
            status["rangeDownload"] = json!(*self.history.range_access.read());
        } else if matches!(source, Source::SimNow | Source::Baocheng) {
            let (count, failed) = (feed.confirmed.len(), feed.failed.len());
            status["subscribed"] = json!(count);
            status["rejected"] = json!(failed);
            status["quoteCount"] = json!(feed.quotes.len());
            let title = if source == Source::Baocheng {
                status["brokerId"] = json!("0001");
                status["fronts"] = json!(baocheng::FRONTS.map(|f| f.address));
                status["routes"] = json!(baocheng::FRONTS);
                status["activeFront"] = json!(feed.front.filter(|_| feed.connected));
                status["readOnly"] = json!(true);
                let now = now_ms();
                let count = feed
                    .quotes
                    .values()
                    .filter(|q| q.has_five_levels(feed.connected, now))
                    .count();
                status["fiveLevelCount"] = json!(count);
                format!(
                    "宝城期货 · {}，五档 {count} 个合约，",
                    feed.front.map_or("行情", |f| f.line)
                )
            } else {
                status["fronts"] = json!(SIMNOW_FRONTS);
                "SimNow ".into()
            };
            if feed.connected {
                let mut msg = format!("{title}已订阅 {count} 个合约");
                if failed > 0 {
                    msg.push_str(&format!("，{failed} 个未订阅成功"));
                }
                status["message"] = json!(msg);
            }
        }
        status
    }

    pub fn health(&self) -> Value {
        let combined = self.status(Source::Auto);
        let sources = Source::PROVIDERS.map(|s| &combined["sources"][s.name()]);
        json!({"service":"futures-market-gateway","version":env!("CARGO_PKG_VERSION"),"runtime":"rust",
        "simulation":"openctp-sim","ready":combined["connected"],"sources":sources,"combined":combined,
        "environments":[
         {"id":"openctp-sim","label":"盘中仿真","market":"realtime","enabled":self.replay.enabled()},
         {"id":"openctp-724","label":"7×24 回放","market":"replay","enabled":self.replay.enabled()},
         {"id":"live","label":"实盘","enabled":false}
        ]})
    }

    fn client(&self, source: Source) -> Option<Client> {
        if !self.connected(source) {
            return None;
        }
        self.clients.read().get(&source).cloned()
    }

    fn queue_quote_subscriptions(self: &Arc<Self>, source: Source, rows: &[&Contract]) -> bool {
        let mut subscriptions = self.quote_subscriptions.lock();
        if subscriptions.stopping {
            return false;
        }
        let queue = subscriptions.sources.entry(source).or_default();
        let mut feed = self.feeds[&source].write();
        let mut waiting = false;
        for row in rows {
            if row.option.is_some() && !source.supports_options() {
                continue;
            }
            let symbol = &row.tq_symbol;
            if matches!(source, Source::Baocheng | Source::SimNow) {
                feed.requested.insert(symbol.clone());
            }
            if !feed.connected || feed.subscriptions.contains(symbol) {
                continue;
            }
            if queue.active.contains(symbol) || queue.pending.contains(symbol) {
                waiting = true;
            } else if queue.pending.len() < MAX_QUOTE_QUEUE {
                queue.pending.insert(symbol.clone());
                waiting = true;
            }
        }
        if queue.task.is_none() && !queue.pending.is_empty() {
            let market = self.clone();
            queue.task = Some(tokio::spawn(market.subscribe_queued_quotes(source)));
        }
        waiting
    }

    async fn subscribe_queued_quotes(self: Arc<Self>, source: Source) {
        loop {
            let symbols = {
                let mut subscriptions = self.quote_subscriptions.lock();
                let queue = subscriptions.sources.get_mut(&source).unwrap();
                queue.active.clear();
                if queue.pending.is_empty() {
                    queue.task = None;
                    return;
                }
                let count = queue.pending.len().min(QUOTE_BATCH);
                let symbols = queue.pending.drain(..count).collect::<Vec<_>>();
                queue.active.extend(symbols.iter().cloned());
                symbols
            };
            let catalog = self.directory(source);
            let rows = symbols
                .iter()
                .filter_map(|symbol| catalog.resolve(symbol))
                .collect::<Vec<_>>();
            let _ = self.ensure(source, &rows).await;
        }
    }

    pub(crate) async fn stop_quote_subscriptions(&self) {
        let tasks = {
            let mut subscriptions = self.quote_subscriptions.lock();
            subscriptions.stopping = true;
            subscriptions
                .sources
                .values_mut()
                .filter_map(|queue| queue.task.take())
                .collect::<Vec<_>>()
        };
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }

    fn has_fresh_quote(&self, rows: &[&Contract]) -> bool {
        let now = now_ms();
        Source::PROVIDERS.into_iter().any(|source| {
            let feed = self.feeds[&source].read();
            rows.iter().any(|row| {
                (row.option.is_none() || source.supports_options())
                    && feed.quotes.get(&row.tq_symbol).is_some_and(|quote| {
                        quote.valid_for(row) && !quote.stale(feed.connected, now)
                    })
            })
        })
    }

    async fn ensure(&self, source: Source, rows: &[&Contract]) -> ApiResult<()> {
        if matches!(source, Source::Baocheng | Source::SimNow) {
            self.feeds[&source]
                .write()
                .requested
                .extend(rows.iter().map(|row| row.tq_symbol.clone()));
        }
        let Some(client) = self.client(source) else {
            return Ok(());
        };
        let (missing, epoch) = {
            let mut feed = self.feeds[&source].write();
            let missing: Vec<_> = rows
                .iter()
                .copied()
                .filter(|row| {
                    if source == Source::Tq {
                        !feed.subscriptions.contains(&row.tq_symbol)
                    } else {
                        feed.schedule(&row.tq_symbol)
                    }
                })
                .collect();
            (missing, feed.epoch)
        };
        if missing.is_empty() {
            return Ok(());
        }
        if source == Source::Tq {
            let symbols: Vec<_> = missing.iter().map(|r| &r.tq_symbol).collect();
            client
                .call(json!({"op":"quotes","symbols":symbols}), 40)
                .await?;
        } else {
            let names: Vec<_> = missing.iter().map(|r| r.instrument()).collect();
            if let Err(error) = client
                .call(json!({"op":"subscribe","instruments":names}), 5)
                .await
            {
                let mut feed = self.feeds[&source].write();
                if feed.epoch == epoch {
                    for row in missing {
                        if !feed.subscriptions.contains(&row.tq_symbol) {
                            feed.subscription(row, false);
                        }
                    }
                }
                return Err(error);
            }
        }
        Ok(())
    }

    pub(crate) async fn retry_subscriptions(&self, source: Source) {
        let due = self.feeds[&source].read().due();
        if due.is_empty() {
            return;
        }
        let catalog = self.directory(source);
        let rows = due
            .iter()
            .filter_map(|symbol| catalog.resolve(symbol))
            .collect::<Vec<_>>();
        let _ = self.ensure(source, &rows).await;
    }

    pub fn snapshot(&self, source: Source, row: &Contract, now: i64) -> Option<Value> {
        if row.option.is_some() && !source.supports_options() {
            return None;
        }
        if source == Source::Auto {
            let options = Source::PROVIDERS
                .into_iter()
                .filter_map(|s| Some((s.name(), self.snapshot(s, row, now)?)))
                .collect();
            return quotes::merge(options);
        }
        let feed = self.feeds[&source].read();
        let quote = feed.quotes.get(&row.tq_symbol)?;
        if !quote.valid_for(row) {
            return None;
        }
        let mut result = quote.payload(row, feed.connected, now);
        result["feedEpoch"] = json!(feed.epoch);
        if source == Source::Tq && result["tradingDay"].is_null() {
            result["tradingDay"] = json!(self.history.calendar.read().quote_day(quote.updated_at));
        }
        Some(result)
    }

    fn confirmation(source: Source, q: &Value) -> Option<Confirmation> {
        if q["isStale"] != false {
            return None;
        }
        let provider = if source == Source::Auto {
            Source::parse(q["quoteSource"].as_str()?)?
        } else {
            source
        };
        let day = q["tradingDay"].as_str()?.replace('-', "");
        chrono::NaiveDate::parse_from_str(&day, "%Y%m%d").ok()?;
        let upper = quotes::price(q["upperLimit"].as_f64())?;
        let lower = quotes::price(q["lowerLimit"].as_f64())?;
        if upper <= lower {
            return None;
        }
        Some(Confirmation {
            provider,
            epoch: q["feedEpoch"].as_u64()?,
            stamp: q["updatedAt"].as_i64()?,
            day,
            upper,
            lower,
        })
    }

    // Remember only quotes actually returned by this endpoint. Cache recovery
    // and unsolicited SDK ticks are not confirmations from a trading client.
    pub(crate) fn publish_quote(&self, source: Source, row: &Contract, now: i64) -> Option<Value> {
        let q = self.snapshot(source, row, now)?;
        if row.option.is_none()
            && matches!(source, Source::Auto | Source::Tq | Source::SimNow)
            && let Some(c) = Self::confirmation(source, &q)
            && (-5000..=30000).contains(&now.saturating_sub(c.stamp))
        {
            let mut receipts = self.confirmations.lock();
            let list = receipts.entry((source, row.tq_symbol.clone())).or_default();
            list.retain(|r| {
                (-5000..=30000).contains(&now.saturating_sub(r.stamp)) && r.stamp != c.stamp
            });
            list.push_back(c);
            if list.len() > 256 {
                list.pop_front();
            }
        }
        Some(q)
    }

    pub(crate) fn order_quote(
        &self,
        source: Source,
        row: &Contract,
        stamp: i64,
        now: i64,
    ) -> ApiResult<(f64, f64, String)> {
        let stale = || {
            ApiError::new(
                StatusCode::CONFLICT,
                "stale_quote",
                "报价未确认、已断线或交易日与涨跌停价格不完整，请刷新后确认",
            )
        };
        let q = self.snapshot(source, row, now).ok_or_else(stale)?;
        let latest = Self::confirmation(source, &q).ok_or_else(stale)?;
        let receipts = self.confirmations.lock();
        let c = receipts
            .get(&(source, row.tq_symbol.clone()))
            .and_then(|list| list.iter().find(|r| r.stamp == stamp))
            .ok_or_else(stale)?;
        let feed = self.feeds[&c.provider].read();
        if !feed.connected
            || feed.epoch != c.epoch
            || latest.provider != c.provider
            || latest.epoch != c.epoch
            || latest.stamp < c.stamp
            || latest.day != c.day
            || latest.upper != c.upper
            || latest.lower != c.lower
            || !(-5000..=30000).contains(&now.saturating_sub(stamp))
            || !(-5000..=30000).contains(&now.saturating_sub(latest.stamp))
        {
            return Err(stale());
        }
        Ok((latest.upper, latest.lower, latest.day))
    }

    pub async fn quotes(
        self: &Arc<Self>,
        source: Source,
        requested: Option<Vec<String>>,
    ) -> ApiResult<Vec<Value>> {
        let catalog = self.directory(source);
        let mut seen = HashSet::new();
        let names = requested.as_ref().map_or_else(
            || {
                self.defaults
                    .rows
                    .iter()
                    .map(|r| r.symbol.as_str())
                    .collect::<Vec<_>>()
            },
            |list| list.iter().map(String::as_str).collect(),
        );
        let rows: Vec<_> = names
            .into_iter()
            .filter_map(|name| catalog.resolve(name))
            .filter(|row| row.option.is_none() || source.supports_options())
            .filter(|r| seen.insert(&r.tq_symbol))
            .collect();
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        if source == Source::Auto {
            let mut waiting = false;
            for provider in [Source::Tq, Source::Baocheng, Source::SimNow] {
                waiting |= self.queue_quote_subscriptions(provider, &rows);
            }
            if waiting {
                let _ = time::timeout(AUTO_QUOTE_WAIT, async {
                    loop {
                        let update = self.quote_updates.notified();
                        if self.has_fresh_quote(&rows) {
                            break;
                        }
                        update.await;
                    }
                })
                .await;
            }
        } else if matches!(source, Source::Tq | Source::SimNow | Source::Baocheng) {
            self.ensure(source, &rows).await?;
        }
        let now = now_ms();
        let result: Vec<_> = rows
            .iter()
            .filter_map(|r| self.publish_quote(source, r, now))
            .collect();
        if requested.is_some()
            && result.is_empty()
            && source == Source::Tq
            && !self.connected(Source::Tq)
        {
            return Err(ApiError::unavailable(
                &self.feeds[&Source::Tq].read().message,
            ));
        }
        Ok(result)
    }

    async fn tq_trades(&self, row: &Contract, limit: usize) -> ApiResult<Vec<Trade>> {
        let client = self
            .client(Source::Tq)
            .ok_or_else(|| ApiError::unavailable("天勤行情未连接"))?;
        let floor = row.delivery_floor()?;
        let data = client
            .call(json!({"op":"ticks","symbol":row.tq_symbol}), 40)
            .await?;
        let rows = data.as_array().ok_or_else(ApiError::provider)?;
        Ok(quotes::tick_trades(
            rows,
            &self.history.calendar.read(),
            floor,
            limit,
        ))
    }

    pub async fn trades(
        &self,
        source: Source,
        symbol: &str,
        limit: usize,
    ) -> ApiResult<Vec<Trade>> {
        let catalog = self.directory(source);
        let row = catalog
            .resolve(symbol)
            .filter(|row| row.option.is_none() || source.supports_options())
            .ok_or_else(ApiError::unknown_contract)?;
        if row.option.is_some() {
            let mut trades = self.tq_trades(row, limit).await?;
            if source == Source::Auto {
                for trade in &mut trades {
                    trade.source = Some(Source::Tq.name());
                }
            }
            return Ok(trades);
        }
        let recent = |s| {
            self.feeds[&s]
                .read()
                .streams
                .get(&row.tq_symbol)
                .map(|stream| stream.recent_trades(limit))
                .unwrap_or_default()
        };
        match source {
            Source::Tq => self.tq_trades(row, limit).await,
            Source::SimNow | Source::Baocheng => {
                self.ensure(source, &[row]).await?;
                Ok(recent(source))
            }
            Source::Ctp => Ok(recent(source)),
            Source::Auto => {
                let rows = [row];
                let (tq, _, _) = tokio::join!(
                    self.tq_trades(row, limit),
                    self.ensure(Source::Baocheng, &rows),
                    self.ensure(Source::SimNow, &rows)
                );
                let mut candidates = vec![(Source::Tq, tq.unwrap_or_default())];
                for src in [Source::SimNow, Source::Ctp, Source::Baocheng] {
                    if self.connected(src) {
                        candidates.push((src, recent(src)));
                    }
                }
                let (src, mut result) = candidates
                    .into_iter()
                    .max_by_key(|(_, items)| items.first().map(|t| t.time))
                    .unwrap();
                for trade in &mut result {
                    trade.source = Some(src.name());
                }
                Ok(result)
            }
        }
    }

    fn live_bars(&self, source: Source, row: &Contract, query: Query) -> Value {
        let mut bars = self.feeds[&source]
            .read()
            .streams
            .get(&row.tq_symbol)
            .map(|s| {
                let all = s.bars(
                    query.period,
                    if query.bounded() {
                        5000
                    } else {
                        query.limit + 1
                    },
                );
                let selected = crate::bars::between(&all, query.start, query.end);
                selected[selected.len().saturating_sub(query.limit + 1)..].to_vec()
            })
            .unwrap_or_default();
        let more = bars.len() > query.limit;
        if more {
            bars.remove(0);
        }
        let mut result = json!({"candles":bars, "count":bars.len(), "source":source.name(),
            "hasMore":more,"nextEnd":more.then(||bars[0].time-1),"coverage":"liveOnly","complete":false});
        if source == Source::SimNow {
            result["warnings"] = json!(["天勤历史暂不可用，显示本次 SimNow 连接后聚合的 K 线"]);
        }
        result
    }

    pub async fn candles(&self, source: Source, symbol: &str, query: Query) -> ApiResult<Value> {
        query.validate()?;
        let catalog = self.directory(source);
        let row = catalog
            .resolve(symbol)
            .filter(|row| row.option.is_none() || source.supports_options())
            .ok_or_else(|| {
                if source == Source::Tq && !self.connected(Source::Tq) {
                    ApiError::unavailable("天勤行情未连接")
                } else {
                    ApiError::unknown_contract()
                }
            })?;
        if source == Source::Tq || row.option.is_some() {
            let tq = self.client(Source::Tq);
            return self.history.page(tq.as_ref(), row, query).await;
        }
        if matches!(source, Source::Ctp | Source::Baocheng) {
            if source == Source::Baocheng {
                self.ensure(source, &[row]).await?;
            }
            return Ok(self.live_bars(source, row, query));
        }
        if source == Source::Auto && !query.bounded() {
            let rows = [row];
            let _ = tokio::join!(
                self.ensure(Source::Baocheng, &rows),
                self.ensure(Source::SimNow, &rows)
            );
        } else if source == Source::SimNow {
            let _ = self.ensure(Source::SimNow, &[row]).await;
        }
        let tq = self.client(Source::Tq);
        let fetch = || self.history.page(tq.as_ref(), row, query);
        // Bounded history must never fall through to another provider that
        // ignores dates. A whole page always comes from a single source.
        if query.bounded() {
            let page = fetch().await;
            if page.as_ref().is_ok_and(|p| p["count"] != 0) {
                return page;
            }
            for provider in [Source::Baocheng, Source::SimNow, Source::Ctp] {
                if source == Source::Auto || source == provider {
                    let mut result = self.live_bars(provider, row, query);
                    if result["count"] != 0 {
                        result["warnings"] = json!(["天勤区间数据不可用，仅显示本机收到的行情"]);
                        return Ok(result);
                    }
                }
            }
            return page;
        }
        let mut failure = None;
        if tq.is_some() {
            match fetch().await {
                Ok(page) if page["count"] != 0 => return Ok(page),
                Err(error) => failure = Some(error),
                _ => {}
            }
        }
        if source == Source::SimNow {
            return Ok(self.live_bars(source, row, query));
        }
        for provider in [Source::Baocheng, Source::SimNow, Source::Ctp] {
            if self.connected(provider) {
                let result = self.live_bars(provider, row, query);
                if result["count"] != 0 {
                    return Ok(result);
                }
            }
        }
        if tq.is_none() {
            return fetch().await;
        }
        Err(failure.unwrap_or_else(|| ApiError::unavailable("当前没有行情源提供所需 K 线")))
    }

    pub async fn signals(
        &self,
        source: Source,
        selected: Selection,
        after: Option<i64>,
    ) -> ApiResult<Value> {
        let chosen = if source == Source::Auto {
            [Source::Tq, Source::Baocheng, Source::SimNow, Source::Ctp]
                .into_iter()
                .find(|s| self.connected(*s))
                .ok_or_else(|| ApiError::unavailable("当前没有在线行情源可运行策略"))?
        } else {
            source
        };
        let catalog = self.directory(chosen);
        let monitor = &self.monitors[&chosen];
        let active = monitor.renew(&selected);
        let mut symbols = Vec::new();
        let status = self.status(chosen);
        {
            let feed = self.feeds[&chosen].read();
            let periods: std::collections::BTreeSet<_> =
                active.iter().map(|s| s.period()).collect();
            let now = now_ms();
            for row in catalog.rows.iter().filter(|row| row.option.is_none()) {
                if matches!(chosen, Source::SimNow | Source::Baocheng)
                    && !feed.subscriptions.contains(&row.tq_symbol)
                    && self.defaults.resolve(&row.symbol).is_none()
                {
                    continue;
                }
                symbols.push(row.symbol.clone());
                if chosen != Source::Tq
                    && feed.connected
                    && !selected.is_empty()
                    && let Some(stream) = feed.streams.get(&row.tq_symbol)
                {
                    for &period in &periods {
                        monitor.scan(row, period, &stream.bars(period, WINDOW), now);
                    }
                }
            }
        }
        let mut page = monitor
            .page_scoped(selected, after, status, symbols, source == Source::Auto)
            .await?;
        if source == Source::Auto {
            page["source"] = json!(chosen.name());
        }
        Ok(page)
    }

    pub fn parse_source(source: &str) -> ApiResult<Source> {
        Source::parse(source)
            .ok_or_else(|| ApiError::plain(StatusCode::NOT_FOUND, "unknown market source"))
    }
}

fn recover(feed: &mut Feed, row: &Contract, bars: &[crate::bars::Bar]) {
    let Some(latest) = bars.last() else { return };
    if feed
        .quotes
        .get(&row.tq_symbol)
        .is_some_and(|q| q.updated_at >= latest.time)
    {
        return;
    }
    let previous_close = latest
        .trading_day
        .as_ref()
        .and_then(|day| {
            bars.iter()
                .rev()
                .find(|b| b.trading_day.as_ref().is_some_and(|prev| prev < day))
        })
        .map(|b| b.close);
    feed.update(Snapshot {
        instrument: row.tq_symbol.clone(),
        year: row.delivery_year,
        last_price: Some(latest.close),
        previous_close,
        updated_at: latest.time,
        is_stale: true,
        ..Snapshot::default()
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::fixture;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test(start_paused = true)]
    async fn auto_quotes_use_available_source_while_a_slow_subscription_continues() {
        let (_dir, _, market) = fixture();
        let row = market.defaults.resolve("fu2703").unwrap();
        let request = || Some(vec![row.symbol.clone()]);
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let stub = Client::async_stub({
            let started = started.clone();
            let release = release.clone();
            let calls = calls.clone();
            let canonical = row.tq_symbol.clone();
            move |command| {
                assert_eq!(command, json!({"op":"quotes","symbols":[canonical]}));
                calls.fetch_add(1, Ordering::SeqCst);
                started.notify_one();
                let release = release.clone();
                async move {
                    release.notified().await;
                    Ok(Value::Null)
                }
            }
        });
        market.clients.write().insert(Source::Tq, stub);
        market.feeds[&Source::Tq].write().set_status(true, "在线");
        {
            let mut fast = market.feeds[&Source::Baocheng].write();
            fast.set_status(true, "在线");
            fast.subscription(row, true);
            fast.update(Snapshot {
                instrument: row.tq_symbol.clone(),
                last_price: Some(3500.),
                updated_at: now_ms(),
                ..Snapshot::default()
            });
        }

        let began = time::Instant::now();
        let quotes = market.quotes(Source::Auto, request()).await.unwrap();
        assert_eq!(began.elapsed(), Duration::ZERO);
        assert_eq!(quotes[0]["quoteSource"], "baocheng");
        started.notified().await;
        for _ in 0..5 {
            let quotes = market.quotes(Source::Auto, request()).await.unwrap();
            assert_eq!(quotes[0]["lastPrice"], 3500.);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // A genuinely cold or stale request has one short wait, never the SDK's timeout.
        market.feeds[&Source::Baocheng]
            .write()
            .set_status(false, "离线");
        let began = time::Instant::now();
        let quotes = market.quotes(Source::Auto, request()).await.unwrap();
        assert!(
            (AUTO_QUOTE_WAIT..AUTO_QUOTE_WAIT + Duration::from_millis(2))
                .contains(&began.elapsed())
        );
        assert_eq!(quotes[0]["isStale"], true);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        release.notify_one();
        market.stop_quote_subscriptions().await;
    }
}
