use crate::{
    bars::{Period, decode_bars},
    cache,
    catalog::{Catalog, CatalogCache},
    config::Config,
    feed::Source,
    market::Market,
    signals::{self, Selection},
    time::now_ms,
    transport::{self, Client},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{interval, sleep},
};

pub struct Providers {
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Providers {
    pub fn start(market: Arc<Market>, config: &Config) -> Self {
        let (stop, _) = watch::channel(false);
        let mut tasks = Vec::new();
        if config.offline {
            return Self { stop, tasks };
        }
        let sim = config.simnow.then(|| config.simnow_config());
        if config.baocheng {
            tasks.push(tokio::spawn(crate::baocheng::run(
                market.clone(),
                config.python.clone(),
                config.baocheng_dir.clone(),
                stop.subscribe(),
            )));
        }
        for (source, init) in [
            (Source::Ctp, config.ctp.clone()),
            (Source::SimNow, sim),
            (Source::Tq, config.tq.clone()),
        ] {
            let Some(init) = init else { continue };
            let driver = Driver {
                source,
                init,
                market: market.clone(),
                python: config.python.clone(),
                tq_dir: config.tq_dir.clone(),
            };
            tasks.push(tokio::spawn(driver.run(stop.subscribe())));
        }
        let tq_dir = config.tq_dir.clone();
        let sim_dir = config.sim_dir.clone();
        for source in [Source::Ctp, Source::SimNow, Source::Baocheng] {
            let market = market.clone();
            let mut stop = stop.subscribe();
            tasks.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _=stop.changed()=>break,
                        _=sleep(Duration::from_secs(1))=>market.retry_subscriptions(source).await,
                    }
                }
            }));
        }
        let mut shutdown = stop.subscribe();
        tasks.push(tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = sleep(Duration::from_secs(10)) => {}
                }
                market.replay.close_if_idle(false).await;
                let (market, tq, sim) = (market.clone(), tq_dir.clone(), sim_dir.clone());
                let _ = tokio::task::spawn_blocking(move || save(&market, &tq, &sim)).await;
            }
        }));
        Self { stop, tasks }
    }

    pub async fn close(self, market: Arc<Market>, config: &Config) {
        if config.offline {
            return;
        }
        market.stop_quote_subscriptions().await;
        let _ = self.stop.send(true);
        for task in self.tasks {
            let _ = task.await;
        }
        market.replay.close_if_idle(true).await;
        market.history.flush().await;
        save(&market, &config.tq_dir, &config.sim_dir);
    }
}

fn save(market: &Market, tq_dir: &Path, sim_dir: &Path) {
    let catalog = market.directory(Source::Tq);
    for (source, dir) in [(Source::Tq, tq_dir), (Source::SimNow, sim_dir)] {
        let quotes: BTreeMap<_, _> = {
            let feed = market.feeds[&source].read();
            feed.quotes
                .values()
                .filter_map(|item| {
                    let row = catalog.resolve(&item.instrument)?;
                    if !item.valid_for(row)
                        || source == Source::SimNow
                            && market.defaults.resolve(&row.symbol).is_none()
                    {
                        return None;
                    }
                    Some((row.symbol.clone(), item.clone()))
                })
                .collect()
        };
        if !quotes.is_empty() && cache::write_json(&dir.join("last_quotes.json"), &quotes).is_err()
        {
            eprintln!("{} 报价缓存写入失败", source.name());
        }
    }
    for monitor in market.monitors.values() {
        monitor.flush();
    }
}

struct Driver {
    market: Arc<Market>,
    source: Source,
    python: PathBuf,
    tq_dir: PathBuf,
    init: Value,
}

impl Driver {
    async fn run(mut self, mut stop: watch::Receiver<bool>) {
        let market = &self.market;
        let source = self.source;
        let feed = &market.feeds[&source];
        let program = if source == Source::Tq {
            self.init["defaults"] = json!(
                market
                    .defaults
                    .rows
                    .iter()
                    .map(|c| &c.tq_symbol)
                    .collect::<Vec<_>>()
            );
            transport::TQ
        } else {
            self.init["instruments"] = json!(
                market
                    .defaults
                    .rows
                    .iter()
                    .map(|c| c.instrument())
                    .collect::<Vec<_>>()
            );
            transport::CTP
        };
        let mut failures = 0u32;
        loop {
            if *stop.borrow() {
                break;
            }
            feed.write().set_status(false, "正在连接行情源");
            let events = market.clone();
            let dir = self.tq_dir.clone();
            let worker = if source == Source::Tq {
                transport::launch_tq_rust(self.init.clone(), move |data| {
                    tq_event(&events, &dir, data);
                })
                .await
            } else {
                transport::launch(&self.python, program, self.init.clone(), move |data| {
                    ctp_event(&events, source, data);
                })
                .await
            };
            let Ok(transport::Worker { client, mut task }) = worker else {
                feed.write()
                    .set_status(false, "无法启动 SDK，请检查 SDK_PYTHON 和供应商依赖");
                return;
            };
            market.clients.write().insert(source, client.clone());
            let watcher = async {
                if source == Source::Tq {
                    refresh_windows(market, &client).await;
                }
                std::future::pending::<()>().await
            };
            let stopped = tokio::select! {
                _ = stop.changed() => true,
                _ = &mut task => false,
                _ = watcher => unreachable!(),
            };
            market.clients.write().remove(&source);
            drop(client);
            if stopped {
                let _ = task.await;
                return;
            }
            let retry = {
                let state = feed.read();
                if state.connected {
                    failures = 0;
                }
                state.connected || (source == Source::Tq && !state.auth_failed)
            };
            market.monitors[&source].reset();
            if !retry {
                if !feed.read().message.contains("失败") {
                    feed.write()
                        .set_status(false, "SDK 连接失败，请检查依赖与行情配置");
                }
                return;
            }
            let delay = (2u64 << failures.min(5)).min(60);
            failures = failures.saturating_add(1);
            feed.write().set_status(
                false,
                &format!("SDK 连接中断，{delay} 秒后第 {failures} 次重连"),
            );
            tokio::select! {
                _ = stop.changed() => return,
                _ = sleep(Duration::from_secs(delay)) => {}
            }
        }
    }
}

async fn refresh_windows(market: &Market, client: &Client) {
    let mut timer = interval(Duration::from_millis(500));
    let mut last = Selection::new();
    let mut snapshot = None;
    loop {
        timer.tick().await;
        if !market.connected(Source::Tq) {
            continue;
        }
        let active = market.monitors[&Source::Tq].renew(&Selection::new());
        let catalog = market.directory(Source::Tq);
        if last == active && (active.is_empty() || snapshot == catalog.updated_at) {
            continue;
        }
        let keys = signals::watch_keys(catalog.rows.iter(), &active);
        if client
            .call(json!({"op":"watch","keys":keys}), 40)
            .await
            .is_ok()
        {
            last = active;
            snapshot = catalog.updated_at;
        }
    }
}

pub(crate) fn tq_event(market: &Market, dir: &Path, mut data: Value) {
    let feed = &market.feeds[&Source::Tq];
    match data["event"].as_str().unwrap_or_default() {
        "catalog" => {
            let Ok(symbols) = serde_json::from_value(data["symbols"].take()) else {
                return;
            };
            let Ok(details) = serde_json::from_value(data["details"].take()) else {
                return;
            };
            let Ok(futures) = Catalog::from_sdk(&market.defaults, symbols, details) else {
                return;
            };
            let mut current = market.catalog.write();
            let options = current
                .rows
                .iter()
                .filter(|row| row.option.is_some())
                .cloned()
                .collect();
            let Ok(catalog) = futures.with_options(options) else {
                return;
            };
            *current = Arc::new(catalog);
            drop(current);
            if let Some(updated_at) = futures.updated_at.filter(|_| futures.source == "tqsdk") {
                save_catalog(
                    dir.join("contracts.json"),
                    CatalogCache {
                        contracts: futures.rows,
                        updated_at,
                    },
                );
            }
        }
        "options_catalog" => {
            let Ok(symbols) = serde_json::from_value(data["symbols"].take()) else {
                return;
            };
            let Ok(details) = serde_json::from_value(data["details"].take()) else {
                return;
            };
            let Ok(contracts) = Catalog::from_sdk_options(symbols, details) else {
                return;
            };
            let mut current = market.catalog.write();
            let Ok(catalog) = current.with_options(contracts.clone()) else {
                return;
            };
            *current = Arc::new(catalog);
            drop(current);
            save_catalog(
                dir.join("options.json"),
                CatalogCache {
                    contracts,
                    updated_at: now_ms(),
                },
            );
        }
        "calendar" => {
            if let Ok(days) = serde_json::from_value::<Vec<String>>(data["dates"].take()) {
                market.history.calendar.write().extend(&days);
            }
        }
        "status" => {
            let online = data["connected"] == true;
            if !online {
                market.monitors[&Source::Tq].reset();
            }
            let mut feed = feed.write();
            feed.auth_failed = matches!(
                data["reason"].as_str(),
                Some("authentication" | "market_permission" | "history_permission")
            );
            let message = if online {
                "天勤行情订阅已建立"
            } else if feed.auth_failed {
                "天勤认证或权限检查失败，请核对账号配置后重启"
            } else {
                "天勤连接失败，请检查网络与账号权限"
            };
            feed.set_status(online, message);
        }
        "quotes" => {
            let catalog = market.directory(Source::Tq);
            let Some(rows) = data["data"].as_object() else {
                return;
            };
            let mut feed = feed.write();
            for (symbol, quote) in rows {
                if let Some(row) = catalog.resolve(symbol) {
                    feed.tq_quote(row, quote);
                }
            }
            drop(feed);
            market.quote_updates.notify_waiters();
        }
        "window" => {
            let catalog = market.directory(Source::Tq);
            let Some(row) = data["symbol"].as_str().and_then(|s| catalog.resolve(s)) else {
                return;
            };
            if row.option.is_some() {
                return;
            }
            let Ok(floor) = row.delivery_floor() else {
                return;
            };
            let Some(period) = Period::ALL
                .into_iter()
                .find(|p| data["seconds"] == p.seconds())
            else {
                return;
            };
            let Some(rows) = data["rows"].as_array() else {
                return;
            };
            let window = decode_bars(rows, floor, &market.history.calendar.read(), true);
            market.monitors[&Source::Tq].scan(row, period, &window.bars, now_ms());
        }
        _ => {}
    }
}

fn save_catalog(file: PathBuf, catalog: CatalogCache) {
    tokio::task::spawn_blocking(move || {
        if cache::write_json(&file, &catalog).is_err() {
            eprintln!("合约目录写入失败 {}", file.display());
        }
    });
}

pub(crate) fn ctp_event(market: &Market, source: Source, data: Value) {
    let catalog = market.directory(source);
    let mut feed = market.feeds[&source].write();
    match data["event"].as_str().unwrap_or_default() {
        "error" => {
            if let Some(code) = data["code"].as_i64() {
                eprintln!("{} 行情适配器报错（{code}）", source.name());
            }
        }
        "subscription" if feed.connected => {
            let Some(id) = data["instrument"].as_str().filter(|s| !s.is_empty()) else {
                return;
            };
            if let Some(contract) = catalog.resolve(id).filter(|row| row.option.is_none()) {
                feed.subscription(contract, data["ok"] == true);
            }
        }
        "status" => {
            if data["connected"] == true {
                feed.set_status(true, "CTP 行情已登录");
                for row in &market.defaults.rows {
                    feed.schedule(&row.tq_symbol);
                }
                for symbol in feed.requested.clone() {
                    feed.schedule(&symbol);
                }
            } else {
                let code = data["code"].as_i64().unwrap_or_default();
                feed.set_status(false, &format!("行情连接中断或登录失败（{code}）"));
                market.monitors[&source].reset();
            }
        }
        "tick" if feed.connected => {
            let raw = &data["data"];
            let Some(id) = raw["InstrumentID"].as_str() else {
                return;
            };
            let exchange = raw["ExchangeID"].as_str().unwrap_or("");
            let row = if exchange.is_empty() {
                catalog.resolve(id)
            } else {
                catalog.resolve(&format!("{exchange}.{id}"))
            };
            if let Some(row) = row.filter(|row| row.option.is_none()) {
                if !feed.subscriptions.contains(&row.tq_symbol) {
                    feed.subscription(row, true);
                }
                feed.tick(row, raw, source == Source::SimNow, now_ms());
                drop(feed);
                market.quote_updates.notify_waiters();
            }
        }
        _ => {}
    }
}
