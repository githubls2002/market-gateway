use crate::{
    bars::{Bar, Period},
    catalog::Contract,
    error::{ApiError, ApiResult},
    feed::Source,
    time::{clock_seconds, now_ms, weekday_fallback},
};
use axum::http::StatusCode;
use parking_lot::Mutex;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

pub const WINDOW: usize = 48;
const PAGE_SIZE: usize = 200;
const INITIAL_SIZE: usize = 2000;
const LEASE: Duration = Duration::from_secs(15);
const CONFIRM_DELAY: i64 = 5000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Strategy {
    PriceCross,
    VolumeBreakout,
    MaCross,
    Breakout20,
}

pub type Selection = BTreeSet<Strategy>;

impl Strategy {
    pub fn period(self) -> Period {
        match self {
            Self::PriceCross | Self::VolumeBreakout => Period::Minute1,
            Self::MaCross => Period::Minute5,
            Self::Breakout20 => Period::Daily,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::PriceCross => "priceCross",
            Self::VolumeBreakout => "volumeBreakout",
            Self::MaCross => "maCross",
            Self::Breakout20 => "breakout20",
        }
    }
}

pub fn parse(input: &str) -> ApiResult<Selection> {
    if input.chars().count() > 128 {
        return Err(ApiError::query());
    }
    input
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| match s {
            "priceCross" => Ok(Strategy::PriceCross),
            "volumeBreakout" => Ok(Strategy::VolumeBreakout),
            "maCross" => Ok(Strategy::MaCross),
            "breakout20" => Ok(Strategy::Breakout20),
            _ => Err(ApiError::invalid(
                "invalid_strategy",
                "支持的策略为 priceCross, volumeBreakout, maCross, breakout20",
            )),
        })
        .collect()
}

fn session_day(bar: &Bar) -> String {
    bar.trading_day
        .as_deref()
        .filter(|s| !s.is_empty())
        .map_or_else(|| weekday_fallback(bar.time), |s| s.replace('-', ""))
}

pub fn close_offset(row: &Contract, period: Period, source: Source) -> Option<i64> {
    if period != Period::Daily {
        return Some(period.seconds() * 1000);
    }
    if source == Source::Ctp
        && matches!(
            row.exchange_code.as_str(),
            "SHFE" | "DCE" | "CZCE" | "INE" | "GFEX"
        )
    {
        return Some(15 * 3_600_000);
    }
    row.trading_time_day
        .iter()
        .filter_map(|pair| clock_seconds(&pair[1]))
        .filter(|n| *n < 86_400)
        .max()
        .map(|n| i64::from(n) * 1000)
}

pub fn watch_keys<'a>(
    rows: impl Iterator<Item = &'a Contract>,
    selected: &Selection,
) -> Vec<Value> {
    let periods: BTreeSet<_> = selected.iter().map(|s| s.period()).collect();
    let mut instruments: Vec<_> = rows
        .filter(|r| r.option.is_none() && r.delivery_floor().is_ok())
        .collect();
    instruments.sort_by_key(|r| !r.is_favorite);
    let mut keys = Vec::with_capacity(periods.len() * instruments.len());
    for row in instruments {
        for &period in &periods {
            let close = close_offset(row, period, Source::Tq).map(|n| n + CONFIRM_DELAY);
            keys.push(json!([row.tq_symbol, period.seconds(), close]));
        }
    }
    keys
}

fn side(strategy: Strategy, window: &[Bar]) -> Option<&'static str> {
    let (bar, prior) = window.split_last()?;
    if prior.len() != 20 {
        return None;
    }
    match strategy {
        Strategy::VolumeBreakout | Strategy::Breakout20 => {
            if strategy == Strategy::VolumeBreakout {
                let total = prior.iter().map(|b| b.volume).sum::<f64>();
                if total <= 0. || bar.volume < 2. * (total / 20.) {
                    return None;
                }
            }
            if prior.iter().all(|b| bar.close > b.high) {
                return Some("long");
            }
            if prior.iter().all(|b| bar.close < b.low) {
                return Some("short");
            }
        }
        Strategy::PriceCross | Strategy::MaCross => {
            let average =
                |bars: &[Bar]| bars.iter().map(|b| b.close).sum::<f64>() / bars.len() as f64;
            let gap = |bars: &[Bar]| {
                let fast = if strategy == Strategy::PriceCross {
                    bars[19].close
                } else {
                    average(&bars[13..])
                };
                let diff = fast - average(bars);
                if diff.abs() <= 1e-8 { 0. } else { diff }
            };
            let (before, now) = (gap(prior), gap(&window[1..]));
            if before <= 0. && now > 0. {
                return Some("long");
            }
            if before >= 0. && now < 0. {
                return Some("short");
            }
        }
    }
    None
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Signal {
    id: String,
    symbol: String,
    exchange: String,
    name: String,
    strategy: Strategy,
    period: Period,
    bar_time: i64,
    time: i64,
    price: f64,
    side: String,
    live: bool,
}

#[derive(Default)]
struct State {
    leases: BTreeMap<Strategy, Instant>,
    marks: HashMap<(String, Strategy), (i64, bool)>,
    pending: Vec<Signal>,
}

impl State {
    fn expire(&mut self, now: Instant) {
        let before = self.leases.len();
        self.leases.retain(|_, until| *until > now);
        if before != self.leases.len() {
            self.marks
                .retain(|(_, strategy), _| self.leases.contains_key(strategy));
        }
    }

    fn update(
        &mut self,
        row: &Contract,
        strategy: Strategy,
        bars: &[Bar],
        now: i64,
        source: Source,
    ) {
        let offset = close_offset(row, strategy.period(), source);
        let mut bars = bars;
        if let Some(last) = bars.last() {
            if strategy.period() == Period::Minute1 {
                let day = session_day(last);
                if let Some(cut) = bars.iter().rposition(|bar| session_day(bar) != day) {
                    bars = &bars[cut + 1..];
                }
            }
            if let Some(n) = offset {
                let end = bars.partition_point(|b| b.time + n + CONFIRM_DELAY <= now);
                bars = &bars[..end];
            } else {
                bars = &bars[..bars.len() - 1];
            }
        }
        let key = (row.symbol.clone(), strategy);
        let previous = self.marks.get(&key).map(|(stamp, _)| *stamp);
        let stamp = bars.last().map_or(0, |b| b.time);
        if stamp != 0 && previous.is_some_and(|last| last > stamp) {
            return;
        }
        self.marks.insert(key, (stamp, bars.len() >= 21));
        if previous == Some(stamp) || bars.len() < 21 {
            return;
        }

        // Only the most recent hit on a cold subscription enters history.
        // A live reminder requires continuous observation of two consecutive closes.
        for (index, window) in bars.windows(21).enumerate().rev() {
            let bar = &window[20];
            if previous.is_some_and(|stamp| bar.time <= stamp) {
                break;
            }
            let Some(direction) = side(strategy, window) else {
                continue;
            };
            let time = bar.time + offset.unwrap_or_default();
            let live = offset.is_some()
                && previous == Some(window[19].time)
                && index + 21 == bars.len()
                && (0..=30_000).contains(&(now - time));
            self.pending.push(Signal {
                id: format!(
                    "{}:{}:{}:{}",
                    row.exchange_code,
                    row.symbol,
                    strategy.name(),
                    bar.time
                ),
                symbol: row.symbol.clone(),
                exchange: row.exchange.clone(),
                name: row.name.clone(),
                strategy,
                period: strategy.period(),
                bar_time: bar.time,
                time,
                price: bar.close,
                side: direction.into(),
                live,
            });
            if previous.is_none() {
                break;
            }
        }
    }
}

pub struct Monitor {
    source: Source,
    path: PathBuf,
    state: Mutex<State>,
    io: Mutex<()>,
}

impl Monitor {
    pub fn new(source: Source, dir: &std::path::Path) -> Self {
        Self {
            source,
            path: dir.join("signals.sqlite3"),
            state: Mutex::default(),
            io: Mutex::default(),
        }
    }

    pub fn renew(&self, selected: &Selection) -> Selection {
        let mut state = self.state.lock();
        let now = Instant::now();
        state.expire(now);
        for &s in selected {
            state.leases.insert(s, now + LEASE);
        }
        state.leases.keys().copied().collect()
    }

    pub fn reset(&self) {
        self.state.lock().marks.clear();
    }

    pub fn scan(&self, row: &Contract, period: Period, bars: &[Bar], now: i64) {
        let mut state = self.state.lock();
        state.expire(Instant::now());
        let selected: Vec<_> = state
            .leases
            .keys()
            .copied()
            .filter(|s| s.period() == period)
            .collect();
        for strategy in selected {
            state.update(row, strategy, bars, now, self.source);
        }
    }

    // This runs on a blocking thread. No SQLite work takes place inside an SDK callback.
    fn read(
        &self,
        after: Option<i64>,
        selected: &Selection,
        online: bool,
        auto: bool,
    ) -> anyhow::Result<Value> {
        let _serial = self.io.lock();
        let pending = self.state.lock().pending.clone();
        let mut db = Connection::open(&self.path)?;
        db.busy_timeout(Duration::from_secs(2))?;
        let tx = db.transaction()?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS events(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL,
            stamp INTEGER NOT NULL, payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS events_stamp ON events(stamp);",
        )?;
        {
            let mut put =
                tx.prepare("INSERT OR IGNORE INTO events (id,stamp,payload) VALUES (?1,?2,?3)")?;
            for item in &pending {
                put.execute(params![item.id, item.time, serde_json::to_string(item)?])?;
            }
        }
        let mut cursor: i64 =
            tx.query_row("SELECT COALESCE(MAX(seq),0) FROM events", [], |r| r.get(0))?;
        // Preserve the numeric API (53 bits). A seq from a different provider
        // or a replaced SQLite database must never be applied to this one.
        let prefix = if auto {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS cursor_scope(
                id INTEGER PRIMARY KEY CHECK(id=1), epoch INTEGER NOT NULL);
                INSERT OR IGNORE INTO cursor_scope VALUES (1,random() & 262143);",
            )?;
            let epoch: i64 =
                tx.query_row("SELECT epoch FROM cursor_scope WHERE id=1", [], |r| {
                    r.get(0)
                })?;
            let source: i64 = match self.source {
                Source::Tq => 1,
                Source::SimNow => 2,
                Source::Ctp => 3,
                Source::Baocheng => 4,
                Source::Auto => unreachable!(),
            };
            anyhow::ensure!(cursor <= i64::from(u32::MAX), "信号序号超出范围");
            (source << 50) | (epoch << 32)
        } else {
            0
        };
        let requested = after;
        let after = after.and_then(|value| {
            if !auto {
                Some(value)
            } else if (value >> 32) == (prefix >> 32) {
                Some(value - prefix)
            } else {
                None
            }
        });
        let initial = after.is_none_or(|last| last > cursor);
        let reset = requested.is_some() && initial;
        let (query, limit) = if initial {
            (
                "SELECT seq,payload FROM events ORDER BY stamp DESC,seq DESC LIMIT ?1",
                INITIAL_SIZE,
            )
        } else {
            (
                "SELECT seq,payload FROM events WHERE seq > ?2 ORDER BY seq LIMIT ?1",
                PAGE_SIZE + 1,
            )
        };
        let mut more = false;
        let mut items = Vec::new();
        let now = now_ms();
        {
            let mut statement = tx.prepare(query)?;
            let mut rows = if initial {
                statement.query([limit])?
            } else {
                statement.query(params![limit, after])?
            };
            while let Some(row) = rows.next()? {
                if !initial && items.len() == PAGE_SIZE {
                    more = true;
                    break;
                }
                if !initial {
                    cursor = row.get(0)?;
                }
                let data: String = row.get(1)?;
                let mut signal: Signal = serde_json::from_str(&data)?;
                signal.live = signal.live
                    && !initial
                    && online
                    && selected.contains(&signal.strategy)
                    && (0..=30_000).contains(&now.saturating_sub(signal.time));
                items.push(signal);
            }
        }
        tx.commit()?;
        self.state.lock().pending.drain(..pending.len());
        Ok(json!({"signals":items,"cursor":prefix+cursor,"hasMore":more,"cursorReset":reset}))
    }

    #[cfg(test)]
    pub async fn page(
        self: &Arc<Self>,
        selected: Selection,
        after: Option<i64>,
        status: Value,
        symbols: Vec<String>,
    ) -> ApiResult<Value> {
        self.page_scoped(selected, after, status, symbols, false)
            .await
    }

    pub async fn page_scoped(
        self: &Arc<Self>,
        selected: Selection,
        after: Option<i64>,
        status: Value,
        symbols: Vec<String>,
        auto: bool,
    ) -> ApiResult<Value> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let online = status["connected"] == true;
            let mut page = this.read(after, &selected, online, auto).map_err(|_| {
                ApiError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "signal_storage",
                    "暂时无法读写本机策略信号历史",
                )
            })?;
            let total = symbols.len();
            let mut coverage: BTreeMap<_, usize> = selected.iter().map(|s| (s.name(), 0)).collect();
            let mut covered = 0;
            if online && !selected.is_empty() {
                let state = this.state.lock();
                for symbol in symbols {
                    let mut ready = true;
                    for &strategy in &selected {
                        if state
                            .marks
                            .get(&(symbol.clone(), strategy))
                            .is_some_and(|(_, ok)| *ok)
                        {
                            *coverage.get_mut(strategy.name()).unwrap() += 1;
                        } else {
                            ready = false;
                        }
                    }
                    covered += usize::from(ready);
                }
            }
            let message = if selected.is_empty() {
                "策略监听已暂停"
            } else if !online {
                "行情未连接，仅显示本机历史"
            } else if this.source == Source::SimNow {
                "SimNow 监听已订阅合约，使用连接后累积的行情"
            } else if this.source == Source::Baocheng {
                "宝城期货监听已订阅合约，使用连接后累积的行情"
            } else if this.source == Source::Ctp {
                "CTP 仅监听配置合约，使用连接后累积的行情"
            } else if status["catalogSource"] == "symbolsOnly" {
                "合约时段不完整，日线仅回看已确认记录"
            } else if total == 0 {
                "等待合约目录"
            } else if covered < total {
                "部分合约正在预热或行情不足"
            } else {
                "全部合约监听中"
            };
            page["total"] = json!(total);
            page["covered"] = json!(covered);
            page["coverage"] = json!(coverage);
            page["message"] = json!(message);
            page["status"] = status;
            Ok(page)
        })
        .await
        .map_err(|_| ApiError::provider())?
    }

    pub fn flush(&self) {
        if !self.state.lock().pending.is_empty()
            && self.read(None, &Selection::new(), false, false).is_err()
        {
            eprintln!("信号写入失败 {}", self.source.name());
        }
    }
}
