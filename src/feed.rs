use crate::{
    bars::{Bar, Period},
    catalog::Contract,
    quotes::{Snapshot, Trade, depth, number, price},
    time::{MAX_TIME, SHANGHAI, local, timestamp},
};
use chrono::{Duration, NaiveDate, NaiveTime, Timelike};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use tokio::time::{Duration as RetryDelay, Instant};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Source {
    Auto,
    Baocheng,
    Ctp,
    Tq,
    SimNow,
}

impl Source {
    pub const PROVIDERS: [Self; 4] = [Self::Baocheng, Self::Ctp, Self::Tq, Self::SimNow];

    pub fn supports_options(self) -> bool {
        matches!(self, Self::Auto | Self::Tq)
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "baocheng" => Some(Self::Baocheng),
            "tqsdk" => Some(Self::Tq),
            "simnow" => Some(Self::SimNow),
            "ctp" => Some(Self::Ctp),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Baocheng => "baocheng",
            Self::Tq => "tqsdk",
            Self::SimNow => "simnow",
            Self::Ctp => "ctp",
        }
    }
}

#[derive(Default)]
pub struct Feed {
    pub front: Option<crate::baocheng::Front>,
    pub requested: HashSet<String>,
    pub connected: bool,
    pub epoch: u64,
    pub message: String,
    pub updated_at: Option<i64>,
    pub quotes: HashMap<String, Snapshot>,
    pub subscriptions: HashSet<String>,
    pub confirmed: HashSet<String>,
    pub failed: HashSet<String>,
    attempts: HashMap<String, (u8, Instant)>,
    pub auth_failed: bool,
    pub streams: HashMap<String, Stream>,
}

impl Feed {
    pub fn set_status(&mut self, connected: bool, message: &str) {
        self.connected = connected;
        self.message = message.to_owned();
        if !connected {
            self.epoch = self.epoch.wrapping_add(1);
            self.confirmed.clear();
            self.failed.clear();
            self.attempts.clear();
            self.subscriptions.clear();
            for quote in self.quotes.values_mut() {
                quote.is_stale = true;
            }
            for stream in self.streams.values_mut() {
                stream.cumulative = None;
            }
        }
    }

    pub fn schedule(&mut self, symbol: &str) -> bool {
        if !self.connected || self.subscriptions.contains(symbol) {
            return false;
        }
        let now = Instant::now();
        let (count, deadline) = self.attempts.entry(symbol.to_owned()).or_insert((0, now));
        if *deadline > now {
            return false;
        }
        *count = count.saturating_add(1);
        *deadline = now + RetryDelay::from_secs(10);
        true
    }

    pub fn subscription(&mut self, row: &Contract, ok: bool) {
        let symbol = &row.tq_symbol;
        let id = row.instrument();
        if ok {
            self.failed.remove(id);
            self.confirmed.insert(id.to_owned());
            self.attempts.remove(symbol);
            self.subscriptions.insert(symbol.clone());
        } else {
            self.confirmed.remove(id);
            self.failed.insert(id.to_owned());
            self.subscriptions.remove(symbol);
            let (n, until) = self
                .attempts
                .entry(symbol.clone())
                .or_insert((1, Instant::now()));
            *until = Instant::now() + RetryDelay::from_secs((1u64 << (*n).min(6)).min(60));
            if let Some(snapshot) = self.quotes.get_mut(symbol) {
                snapshot.is_stale = true;
            }
        }
    }

    pub fn due(&self) -> Vec<String> {
        let now = Instant::now();
        self.attempts
            .iter()
            .filter(|(_, (_, until))| *until <= now)
            .map(|(s, _)| s.clone())
            .take(100)
            .collect()
    }

    pub fn update(&mut self, quote: Snapshot) {
        let old = self.quotes.get(&quote.instrument);
        if old.is_some_and(|b| b.updated_at > quote.updated_at) {
            return;
        }
        self.updated_at = Some(self.updated_at.unwrap_or_default().max(quote.updated_at));
        self.quotes.insert(quote.instrument.clone(), quote);
    }

    pub fn tq_quote(&mut self, row: &Contract, data: &Value) {
        self.subscriptions.insert(row.tq_symbol.clone());
        if let Some(quote) = Snapshot::from_tq(row, data) {
            self.update(quote);
        } else if let Some(previous) = self.quotes.get_mut(&row.tq_symbol) {
            previous.is_stale = true;
        }
    }

    pub fn tick(&mut self, row: &Contract, raw: &Value, simnow: bool, now: i64) {
        let Some(id) = raw["InstrumentID"].as_str() else {
            return;
        };
        if !id.eq_ignore_ascii_case(row.instrument())
            || raw["ExchangeID"]
                .as_str()
                .is_some_and(|e| !e.is_empty() && e != row.exchange_code)
        {
            return;
        }
        let Some(last) = price(number(&raw["LastPrice"])) else {
            return;
        };
        let Some((stamp, day, day_start)) = tick_stamp(raw, simnow, now) else {
            return;
        };
        let previous = self.quotes.get(&row.tq_symbol);
        if previous.is_some_and(|q| q.updated_at > stamp) {
            return;
        }
        let stream = self.streams.entry(row.tq_symbol.clone()).or_default();
        if stream.daily.back().is_some_and(|b| b.time > day_start) {
            return;
        }

        let cumulative = number(&raw["Volume"])
            .filter(|v| *v >= 0. && *v < i64::MAX as f64)
            .map(|v| v as i64);
        let interest = number(&raw["OpenInterest"]);
        let same_day = stream.daily.back().is_some_and(|b| b.time == day_start);
        let delta = cumulative
            .zip(stream.cumulative)
            .filter(|_| same_day)
            .map_or(0, |(current, prior)| (current - prior).max(0));
        if let Some(prev) = previous.filter(|_| delta > 0) {
            let trade = Trade::new(
                stamp,
                last,
                delta,
                interest,
                prev.open_interest,
                prev.bids.first().and_then(|l| l.price),
                prev.asks.first().and_then(|l| l.price),
            );
            stream.trades.push_front(trade);
            stream.trades.truncate(50);
        }
        // Same-session corrections must not be counted a second time when
        // the cumulative counter catches up. Disconnects reset the baseline.
        stream.cumulative = if same_day {
            stream.cumulative.max(cumulative)
        } else {
            cumulative
        };
        let minute = stamp.div_euclid(60_000) * 60_000;
        roll(
            &mut stream.minutes,
            Bar::from_tick(minute, &day, last, delta as f64),
            5000,
        );
        roll(
            &mut stream.daily,
            Bar::from_tick(day_start, &day, last, delta as f64),
            250,
        );
        let field = |key: &str| price(number(&raw[key]));
        self.update(Snapshot {
            instrument: row.tq_symbol.clone(),
            year: row.delivery_year,
            updated_at: stamp,
            trading_day: raw["TradingDay"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(|_| day),
            last_price: Some(last),
            open_interest: interest,
            open_interest_change: interest
                .zip(number(&raw["PreOpenInterest"]))
                .map(|(a, b)| a - b),
            previous_settlement: field("PreSettlementPrice"),
            previous_close: field("PreClosePrice"),
            open_price: field("OpenPrice"),
            high_price: field("HighestPrice"),
            low_price: field("LowestPrice"),
            upper_limit: field("UpperLimitPrice"),
            lower_limit: field("LowerLimitPrice"),
            volume: cumulative.map(|v| v as f64),
            price_decimals: row.price_decimals,
            asks: depth(raw, "Ask", true),
            bids: depth(raw, "Bid", true),
            is_stale: false,
        });
    }
}

fn tick_stamp(raw: &Value, simnow: bool, now: i64) -> Option<(i64, String, i64)> {
    let clock = NaiveTime::parse_from_str(raw["UpdateTime"].as_str()?, "%H:%M:%S").ok()?;
    let today = local(now).date_naive();
    let mut date = match raw["ActionDay"].as_str().filter(|value| !value.is_empty()) {
        Some(date) => NaiveDate::parse_from_str(date, "%Y%m%d").ok()?,
        None => today,
    };
    let trading = match raw["TradingDay"].as_str().filter(|value| !value.is_empty()) {
        Some(day) => NaiveDate::parse_from_str(day, "%Y%m%d").ok()?,
        None => date,
    };
    let ms = number(&raw["UpdateMillisec"])
        .unwrap_or_default()
        .clamp(0., 999.) as i64;
    let as_stamp = |date: NaiveDate| {
        date.and_time(clock)
            .and_local_timezone(SHANGHAI)
            .unwrap()
            .timestamp_millis()
            + ms
    };
    // A SimNow night tick can carry tomorrow's action date. Only use the local
    // clock for a live tick matching it to within 30 seconds.
    if simnow && !(3..18).contains(&clock.hour()) {
        let closest = [-1, 0, 1]
            .map(|n| today + Duration::days(n))
            .into_iter()
            .min_by_key(|&d| as_stamp(d).abs_diff(now))?;
        if as_stamp(closest).abs_diff(now) < 30_000 {
            date = closest;
        }
    }
    let stamp = as_stamp(date);
    if !(1..=MAX_TIME).contains(&stamp) || !(1..=MAX_TIME).contains(&timestamp(trading)) {
        return None;
    }
    Some((
        stamp,
        trading.format("%Y%m%d").to_string(),
        timestamp(trading),
    ))
}

fn roll(queue: &mut VecDeque<Bar>, bar: Bar, cap: usize) {
    if let Some(current) = queue.back_mut().filter(|b| b.time == bar.time) {
        current.absorb(&bar);
    } else {
        queue.push_back(bar);
        if queue.len() > cap {
            queue.pop_front();
        }
    }
}

#[derive(Default)]
pub struct Stream {
    cumulative: Option<i64>,
    minutes: VecDeque<Bar>,
    daily: VecDeque<Bar>,
    trades: VecDeque<Trade>,
}

impl Stream {
    pub fn recent_trades(&self, limit: usize) -> Vec<Trade> {
        self.trades.iter().take(limit).cloned().collect()
    }

    pub fn bars(&self, period: Period, limit: usize) -> Vec<Bar> {
        let rows = if period == Period::Daily {
            &self.daily
        } else {
            &self.minutes
        };
        if matches!(period, Period::Daily | Period::Minute1) {
            return rows
                .iter()
                .skip(rows.len().saturating_sub(limit))
                .cloned()
                .collect();
        }
        let width = period.seconds() * 1000;
        let mut result: Vec<Bar> = Vec::new();
        for bar in rows.iter().rev() {
            let bucket = bar.time / width * width;
            if let Some(current) = result.last_mut().filter(|b| b.time == bucket) {
                current.open = bar.open;
                current.low = current.low.min(bar.low);
                current.high = current.high.max(bar.high);
                current.volume += bar.volume;
            } else if result.len() == limit {
                break;
            } else {
                result.push(Bar {
                    time: bucket,
                    ..bar.clone()
                });
            }
        }
        result.reverse();
        result
    }
}
