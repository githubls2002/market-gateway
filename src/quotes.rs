use crate::{
    catalog::Contract,
    time::{Calendar, MAX_TIME, quote_time},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub fn price(value: Option<f64>) -> Option<f64> {
    value.filter(|p| *p > 0. && *p < 1e100)
}

pub fn number(value: &Value) -> Option<f64> {
    value.as_f64().filter(|v| v.abs() < 1e100)
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Level {
    pub price: Option<f64>,
    pub volume: Option<f64>,
}

fn valid_book(asks: &[Level], bids: &[Level]) -> bool {
    let ordered = |levels: &[Level], ascending: bool| {
        let mut previous = None;
        for p in levels.iter().filter_map(|l| price(l.price)) {
            if previous.is_some_and(|v| if ascending { p <= v } else { p >= v }) {
                return false;
            }
            previous = Some(p);
        }
        true
    };
    let first = |side: &[Level]| side.iter().find_map(|l| price(l.price));
    ordered(asks, true)
        && ordered(bids, false)
        && first(asks).zip(first(bids)).is_none_or(|(a, b)| a > b)
}

fn full_book(asks: &[Level], bids: &[Level]) -> bool {
    [asks, bids].into_iter().all(|side| {
        side.len() == 5
            && side
                .iter()
                .all(|l| price(l.price).is_some() && l.volume.is_some_and(|v| v > 0.))
    })
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Snapshot {
    pub instrument: String,
    pub year: Option<i32>,
    pub last_price: Option<f64>,
    pub updated_at: i64,
    pub previous_close: Option<f64>,
    pub previous_settlement: Option<f64>,
    pub open_interest: Option<f64>,
    pub open_interest_change: Option<f64>,
    pub open_price: Option<f64>,
    pub high_price: Option<f64>,
    pub low_price: Option<f64>,
    pub volume: Option<f64>,
    pub price_decimals: Option<i32>,
    pub upper_limit: Option<f64>,
    pub lower_limit: Option<f64>,
    pub trading_day: Option<String>,
    pub asks: Vec<Level>,
    pub bids: Vec<Level>,
    pub is_stale: bool,
}

pub fn depth(v: &Value, side: &str, ctp: bool) -> Vec<Level> {
    (1..=5)
        .map(|level| {
            let field = |key: &str| {
                if ctp {
                    format!("{side}{key}{level}")
                } else {
                    format!("{side}_{}{level}", key.to_ascii_lowercase())
                }
            };
            Level {
                price: price(number(&v[field("Price")])),
                volume: number(&v[field("Volume")]).filter(|n| *n >= 0.),
            }
        })
        .collect()
}

impl Snapshot {
    pub fn from_tq(row: &Contract, v: &Value) -> Option<Self> {
        let interest = number(&v["open_interest"]);
        let previous = number(&v["pre_open_interest"]);
        let snapshot = Self {
            instrument: row.tq_symbol.clone(),
            year: row.delivery_year,
            last_price: price(number(&v["last_price"])),
            updated_at: quote_time(v["datetime"].as_str()?)?,
            previous_settlement: price(number(&v["pre_settlement"])),
            previous_close: price(number(&v["pre_close"])),
            open_interest: interest,
            open_interest_change: interest.zip(previous).map(|(a, b)| a - b),
            open_price: price(number(&v["open"])),
            high_price: price(number(&v["highest"])),
            low_price: price(number(&v["lowest"])),
            volume: number(&v["volume"]),
            price_decimals: number(&v["price_decs"]).map(|n| n as i32),
            upper_limit: price(number(&v["upper_limit"])),
            lower_limit: price(number(&v["lower_limit"])),
            asks: depth(v, "ask", false),
            bids: depth(v, "bid", false),
            ..Self::default()
        };
        snapshot.valid_for(row).then_some(snapshot)
    }

    pub fn valid_for(&self, row: &Contract) -> bool {
        self.instrument == row.tq_symbol
            && (price(self.last_price).is_some()
                || row.option.is_some()
                    && valid_book(&self.asks, &self.bids)
                    && self.asks.iter().chain(&self.bids).any(|level| {
                        price(level.price).is_some() && level.volume.is_some_and(|n| n > 0.)
                    }))
            && (1..=MAX_TIME).contains(&self.updated_at)
            && (self.year == row.delivery_year
                || self.year.is_none()
                || row.delivery_year.is_none())
    }

    pub(crate) fn stale(&self, connected: bool, now: i64) -> bool {
        self.is_stale
            || !connected
            || !(-5000..=300_000).contains(&now.saturating_sub(self.updated_at))
    }

    pub fn has_five_levels(&self, connected: bool, now: i64) -> bool {
        !self.stale(connected, now)
            && valid_book(&self.asks, &self.bids)
            && full_book(&self.asks, &self.bids)
    }

    pub fn payload(&self, row: &Contract, connected: bool, now: i64) -> Value {
        let stale = self.stale(connected, now);
        let settlement = price(self.previous_settlement);
        let previous = price(self.previous_close);
        let change = settlement
            .or(previous)
            .zip(self.last_price)
            .map(|(base, last)| (last - base) / base * 100.);
        let visible = !stale && valid_book(&self.asks, &self.bids);
        let asks: &[Level] = if visible { &self.asks } else { &[] };
        let bids: &[Level] = if visible { &self.bids } else { &[] };
        let mut payload = json!({
            "symbol":row.symbol, "name":row.name, "exchange":row.exchange, "lastPrice":self.last_price,
            "previousClose":previous, "previousSettlement":settlement, "changePercent":change,
            "openInterestChange":self.open_interest_change.unwrap_or_default(),
            "openPrice":self.open_price, "highPrice":self.high_price, "lowPrice":self.low_price,
            "volume":self.volume, "asks":asks, "bids":bids, "updatedAt":self.updated_at,
            "priceDecimals":self.price_decimals.or(row.price_decimals), "isStale":stale,
            "fiveLevels":full_book(asks,bids),
            "isFavorite":row.is_favorite, "upperLimit":price(self.upper_limit),
            "lowerLimit":price(self.lower_limit), "tradingDay":self.trading_day,
        });
        if let Some(option) = &row.option {
            payload["option"] = json!(option);
        }
        payload
    }
}

pub fn merge(mut candidates: Vec<(&'static str, Value)>) -> Option<Value> {
    candidates.sort_by_key(|(_, row)| {
        (
            row["isStale"] == true,
            std::cmp::Reverse(row["updatedAt"].as_i64().unwrap_or_default()),
        )
    });
    let (source, primary) = candidates.first()?;
    let mut result = primary.clone();
    result["quoteSource"] = json!(source);
    // Use an intact, time-aligned book. SimNow and a live exchange feed may
    // disagree on the inside price; splicing their levels can cross the book.
    let newest = primary["updatedAt"].as_i64().unwrap_or_default();
    let book = candidates
        .iter()
        .filter_map(|(name, row)| {
            let time = row["updatedAt"].as_i64()?;
            if row["isStale"] != false
                || newest.abs_diff(time) > 1500
                || row["tradingDay"]
                    .as_str()
                    .zip(primary["tradingDay"].as_str())
                    .is_some_and(|(a, b)| a != b)
            {
                return None;
            }
            let read = |side: &str| {
                (0..5)
                    .map(|i| {
                        let item = &row[side][i];
                        let p = price(number(&item["price"]));
                        let v = number(&item["volume"]).filter(|v| *v > 0.);
                        if p.is_none() || item["volume"].is_number() && v.is_none() {
                            Level::default()
                        } else {
                            Level {
                                price: p,
                                volume: v,
                            }
                        }
                    })
                    .collect::<Vec<_>>()
            };
            let asks = read("asks");
            let bids = read("bids");
            if !valid_book(&asks, &bids) || !asks.iter().chain(&bids).any(|l| l.price.is_some()) {
                return None;
            }
            let full = full_book(&asks, &bids);
            Some((
                (full && *name == "baocheng", full, time, *name == *source),
                name,
                asks,
                bids,
            ))
        })
        .max_by_key(|v| v.0);
    let (name, asks, bids) = if let Some(((_, full, time, _), name, asks, bids)) = book {
        result["bookUpdatedAt"] = json!(time);
        result["fiveLevels"] = json!(full);
        (Some(name), asks, bids)
    } else {
        result["bookUpdatedAt"] = Value::Null;
        result["fiveLevels"] = json!(false);
        (None, vec![Level::default(); 5], vec![Level::default(); 5])
    };
    for (side, levels) in [("asks", asks), ("bids", bids)] {
        let present = levels.iter().any(|level| level.price.is_some());
        result[format!("{side}Sources")] = if present { json!([name]) } else { json!([]) };
        result[side] = json!(levels);
    }
    Some(result)
}

#[derive(Clone, Debug, Serialize)]
pub struct Trade {
    pub time: i64,
    pub price: f64,
    pub volume: i64,
    pub nature: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<&'static str>,
}

impl Trade {
    pub fn new(
        time: i64,
        price: f64,
        volume: i64,
        current: Option<f64>,
        previous: Option<f64>,
        bid: Option<f64>,
        ask: Option<f64>,
    ) -> Self {
        let nature = nature(price, volume, current, previous, bid, ask);
        Self {
            time,
            price,
            volume,
            nature,
            source: None,
        }
    }
}

fn nature(
    last: f64,
    volume: i64,
    current: Option<f64>,
    previous: Option<f64>,
    bid: Option<f64>,
    ask: Option<f64>,
) -> &'static str {
    let Some((now, prev)) = current.zip(previous) else {
        return "unknown";
    };
    let delta = now - prev;
    if now < 0. || prev < 0. || delta.abs() > volume as f64 {
        return "unknown";
    }
    if delta == volume as f64 {
        return "doubleOpen";
    }
    if delta == -(volume as f64) {
        return "doubleClose";
    }
    let Some((bid, ask)) = price(bid).zip(price(ask)) else {
        return "unknown";
    };
    if bid >= ask || (last != bid && last != ask) {
        return "unknown";
    }
    match (delta.partial_cmp(&0.), last == ask) {
        (Some(std::cmp::Ordering::Greater), true) => "longOpen",
        (Some(std::cmp::Ordering::Greater), false) => "shortOpen",
        (Some(std::cmp::Ordering::Less), true) => "shortClose",
        (Some(std::cmp::Ordering::Less), false) => "longClose",
        (_, true) => "longTransfer",
        (_, false) => "shortTransfer",
    }
}

// Tick serial columns: nanoseconds, id, cumulative volume, last, open interest, bid1, ask1.
pub fn tick_trades(rows: &[Value], calendar: &Calendar, floor: i64, limit: usize) -> Vec<Trade> {
    let mut trades = Vec::new();
    let mut high_water: Option<(String, f64)> = None;
    for pair in rows.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        let ms = |r: &Value| {
            r[0].as_i64()
                .or_else(|| r[0].as_f64().map(|t| t as i64))
                .unwrap_or_default()
                / 1_000_000
        };
        let (start, end) = (ms(a), ms(b));
        if start < floor.max(1) || end < start || end > MAX_TIME {
            continue;
        }
        let Some(id) = number(&a[1]).filter(|n| *n >= 0.) else {
            continue;
        };
        if number(&b[1]) != Some(id + 1.) {
            continue;
        }
        let Some((first, last)) = number(&a[2]).zip(number(&b[2])) else {
            continue;
        };
        let Some(last_price) = price(number(&b[3])) else {
            continue;
        };
        if first < 0. || last < 0. || last > i64::MAX as f64 {
            continue;
        }
        let Some(day) = calendar.trading_day(start) else {
            continue;
        };
        if calendar.trading_day(end).as_ref() != Some(&day) {
            continue;
        }
        let base = high_water
            .as_ref()
            .filter(|(d, _)| *d == day)
            .map_or(first, |(_, v)| first.max(*v));
        high_water = Some((day, base.max(last)));
        if last <= base {
            continue;
        }
        trades.push(Trade::new(
            end,
            last_price,
            (last - base) as i64,
            number(&b[4]),
            number(&a[4]),
            number(&a[5]),
            number(&a[6]),
        ));
    }
    trades.reverse();
    trades.truncate(limit);
    trades
}
