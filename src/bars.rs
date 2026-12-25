use crate::time::{Calendar, MAX_TIME};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(
    Clone, Copy, Debug, Default, Deserialize, Serialize, Hash, Ord, PartialOrd, Eq, PartialEq,
)]
#[serde(rename_all = "camelCase")]
pub enum Period {
    #[default]
    Minute1,
    Minute5,
    Minute15,
    Daily,
}

impl Period {
    pub const ALL: [Self; 4] = [Self::Minute1, Self::Minute5, Self::Minute15, Self::Daily];

    pub fn name(self) -> &'static str {
        match self {
            Self::Minute1 => "minute1",
            Self::Minute5 => "minute5",
            Self::Minute15 => "minute15",
            Self::Daily => "daily",
        }
    }

    pub fn seconds(self) -> i64 {
        match self {
            Self::Minute1 => 60,
            Self::Minute5 => 300,
            Self::Minute15 => 900,
            Self::Daily => 86_400,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Bar {
    pub time: i64,
    pub bar_id: Option<i64>,
    pub trading_day: Option<String>,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

impl Bar {
    pub fn valid(&self) -> bool {
        (1..=MAX_TIME).contains(&self.time)
            && self.volume >= 0.0
            && self.volume < 1e100
            && self.low > 0.0
            && self.high < 1e100
            && self.low <= self.open
            && self.open <= self.high
            && self.low <= self.close
            && self.close <= self.high
    }

    pub fn follows(&self, previous: &Bar) -> bool {
        self.time > previous.time
            && match (previous.bar_id, self.bar_id) {
                (Some(a), Some(b)) => a.checked_add(1) == Some(b),
                _ => true,
            }
    }

    pub fn from_tick(time: i64, day: &str, price: f64, volume: f64) -> Self {
        Self {
            time,
            trading_day: Some(day.to_owned()),
            bar_id: None,
            open: price,
            high: price,
            low: price,
            close: price,
            volume,
        }
    }

    pub fn absorb(&mut self, other: &Bar) {
        self.high = self.high.max(other.high);
        self.low = self.low.min(other.low);
        self.close = other.close;
        self.volume += other.volume;
    }
}

#[derive(Default)]
pub struct Batch {
    pub bars: Vec<Bar>,
    pub rejected: usize,
    pub prior_delivery: bool,
}

// SDK frame columns: Unix nanoseconds, id, open, high, low, close, volume.
// History keeps valid observations on either side of a hole. A signal window
// may use only the contiguous tail, including after invalid data or a reset.
pub fn decode_bars(rows: &[Value], floor: i64, calendar: &Calendar, tail_only: bool) -> Batch {
    let mut by_time: BTreeMap<i64, Bar> = BTreeMap::new();
    let mut batch = Batch::default();
    for row in rows {
        let time = row[0]
            .as_i64()
            .or_else(|| row[0].as_f64().map(|t| t as i64))
            .unwrap_or(0)
            / 1_000_000;
        if time <= 0 || time < floor {
            batch.prior_delivery |= time > 0 && time < floor;
            if tail_only {
                by_time.clear();
            }
            continue;
        }
        let number = |i: usize| row[i].as_f64().unwrap_or(f64::NAN);
        let mut bar = Bar {
            time,
            bar_id: row[1].as_f64().filter(|n| *n >= 0.0).map(|n| n as i64),
            open: number(2),
            high: number(3),
            low: number(4),
            close: number(5),
            volume: number(6),
            trading_day: None,
        };
        if !bar.valid() {
            batch.rejected += 1;
            if tail_only {
                by_time.clear();
            }
            continue;
        }
        if tail_only
            && by_time
                .last_key_value()
                .is_some_and(|(_, prev)| !bar.follows(prev))
        {
            by_time.clear();
        }
        bar.trading_day = calendar.trading_day(time);
        by_time.insert(time, bar);
    }
    batch.bars = by_time.into_values().collect();
    batch
}

pub fn between(rows: &[Bar], start: Option<i64>, end: Option<i64>) -> &[Bar] {
    let lo = start.map_or(0, |t| rows.partition_point(|b| b.time < t));
    let hi = end.map_or(rows.len(), |t| rows.partition_point(|b| b.time <= t));
    &rows[lo.min(hi)..hi]
}
