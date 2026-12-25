use chrono::{
    DateTime, Datelike, Duration, FixedOffset, NaiveDate, NaiveDateTime, TimeZone, Timelike, Utc,
};
use std::collections::BTreeSet;

pub const DAY: i64 = 86_400_000;
pub const MAX_TIME: i64 = 4_102_444_799_999;
pub const SHANGHAI: FixedOffset = FixedOffset::east_opt(8 * 3600).unwrap();

pub fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

pub fn local(ms: i64) -> DateTime<FixedOffset> {
    SHANGHAI
        .timestamp_millis_opt(ms)
        .single()
        .expect("validated millisecond stamp")
}

pub fn timestamp(date: NaiveDate) -> i64 {
    date.and_hms_opt(0, 0, 0)
        .unwrap()
        .and_local_timezone(SHANGHAI)
        .unwrap()
        .timestamp_millis()
}

pub fn quote_time(value: &str) -> Option<i64> {
    let stamp = if let Ok(time) = DateTime::parse_from_rfc3339(value) {
        time.timestamp_millis()
    } else {
        NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f")
            .ok()?
            .and_local_timezone(SHANGHAI)
            .single()?
            .timestamp_millis()
    };
    (1..=MAX_TIME).contains(&stamp).then_some(stamp)
}

// Some exchanges express the end of a night session as 25:00 or 26:30.
pub fn clock_seconds(clock: &str) -> Option<u32> {
    let mut parts = clock.split(':');
    let hour: u32 = parts.next()?.parse().ok()?;
    let minute: u32 = parts.next()?.parse().ok()?;
    let second: u32 = parts.next().unwrap_or("0").parse().ok()?;
    (hour < 48 && minute < 60 && second < 60 && parts.next().is_none())
        .then(|| hour * 3600 + minute * 60 + second)
}

fn first_possible_day(ms: i64) -> NaiveDate {
    let time = local(ms);
    time.date_naive() + Duration::days(i64::from(time.hour() >= 18))
}

pub fn weekday_fallback(ms: i64) -> String {
    let mut day = first_possible_day(ms);
    while day.weekday().number_from_monday() > 5 {
        day += Duration::days(1);
    }
    day.format("%Y%m%d").to_string()
}

#[derive(Default)]
pub struct Calendar {
    days: BTreeSet<NaiveDate>,
    years: BTreeSet<i32>,
}

impl Calendar {
    pub fn extend(&mut self, dates: &[String]) {
        for date in dates
            .iter()
            .filter_map(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok())
        {
            self.years.insert(date.year());
            self.days.insert(date);
        }
    }

    pub fn is_trading_date(&self, date: NaiveDate) -> Option<bool> {
        self.years
            .contains(&date.year())
            .then(|| self.days.contains(&date))
    }

    // A daytime tick on a holiday must not roll forward into a later session.
    pub fn quote_day(&self, ms: i64) -> Option<String> {
        let t = local(ms);
        if (3..18).contains(&t.hour()) && !self.days.contains(&t.date_naive()) {
            return None;
        }
        let day = self.trading_day(ms)?;
        Some(day.replace('-', ""))
    }

    pub fn trading_day(&self, ms: i64) -> Option<String> {
        let day = first_possible_day(ms);
        let next = self.days.range(day..).next()?;
        (self.years.contains(&day.year()) && next.year() <= day.year() + 1)
            .then(|| next.to_string())
    }
}
