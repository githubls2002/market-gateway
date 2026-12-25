use crate::{
    bars::{Bar, Batch, Period, between, decode_bars},
    cache::Key,
    catalog::Contract,
    error::{ApiError, ApiResult},
    time::{Calendar, DAY, MAX_TIME, clock_seconds, local, now_ms, timestamp},
    transport::Client,
};
use axum::http::StatusCode;
use chrono::Datelike;
use indexmap::IndexMap;
use parking_lot::{Mutex, RwLock};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::Arc, time::Instant};
use tokio::{
    sync::Mutex as AsyncMutex,
    time::{Duration, Instant as Deadline, timeout_at},
};

#[derive(Clone, Copy, Deserialize)]
pub struct Query {
    #[serde(default)]
    pub period: Period,
    #[serde(default = "default_limit")]
    pub limit: usize,
    pub start: Option<i64>,
    pub end: Option<i64>,
}

fn default_limit() -> usize {
    1000
}

impl Query {
    pub fn bounded(&self) -> bool {
        self.start.is_some() || self.end.is_some()
    }

    pub fn validate(&self) -> ApiResult<()> {
        if !(1..=10_000).contains(&self.limit)
            || [self.start, self.end]
                .into_iter()
                .flatten()
                .any(|n| !(0..=MAX_TIME).contains(&n))
        {
            return Err(ApiError::query());
        }
        if self.start.zip(self.end).is_some_and(|(a, b)| a > b) {
            return Err(ApiError::plain(
                StatusCode::UNPROCESSABLE_ENTITY,
                "start must be less than or equal to end",
            ));
        }
        Ok(())
    }

    fn bounds(&self, floor: i64, now: i64) -> (i64, i64) {
        let until = self.end.unwrap_or(now).min(now);
        let span = (30 * DAY).max(self.period.seconds() * 1000 * self.limit as i64 * 6);
        let since = self.start.unwrap_or(until - span).max(floor);
        (since, until)
    }
}

fn gaps(rows: &[Bar]) -> impl Iterator<Item = (i64, i64)> + '_ {
    rows.windows(2)
        .filter(|ab| !ab[1].follows(&ab[0]))
        .map(|ab| (ab[0].time, ab[1].time))
}

fn possible_bar_start(
    row: &Contract,
    calendar: &Calendar,
    period: Period,
    start: i64,
    end: i64,
) -> bool {
    let end = row
        .expires_at
        .filter(|expiry| (1..=MAX_TIME).contains(expiry))
        .map_or(end, |expiry| end.min(expiry));
    if start > end {
        return false;
    }
    if row.trading_time_day.is_empty() || end - start >= 7 * DAY {
        return true;
    }
    let step = period.seconds() * 1000;
    let mut day = local(start).date_naive().pred_opt().unwrap();
    let last = local(end).date_naive();
    while day <= last {
        if calendar
            .is_trading_date(day)
            .unwrap_or_else(|| day.weekday().number_from_monday() <= 5)
        {
            let midnight = timestamp(day);
            if period == Period::Daily {
                if (start..=end).contains(&midnight) {
                    return true;
                }
            } else {
                let sessions = row
                    .trading_time_day
                    .iter()
                    .map(|hours| (false, hours))
                    .chain(row.trading_time_night.iter().map(|hours| (true, hours)));
                for (night, [from, to]) in sessions {
                    let Some((from, to)) = clock_seconds(from).zip(clock_seconds(to)) else {
                        return true;
                    };
                    if from == to {
                        return true;
                    }
                    let next_day = day.succ_opt().unwrap();
                    if night
                        && calendar.is_trading_date(next_day) == Some(false)
                        && (day.weekday().number_from_monday() != 5
                            || calendar.is_trading_date(day + chrono::Duration::days(3))
                                == Some(false))
                    {
                        continue;
                    }
                    // A separate after-midnight interval follows the night open.
                    let day_start = midnight + if night && from < 3 * 3600 { DAY } else { 0 };
                    let from_ms = day_start + i64::from(from) * 1000;
                    let to_ms = day_start + i64::from(to) * 1000 + if from > to { DAY } else { 0 };
                    let offset = (start - from_ms).max(0);
                    let first = from_ms + (offset + step - 1) / step * step;
                    if first <= end && first < to_ms {
                        return true;
                    }
                }
            }
        }
        day = day.succ_opt().unwrap();
    }
    false
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Coverage {
    Current,
    Restricted,
    Partial,
    Cached,
}

struct Fill<'a> {
    row: &'a Contract,
    query: Query,
    now: i64,
}

#[derive(Default)]
struct Series {
    rows: Vec<Bar>,
    loaded: bool,
    synced: Option<i64>,
    prior_delivery: bool,
    rejected: usize,
    dirty: bool,
    last_save: Option<Instant>,
    write_failed: bool,
}

impl Series {
    fn merge(&mut self, batch: Batch) {
        self.prior_delivery |= batch.prior_delivery;
        self.rejected = self.rejected.max(batch.rejected);
        if batch.bars.is_empty() {
            return;
        }
        let start = self.rows.partition_point(|b| b.time < batch.bars[0].time);
        let last_time = batch.bars.last().unwrap().time;
        let end = self.rows.partition_point(|b| b.time <= last_time);
        if self.rows[start..end] == batch.bars {
            return;
        }
        self.dirty = true;
        // Only replace the overlap. A sparse SDK page must not erase cached bars.
        let merged: std::collections::BTreeMap<_, _> = self.rows[start..end]
            .iter()
            .cloned()
            .chain(batch.bars)
            .map(|bar| (bar.time, bar))
            .collect();
        self.rows.splice(start..end, merged.into_values());
    }

    fn page(&self, key: &Key, query: Query, coverage: Coverage, now: i64) -> ApiResult<Value> {
        let end = query.end.map(|end| end.min(now));
        let selected = between(&self.rows, query.start, end);
        let available_start = self.rows.first().map(|b| b.time);
        let available_end = self.rows.last().map(|b| b.time);
        if coverage == Coverage::Restricted && selected.is_empty() {
            let mut error = ApiError::new(
                StatusCode::FORBIDDEN,
                "history_permission",
                "区间超出已缓存行情，天勤按日期下载需要专业版权限",
            );
            error.detail["availableStart"] = json!(available_start);
            error.detail["availableEnd"] = json!(available_end);
            return Err(error);
        }
        if coverage == Coverage::Cached && selected.is_empty() {
            return Err(ApiError::unavailable("行情未连接，所选区间暂无缓存"));
        }
        let more = selected.len() > query.limit;
        let page = &selected[selected.len().saturating_sub(query.limit)..];
        let count = if query.bounded() && !more {
            let (since, until) = query.bounds(key.floor, now);
            gaps(&self.rows)
                .filter(|(a, b)| *b > since && *a < until)
                .count()
        } else {
            gaps(page).count()
        };
        let mut warnings = Vec::new();
        match coverage {
            Coverage::Cached => warnings.push("天勤最新数据暂不可用，使用本机缓存".to_owned()),
            Coverage::Restricted => {
                warnings.push("所选区间仅部分可用，按日期下载需要天勤专业版权限".into())
            }
            Coverage::Partial => {
                warnings.push("所选区间尚未确认全部覆盖，仅返回当前可用行情".into())
            }
            Coverage::Current => {}
        }
        let future = query.end.is_some_and(|end| end > now);
        if future {
            warnings.push("请求的结束时间晚于当前时间".into());
        }
        if count > 0 {
            warnings.push(format!("检测到 {count} 处 K 线序号不连续"));
        }
        if self.rejected > 0 {
            warnings.push(format!("已排除 {} 条异常 K 线", self.rejected));
        }
        if self.write_failed {
            warnings.push("未能写入本地历史文件".into());
        }
        let incomplete = coverage != Coverage::Current || future || count > 0 || self.rejected > 0;
        let coverage = if coverage == Coverage::Cached {
            "cache"
        } else if incomplete {
            "partial"
        } else if query.bounded() {
            "range"
        } else {
            "recent"
        };
        let payload = json!([key.symbol, key.period, page]);
        let version =
            Sha256::digest(serde_json::to_vec(&payload).map_err(|_| ApiError::provider())?);
        let mut result = json!({
            "source":"tqsdk", "tqSymbol":key.symbol,"count":page.len(),
            "availableStart":available_start,"availableEnd":available_end,
            "hasMore":more, "nextEnd":more.then(||page[0].time-1),
            "coverage":coverage, "complete":!incomplete && !more, "warnings":warnings,
            "gapCount":count, "dataVersion":format!("{version:x}"),
            "fetchedAt":now_ms(),"timezone":"Asia/Shanghai",
        });
        let mut payload = payload;
        result["candles"] = payload[2].take();
        Ok(result)
    }
}

pub struct History {
    root: PathBuf,
    series: Mutex<IndexMap<Key, Arc<AsyncMutex<Series>>>>,
    pub calendar: Arc<RwLock<Calendar>>,
    pub range_access: RwLock<Option<bool>>,
}

impl History {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            series: Mutex::default(),
            calendar: Arc::default(),
            range_access: RwLock::default(),
        }
    }

    fn entry(&self, key: &Key) -> Arc<AsyncMutex<Series>> {
        let mut cache = self.series.lock();
        let entry = cache.shift_remove(key).unwrap_or_default();
        while cache.len() >= 8 {
            let Some(index) = cache.values().position(|s| {
                Arc::strong_count(s) == 1 && s.try_lock().is_ok_and(|data| !data.dirty)
            }) else {
                break;
            };
            cache.shift_remove_index(index);
        }
        cache.insert(key.clone(), entry.clone());
        entry
    }

    async fn fetch(
        &self,
        client: &Client,
        key: &Key,
        request: Value,
        deadline: Deadline,
    ) -> ApiResult<Batch> {
        let remaining = deadline.saturating_duration_since(Deadline::now());
        if remaining.is_zero() {
            return Err(ApiError::timeout());
        }
        let timeout_seconds = remaining.as_secs() + u64::from(remaining.subsec_nanos() != 0);
        let raw = timeout_at(deadline, client.call(request, timeout_seconds))
            .await
            .map_err(|_| ApiError::timeout())??;
        let rows = raw.as_array().ok_or_else(ApiError::provider)?;
        Ok(decode_bars(rows, key.floor, &self.calendar.read(), false))
    }

    async fn download(
        &self,
        client: &Client,
        key: &Key,
        series: &mut Series,
        (start, end): (i64, i64),
        deadline: Deadline,
    ) -> ApiResult<bool> {
        if *self.range_access.read() == Some(false) {
            return Ok(false);
        }
        let command = json!({"op":"range","symbol":key.symbol,"seconds":key.period.seconds(),
                             "start":start,"end":end});
        let mut batch = match self.fetch(client, key, command, deadline).await {
            Err(e) if e.detail["code"] == "history_permission" => {
                *self.range_access.write() = Some(false);
                return Ok(false);
            }
            other => other?,
        };
        *self.range_access.write() = Some(true);
        batch.bars.retain(|r| (start..=end).contains(&r.time));
        series.merge(batch);
        Ok(true)
    }

    async fn fill(
        &self,
        client: &Client,
        key: &Key,
        series: &mut Series,
        request: Fill<'_>,
        deadline: Deadline,
    ) -> ApiResult<Coverage> {
        let Fill { row, query, now } = request;
        let (since, until) = query.bounds(key.floor, now);
        if since > until {
            return Ok(Coverage::Current);
        }
        let span = (query.period.seconds() * 1000 * 10_000).clamp(DAY * 30, DAY * 366);
        let possible =
            |start, end| possible_bar_start(row, &self.calendar.read(), query.period, start, end);
        if !possible(since, until) && between(&series.rows, query.start, query.end).is_empty() {
            return Ok(Coverage::Current);
        }
        if let Some(last) = series.rows.last() {
            // Confirm the part of the bounded request beyond the right edge.
            // A successful range may contain no bars for a sparse contract.
            let tail = since.max(last.time + 1);
            let mut right = until;
            while possible(tail, right) {
                let left = tail.max(right - span + 1);
                if !self
                    .download(client, key, series, (left, right), deadline)
                    .await?
                {
                    return Ok(Coverage::Restricted);
                }
                if between(&series.rows, query.start, query.end).len() > query.limit {
                    break;
                }
                right = left - 1;
            }
        }
        let first = series.rows.first();
        let head_end = first.map_or(until, |b| until.min(b.time - 1));
        if since <= head_end
            && !series.prior_delivery
            && first.is_none_or(|b| b.bar_id != Some(0))
            && (query.start.is_some()
                || between(&series.rows, None, Some(until)).len() <= query.limit)
        {
            let mut right = head_end;
            while possible(since, right) {
                let left = since.max(right - span + 1);
                if !self
                    .download(client, key, series, (left, right), deadline)
                    .await?
                {
                    return Ok(Coverage::Restricted);
                }
                right = left - 1;
                if series.rows.first().is_some_and(|b| b.bar_id == Some(0))
                    || between(&series.rows, query.start, query.end).len() > query.limit
                {
                    break;
                }
            }
        }
        let holes: Vec<_> = gaps(&series.rows)
            .map(|(a, b)| (since.max(a + 1), until.min(b - 1)))
            .filter(|(a, b)| a <= b)
            .collect();
        for (left, right) in holes {
            if !self
                .download(client, key, series, (left, right), deadline)
                .await?
            {
                return Ok(Coverage::Restricted);
            }
        }
        Ok(Coverage::Current)
    }

    pub async fn page(
        &self,
        client: Option<&Client>,
        row: &Contract,
        query: Query,
    ) -> ApiResult<Value> {
        let now = now_ms();
        let deadline = Deadline::now() + Duration::from_secs(40);
        let key = Key::new(row, query.period)?;
        let mut series = self.entry(&key).lock_owned().await;
        if !series.loaded {
            let (disk, root) = (key.clone(), self.root.clone());
            series.rows = tokio::task::spawn_blocking(move || disk.load(&root))
                .await
                .map_err(|_| ApiError::provider())?
                .unwrap_or_else(|_| {
                    eprintln!("忽略不可用历史文件 {} {}", key.symbol, key.period.name());
                    Vec::new()
                });
            series.loaded = true;
        }
        let Some(client) = client else {
            return series.page(&key, query, Coverage::Cached, now);
        };
        let previous = series.synced;
        let request = json!({"op":"recent","symbol":key.symbol,"seconds":key.period.seconds(),"since":previous});
        let batch = match self.fetch(client, &key, request, deadline).await {
            Ok(batch) => batch,
            Err(error) => {
                return series
                    .page(&key, query, Coverage::Cached, now)
                    .or(Err(error));
            }
        };
        let latest = batch.bars.last().map(|b| b.time);
        series.synced = latest.or(previous);
        series.merge(batch);
        let coverage = if query.bounded() {
            let request = Fill { row, query, now };
            match self
                .fill(client, &key, &mut series, request, deadline)
                .await
            {
                Ok(coverage) => coverage,
                Err(error) if between(&series.rows, query.start, query.end).is_empty() => {
                    return Err(error);
                }
                Err(_) => Coverage::Partial,
            }
        } else if latest.is_none() {
            Coverage::Partial
        } else {
            Coverage::Current
        };
        let new_bar = previous != series.synced;
        let save = series.dirty
            && (new_bar
                || query.bounded()
                || series.last_save.is_none_or(|t| t.elapsed().as_secs() >= 60));
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            if save {
                persist(&root, &key, &mut series);
            }
            series.page(&key, query, coverage, now)
        })
        .await
        .map_err(|_| ApiError::provider())?
    }

    pub async fn flush(&self) {
        let entries = self.series.lock().clone();
        for (key, entry) in entries {
            let mut series = entry.lock_owned().await;
            if series.dirty {
                let root = self.root.clone();
                let _ =
                    tokio::task::spawn_blocking(move || persist(&root, &key, &mut series)).await;
            }
        }
    }
}

fn persist(root: &std::path::Path, key: &Key, series: &mut Series) {
    series.write_failed = key.save(root, &series.rows).is_err();
    if !series.write_failed {
        series.last_save = Some(Instant::now());
        series.dirty = false;
    }
}

#[cfg(test)]
mod tests;
