use super::{Environment, invalid_request, refused, risk::Rules};
use crate::{
    catalog::Contract,
    error::{ApiError, ApiResult},
    feed::Source,
    market::Market,
    quotes::price,
    time::{clock_seconds, local},
};
use chrono::Timelike;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct LimitOrder {
    pub generation: u64,
    pub client_id: String,
    source: String,
    symbol: String,
    side: String,
    offset: String,
    volume: i64,
    price: f64,
    quote_time: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Cancel {
    pub generation: u64,
    pub client_id: String,
    pub id: String,
}

#[derive(Clone)]
pub struct Ticket {
    pub client_id: String,
    pub generation: u64,
    pub instrument: String,
    pub exchange: String,
    pub side: String,
    pub offset: String,
    pub volume: i64,
    pub price: f64,
    pub trading_day: Option<String>,
}

pub fn valid_action(id: &str, generation: u64) -> bool {
    generation > 0
        && (12..=64).contains(&id.len())
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}

pub fn ref_parts(key: &str) -> Option<(i32, i32, &str)> {
    let mut parts = key.split(':');
    let integer = |s: &str| {
        let digits = s.strip_prefix('-').unwrap_or(s);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        s.parse::<i32>().ok()
    };
    let front = integer(parts.next()?)?;
    let session = integer(parts.next()?)?;
    let reference = parts.next()?;
    if parts.next().is_some()
        || !(1..=12).contains(&reference.len())
        || !reference.bytes().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    Some((front, session, reference))
}

fn valid_symbol(symbol: &str) -> bool {
    if symbol.len() > 32 {
        return false;
    }
    let instrument = if let Some((code, local)) = symbol.split_once('.') {
        if code.is_empty() || !code.bytes().all(|c| c.is_ascii_uppercase()) {
            return false;
        }
        local
    } else {
        symbol
    };
    let digits = instrument.trim_start_matches(|c: char| c.is_ascii_alphabetic());
    let product_len = instrument.len() - digits.len();
    let digits = digits
        .strip_suffix('F')
        .or_else(|| digits.strip_suffix('f'))
        .unwrap_or(digits);
    (1..=4).contains(&product_len)
        && (3..=4).contains(&digits.len())
        && digits.bytes().all(|c| c.is_ascii_digit())
}

pub fn in_session(row: &Contract, now: i64) -> bool {
    let seconds = local(now).num_seconds_from_midnight();
    row.trading_time_day
        .iter()
        .chain(&row.trading_time_night)
        .any(|[start, end]| {
            let Some((start, mut end)) = clock_seconds(start).zip(clock_seconds(end)) else {
                return false;
            };
            if end < start {
                end += 86_400;
            }
            (start..end).contains(&seconds) || (start..end).contains(&(seconds + 86_400))
        })
}

fn valid_tick(limit: f64, tick: Option<f64>) -> bool {
    let Some(step) = price(tick) else {
        return false;
    };
    let decimal = |number: f64| number.to_string().parse::<Decimal>().ok();
    decimal(limit)
        .zip(decimal(step))
        .is_some_and(|(p, t)| t > Decimal::ZERO && (p % t).is_zero())
}

impl LimitOrder {
    pub fn validate(&self, environment: Environment) -> ApiResult<()> {
        let allowed = match environment {
            Environment::Intraday => matches!(self.source.as_str(), "auto" | "simnow" | "tqsdk"),
            Environment::Replay => self.source == crate::replay::ID,
        };
        if !valid_action(&self.client_id, self.generation)
            || !valid_symbol(&self.symbol)
            || !allowed
            || !matches!(self.side.as_str(), "buy" | "sell")
            || !matches!(
                self.offset.as_str(),
                "open" | "close" | "closeToday" | "closeYesterday"
            )
            || !(1..=99).contains(&self.volume)
            || !(self.price > 0. && self.price < 1e10)
            || self.quote_time <= 0
        {
            return Err(invalid_request());
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn check(&self, market: &Market, now: i64) -> ApiResult<Ticket> {
        self.check_in(market, now, Environment::Intraday)
    }

    #[cfg(test)]
    pub fn check_in(
        &self,
        market: &Market,
        now: i64,
        environment: Environment,
    ) -> ApiResult<Ticket> {
        self.check_with(market, now, environment, &Rules::new())
    }

    pub(super) fn check_with(
        &self,
        market: &Market,
        now: i64,
        environment: Environment,
        rules: &Rules,
    ) -> ApiResult<Ticket> {
        self.validate(environment)?;
        let reject = |msg| ApiError::invalid("invalid_order", msg);
        let catalog = market.directory(Source::Tq);
        let row = catalog
            .resolve(&self.symbol)
            .filter(|row| row.option.is_none() && row.symbol == self.symbol)
            .ok_or_else(|| reject("请使用合约目录中的具体期货合约"))?;
        let spec = rules.get(&row.tq_symbol);
        if spec.is_none()
            && (row.expired == Some(true) || row.expires_at.is_some_and(|stamp| stamp <= now))
        {
            return Err(reject("该合约已过期或不在有效目录中"));
        }
        let split = matches!(row.exchange_code.as_str(), "SHFE" | "INE");
        if self.offset != "open" && (self.offset == "close") == split {
            return Err(reject(
                "上期所和能源中心请区分平今与平昨，其他交易所请选择平仓",
            ));
        }
        if !valid_tick(self.price, spec.map(|s| s.tick).or(row.price_tick)) {
            return Err(reject("限价须符合合约的最小变动价位"));
        }
        let replay = environment == Environment::Replay;
        let (upper, lower, day) = if replay {
            // The TTS trading session and recorded ticks have different clocks.
            // Never substitute today's limits or the live exchange timetable.
            let quote = market.replay.order_quote(row, self.quote_time, now)?;
            let upper = price(quote["upperLimit"].as_f64());
            let lower = price(quote["lowerLimit"].as_f64());
            if !matches!((lower,upper),(Some(l),Some(h)) if h>l) {
                return Err(reject("缺少有效的回放涨跌停价格，暂不可委托"));
            }
            (upper, lower, None)
        } else {
            let source = Source::parse(&self.source).ok_or_else(invalid_request)?;
            if !in_session(row, now) {
                return Err(reject("当前不在该合约的交易时段，未发送委托"));
            }
            let (upper, lower, day) = market.order_quote(source, row, self.quote_time, now)?;
            (Some(upper), Some(lower), Some(day))
        };
        if upper.is_some_and(|p| self.price > p) || lower.is_some_and(|p| self.price < p) {
            return Err(reject("限价超出当前涨跌停范围"));
        }
        Ok(Ticket {
            client_id: self.client_id.clone(),
            generation: self.generation,
            instrument: row.instrument().into(),
            exchange: row.exchange_code.clone(),
            side: self.side.clone(),
            offset: self.offset.clone(),
            volume: self.volume,
            price: self.price,
            trading_day: day,
        })
    }
}

impl Ticket {
    pub fn check_positions(&self, positions: &[Value]) -> ApiResult<()> {
        let bucket = match self.offset.as_str() {
            "open" => return Ok(()),
            "close" => "volume",
            "closeToday" => "today",
            "closeYesterday" => "yesterday",
            _ => return Err(invalid_request()),
        };
        let side = if self.side == "buy" { "short" } else { "long" };
        let free: i64 = positions
            .iter()
            .filter(|p| {
                p["instrument"] == self.instrument
                    && p["side"] == side
                    && p["speculative"] == true
                    && (p["exchange"] == "" || p["exchange"] == self.exchange)
            })
            .map(|p| (p[bucket].as_i64().unwrap_or(0) - p["frozen"].as_i64().unwrap_or(0)).max(0))
            .sum();
        if self.volume > free {
            return Err(refused("可平持仓不足，请核对今昨仓、冻结手数和买卖方向"));
        }
        Ok(())
    }
}

pub fn offset_name(value: &Value) -> &'static str {
    match value.as_str() {
        Some("0") => "open",
        Some("1") => "close",
        Some("3") => "closeToday",
        Some("4") => "closeYesterday",
        _ => "other",
    }
}

pub fn offset_code(value: &str) -> ApiResult<&'static str> {
    match value {
        "open" => Ok("0"),
        "close" => Ok("1"),
        "closeToday" => Ok("3"),
        "closeYesterday" => Ok("4"),
        _ => Err(invalid_request()),
    }
}
