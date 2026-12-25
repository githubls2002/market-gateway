use crate::{
    error::{ApiError, ApiResult},
    time::{MAX_TIME, local, now_ms, timestamp},
};
use anyhow::{Context, Result, ensure};
use chrono::{Datelike, NaiveDate};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet, hash_map::Entry},
    fs,
    path::Path,
};

fn exchange_name(code: &str) -> Option<&'static str> {
    Some(match code {
        "CFFEX" => "中金所",
        "SHFE" => "上期所",
        "DCE" => "大商所",
        "CZCE" => "郑商所",
        "INE" => "能源中心",
        "GFEX" => "广期所",
        _ => return None,
    })
}

fn valid_instrument(symbol: &str) -> bool {
    let Some((exchange, instrument)) = symbol.split_once('.') else {
        return false;
    };
    exchange_name(exchange).is_some()
        && !instrument.is_empty()
        && instrument.len() <= 28
        && instrument.bytes().all(|c| c.is_ascii_alphanumeric())
}

fn valid_option_instrument(symbol: &str) -> bool {
    let Some((exchange, instrument)) = symbol.split_once('.') else {
        return false;
    };
    exchange_name(exchange).is_some()
        && instrument.len() <= 28
        && instrument
            .split('-')
            .all(|part| !part.is_empty() && part.bytes().all(|c| c.is_ascii_alphanumeric()))
}

fn valid_underlying(symbol: &str) -> bool {
    valid_instrument(symbol)
        || symbol
            .split_once('.')
            .is_some_and(|(exchange, instrument)| {
                matches!(exchange, "SSE" | "SZSE")
                    && instrument.len() == 6
                    && instrument.bytes().all(|c| c.is_ascii_digit())
            })
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OptionType {
    Call,
    Put,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OptionSpec {
    pub underlying_symbol: String,
    pub option_type: OptionType,
    pub strike_price: f64,
    pub exercise_year: Option<i32>,
    pub exercise_month: Option<u32>,
    pub last_exercise_at: Option<i64>,
}

impl OptionSpec {
    fn valid(&self) -> bool {
        valid_underlying(&self.underlying_symbol)
            && self.strike_price > 0.
            && self.strike_price < 1e100
    }
}

#[derive(Deserialize)]
struct Configured {
    symbol: String,
    name: String,
    exchange: String,
    exchange_name: String,
    ctp_instrument: String,
    tq_symbol: String,
    #[serde(default)]
    favorite: bool,
    delivery_year: Option<i32>,
    price_tick: Option<f64>,
    volume_multiple: Option<f64>,
    #[serde(default)]
    trading_time_day: Vec<[String; 2]>,
    #[serde(default)]
    trading_time_night: Vec<[String; 2]>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Contract {
    pub symbol: String,
    pub tq_symbol: String,
    pub name: String,
    pub exchange: String,
    pub exchange_code: String,
    pub product_id: String,
    pub price_tick: Option<f64>,
    pub price_decimals: Option<i32>,
    pub volume_multiple: Option<f64>,
    pub delivery_year: Option<i32>,
    pub delivery_month: Option<u32>,
    pub expires_at: Option<i64>,
    pub expired: Option<bool>,
    pub is_favorite: bool,
    #[serde(default)]
    pub trading_time_day: Vec<[String; 2]>,
    #[serde(default)]
    pub trading_time_night: Vec<[String; 2]>,
    pub upper_limit: Option<f64>,
    pub lower_limit: Option<f64>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub display_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub option: Option<OptionSpec>,
}

impl Contract {
    pub fn instrument(&self) -> &str {
        self.tq_symbol
            .split_once('.')
            .map_or(&self.symbol, |(_, s)| s)
    }

    // CZCE's three-digit YMM repeats every decade. Keep a separate cache and
    // discard bars through the end of the preceding delivery with the same code.
    pub fn delivery_floor(&self) -> ApiResult<i64> {
        let instrument = self.option.as_ref().map_or(self.instrument(), |option| {
            option
                .underlying_symbol
                .split_once('.')
                .map_or(self.instrument(), |(_, instrument)| instrument)
        });
        let digits = instrument.trim_start_matches(|c: char| c.is_ascii_alphabetic());
        if self.exchange_code != "CZCE"
            || digits.len() != 3
            || !digits.bytes().all(|c| c.is_ascii_digit())
        {
            return Ok(0);
        }
        let year = self.delivery_year.unwrap_or_default();
        let month: u32 = digits[1..].parse().unwrap_or_default();
        if !(1990..=2199).contains(&year)
            || year % 10 != i32::from(digits.as_bytes()[0] - b'0')
            || !(1..=12).contains(&month)
        {
            return Err(ApiError::unavailable_delivery());
        }
        let first =
            NaiveDate::from_ymd_opt(year - 10 + i32::from(month == 12), month % 12 + 1, 1).unwrap();
        Ok(timestamp(first))
    }
}

impl ApiError {
    fn unavailable_delivery() -> Self {
        Self::new(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "missing_delivery_year",
            "暂未确认郑商所合约的交割年份，请稍后重试",
        )
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub struct Filter {
    pub exchange: String,
    pub query: String,
    pub product: String,
    pub month: Option<u32>,
    pub favorite: Option<String>,
    pub offset: usize,
    pub limit: Option<usize>,
    pub kind: String,
    pub underlying: String,
}

fn compact(text: &str) -> String {
    text.split_whitespace().collect::<String>().to_lowercase()
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogCache {
    pub contracts: Vec<Contract>,
    pub updated_at: i64,
}

pub struct Catalog {
    pub rows: Vec<Contract>,
    pub source: &'static str,
    pub updated_at: Option<i64>,
    aliases: HashMap<String, usize>,
    option_count: usize,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum AliasPriority {
    Display,
    Instrument,
    Qualified,
}

fn prefer_alias(
    aliases: &mut HashMap<String, (AliasPriority, Option<usize>)>,
    key: &str,
    index: usize,
    priority: AliasPriority,
) {
    if key.is_empty() {
        return;
    }
    match aliases.entry(key.to_ascii_lowercase()) {
        Entry::Vacant(entry) => {
            entry.insert((priority, Some(index)));
        }
        Entry::Occupied(mut entry) => {
            let (previous, position) = entry.get_mut();
            if priority > *previous {
                *previous = priority;
                *position = Some(index);
            } else if priority == *previous && *position != Some(index) {
                *position = None;
            }
        }
    }
}

fn normalized_future_code(product: &str, year: Option<i32>, month: Option<u32>) -> Option<String> {
    let (year, month) = year.zip(month)?;
    Some(format!("{product}{:02}{month:02}", year % 100))
}

fn future_display_code(
    instrument: &str,
    product: &str,
    year: Option<i32>,
    month: Option<u32>,
) -> String {
    let digits = instrument.trim_start_matches(|c: char| c.is_ascii_alphabetic());
    if matches!(digits.len(), 3 | 4) && digits.bytes().all(|c| c.is_ascii_digit()) {
        return normalized_future_code(product, year, month).unwrap_or_else(|| instrument.into());
    }
    instrument.into()
}

fn year(value: &Value) -> Option<i32> {
    value
        .as_f64()
        .map(|n| n as i32)
        .filter(|v| (1990..=2199).contains(v))
}

fn month(value: &Value) -> Option<u32> {
    value
        .as_f64()
        .map(|n| n as u32)
        .filter(|v| (1..=12).contains(v))
}

fn sdk_time(value: &Value) -> Option<i64> {
    value
        .as_f64()
        .map(|n| (n * 1000.) as i64)
        .filter(|v| (1..=MAX_TIME).contains(v))
}

fn option_is_current(row: &Contract, now: i64) -> bool {
    row.option.as_ref().is_some_and(|option| {
        row.expired != Some(true)
            && row
                .expires_at
                .or(option.last_exercise_at)
                .is_none_or(|expires| expires >= now)
    })
}

fn sdk_option(symbol: String, data: &Value) -> Option<Contract> {
    if !matches!(data["ins_class"].as_str(), Some("OPTION" | "FUTURE_OPTION")) {
        return None;
    }
    let (exchange, instrument) = symbol.split_once('.')?;
    let underlying_symbol = data["underlying_symbol"].as_str()?.to_owned();
    let option_type = match data["option_class"].as_str()? {
        "CALL" => OptionType::Call,
        "PUT" => OptionType::Put,
        _ => return None,
    };
    let last_exercise_at = sdk_time(&data["last_exercise_datetime"]);
    let expires_at = sdk_time(&data["expire_datetime"]).or(last_exercise_at);
    let exercise_date = last_exercise_at.or(expires_at).map(local);
    let option = OptionSpec {
        underlying_symbol,
        option_type,
        strike_price: data["strike_price"].as_f64()?,
        exercise_year: year(&data["exercise_year"]).or_else(|| Some(exercise_date?.year())),
        exercise_month: month(&data["exercise_month"]).or_else(|| Some(exercise_date?.month())),
        last_exercise_at,
    };
    if !option.valid() {
        return None;
    }
    let delivery_year = year(&data["delivery_year"]).or_else(|| {
        let exercise_year = option.exercise_year?;
        if exchange == "CZCE" {
            // A January future can have options that exercise the preceding year.
            let (_, underlying) = option.underlying_symbol.split_once('.')?;
            let digits = underlying.trim_start_matches(|c: char| c.is_ascii_alphabetic());
            if digits.len() == 3 && digits.bytes().all(|c| c.is_ascii_digit()) {
                let year_digit = i32::from(digits.as_bytes()[0] - b'0');
                return [exercise_year, exercise_year + 1]
                    .into_iter()
                    .find(|candidate| candidate % 10 == year_digit);
            }
        }
        Some(exercise_year)
    });
    Some(Contract {
        symbol: symbol.clone(),
        tq_symbol: symbol.clone(),
        name: data["instrument_name"]
            .as_str()
            .unwrap_or(instrument)
            .into(),
        exchange: exchange_name(exchange)?.into(),
        exchange_code: exchange.into(),
        product_id: data["product_id"]
            .as_str()
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| {
                instrument
                    .split(|c: char| !c.is_ascii_alphabetic())
                    .next()
                    .unwrap_or_default()
            })
            .into(),
        price_tick: data["price_tick"].as_f64(),
        price_decimals: data["price_decs"].as_f64().map(|n| n as i32),
        volume_multiple: data["volume_multiple"].as_f64(),
        delivery_year,
        delivery_month: month(&data["delivery_month"]),
        expires_at,
        expired: Some(data["expired"] == true),
        trading_time_day: serde_json::from_value(data["trading_time_day"].clone())
            .unwrap_or_default(),
        trading_time_night: serde_json::from_value(data["trading_time_night"].clone())
            .unwrap_or_default(),
        upper_limit: data["upper_limit"].as_f64(),
        lower_limit: data["lower_limit"].as_f64(),
        display_code: instrument.into(),
        option: Some(option),
        ..Contract::default()
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Expiration<'a> {
    expires_at: Option<i64>,
    exercise_year: Option<i32>,
    exercise_month: Option<u32>,
    strikes: Vec<Strike<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Strike<'a> {
    strike_price: f64,
    calls: Vec<&'a Contract>,
    puts: Vec<&'a Contract>,
}

fn expiration_key(
    (row, option): &(&Contract, &OptionSpec),
) -> (Option<i64>, Option<i32>, Option<u32>) {
    (row.expires_at, option.exercise_year, option.exercise_month)
}

impl Catalog {
    pub fn configured() -> Result<Self> {
        let file = Path::new("contracts.json");
        let content = if file.exists() {
            fs::read_to_string(file)?
        } else {
            include_str!("../contracts.json").to_owned()
        };
        let specs: Vec<Configured> = serde_json::from_str(content.trim_start_matches('\u{feff}'))
            .context("无法解析 contracts.json")?;
        let mut rows = Vec::with_capacity(specs.len());
        for item in specs {
            ensure!(
                item.tq_symbol == format!("{}.{}", item.exchange, item.ctp_instrument),
                "contracts.json 交易所和合约代码不匹配"
            );
            rows.push(Contract {
                symbol: item.symbol,
                name: item.name,
                exchange_code: item.exchange,
                exchange: item.exchange_name,
                product_id: item
                    .ctp_instrument
                    .trim_end_matches(|c: char| c.is_ascii_digit())
                    .into(),
                tq_symbol: item.tq_symbol,
                is_favorite: item.favorite,
                delivery_year: item.delivery_year,
                price_tick: item.price_tick,
                volume_multiple: item.volume_multiple,
                trading_time_day: item.trading_time_day,
                trading_time_night: item.trading_time_night,
                ..Contract::default()
            });
        }
        Self::new(rows, "configured", None)
    }

    pub fn cached(dir: &Path) -> Option<Self> {
        let data: CatalogCache =
            serde_json::from_slice(&fs::read(dir.join("contracts.json")).ok()?).ok()?;
        Self::new(data.contracts, "cache", Some(data.updated_at)).ok()
    }

    pub fn cached_options(dir: &Path) -> Option<CatalogCache> {
        let mut data: CatalogCache =
            serde_json::from_slice(&fs::read(dir.join("options.json")).ok()?).ok()?;
        let now = now_ms();
        data.contracts.retain(|row| {
            option_is_current(row, now)
                && valid_option_instrument(&row.tq_symbol)
                && row.option.as_ref().is_some_and(OptionSpec::valid)
        });
        Some(data)
    }

    pub fn with_options(&self, options: Vec<Contract>) -> Result<Self> {
        ensure!(
            options.iter().all(|row| row.option.is_some()),
            "期权目录中包含非期权合约"
        );
        let mut rows: Vec<_> = self
            .rows
            .iter()
            .filter(|row| row.option.is_none())
            .cloned()
            .collect();
        rows.extend(options);
        Self::new(rows, self.source, self.updated_at)
    }

    pub fn new(
        mut rows: Vec<Contract>,
        source: &'static str,
        updated_at: Option<i64>,
    ) -> Result<Self> {
        ensure!(!rows.is_empty(), "合约目录为空");
        let mut symbols = HashSet::new();
        let mut ids = HashSet::new();
        let mut aliases = HashMap::new();
        let mut option_count = 0;
        for (index, row) in rows.iter_mut().enumerate() {
            let valid = if let Some(option) = &row.option {
                option_count += 1;
                valid_option_instrument(&row.tq_symbol) && option.valid()
            } else {
                valid_instrument(&row.tq_symbol)
            };
            ensure!(
                valid
                    && row.tq_symbol.split_once('.').unwrap().0 == row.exchange_code
                    && !row.symbol.is_empty()
                    && symbols.insert(row.symbol.to_ascii_lowercase())
                    && ids.insert(row.tq_symbol.to_ascii_lowercase()),
                "合约目录中存在重复或无效代码"
            );
            // Old cache files stripped the real suffix when constructing this alias.
            if row.option.is_none()
                && normalized_future_code(&row.product_id, row.delivery_year, row.delivery_month)
                    .is_some_and(|code| code.eq_ignore_ascii_case(&row.display_code))
            {
                row.display_code = future_display_code(
                    row.instrument(),
                    &row.product_id,
                    row.delivery_year,
                    row.delivery_month,
                );
            }
            prefer_alias(
                &mut aliases,
                &row.tq_symbol,
                index,
                AliasPriority::Qualified,
            );
            prefer_alias(
                &mut aliases,
                row.instrument(),
                index,
                AliasPriority::Instrument,
            );
            prefer_alias(&mut aliases, &row.symbol, index, AliasPriority::Display);
            prefer_alias(
                &mut aliases,
                &row.display_code,
                index,
                AliasPriority::Display,
            );
        }
        Ok(Self {
            rows,
            source,
            updated_at,
            aliases: aliases
                .into_iter()
                .filter_map(|(key, (_, position))| Some((key, position?)))
                .collect(),
            option_count,
        })
    }

    pub fn option_count(&self) -> usize {
        self.option_count
    }

    pub fn resolve(&self, symbol: &str) -> Option<&Contract> {
        self.aliases
            .get(&symbol.trim().to_ascii_lowercase())
            .map(|i| &self.rows[*i])
    }

    pub fn from_sdk(defaults: &Self, symbols: Vec<String>, details: Vec<Value>) -> Result<Self> {
        let info: HashMap<_, _> = details
            .iter()
            .filter_map(|item| Some((item["instrument_id"].as_str()?, item)))
            .collect();
        let mut catalog = BTreeMap::new();
        let mut complete = true;
        for symbol in symbols.into_iter().filter(|s| valid_instrument(s)) {
            let (code, local) = symbol.split_once('.').unwrap();
            let data = info.get(symbol.as_str()).copied().unwrap_or(&Value::Null);
            complete &= !data.is_null();
            let year = year(&data["delivery_year"]);
            let month = month(&data["delivery_month"]);
            let default = defaults.resolve(&symbol).filter(|row| {
                code != "CZCE"
                    || !row.is_favorite
                    || year.is_none_or(|y| {
                        local.len() >= 3
                            && row.symbol.ends_with(&format!(
                                "{:02}{}",
                                y % 100,
                                &local[local.len() - 2..]
                            ))
                    })
            });
            let product = data["product_id"]
                .as_str()
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| local.trim_end_matches(|c: char| c.is_ascii_digit()));
            let display_code = future_display_code(local, product, year, month);
            let sessions = |field: &str, fallback: fn(&Contract) -> &Vec<[String; 2]>| {
                serde_json::from_value(data[field].clone())
                    .ok()
                    .or_else(|| default.map(fallback).cloned())
                    .unwrap_or_default()
            };
            let row = Contract {
                symbol: default.map_or_else(|| symbol.clone(), |s| s.symbol.clone()),
                tq_symbol: symbol.clone(),
                name: default.map_or_else(
                    || data["instrument_name"].as_str().unwrap_or(local).to_owned(),
                    |s| s.name.clone(),
                ),
                exchange: exchange_name(code).unwrap().into(),
                exchange_code: code.into(),
                product_id: product.into(),
                price_tick: data["price_tick"].as_f64().or_else(|| default?.price_tick),
                price_decimals: data["price_decs"].as_f64().map(|n| n as i32),
                volume_multiple: data["volume_multiple"]
                    .as_f64()
                    .or_else(|| default?.volume_multiple),
                delivery_year: year.or_else(|| default?.delivery_year),
                delivery_month: month,
                expires_at: sdk_time(&data["expire_datetime"]),
                expired: Some(false),
                is_favorite: default.is_some_and(|s| s.is_favorite),
                trading_time_day: sessions("trading_time_day", |c| &c.trading_time_day),
                trading_time_night: sessions("trading_time_night", |c| &c.trading_time_night),
                upper_limit: data["upper_limit"].as_f64(),
                lower_limit: data["lower_limit"].as_f64(),
                display_code,
                option: None,
            };
            catalog.insert(symbol, row);
        }
        let source = if complete { "tqsdk" } else { "symbolsOnly" };
        Self::new(catalog.into_values().collect(), source, Some(now_ms()))
    }

    pub fn from_sdk_options(symbols: Vec<String>, details: Vec<Value>) -> Result<Vec<Contract>> {
        let info: HashMap<_, _> = details
            .iter()
            .filter_map(|item| Some((item["instrument_id"].as_str()?, item)))
            .collect();
        let has_symbols = !symbols.is_empty();
        let mut options = BTreeMap::new();
        for symbol in symbols.into_iter().filter(|s| valid_option_instrument(s)) {
            if let Some(row) = info
                .get(symbol.as_str())
                .and_then(|data| sdk_option(symbol, data))
            {
                options.insert(row.tq_symbol.clone(), row);
            }
        }
        ensure!(
            !has_symbols || !options.is_empty(),
            "期权目录未返回有效的合约明细"
        );
        let now = now_ms();
        Ok(options
            .into_values()
            .filter(|row| option_is_current(row, now))
            .collect())
    }

    fn canonical_underlying<'a>(&'a self, symbol: &'a str) -> &'a str {
        self.resolve(symbol)
            .filter(|row| row.option.is_none())
            .map_or(symbol, |row| row.tq_symbol.as_str())
    }

    pub fn option_chain(&self, underlying: &str) -> ApiResult<Value> {
        let underlying = underlying.trim();
        if underlying.is_empty() || underlying.len() > 40 {
            return Err(ApiError::query());
        }
        let canonical = self.canonical_underlying(underlying);
        let now = now_ms();
        let mut options: Vec<_> = self
            .rows
            .iter()
            .filter_map(|row| Some((row, row.option.as_ref()?)))
            .filter(|(row, option)| {
                option.underlying_symbol.eq_ignore_ascii_case(canonical)
                    && option_is_current(row, now)
            })
            .collect();
        if options.is_empty()
            && self
                .resolve(underlying)
                .is_none_or(|row| row.option.is_some())
        {
            return Err(ApiError::unknown_contract());
        }
        let canonical = options
            .first()
            .map_or(canonical, |(_, option)| option.underlying_symbol.as_str());
        options.sort_by(|a, b| {
            let (a_expiry, a_year, a_month) = expiration_key(a);
            let (b_expiry, b_year, b_month) = expiration_key(b);
            a_expiry
                .unwrap_or(i64::MAX)
                .cmp(&b_expiry.unwrap_or(i64::MAX))
                .then_with(|| a_year.cmp(&b_year))
                .then_with(|| a_month.cmp(&b_month))
                .then_with(|| a.1.strike_price.total_cmp(&b.1.strike_price))
                .then_with(|| a.0.tq_symbol.cmp(&b.0.tq_symbol))
        });
        let count = options.len();
        let mut expirations = Vec::new();
        for expiration_options in options.chunk_by(|a, b| expiration_key(a) == expiration_key(b)) {
            let (expires_at, exercise_year, exercise_month) =
                expiration_key(&expiration_options[0]);
            let mut strikes = Vec::new();
            for at_strike in
                expiration_options.chunk_by(|a, b| a.1.strike_price == b.1.strike_price)
            {
                let mut strike = Strike {
                    strike_price: at_strike[0].1.strike_price,
                    calls: Vec::new(),
                    puts: Vec::new(),
                };
                for &(row, option) in at_strike {
                    match option.option_type {
                        OptionType::Call => strike.calls.push(row),
                        OptionType::Put => strike.puts.push(row),
                    }
                }
                strikes.push(strike);
            }
            expirations.push(Expiration {
                expires_at,
                exercise_year,
                exercise_month,
                strikes,
            });
        }
        Ok(json!({"underlyingSymbol":canonical,"count":count,"expirations":expirations}))
    }

    pub fn page(&self, filter: Filter, ctp: bool) -> ApiResult<Value> {
        let limit = filter.limit.unwrap_or(500);
        let offset = filter.offset;
        if !(1..=1000).contains(&limit)
            || filter.month.is_some_and(|m| !(1..=12).contains(&m))
            || (!filter.exchange.is_empty() && !(2..=8).contains(&filter.exchange.chars().count()))
            || filter.query.chars().count() > 80
            || filter.product.chars().count() > 20
            || filter.underlying.len() > 40
        {
            return Err(ApiError::query());
        }
        let favorite = match filter
            .favorite
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            None => None,
            Some("true" | "1" | "yes" | "on" | "y" | "t") => Some(true),
            Some("false" | "0" | "no" | "off" | "n" | "f") => Some(false),
            _ => return Err(ApiError::query()),
        };
        let kind = filter.kind.trim().to_ascii_lowercase();
        let underlying = self.canonical_underlying(filter.underlying.trim());
        let options = match kind.as_str() {
            "future" => Some(false),
            "option" => Some(true),
            "all" => None,
            "" => Some(!underlying.is_empty()),
            _ => return Err(ApiError::query()),
        };
        let exchange = filter.exchange.trim().to_ascii_uppercase();
        let product = filter.product.trim();
        let query = compact(&filter.query);
        let now = now_ms();
        let matches = self.rows.iter().filter(|row| {
            let row_month = row
                .option
                .as_ref()
                .map_or(row.delivery_month, |option| option.exercise_month);
            options.is_none_or(|option| row.option.is_some() == option)
                && (row.option.is_none() || option_is_current(row, now))
                && (underlying.is_empty()
                    || row.option.as_ref().is_some_and(|option| {
                        option.underlying_symbol.eq_ignore_ascii_case(underlying)
                    }))
                && (exchange.is_empty()
                    || row.exchange_code == exchange
                    || row.exchange == exchange)
                && (product.is_empty() || row.product_id.eq_ignore_ascii_case(product))
                && (filter.month.is_none() || row_month == filter.month)
                && favorite.is_none_or(|f| row.is_favorite == f)
                && (query.is_empty()
                    || [
                        &row.symbol,
                        &row.name,
                        &row.tq_symbol,
                        &row.product_id,
                        &row.display_code,
                    ]
                    .iter()
                    .any(|field| compact(field).contains(&query)))
        });
        let mut total = 0;
        let mut contracts = Vec::new();
        for row in matches {
            if total >= offset && contracts.len() < limit {
                let mut item = json!(row);
                if ctp {
                    item["tqSymbol"] = json!("");
                }
                contracts.push(item);
            }
            total += 1;
        }
        Ok(
            json!({"contracts":contracts,"total":total,"offset":offset,"limit":limit,
                  "hasMore":offset.saturating_add(contracts.len()) < total}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn future_short_code_survives_suffix_aliases_and_old_caches() {
        let defaults = Catalog::configured().unwrap();
        let details = vec![
            json!({"instrument_id":"DCE.l2701","product_id":"l","delivery_year":2027,"delivery_month":1}),
            json!({"instrument_id":"DCE.l2701F","product_id":"l","delivery_year":2027,"delivery_month":1}),
        ];
        let catalog = Catalog::from_sdk(
            &defaults,
            vec!["DCE.l2701".into(), "DCE.l2701F".into()],
            details,
        )
        .unwrap();
        assert_eq!(catalog.resolve("l2701").unwrap().tq_symbol, "DCE.l2701");
        assert_eq!(catalog.resolve("l2701f").unwrap().display_code, "l2701F");
        let mut rows = catalog.rows;
        rows[1].display_code = "l2701".into();
        let dir = tempfile::tempdir().unwrap();
        let cache = json!({"updatedAt": 1, "contracts": rows});
        fs::write(dir.path().join("contracts.json"), cache.to_string()).unwrap();
        let catalog = Catalog::cached(dir.path()).unwrap();
        assert_eq!(catalog.resolve("l2701").unwrap().tq_symbol, "DCE.l2701");
        assert_eq!(catalog.resolve("l2701f").unwrap().display_code, "l2701F");
        let mut rows = catalog.rows;
        let mut duplicate = rows[0].clone();
        duplicate.exchange_code = "SHFE".into();
        duplicate.tq_symbol = "SHFE.l2701".into();
        duplicate.symbol.clone_from(&duplicate.tq_symbol);
        rows.push(duplicate);
        let ambiguous = Catalog::new(rows, "test", None).unwrap();
        assert!(ambiguous.resolve("l2701").is_none());
        assert!(ambiguous.resolve("SHFE.l2701").is_some());
    }

    fn option_detail(symbol: &str, underlying: &str, side: &str, strike: f64) -> Value {
        let expiry = timestamp(NaiveDate::from_ymd_opt(2090, 12, 15).unwrap()) / 1000;
        json!({"instrument_id":symbol,"ins_class":"OPTION","underlying_symbol":underlying,
            "option_class":side,"strike_price":strike,"last_exercise_datetime":expiry,
            "expire_datetime":expiry, "price_tick":0.2})
    }

    #[test]
    fn option_list_and_chain_use_distinct_contract_codes() {
        let defaults = Catalog::configured().unwrap();
        let details = vec![
            option_detail("CFFEX.IO9012-C-4100", "SSE.000300", "CALL", 4100.),
            option_detail("CFFEX.IO9012-C-4000", "SSE.000300", "CALL", 4000.),
            option_detail("CFFEX.IO9012-P-4000", "SSE.000300", "PUT", 4000.),
            option_detail("CZCE.MA101C2500", "CZCE.MA101", "CALL", 2500.),
        ];
        let symbols = details
            .iter()
            .map(|row| row["instrument_id"].as_str().unwrap().to_owned())
            .collect();
        let catalog = defaults
            .with_options(Catalog::from_sdk_options(symbols, details).unwrap())
            .unwrap();
        assert_eq!(
            catalog.resolve("io9012-c-4000").unwrap().tq_symbol,
            "CFFEX.IO9012-C-4000"
        );
        let commodity = catalog.resolve("MA101C2500").unwrap();
        assert_eq!(commodity.delivery_year, Some(2091));
        assert_eq!(
            commodity.delivery_floor().unwrap(),
            timestamp(NaiveDate::from_ymd_opt(2081, 2, 1).unwrap())
        );
        assert_eq!(
            catalog.page(Filter::default(), false).unwrap()["total"],
            defaults.rows.len()
        );
        let filter = Filter {
            kind: "option".into(),
            underlying: "sse.000300".into(),
            month: Some(12),
            ..Default::default()
        };
        let page = catalog.page(filter, false).unwrap();
        assert_eq!(page["total"], 3);
        assert_eq!(
            page["contracts"][0]["option"]["underlyingSymbol"],
            "SSE.000300"
        );
        let chain = catalog.option_chain("sse.000300").unwrap();
        assert_eq!(chain["underlyingSymbol"], "SSE.000300");
        assert_eq!(chain["count"], 3);
        let first = &chain["expirations"][0]["strikes"][0];
        assert_eq!(first["strikePrice"], 4000.);
        assert_eq!(first["calls"][0]["tqSymbol"], "CFFEX.IO9012-C-4000");
        assert_eq!(first["puts"][0]["tqSymbol"], "CFFEX.IO9012-P-4000");
        assert_eq!(catalog.option_chain("fu2703").unwrap()["count"], 0);
        assert_eq!(
            catalog.option_chain("SHFE.unknown").unwrap_err().status,
            axum::http::StatusCode::NOT_FOUND
        );
    }
}
