use super::{
    Environment,
    journal::Journal,
    orders::{Cancel, Ticket, offset_code, offset_name, ref_parts},
    refused,
    risk::{Holds, Instrument, Rules},
    session_lost,
};
use crate::{error::ApiResult, quotes::number, transport::Client};
use indexmap::IndexMap;
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};
use tokio::time::Instant;

const QUERIES: [&str; 4] = ["TradingAccount", "InvestorPosition", "Order", "Trade"];
const MAX_INSTRUMENT_ATTEMPTS: u8 = 3;
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

struct Cancellation {
    request: u64,
    sent: Instant,
}
struct Query {
    name: &'static str,
    request: u64,
    start: Instant,
    rows: Vec<Value>,
}

pub struct Desk {
    pub(super) environment: Environment,
    client: Client,
    phase: &'static str,
    message: String,
    warning: String,
    last_error: String,
    day: String,
    front: i64,
    session: i64,
    reference: u64,
    req: u64,
    generation: u64,
    deadline: Instant,
    query: Option<Query>,
    next_query: Instant,
    query_index: usize,
    updates: HashMap<&'static str, Instant>,
    balance: Value,
    positions: Vec<Value>,
    orders: IndexMap<String, Value>,
    trades: IndexMap<String, Value>,
    actions: HashMap<u64, (&'static str, String)>,
    canceling: HashMap<String, Cancellation>,
    journal: Journal,
    holds: Holds,
    pub(super) rules: Rules,
    instrument_attempts: u8,
    margin_request: Option<String>,
    margin_in_flight: Option<String>,
    last_query_was_margin: bool,
    last_fill: Option<u64>,
    reconciling: bool,
}

impl Desk {
    #[cfg(test)]
    pub fn new(client: Client) -> Self {
        Self::for_environment(
            client,
            Environment::Intraday,
            Journal::open(std::path::Path::new(":memory:"), "test".into()).unwrap(),
        )
    }

    pub fn for_environment(client: Client, environment: Environment, journal: Journal) -> Self {
        Self {
            environment,
            client,
            phase: "connecting",
            message: if environment == Environment::Replay {
                "正在连接 OpenCTP 7×24 回放"
            } else {
                "正在连接 OpenCTP 盘中仿真"
            }
            .into(),
            warning: String::new(),
            last_error: String::new(),
            day: String::new(),
            front: 0,
            session: 0,
            reference: 0,
            req: 0,
            generation: 0,
            deadline: Instant::now() + Duration::from_secs(20),
            query: None,
            next_query: Instant::now(),
            query_index: 0,
            updates: HashMap::new(),
            balance: json!({}),
            positions: Vec::new(),
            orders: IndexMap::new(),
            trades: IndexMap::new(),
            actions: HashMap::new(),
            canceling: HashMap::new(),
            journal,
            holds: Holds::default(),
            rules: Rules::new(),
            instrument_attempts: 0,
            margin_request: None,
            margin_in_flight: None,
            last_query_was_margin: false,
            last_fill: None,
            reconciling: false,
        }
    }

    fn phase(&mut self, phase: &'static str, message: &str, seconds: u64) {
        self.phase = phase;
        self.message = message.into();
        self.deadline = Instant::now() + Duration::from_secs(seconds);
    }

    fn fail(&mut self, message: &str) {
        self.phase("failed", message, 0);
        self.query = None;
    }

    async fn request(&mut self, name: &str, values: Value) -> ApiResult<i64> {
        self.req += 1;
        let data = json!({"op":name,"req":self.req,"values":values});
        let reply = self.client.call(data, 4).await;
        if let Ok(value) = reply
            && let Some(code) = value.as_i64()
        {
            return Ok(code);
        }
        self.fail("仿真连接中断，请重新登录并核对委托，勿重复提交");
        Err(session_lost())
    }

    pub async fn event(&mut self, mut event: Value) -> ApiResult<()> {
        if self.phase == "failed" {
            return Ok(());
        }
        let row = event["row"].take();
        let kind = event["event"].as_str().unwrap_or("Invalid");
        let req = event["req"].as_u64().unwrap_or(0);
        let code = event["code"].as_i64().unwrap_or(0);
        let error = format!("仿真柜台返回错误（{code}）");
        match kind {
            "Invalid" => self.fail("柜台回报解析失败，请重新登录核对"),
            "Disconnected" => {
                self.phase("reconnecting", "仿真连接已断开，正在重连", 60);
                self.query = None;
            }
            "Connected" => {
                self.phase(
                    "login",
                    if self.environment == Environment::Replay {
                        "正在登录 7×24 账户"
                    } else {
                        "正在登录 OpenCTP 盘中仿真"
                    },
                    20,
                );
                let result = self.request("UserLogin", Value::Null).await?;
                if result != 0 {
                    self.fail(&format!("仿真登录请求未发出（{result}）"));
                }
            }
            "Login" if self.phase == "login" && req == self.req => {
                if code != 0 {
                    self.fail(&error);
                    return Ok(());
                }
                let day = row["TradingDay"].as_str().unwrap_or_default();
                let Some((front, session)) = row["FrontID"]
                    .as_i64()
                    .zip(row["SessionID"].as_i64())
                    .filter(|_| {
                        day.len() == 8 && chrono::NaiveDate::parse_from_str(day, "%Y%m%d").is_ok()
                    })
                else {
                    self.fail("仿真登录无有效交易日或会话");
                    return Ok(());
                };
                self.front = front;
                self.session = session;
                self.day = day.to_owned();
                let reference = text(&row["MaxOrderRef"]).parse().unwrap_or_default();
                self.reference = self.reference.max(reference);
                self.phase("confirm", "确认模拟结算信息", 20);
                let result = self.request("SettlementInfoConfirm", Value::Null).await?;
                if result != 0 {
                    self.fail(&format!("模拟结算确认失败（{result}）"));
                }
            }
            "Confirm" if self.phase == "confirm" && req == self.req => {
                if code != 0 {
                    self.fail(&error);
                    return Ok(());
                }
                // Allow the normal account sync even when all contract requests time out.
                self.phase(
                    "syncing",
                    "正在同步合约、资金、持仓与当日委托",
                    35 + QUERY_TIMEOUT.as_secs() * u64::from(MAX_INSTRUMENT_ATTEMPTS),
                );
                if self.journal.restore(&self.day).is_err() {
                    self.fail("读取仿真请求流水失败，请核对本地存储与柜台");
                    return Ok(());
                }
                self.holds = Holds::default();
                self.rules.clear();
                self.instrument_attempts = 0;
                self.margin_request = None;
                self.margin_in_flight = None;
                self.last_query_was_margin = false;
                self.last_fill = None;
                self.generation += 1;
                self.orders.clear();
                self.trades.clear();
                self.positions.clear();
                self.balance = json!({});
                self.canceling.clear();
                self.reference = self
                    .reference
                    .max(self.journal.max_reference(self.front, self.session));
                self.reconciling = self.journal.unresolved_insert();
                for key in self.journal.pending_cancels() {
                    self.canceling.insert(
                        key,
                        Cancellation {
                            request: 0,
                            sent: Instant::now(),
                        },
                    );
                }
                self.actions.clear();
                self.updates.clear();
                self.warning.clear();
                self.last_error.clear();
                self.next_query = Instant::now();
                self.query = None;
                self.query_index = 0;
            }
            "Error" if matches!(self.phase, "login" | "confirm") && req == self.req => {
                self.fail(&error)
            }
            _ if matches!(self.phase, "ready" | "syncing") => {
                if self.query.as_ref().is_some_and(|q| q.request == req)
                    && (kind.starts_with("Query") || kind == "Error")
                {
                    self.query_event(kind, row, code, event["last"] == true);
                } else if kind == "Order" {
                    self.merge_order(&row, None);
                } else if kind == "Trade" {
                    if self.merge_trade(&row) {
                        self.last_fill = Some(self.req);
                    }
                } else if code != 0 && matches!(kind, "InsertError" | "CancelError" | "Error") {
                    let (action, key) = self.actions.remove(&req).unwrap_or_else(|| {
                        let front = row["FrontID"].as_i64().unwrap_or(self.front);
                        let session = row["SessionID"].as_i64().unwrap_or(self.session);
                        let action = if kind == "InsertError" {
                            "InsertError"
                        } else {
                            "CancelError"
                        };
                        (
                            action,
                            format!("{front}:{session}:{}", text(&row["OrderRef"])),
                        )
                    });
                    if action == "CancelError"
                        && self
                            .canceling
                            .get(&key)
                            .is_none_or(|c| req != 0 && req != c.request)
                    {
                        return Ok(());
                    }
                    if let Some(order) = self
                        .orders
                        .get_mut(&key)
                        .filter(|o| !final_status(&o["status"]))
                    {
                        if action == "InsertError" {
                            self.holds.order(&key, "rejected", 0, self.req);
                            self.journal.resolve(&key, false, "rejected");
                            order["status"] = json!("rejected");
                            order["cancelable"] = json!(false);
                        }
                        order["message"] = json!(error);
                    }
                    if action == "CancelError" {
                        self.cancel_complete(&key, "rejected");
                    }
                    self.last_error = error;
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub async fn tick(&mut self) -> ApiResult<()> {
        let now = Instant::now();
        if !matches!(self.phase, "ready" | "failed") && now > self.deadline {
            self.fail("OpenCTP 连接或同步超时，请检查账号及仿真环境");
        }
        if !matches!(self.phase, "syncing" | "ready") {
            return Ok(());
        }
        if self
            .query
            .as_ref()
            .is_some_and(|q| q.start.elapsed() >= QUERY_TIMEOUT)
        {
            self.query_error("查询超时");
        }
        if self.query.is_some() || now < self.next_query || self.phase == "failed" {
            return Ok(());
        }
        let want_instruments =
            self.rules.is_empty() && self.instrument_attempts < MAX_INSTRUMENT_ATTEMPTS;
        let (name, values) = if want_instruments {
            ("Instrument", Value::Null)
        } else if !self.last_query_was_margin
            && let Some(symbol) = &self.margin_request
        {
            let (exchange, id) = symbol.split_once('.').ok_or_else(session_lost)?;
            (
                "InstrumentMarginRate",
                json!({"ExchangeID":exchange,"InstrumentID":id}),
            )
        } else {
            (QUERIES[self.query_index], Value::Null)
        };
        self.next_query = now + Duration::from_millis(1200);
        let code = self.request(&format!("Qry{name}"), values).await?;
        // A delayed margin query must not starve the four account queries.
        self.last_query_was_margin = name == "InstrumentMarginRate";
        if matches!(code, -2 | -3) && name != "Instrument" {
            return Ok(());
        }
        match name {
            "Instrument" => self.instrument_attempts += 1,
            "InstrumentMarginRate" => self.margin_in_flight = self.margin_request.take(),
            _ => self.query_index = (self.query_index + 1) % QUERIES.len(),
        }
        self.query = Some(Query {
            name,
            request: self.req,
            start: now,
            rows: Vec::new(),
        });
        if code != 0 {
            self.query_error(&format!("查询请求失败（{code}）"));
        }
        Ok(())
    }

    fn query_error(&mut self, message: &str) {
        if let Some(query) = self.query.take() {
            if matches!(query.name, "Instrument" | "InstrumentMarginRate") {
                self.margin_in_flight = None;
                self.last_error = format!("OpenCTP 合约或保证金查询失败，{message}，请核对后重试");
                return;
            }
            self.updates.remove(query.name);
        }
        if self.phase == "syncing" {
            self.fail(&format!("初始同步失败，{message}"));
        } else {
            self.warning = format!("柜台数据暂未更新，{message}");
        }
    }

    fn query_event(&mut self, kind: &str, row: Value, code: i64, last: bool) {
        let Some(query) = self.query.as_mut() else {
            return;
        };
        if code != 0 || kind.strip_prefix("Query") != Some(query.name) {
            self.query_error("柜台查询失败");
            return;
        }
        if row.as_object().is_some_and(|o| !o.is_empty()) {
            query.rows.push(row);
        }
        if !last {
            return;
        }
        let name = query.name;
        let request = query.request;
        let rows = std::mem::take(&mut query.rows);
        if matches!(name, "InvestorPosition" | "TradingAccount")
            && self.last_fill.is_some_and(|r| r >= request)
        {
            self.query = None;
            return;
        }
        match name {
            "Instrument" => {
                self.rules = rows.iter().filter_map(Instrument::decode).collect();
                if self.rules.is_empty() {
                    self.last_error = "OpenCTP 未返回有效期货合约".into();
                } else {
                    self.last_error.clear();
                }
                self.query = None;
                return;
            }
            "InstrumentMarginRate" => {
                if let Some(symbol) = self.margin_in_flight.take()
                    && let Some(spec) = self.rules.get_mut(&symbol)
                {
                    for row in rows {
                        if let Some((ex, id)) = symbol.split_once('.')
                            && row["InstrumentID"] == id
                            && (row["ExchangeID"] == ex || row["ExchangeID"] == "")
                        {
                            spec.apply_rates(&row);
                        }
                    }
                }
                self.query = None;
                return;
            }
            "TradingAccount" => {
                let Some(account) = rows
                    .iter()
                    .find(|r| matches!(r["CurrencyID"].as_str(), Some("CNY" | "") | None))
                else {
                    self.query_error("未获取人民币仿真资金");
                    return;
                };
                if account["TradingDay"]
                    .as_str()
                    .is_some_and(|d| !d.is_empty() && d != self.day)
                {
                    self.fail("资金交易日已变化，请重新登录核对账户");
                    return;
                }
                if !self.holds.reconcile(true, request) {
                    self.query = None;
                    return;
                }
                self.balance = json!({});
                for key in [
                    "Balance",
                    "Available",
                    "CurrMargin",
                    "PositionProfit",
                    "CloseProfit",
                    "Commission",
                ] {
                    self.balance[key] = json!(number(&account[key]));
                }
            }
            "InvestorPosition" => {
                if !self.holds.reconcile(false, request) {
                    self.query = None;
                    return;
                }
                self.positions = rows.iter().filter_map(position).collect();
            }
            "Order" => {
                for order in rows {
                    self.merge_order(&order, Some(request));
                }
                if self.reconciling && !self.journal.unresolved_insert() {
                    self.reconciling = false;
                    self.updates.remove("InvestorPosition");
                    self.updates.remove("TradingAccount");
                }
            }
            "Trade" => {
                for trade in rows {
                    self.merge_trade(&trade);
                }
            }
            _ => return,
        }
        self.query = None;
        self.updates.insert(name, Instant::now());
        if self.updates.len() == QUERIES.len() {
            self.phase(
                "ready",
                if self.environment == Environment::Replay {
                    "OpenCTP 7×24 回放已连接"
                } else {
                    "OpenCTP 盘中仿真已连接"
                },
                0,
            );
            self.warning.clear();
        }
    }

    fn cancel_complete(&mut self, key: &str, result: &str) {
        if let Some(c) = self.canceling.remove(key) {
            self.actions.remove(&c.request);
        }
        self.journal.resolve(key, true, result);
    }

    fn merge_order(&mut self, row: &Value, query: Option<u64>) {
        let key = format!(
            "{}:{}:{}",
            text(&row["FrontID"]),
            text(&row["SessionID"]),
            text(&row["OrderRef"])
        );
        if ref_parts(&key).is_none() {
            return;
        }
        let status = match (
            row["OrderSubmitStatus"].as_str(),
            row["OrderStatus"].as_str(),
        ) {
            (Some("4"), _) => "rejected",
            (_, Some("0")) => "filled",
            (_, Some("1")) => "partial",
            (_, Some("2")) => "partialCanceled",
            (_, Some("3" | "c")) => "working",
            (_, Some("4" | "5")) => "canceled",
            (_, Some("a")) => "pending",
            (_, Some("b")) => "waiting",
            _ => "unknown",
        };
        if let Some(prev) = self.orders.get(&key) {
            let filled = prev["filled"].as_i64().unwrap_or(0);
            if final_status(&prev["status"])
                || filled > row["VolumeTraded"].as_i64().unwrap_or(0)
                || (matches!(prev["status"].as_str(), Some("working" | "partial"))
                    && matches!(status, "pending" | "unknown"))
            {
                return;
            }
        }
        let pending = self.canceling.get(&key);
        let fresh = pending.is_some_and(|c| query.is_none_or(|q| q > c.request));
        let timeout = pending.is_some_and(|c| c.sent.elapsed() >= Duration::from_secs(10));
        if row["OrderSubmitStatus"] == "5" && fresh {
            self.cancel_complete(&key, "rejected");
            self.last_error = row["StatusMsg"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or("柜台拒绝撤单")
                .into();
        } else if fresh
            && timeout
            && query.is_some()
            && matches!(status, "working" | "partial" | "waiting")
            && row["OrderSubmitStatus"] == "3"
        {
            self.cancel_complete(&key, "still_working");
            self.last_error = "撤单超时，柜台复查仍为挂单，请核对后手动撤单".into();
        }
        if matches!(
            status,
            "filled" | "partialCanceled" | "canceled" | "rejected"
        ) {
            self.cancel_complete(&key, "terminal");
            self.actions.retain(|_, (_, id)| *id != key);
        }
        if !matches!(status, "pending" | "unknown") {
            self.journal.resolve(&key, false, "reported");
        }
        self.holds.order(
            &key,
            status,
            row["VolumeTraded"].as_i64().unwrap_or(0),
            self.req,
        );
        let order = json!({"id":key,"instrument":row["InstrumentID"],"exchange":row["ExchangeID"],
            "side":direction(row),"offset":offset_name(&row["CombOffsetFlag"]),
            "price":number(&row["LimitPrice"]),"volume":row["VolumeTotalOriginal"],"filled":row["VolumeTraded"],
            "time":row["InsertTime"],"status":status,"message":row["StatusMsg"],"systemId":row["OrderSysID"],
            "cancelable":matches!(status,"working"|"partial"|"waiting")});
        self.orders.insert(key, order);
    }

    fn merge_trade(&mut self, row: &Value) -> bool {
        let id = [
            "ExchangeID",
            "TradingDay",
            "TradeID",
            "OrderSysID",
            "Direction",
        ]
        .iter()
        .map(|k| text(&row[*k]))
        .collect::<Vec<_>>()
        .join(":");
        let value = json!({"id":id,"instrument":row["InstrumentID"],"exchange":row["ExchangeID"],
            "side":direction(row),"offset":offset_name(&row["OffsetFlag"]),"price":number(&row["Price"]),
            "volume":row["Volume"],"time":row["TradeTime"],"date":row["TradeDate"],"ref":row["OrderRef"]});
        self.trades.insert(id, value).is_none()
    }

    fn can_insert(&self) -> bool {
        self.phase == "ready"
            && !self.rules.is_empty()
            && !self.journal.failed
            && !self.reconciling
            && QUERIES.iter().all(|key| {
                self.updates
                    .get(key)
                    .is_some_and(|stamp| stamp.elapsed() < Duration::from_secs(20))
            })
    }

    pub async fn place(&mut self, ticket: &Ticket) -> ApiResult<()> {
        if !self.can_insert() || ticket.generation != self.generation {
            return Err(refused("账户已重连或数据未同步，请刷新后重新确认"));
        }
        if self.environment == Environment::Intraday
            && ticket.trading_day.as_ref() != Some(&self.day)
        {
            return Err(refused("柜台与行情交易日不同，请核对"));
        }
        let symbol = format!("{}.{}", ticket.exchange, ticket.instrument);
        let spec = self
            .rules
            .get(&symbol)
            .ok_or_else(|| refused("OpenCTP 未提供该期货合约"))?;
        if !spec.active
            || (!spec.expires.is_empty() && spec.expires < self.day)
            || ticket.volume < spec.min
            || ticket.volume > spec.max
        {
            return Err(refused("合约不可交易、已过期或手数不符合 OpenCTP 限制"));
        }
        let margin = if ticket.offset == "open" {
            if number(&self.balance["Available"]).is_none_or(|v| v <= 0.) {
                return Err(refused("开仓可用资金不足或资金尚未确认"));
            }
            let Some(amount) = spec.margin(ticket) else {
                if self.margin_in_flight.is_none() && self.margin_request.is_none() {
                    self.margin_request = Some(symbol);
                }
                return Err(refused(
                    "缺少保证金参数，正在向 OpenCTP 查询，请稍后重新确认",
                ));
            };
            amount
        } else {
            0.
        };
        self.holds
            .check(ticket, &self.positions, &self.balance, margin)?;
        if self.reference >= 999_999_999_999 {
            return Err(refused("仿真委托编号超出范围，请重新登录"));
        }
        self.reference += 1;
        let reference = self.reference.to_string();
        let values = json!({"ExchangeID":ticket.exchange,"InstrumentID":ticket.instrument,"OrderRef":reference,
            "Direction":if ticket.side=="buy" {"0"} else {"1"},"CombOffsetFlag":offset_code(&ticket.offset)?,
            "VolumeTotalOriginal":ticket.volume,"LimitPrice":ticket.price});
        let key = format!("{}:{}:{reference}", self.front, self.session);
        self.journal.reserve(&ticket.client_id, &key, false)?;
        let code = self.request("OrderInsert", values).await?;
        if code != 0 {
            self.journal.resolve(&key, false, "not_sent");
            return Err(refused(&format!("仿真委托未发出（{code}）")));
        }
        self.holds.reserve(key.clone(), ticket, margin);
        self.actions.insert(self.req, ("InsertError", key.clone()));
        let order = json!({"id":key,"instrument":ticket.instrument,"exchange":ticket.exchange,
            "side":ticket.side,"offset":ticket.offset,"volume":ticket.volume,"price":ticket.price,
            "filled":0,"status":"pending","time":"","systemId":"","cancelable":false,
            "message":"已发送，等待柜台回报"});
        self.orders.insert(key, order);
        self.last_error.clear();
        Ok(())
    }

    pub async fn cancel(&mut self, cancel: &Cancel) -> ApiResult<()> {
        if self.phase != "ready" || cancel.generation != self.generation {
            return Err(refused("柜台未就绪或连接已变化，请先刷新"));
        }
        let key = &cancel.id;
        let existing = self
            .orders
            .get(key)
            .filter(|r| r["cancelable"] == true && !self.canceling.contains_key(key))
            .ok_or_else(|| refused("该委托不可撤或已在撤单中"))?;
        let (front, session, reference) = ref_parts(key).ok_or_else(|| refused("无效委托编号"))?;
        let mut values = json!({"ExchangeID":existing["exchange"],"InstrumentID":existing["instrument"],
            "FrontID":front,"SessionID":session,"OrderRef":reference});
        // The padded system id must be sent to the exchange exactly as received.
        if existing["systemId"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty())
        {
            values["OrderSysID"] = existing["systemId"].clone();
        }
        self.journal.reserve(&cancel.client_id, key, true)?;
        let code = self.request("OrderAction", values).await?;
        if code != 0 {
            self.journal.resolve(key, true, "not_sent");
            return Err(refused(&format!("仿真撤单未发出（{code}）")));
        }
        self.actions.insert(self.req, ("CancelError", key.clone()));
        self.canceling.insert(
            key.clone(),
            Cancellation {
                request: self.req,
                sent: Instant::now(),
            },
        );
        self.last_error.clear();
        Ok(())
    }

    pub fn snapshot(&self) -> Value {
        let mut orders = Vec::new();
        for (id, order) in self.orders.iter().rev() {
            if orders.len() < 200 || order["cancelable"] == true {
                let mut item = order.clone();
                item["canceling"] = json!(self.canceling.contains_key(id));
                item["clientId"] = json!(self.journal.client_id(id));
                orders.push(item);
            }
        }
        let trades: Vec<_> = self.trades.values().rev().take(200).collect();
        let warning = if self.journal.failed {
            "流水更新失败，请重新登录核对委托"
        } else if self.rules.is_empty()
            && matches!(self.phase, "syncing" | "ready")
            && self.instrument_attempts > 0
        {
            if self.instrument_attempts < MAX_INSTRUMENT_ATTEMPTS
                || self.query.as_ref().is_some_and(|q| q.name == "Instrument")
            {
                "正在获取 OpenCTP 期货合约，暂停新委托"
            } else {
                "未能获取 OpenCTP 期货合约，暂停新委托，请重新登录"
            }
        } else if self.reconciling {
            "上次委托结果未确认，正在核对柜台。未核实前暂停新委托"
        } else if self
            .canceling
            .values()
            .any(|c| c.sent.elapsed() >= Duration::from_secs(10))
        {
            "撤单结果未知，等待柜台查询核对，请勿重复提交"
        } else if self.warning.is_empty() {
            &self.last_error
        } else {
            &self.warning
        };
        json!({"phase":self.phase,"message":self.message,"generation":self.generation,
            "warning":warning,"unresolvedActions":self.journal.unresolved(),
            "instrumentCount":self.rules.len(),"instrumentSource":"openctp","pendingMargin":self.holds.margin(),
            "tradingDay":self.day,"canPlace":self.can_insert(),"account":self.balance,
            "positions":self.positions,"orders":orders,"trades":trades})
    }
}

fn position(row: &Value) -> Option<Value> {
    let volume = row["Position"].as_i64().filter(|n| *n > 0)?;
    let long = match row["PosiDirection"].as_str()? {
        "2" => true,
        "3" => false,
        _ => return None,
    };
    let today = row["TodayPosition"].as_i64()?.clamp(0, volume);
    let frozen = row[if long { "ShortFrozen" } else { "LongFrozen" }]
        .as_i64()?
        .max(0);
    Some(
        json!({"instrument":row["InstrumentID"],"exchange":row["ExchangeID"],
        "side":if long {"long"} else {"short"},"volume":volume,"today":today,
        "yesterday":volume-today,"frozen":frozen,"profit":number(&row["PositionProfit"]),
        "margin":number(&row["UseMargin"]),"speculative":matches!(row["HedgeFlag"].as_str(),Some(""|"1"))}),
    )
}

fn text(field: &Value) -> String {
    field
        .as_str()
        .map_or_else(|| field.to_string(), |s| s.trim().to_owned())
}

fn final_status(status: &Value) -> bool {
    matches!(
        status.as_str(),
        Some("filled" | "partialCanceled" | "canceled" | "rejected")
    )
}

fn direction(row: &Value) -> &'static str {
    if row["Direction"] == "0" {
        "buy"
    } else {
        "sell"
    }
}
