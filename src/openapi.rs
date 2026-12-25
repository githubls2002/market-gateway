use serde_json::{Value, json};

fn param(name: &str, schema: Value) -> Value {
    json!({"name":name, "in":"query","required":false,"schema":schema})
}

fn endpoint(summary: &str, parameters: Vec<Value>, auth: bool) -> Value {
    json!({"summary":summary,"parameters":parameters,"security":if auth {json!([{"gatewayKey":[]}])}else{json!([])},
        "responses":{"200":{"description":"成功","content":{"application/json":{"schema":{"type":"object"}}}},
                     "default":{"description":"请求失败，详见 detail"}}})
}

pub fn spec() -> Value {
    let string = || json!({"type":"string"});
    let action_id = || {
        json!({"type":"string","pattern":"^[A-Za-z0-9_-]{12,64}$",
        "description":"同一环境、账号、交易日内每个新操作使用唯一标识。重复提交会被拒绝。"})
    };
    let integer = |min: i64, max: i64| json!({"type":"integer","minimum":min,"maximum":max});
    let mut paths = json!({"/":{"get":endpoint("网关入口",vec![],false)},
                          "/health":{"get":endpoint("网关健康状态",vec![],false)}});
    for (path, title, items) in [
        ("status", "数据源状态", vec![]),
        (
            "contracts",
            "合约目录",
            vec![
                param("exchange", string()),
                param("query", string()),
                param("product", string()),
                param(
                    "kind",
                    json!({"type":"string","enum":["future","option","all"],
                    "description":"默认期货。期权由 auto 或 tqsdk 提供。"}),
                ),
                param(
                    "underlying",
                    json!({"type":"string","description":"期权标的，推荐使用完整代码"}),
                ),
                param("month", integer(1, 12)),
                param("favorite", json!({"type":"boolean"})),
                param("limit", integer(1, 1000)),
                param("offset", json!({"type":"integer","minimum":0})),
            ],
        ),
        (
            "option-chain/{symbol}",
            "期权链（按到期与行权价分组）",
            vec![],
        ),
        ("quotes", "自选或批量报价", vec![param("symbols", string())]),
        ("quotes/{symbol}", "单合约报价", vec![]),
        (
            "trades/{symbol}",
            "成交明细",
            vec![param("limit", integer(1, 50))],
        ),
        (
            "candles/{symbol}",
            "K 线及历史分页",
            vec![
                param(
                    "period",
                    json!({"type":"string","enum":["minute1","minute5","minute15","daily"]}),
                ),
                param("limit", integer(1, 10000)),
                param("start", integer(0, crate::time::MAX_TIME)),
                param("end", integer(0, crate::time::MAX_TIME)),
            ],
        ),
        (
            "signals",
            "策略监听及增量历史",
            vec![
                param("strategies", string()),
                param("after", integer(0, 9_007_199_254_740_991)),
            ],
        ),
    ] {
        let sources = if path.starts_with("option-chain/") {
            json!(["auto", "tqsdk"])
        } else {
            json!(["auto", "tqsdk", "simnow", "ctp", "baocheng"])
        };
        let mut params = vec![
            json!({"name":"source","in":"path","required":true,"schema":{
            "type":"string","enum":sources}}),
        ];
        if path.contains("{symbol}") {
            params.push(json!({"name":"symbol","in":"path","required":true,"schema":string()}));
        }
        params.extend(items);
        paths[format!("/api/v1/sources/{{source}}/{path}")] =
            json!({"get":endpoint(title,params,true)});
    }
    for (path, title) in [
        ("login", "登录仿真"),
        ("state", "账户和柜台回报"),
        ("orders", "限价委托"),
        ("cancel", "撤单"),
        ("logout", "退出仿真"),
    ] {
        let mut params = vec![
            json!({"name":"X-Simulation-Client","in":"header","required":true,
                                  "schema":{"type":"string","enum":["futures-terminal"]}}),
        ];
        if path != "login" {
            params.push(json!({"name":"X-Simulation-Session","in":"header","required":true,"schema":string()}));
        }
        let mut operation = endpoint(title, params, true);
        operation["description"] = json!(match path {
            "login" => "使用对应环境的 OpenCTP 账号。取得令牌后轮询 state 等待合约与账户同步。",
            "state" =>
                "检查 phase、canPlace、instrumentCount、pendingMargin、unresolvedActions 和 warning。合约查询三次均失败后暂停报单，仍可查账户和撤单。",
            "orders" => "仅限价单。pending 表示等待 OpenCTP 柜台回报。请勿自动重发。",
            "cancel" => "撤单以柜台回报或后续查询为准。撤单结果未知时请核对原委托。",
            _ => "退出会话不会自动撤单。",
        });
        let fields = match path {
            "login" => json!({"user":{"type":"string","pattern":"^[0-9]{1,15}$"},
                            "password":{"type":"string","format":"password","writeOnly":true}}),
            "orders" => json!({"clientId":action_id(),"generation":{"type":"integer","minimum":1},
                "symbol":string(),"side":{"type":"string","enum":["buy","sell"]},
                "source":{"type":"string","enum":["auto","tqsdk","simnow"]},
                "offset":{"type":"string","enum":["open","close","closeToday","closeYesterday"]},
                "price":{"type":"number","exclusiveMinimum":0},"volume":integer(1,99),
                "quoteTime":{"type":"integer","description":"同一来源和合约返回的 updatedAt 毫秒值。切源或断线后需要重新确认。"}}),
            "cancel" => {
                json!({"id":string(),"clientId":action_id(),"generation":{"type":"integer","minimum":1}})
            }
            _ => Value::Null,
        };
        if let Some(map) = fields.as_object() {
            operation["requestBody"] = json!({"required":true,"content":{"application/json":{"schema":{
                "type":"object","properties":fields,"required":map.keys().collect::<Vec<_>>(),"additionalProperties":false}}}});
        }
        let method = if path == "state" { "get" } else { "post" };
        if path == "login" {
            operation["requestBody"]["content"]["application/json"]["schema"]["properties"]["environment"] =
                json!({"type":"string","enum":["openctp-sim"],"default":"openctp-sim"});
        }
        paths[format!("/api/v1/simulation/{path}")] = json!({(method):operation});
        operation["summary"] = json!(format!("7×24 回放 · {title}"));
        if path == "login" {
            let schema = &mut operation["requestBody"]["content"]["application/json"]["schema"];
            schema["properties"]["environment"] = json!({"type":"string","enum":["openctp-724"]});
            schema["required"] = json!(["user", "password", "environment"]);
        } else if path == "orders" {
            operation["requestBody"]["content"]["application/json"]["schema"]["properties"]["source"]
                ["enum"] = json!(["openctp-724"]);
            operation["requestBody"]["content"]["application/json"]["schema"]["properties"]["quoteTime"]
                ["description"] = json!(
                "回放报价接口返回的同一合约 receivedAt 毫秒值。有效期 30 秒，断线、回绕或涨跌停变化后需重新确认。"
            );
        }
        paths[format!("/api/v1/replay/{path}")] = json!({(method):operation});
    }
    paths["/api/v1/replay/quotes"] = json!({"get":endpoint("7×24 回放 · 独立行情",vec![
        json!({"name":"X-Simulation-Client","in":"header","required":true,"schema":{"type":"string","enum":["futures-terminal"]}}),
        param("symbol",string())],true)});
    json!({"openapi":"3.1.0","info":{"title":"期货与期权行情网关","version":env!("CARGO_PKG_VERSION")},
        "components":{"securitySchemes":{"gatewayKey":{"type":"apiKey","in":"header","name":"X-Gateway-Key"}}},
        "paths":paths})
}
