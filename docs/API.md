# 期货与期权行情网关 HTTP 接口手册

**market-gateway 0.6.0** · 2026-12-25 · 默认服务地址 `http://127.0.0.1:8767` · [OpenAPI 3.1 导入文件](openapi.json)

[全部接口](#routes) · [请求头](#headers) · [行情](#status) · [K 线](#candles) · [策略](#signals) · [交易流程](#flow) · [回放报价](#replay-quotes) · [账户字段](#state) · [下单](#orders) · [撤单](#cancel) · [错误处理](#errors)

**首次接入**先读 `GET /health`，按 `environments[].enabled` 确认环境是否启用。只看行情可直接查询合约和报价。需要模拟交易时，先选择盘中或回放环境，再登录并轮询账户。网关未开放实盘交易路由。

<a id="routes"></a>
## 1. 全部接口

下表列出后端显式注册的 23 个方法与路径组合。路径里的 `{source}` 和 `{symbol}` 需要替换。示例使用本机默认端口，若启动时使用了 `--port`，请以启动端口为准。

| 序号 | 方法 | 路径 | 用途 | 访问条件 |
| --- | --- | --- | --- | --- |
| 01 | GET | `/` | [入口](#gateway) | 公开 |
| 02 | GET | `/health` | [健康状态与环境开关](#gateway) | 公开 |
| 03 | GET | `/docs` | [网页接口文档](#gateway) | 公开 |
| 04 | GET | `/openapi.json` | [OpenAPI 定义](#gateway) | 公开 |
| 05 | GET | `/api/v1/sources/{source}/status` | [行情源状态](#status) | 行情 |
| 06 | GET | `/api/v1/sources/{source}/contracts` | [合约查询与筛选](#contracts) | 行情 |
| 07 | GET | `/api/v1/sources/{source}/quotes` | [自选或批量报价](#quotes) | 行情 |
| 08 | GET | `/api/v1/sources/{source}/quotes/{symbol}` | [单合约报价](#quotes) | 行情 |
| 09 | GET | `/api/v1/sources/{source}/trades/{symbol}` | [市场成交明细](#trades) | 行情 |
| 10 | GET | `/api/v1/sources/{source}/candles/{symbol}` | [K 线与历史分页](#candles) | 行情 |
| 11 | GET | `/api/v1/sources/{source}/signals` | [策略监听与信号历史](#signals) | 行情 |
| 12 | POST | `/api/v1/simulation/login` | [盘中登录](#login) | 本机 |
| 13 | GET | `/api/v1/simulation/state` | [盘中账户、持仓、委托与成交](#state) | 会话 |
| 14 | POST | `/api/v1/simulation/orders` | [盘中限价报单](#orders) | 会话 |
| 15 | POST | `/api/v1/simulation/cancel` | [盘中撤单](#cancel) | 会话 |
| 16 | POST | `/api/v1/simulation/logout` | [盘中退出](#logout) | 会话 |
| 17 | GET | `/api/v1/replay/quotes` | [独立回放行情](#replay-quotes) | 本机 |
| 18 | POST | `/api/v1/replay/login` | [回放登录](#login) | 本机 |
| 19 | GET | `/api/v1/replay/state` | [回放账户、持仓、委托与成交](#state) | 会话 |
| 20 | POST | `/api/v1/replay/orders` | [回放限价报单](#orders) | 会话 |
| 21 | POST | `/api/v1/replay/cancel` | [回放撤单](#cancel) | 会话 |
| 22 | POST | `/api/v1/replay/logout` | [回放退出](#logout) | 会话 |
| 23 | GET | `/api/v1/sources/{source}/option-chain/{symbol}` | [期权链](#option-chain) | 行情 |

<a id="headers"></a>
## 2. 调用约定

### 请求头和访问范围

| 访问条件 | 需要发送的请求头 | 适用范围 |
| --- | --- | --- |
| 公开 | 无 | 入口、健康状态、两种文档 |
| 行情 | 配置了 `GATEWAY_API_KEY` 才需 `X-Gateway-Key` | 所有行情、K 线与策略查询 |
| 本机 | 行情所需头，加 `X-Simulation-Client: futures-terminal` | 两个登录接口和回放报价 |
| 会话 | 本机所需头，加 `X-Simulation-Session: <登录响应的 token>` | 状态、报单、撤单、退出 |

- 登录、报单、撤单使用 `Content-Type: application/json` 和 UTF-8 对象，拒绝未知字段，请求体上限为 16 KiB。退出无需请求体。每个鉴权头只发一次。
- 两套仿真接口要求 TCP 对端为 `127.0.0.1` 或 `::1`，且 Host 为 `127.0.0.1`、`localhost` 或 `[::1]`，可带端口。请求不能含 `Origin`。请用本机原生客户端或本机命令行。浏览器跨域白名单只用于公共和行情读取，不能放开交易限制。仿真响应带 `Cache-Control: no-store`。
- HTTP 200 时直接读取根对象，唯一的 HTML 页面是 `/docs`。错误先看 HTTP 状态，再检查 `detail`。示例中的账号、价格、令牌、时间戳均为演示数据，部分响应只展示相关字段。实际调用请使用自己的配置与刚获取的值。不要记录密码、会话令牌和网关密钥。
- 时间戳用 Unix 毫秒整数，展示时区为上海时间。柜台日期与报价交易日通常是 `YYYYMMDD`，天勤 K 线可能是 `YYYY-MM-DD`。柜台原始时间字符串与毫秒时间戳分开处理。夜盘交易日可能跨自然日。
- 字段缺失或为 `null` 时按未知处理。数值 `0` 可以是有效余额、冻结量或成交量。`[]` 表示该响应没有记录。单条报价缺失可能返回 404，批量报价可只返回部分合约。

### PowerShell 只读示例

```powershell
$base = 'http://127.0.0.1:8767'
$headers = @{}
if ($env:GATEWAY_API_KEY) { $headers['X-Gateway-Key'] = $env:GATEWAY_API_KEY }
Invoke-RestMethod -Uri "$base/health"
$page = Invoke-RestMethod -Uri "$base/api/v1/sources/auto/contracts?limit=10" -Headers $headers
$page.contracts | Select-Object symbol, exchangeCode, priceTick
$quotes = Invoke-RestMethod -Uri "$base/api/v1/sources/auto/quotes?symbols=fu2703,MA2703" -Headers $headers
$quotes.quotes | Select-Object symbol, lastPrice, updatedAt, isStale
```

<a id="gateway"></a>
## 3. 公共入口与健康检查

四个接口均为 GET，无请求参数。

| 路径 | 成功响应 |
| --- | --- |
| `/` | JSON，含服务标识 `service`、健康路径 `health` 和文档路径 `docs` |
| `/health` | JSON，含实时行情源状态、组合状态和环境开关 |
| `/docs` | `text/html`，在浏览器中查看接口定义 |
| `/openapi.json` | JSON，含 `openapi`、`info`、`paths` 和 `components`。已启动的旧服务可能仍返回旧版定义 |

`GET /health` 响应节选

```json
{
  "service": "futures-market-gateway", "version": "0.6.0", "runtime": "rust",
  "simulation": "openctp-sim", "ready": true,
  "combined": {"connected": true, "onlineSources": ["tqsdk"]},
  "environments": [
    {"id":"openctp-sim", "label":"盘中仿真", "market":"realtime", "enabled":true},
    {"id":"openctp-724", "label":"7×24 回放", "market":"replay", "enabled":true},
    {"id":"live", "label":"实盘", "enabled":false}
  ]
}
```

根级 `sources` 是四个单源状态组成的数组，`combined.sources` 是按来源名称索引的对象。`ready=true` 只表示至少一个实时源在线。`simulation` 是默认环境标识，`enabled` 只表示该功能开关。判断单条报价要看 `isStale` 和时间，判断能否尝试报单要查对应环境的 [state](#state)。

<a id="status"></a>
## 4. 行情源与合约目录

### 4.1 GET /api/v1/sources/{source}/status

路径参数 `source` 必填，查询时忽略大小写，建议使用下表小写值。此接口直接返回状态对象。后续行情接口通常将该对象放在根级 `status` 下。

| source | 行情和历史行为 | 盘中报单能否直接传这个值 |
| --- | --- | --- |
| `auto` | 多源选价，盘口整本选取。历史优先天勤，策略只选一个在线源 | 能，保持 `source=auto` |
| `tqsdk` | 天勤实时行情、合约目录、历史和缓存 | 能 |
| `simnow` | SimNow 盘中行情，可使用天勤历史，也可返回本地聚合 K 线 | 能 |
| `baocheng` | 宝城只读行情，支持五档及本地聚合 | 仅能通过 `auto` 选中 |
| `ctp` | 单独配置的期货公司只读行情，使用默认合约目录 | 仅能通过 `auto` 选中 |

`GET /api/v1/sources/auto/status` 响应节选

```json
{
  "source":"auto", "connected":true, "onlineSources":["baocheng","simnow"],
  "message":"自动组合行情，在线 2/4 个来源", "availableDepth":true,
  "supportsHistory":true, "availableHistory":false
}
```

| 状态字段 | 类型和含义 |
| --- | --- |
| `source`、`connected`、`message` | 字符串、布尔值、字符串。来源、连接状态和说明 |
| `supportsQuotes`、`supportsDepth`、`supportsTrades`、`supportsCandles`、`supportsHistory`、`supportsSignals`、`supportsContracts` | 布尔值，表示各项能力。实际数据仍受连接、合约、缓存、权限影响 |
| `onlineSources`、`sources` | 仅自动源。在线源名称数组和所有单源状态对象映射 |
| `availableDepth`、`availableHistory` | 仅自动源。前者表示有实时源在线，完整五档看具体报价。后者表示有在线来源支持历史 |
| `updatedAt`、`contractCount`、`catalogSource`、`catalogUpdatedAt` | 单源最新行情毫秒时间、目录数量、目录来源和更新时间。时间可为空。目录来源包括 `configured`、`cache`、`tqsdk`、`symbolsOnly` |
| `supportsOptions`、`optionCount` | `auto` 和 `tqsdk` 支持查询期权，数量为当前已同步的期权合约数 |
| `historySource` | 单源历史来源，`tqsdk` 或 `null` |
| `recentLimit`、`rangeDownload` | 天勤最近窗口上限 10000，按日期下载权限为 `true`、`false` 或尚未确定的 `null` |
| `subscribed`、`rejected`、`quoteCount`、`fronts` | SimNow 和宝城的已确认订阅数、失败数、报价缓存数、候选地址数组 |
| `brokerId`、`readOnly`、`fiveLevelCount`、`routes`、`activeFront` | 宝城的经纪商编号、只读标记、有效五档合约数、候选线路数组、当前线路。线路含 `line` 和 `address`，未连接时当前线路为空 |

<a id="contracts"></a>
### 4.2 GET /api/v1/sources/{source}/contracts

`GET /api/v1/sources/auto/contracts?exchange=SHFE&product=fu&favorite=true&limit=20&offset=0`

| 可选查询参数 | 类型、默认值和校验 |
| --- | --- |
| `exchange` | 字符串，非空时 2 至 8 字符。可传交易所代码或中文名，如 `SHFE`、`上期所` |
| `query` | 字符串，最多 80 字符。合约代码、名称、天勤代码、品种、展示代码的模糊匹配，忽略空白和大小写 |
| `product` | 字符串，最多 20 字符，品种代码精确匹配，忽略大小写 |
| `month` | 整数 1 至 12。期货按交割月份筛选，期权按最后行权月份筛选 |
| `kind` | `future`、`option` 或 `all`。默认 `future`，仅填 `underlying` 时默认 `option` |
| `underlying` | 期权标的代码，建议传含交易所的完整代码，例如 `SHFE.au2702` |
| `favorite` | 推荐 `true` 或 `false`。也接受 `1/0`、`yes/no`、`on/off`、`y/n`、`t/f`，忽略大小写。省略时不限 |
| `offset` | 非负整数，默认 0，表示跳过的记录数 |
| `limit` | 整数 1 至 1000，默认 500 |

各筛选条件同时生效。`total` 为筛选后总数。`hasMore=true` 时按 `offset + contracts.length` 继续请求。示例节选

```json
{
  "contracts":[{
    "symbol":"fu2703", "tqSymbol":"SHFE.fu2703", "name":"燃油 2703",
    "exchangeCode":"SHFE", "exchange":"上期所", "productId":"fu",
    "priceTick":1, "volumeMultiple":10, "isFavorite":true,
    "tradingTimeDay":[["09:00:00","10:15:00"],["10:30:00","11:30:00"],["13:30:00","15:00:00"]],
    "tradingTimeNight":[["21:00:00","23:00:00"]]
  }],
  "total":1, "offset":0, "limit":20, "hasMore":false,
  "status":{"source":"auto", "connected":true}
}
```

- `symbol` 是网关规范代码。行情查询接受能唯一解析的别名，如 `MA2703`、`MA703` 和 `CZCE.MA703`。**报单原样使用目录返回的 symbol**，大小写、交易所前缀都要保留。扩展合约的 `symbol` 可能自带前缀。
- `tqSymbol` 为交易所加本地代码，`ctp` 目录中为空字符串。`displayCode` 为可选展示代码。`exchange` 是中文名，`exchangeCode` 是交易所代码。`priceTick`、`priceDecimals`、`volumeMultiple` 分别表示最小变动价位、显示小数位和合约乘数。
- `deliveryYear`、`deliveryMonth`、`expiresAt`、`expired` 表示交割年份、月份、到期毫秒时间及过期标记，资料不足时可为空。`tradingTimeDay` 和 `tradingTimeNight` 的元素为起止时刻对，左闭右开，跨日结束时间可写作 `26:30:00`。目录 `upperLimit`、`lowerLimit` 仅供展示，委托以有效报价和柜台规则为准。

<a id="option-chain"></a>
### 4.3 GET /api/v1/sources/{source}/option-chain/{symbol}

以 `GET /api/v1/sources/auto/option-chain/SHFE.au2702` 查询标的期权链。`symbol` 为标的代码，推荐使用完整代码。股指期权可使用目录返回的标的，例如 `SSE.000300`。支持 `auto` 和 `tqsdk`，数据来自天勤，覆盖六家期货交易所的在市期权。

响应包含 `underlyingSymbol`、`count`、`expirations` 和 `status`。每个到期分组包含 `expiresAt`、`exerciseYear`、`exerciseMonth` 和按行权价升序排列的 `strikes`。每档含 `strikePrice`、`calls`、`puts`，两侧是完整合约对象数组。已知标的暂无期权时，返回空数组。未知标的返回 404。

合约列表可用 `GET /api/v1/sources/auto/contracts?kind=option&underlying=SHFE.au2702` 查询。期权合约的 `option` 对象包含 `underlyingSymbol`、`optionType`（`call` 或 `put`）、`strikePrice`、`exerciseYear`、`exerciseMonth`、`lastExerciseAt`。将选中的 `symbol` 原样传给单条或批量报价及 K 线接口。期权有盘口但暂无成交时，报价的 `lastPrice` 和 `changePercent` 可为 `null`。

<a id="quotes"></a>
## 5. 报价、市场成交与 K 线

### 5.1 GET /api/v1/sources/{source}/quotes

| 请求示例 | 用途 |
| --- | --- |
| `GET /api/v1/sources/auto/quotes` | 默认配置合约的可用报价 |
| `GET /api/v1/sources/auto/quotes?symbols=fu2703,CZCE.MA703` | 指定合约。可选字符串 `symbols` 长度上限 6000，用英文逗号分隔，去空白、空项和重复名称后须有 1 至 100 项 |

返回 `{ "quotes": [...], "status": {...} }`。同一合约的多个别名只返回一条。未知合约和暂无快照的合约可能被省略，按 `symbol` 配对。自动组合按需订阅在后台完成，已有新鲜报价可先返回，刚订阅时可以先得到部分结果或空数组。明确指定了可解析的天勤合约，但数据为空且天勤离线时，可返回 503。

### 5.2 GET /api/v1/sources/{source}/quotes/{symbol}

`GET /api/v1/sources/auto/quotes/fu2703` 返回单个 `quote`。合约没有可用快照时通常为 404。下例为自动组合节选

```json
{
  "quote": {
    "symbol":"fu2703", "name":"燃油 2703", "exchange":"上期所",
    "lastPrice":3501, "previousSettlement":3500, "previousClose":3498,
    "changePercent":0.02857142857142857, "volume":14820, "openInterestChange":35,
    "upperLimit":4000, "lowerLimit":3000, "tradingDay":"20261224",
    "updatedAt":1798075860000, "isStale":false, "feedEpoch":2,
    "quoteSource":"tqsdk", "bookUpdatedAt":1798075859900, "fiveLevels":false,
    "asks":[{"price":3502,"volume":8}], "bids":[{"price":3501,"volume":6}],
    "asksSources":["baocheng"], "bidsSources":["baocheng"]
  },
  "status":{"source":"auto","connected":true}
}
```

| 报价字段 | 类型和使用方式 |
| --- | --- |
| `symbol`、`name`、`exchange`、`isFavorite` | 合约代码、名称、交易所中文名、自选标记 |
| `lastPrice`、`openPrice`、`highPrice`、`lowPrice` | 最新、开盘、最高、最低价。最新价为正数，其他字段可为空 |
| `previousSettlement`、`previousClose`、`changePercent` | 昨结算、昨收、涨跌幅。优先以昨结算为基准，缺失时用昨收。涨跌幅已经乘过 100，缺基准时为空 |
| `volume`、`openInterestChange`、`priceDecimals` | 累计成交量、持仓变化、显示小数位。持仓变化缺数据时网关填 0 |
| `upperLimit`、`lowerLimit`、`tradingDay` | 涨停、跌停、交易日。盘中报单要求两侧限价有效且交易日与账户一致 |
| `asks`、`bids` | 卖盘、买盘数组，索引 0 对应一档。元素含数值或空值 `price`、`volume`。数据不足时会有空档或空数组 |
| `fiveLevels` | 双边各五档价格和挂单量均有效时为真。单边或缺档不能当作完整五档 |
| `updatedAt`、`isStale`、`feedEpoch` | 快照时间、过期标记、行情连接代次。与交易会话的 `generation` 分开使用。断线、失效、时间超前 5 秒以上或落后 300 秒以上会被标记为过期。**下单窗口只有 30 秒** |
| `quoteSource`、`bookUpdatedAt`、`asksSources`、`bidsSources` | 自动组合额外返回。依次是主报价实际来源、盘口毫秒时间、卖盘来源数组、买盘来源数组。无盘口时后两者为空数组 |

自动组合优先使用新鲜的最新报价。盘口来自一份快照，时间与主报价相差不超过 1.5 秒。已知交易日冲突、交叉或逆序的盘口会被排除。下单取 `updatedAt`，保留查询接口路径中的 `source`，不要用 `bookUpdatedAt` 或 `quoteSource` 替换。

<a id="trades"></a>
### 5.3 GET /api/v1/sources/{source}/trades/{symbol}

`GET /api/v1/sources/auto/trades/fu2703?limit=12`。可选整数 `limit` 为 1 至 50，默认 12。按时间由新到旧返回市场成交明细，来自行情 Tick 的累计量增量。查自己账户的成交请读 [state.trades](#state)。

```json
{
  "trades":[{"time":1798075860000,"price":3501,"volume":2,"nature":"doubleOpen","source":"baocheng"}],
  "status":{"source":"auto","connected":true}
}
```

`time` 是毫秒时间，`price` 是成交价，`volume` 是该段新增手数，`source` 在自动模式标明实际来源。`nature` 根据持仓量变化与上一盘口推断，可能是 `doubleOpen` 双开、`doubleClose` 双平、`longOpen` 多开、`shortOpen` 空开、`longClose` 多平、`shortClose` 空平、`longTransfer` 多换、`shortTransfer` 空换、`unknown` 无法判定。

<a id="candles"></a>
### 5.4 GET /api/v1/sources/{source}/candles/{symbol}

`GET /api/v1/sources/baocheng/candles/fu2703?period=minute1&limit=1`

| 可选参数 | 取值 |
| --- | --- |
| `period` | 默认 `minute1`，还支持 `minute5`、`minute15`、`daily` |
| `limit` | 整数 1 至 10000，默认 1000 |
| `start`、`end` | 含端点的毫秒整数，范围 0 至 4102444799999。可只传一个，同时传时 `start <= end` |

按 K 线起始时间筛选，取区间中最新的若干根，页内时间升序。响应节选

```json
{
  "symbol":"fu2703", "source":"baocheng", "period":"minute1", "limit":1,
  "start":null, "end":null, "count":1, "hasMore":true, "nextEnd":1798075859999,
  "coverage":"liveOnly", "complete":false,
  "candles":[{"time":1798075860000,"barId":null,"tradingDay":"20261224",
    "open":3500,"high":3503,"low":3499,"close":3501,"volume":32}],
  "status":{"source":"baocheng","connected":true}
}
```

**向前翻页**时保留原来源、合约、周期、下界和页大小，把 `nextEnd` 原样作为下一页 `end`。上例下一页为 `GET /api/v1/sources/baocheng/candles/fu2703?period=minute1&limit=1&end=1798075859999`。网关已减去 1 毫秒。`hasMore=false` 时停止。

- `count` 为本页条数。`time` 为开盘毫秒时间，`barId` 为供应商序号，本地聚合时为空。`tradingDay` 可为空。`open/high/low/close/volume` 为开、高、低、收和该周期成交量。最新一根可能仍在形成中。
- `source` 为本页实际来源，`status.source` 为请求来源。自动组合和 SimNow 可返回天勤数据。宝城与 CTP 可在本机保留范围内查询和翻页，本地最多保留 5000 根一分钟线和 250 根日线。五分钟及十五分钟线由一分钟线聚合。
- `coverage` 可为 `recent` 最近窗口、`range` 区间、`partial` 部分覆盖、`cache` 离线缓存、`liveOnly` 本机聚合。用 `complete`、`hasMore` 和可选的 `warnings[]` 一起判断。缓存页、本地聚合页和仍有下一页的结果均可能为 `complete=false`。
- 请求区间的边界尚未确认时，返回 `complete=false` 和警告。天勤最近窗口暂不可用且本机缓存命中时，仍可返回缓存数据，查看 `coverage` 和 `warnings` 判断数据范围。
- 天勤页另含 `tqSymbol`、`availableStart`、`availableEnd`、`gapCount`、`dataVersion`、`fetchedAt`、`timezone`，分别为天勤代码、当前已知数据边界、序号断点数、本页内容摘要、响应生成时间和时区。受权限限制时可返回部分记录和警告，或 `403 history_permission`。K 线处理超时上限为 43 秒。

<a id="signals"></a>
## 6. 策略监听与历史

### GET /api/v1/sources/{source}/signals

可选 `strategies` 是英文逗号分隔的策略名，区分大小写，最多 128 个字符。省略或传空时不续期，仍可读取历史。可选 `after` 是 0 至 9007199254740991 的整数游标，首次不要传。

| 策略名 | 周期 | 信号依据 |
| --- | --- | --- |
| `priceCross` | 1 分钟 | 收盘价上穿或下穿 20 根收盘均线 |
| `volumeBreakout` | 1 分钟 | 成交量至少为前 20 根均量的 2 倍，收盘价突破前 20 根最高或最低价 |
| `maCross` | 5 分钟 | 7 根收盘均线与 20 根收盘均线交叉 |
| `breakout20` | 日线 | 收盘价突破前 20 根最高或最低价 |

每次传入的策略续期 15 秒。连续监听时建议每 5 至 10 秒查询一次，并保持策略列表。已知收盘时间的 K 线会等到收盘 5 秒后才参与计算。信号不触发委托。

`GET /api/v1/sources/auto/signals?strategies=priceCross,maCross` 响应节选

```json
{
  "source":"tqsdk", "cursor":1125908496777217, "hasMore":false, "cursorReset":false,
  "total":12, "covered":8, "coverage":{"priceCross":10,"maCross":8},
  "message":"部分合约正在预热或行情不足",
  "signals":[{
    "id":"SHFE:fu2703:priceCross:1798075860000", "symbol":"fu2703",
    "exchange":"上期所", "name":"燃油 2703", "strategy":"priceCross", "period":"minute1",
    "barTime":1798075860000, "time":1798075920000, "price":3501, "side":"long", "live":false
  }],
  "status":{"source":"tqsdk","connected":true}
}
```

1. 首次返回最多 2000 条历史记录，较新的在前，`live=false`。增量请求例为 `GET /api/v1/sources/auto/signals?strategies=priceCross,maCross&after=1125908496777217`。增量按写入序号升序，每页最多 200 条。`hasMore=true` 时立即继续用本页 `cursor` 读取。
2. `auto` 按天勤、宝城、SimNow、CTP 的顺序选择第一个在线源，无在线源时返回 503。根级 `source` 仅自动模式提供。游标原样传回，不做算术。切源、自动模式的历史库更换或游标越界可触发 `cursorReset=true`。此页作为历史静默合并，按 `id` 去重，保存新游标。
3. `total` 为监测范围的合约数，`covered` 为所选策略都已具备窗口的合约数，`coverage` 按策略给出各自数量。历史记录可能包含本次未勾选的策略，客户端按 `strategy` 筛选展示。仅把 `live=true` 的新记录用于即时提醒。
4. `barTime` 是 K 线开盘时间，`time` 通常为收盘时间，缺确认时点时可回落到开盘时间。`price` 是收盘价，`side` 为 `long` 或 `short`。委托接口的方向取值另见 [报单](#orders)。

<a id="flow"></a>
## 7. OpenCTP 模拟交易流程

| 项目 | 盘中仿真 | 7×24 回放 |
| --- | --- | --- |
| API 前缀 | `/api/v1/simulation` | `/api/v1/replay` |
| 账号 | OpenCTP 盘中仿真账号 | OpenCTP 7×24 账号 |
| 登录 `environment` | 可省略，或 `openctp-sim` | 必填 `openctp-724` |
| 取价 | `GET /api/v1/sources/{source}/quotes/{symbol}` 或批量接口 | `GET /api/v1/replay/quotes?symbol=fu2703` |
| 报单 `source` | `auto`、`simnow` 或 `tqsdk` | `openctp-724` |
| 报单 `quoteTime` | 同合约 `updatedAt` | 同合约 `receivedAt` |
| 后端交易前置 | `trading.openctp.cn:30002` | `trading.openctp.cn:30001` |

后端使用 `openctp_tts`，BrokerID 固定为 `9999`。客户端只请求网关，不传前置地址、BrokerID 或行情账号。两个环境共用一个会话名额，令牌不能跨环境使用。单个会话闲置 120 秒会释放。持仓、资金、成交及订单状态以各自模拟柜台回报为准。

1. 确认目标环境已启用，查合约并取得报价。回放行情可以先于交易登录启动。
2. `POST login` 取得令牌。后端连接前置、登录、自动确认模拟结算并同步合约和账户。轮询同一环境的 `GET state`。
3. 当 `phase=ready` 且 `canPlace=true` 时，刷新目标报价，使用最新 `generation`，由用户确认限价、手数、方向和开平。为本次操作生成唯一 `clientId`。
4. `POST orders` 后用 `orders[].clientId` 关联委托，保留 `orders[].id`。持续读取 `state`，观察订单、成交和待核对请求。需要撤单时使用委托的 `id` 和另一个 `clientId`。
5. 切换账号或环境前 `POST logout`。退出不会撤掉挂单。网络异常时先核对，切勿自动补发。

<a id="replay-quotes"></a>
### 7.1 GET /api/v1/replay/quotes

本机访问，无需会话。可选查询参数 `symbol` 指定一个合约，未知参数会被拒绝。省略时取默认合约。指定时仍返回默认合约，并加入所选合约。首次请求启动独立回放行情进程，可能先得到 `connected=false` 或空数组。约两分钟无人读取后释放。

`GET /api/v1/replay/quotes?symbol=fu2703` 响应节选

```json
{
  "environment":"openctp-724", "connected":true, "errorCode":null,
  "selected":"fu2703", "serverTime":1798167107500,
  "quotes":[{
    "symbol":"fu2703", "source":"openctp-724", "exchangeCode":"SHFE", "priceTick":1,
    "receivedAt":1798167107110, "replayTime":1798079932000, "updatedAt":1798079932000,
    "tradingDay":"20261224", "lastPrice":3501, "upperLimit":4282, "lowerLimit":3231,
    "isStale":false
  }]
}
```

`selected` 是规范合约代码或 `null`。`errorCode` 是回放适配器的数值错误码或 `null`。`quotes` 使用[通用报价字段](#quotes)，增加 `source`、`exchangeCode`、`priceTick`、`receivedAt` 和 `replayTime`，无实时源的 `feedEpoch`。`serverTime` 表示本次服务端时间。`replayTime` 与 `updatedAt` 属于历史 Tick 时间，确认报价时只用本次循环实际返回的 `receivedAt`。接收超过 30 秒、断线、回绕、交易日变化或限价范围变化后必须重新取价。

<a id="login"></a>
### 7.2 POST /api/v1/simulation/login 和 POST /api/v1/replay/login

| JSON 字段 | 类型 | 规则 |
| --- | --- | --- |
| `user` | string | 必填，1 至 15 位数字，保留前导零 |
| `password` | string | 必填，1 至 40 位可打印 ASCII 字符，含普通空格 |
| `environment` | string | 按上表指定。回放必填，账号必须属于所选环境 |

盘中登录示例

```json
{"user":"123456","password":"DEMO_ONLY"}
```

回放登录示例

```json
{"user":"654321","password":"DEMO_ONLY","environment":"openctp-724"}
```

登录响应与账户快照结构一致，**仅登录响应额外包含 token**。以下为登录中节选

```json
{
  "environment":"openctp-sim", "accountLabel":"••••456", "token":"<示意令牌>",
  "phase":"connecting", "generation":0, "canPlace":false,
  "message":"正在连接 OpenCTP 盘中仿真", "warning":"", "account":{}, "orders":[]
}
```

令牌为 64 位十六进制字符串。后续放在 `X-Simulation-Session` 请求头中，无需添加 `Bearer`。登录 HTTP 成功时前置认证可能尚未完成。后续如收到 `phase=failed`，读取 `message` 并重新登录。

<a id="state"></a>
### 7.3 GET /api/v1/simulation/state 和 GET /api/v1/replay/state

使用对应环境的会话头，无查询参数和请求体。以下展示一个已同步快照，字段值仅供说明。登录、报单、撤单的成功响应也采用此结构。

```json
{
  "environment":"openctp-sim", "accountLabel":"••••456", "phase":"ready",
  "message":"OpenCTP 盘中仿真已连接", "warning":"", "generation":1,
  "tradingDay":"20261224", "canPlace":true, "instrumentSource":"openctp",
  "instrumentCount":850, "pendingMargin":0, "unresolvedActions":[],
  "account":{
    "Balance":100000, "Available":92998, "CurrMargin":3501,
    "PositionProfit":0, "CloseProfit":0, "Commission":0
  },
  "positions":[{
    "instrument":"fu2703", "exchange":"SHFE", "side":"long", "volume":1,
    "today":1, "yesterday":0, "frozen":0, "profit":0, "margin":3501, "speculative":true
  }],
  "orders":[{
    "id":"3:7:9", "clientId":"order-20261224-0001", "instrument":"fu2703", "exchange":"SHFE",
    "side":"buy", "offset":"open", "price":3501, "volume":2, "filled":1, "time":"09:31:01",
    "status":"partial", "message":"", "systemId":"  12345", "cancelable":true, "canceling":false
  }],
  "trades":[{
    "id":"SHFE:20261224:4456:12345:0", "instrument":"fu2703", "exchange":"SHFE",
    "side":"buy", "offset":"open", "price":3501, "volume":1,
    "time":"09:31:02", "date":"20261224", "ref":"9"
  }]
}
```

| 顶层字段 | 含义 |
| --- | --- |
| `environment`、`accountLabel` | 环境标识和脱敏账号，仅用于显示 |
| `phase` | `connecting` 正在连接，`login` 登录中，`confirm` 确认结算，`syncing` 同步中，`ready` 已同步，`reconnecting` 重连中，`failed` 失败。退出响应另用 `offline` |
| `message`、`warning` | 当前阶段说明、需要核对的异常提示。即使 `ready` 也要检查警告 |
| `generation`、`tradingDay` | 当前交易会话代次和柜台交易日。未同步时可为 0 和空字符串。自动重连完成结算确认后代次递增，旧代次的请求会被拒绝 |
| `canPlace` | 是否具备报单前提。要求账户、持仓、委托、成交四项更新时间均在 20 秒内，合约规则可用，流水正常且无重连待核对报单。单笔订单仍有独立校验 |
| `instrumentCount`、`instrumentSource` | 已解析的 OpenCTP 期货合约数与来源。尝试三次仍未取得合约时禁止新委托。账户同步完成后仍可撤销可撤委托 |
| `pendingMargin` | 本地在途开仓预计占用，未计手续费。避免与柜台下一次更新的冻结重复扣减 |
| `unresolvedActions[]` | 每项含 `clientId`、`orderId` 和 `action`，操作为 `place` 或 `cancel`。请求待核对时不要换编号重发 |

**资金 account** 使用柜台原始大小写。同步前可能为 `{}`，同步后各数值可能为空。`Balance` 为账户权益，`Available` 为可用资金，`CurrMargin` 为当前保证金，`PositionProfit` 为持仓盈亏，`CloseProfit` 为平仓盈亏，`Commission` 为手续费。

**持仓 positions[]** 只返回正手数记录。`instrument`、`exchange` 是柜台合约和交易所代码。`side` 为 `long` 或 `short`。`volume`、`today`、`yesterday`、`frozen` 依次是总手数、今仓、昨仓和冻结手数。`profit` 为盈亏，`margin` 为占用保证金，`speculative` 表示是否按投机持仓参与可平检查。

**委托 orders[]** 按记录插入逆序最多展示前 200 条，此外保留可撤单。`id` 是撤单需要的完整字符串。`clientId` 是原始报单请求号，缺少本地关联时为 `null`。`systemId` 是柜台系统编号，可能有前导空格。`price`、`volume`、`filled` 分别是委托价、原手数、已成交手数。`time`、`message` 是报单时刻与状态说明。还要检查 `cancelable` 和 `canceling`。

| orders[].status | 含义 | 处理 |
| --- | --- | --- |
| `pending`、`unknown` | 等待确认、暂时未知 | 继续核对，不重报 |
| `waiting`、`working`、`partial` | 等待触发、挂单、部分成交仍在队列 | 按可撤标志决定是否撤单 |
| `filled` | 全部成交 | 核对成交与持仓 |
| `partialCanceled`、`canceled`、`rejected` | 部成余撤、已撤或不再排队、被拒 | 终态，查看 `filled` 和 `message` |

**成交 trades[]** 最多 200 条，按记录插入逆序返回。用 `id` 去重。`ref` 是报单引用，不能用于撤单。`price` 和 `volume` 是本次成交价和手数，`date` 与 `time` 是柜台成交日期和时刻。委托与成交的 `side` 是 `buy` 或 `sell`，`offset` 是下表的开平枚举，无法识别时返回 `other`。

<a id="orders"></a>
### 7.4 POST /api/v1/simulation/orders 和 POST /api/v1/replay/orders

仅限价委托。下列九个字段全部必填，不接受额外字段。

| 字段 | 类型 | 规则 |
| --- | --- | --- |
| `clientId` | string | 12 至 64 位英文字母、数字、下划线或短横线。为本次操作分配唯一标识 |
| `generation` | integer | 取当前会话的 `state.generation`，必须大于 0 |
| `source` | string | 盘中为 `auto`、`tqsdk`、`simnow` 之一。回放固定 `openctp-724` |
| `symbol` | string | 原样使用目录规范代码，最多 32 字符。可含大写交易所前缀，本地代码为 1 至 4 个字母加 3 至 4 位数字 |
| `side` | string | `buy` 买或 `sell` 卖。开多买入，开空卖出，平多卖出，平空买入 |
| `offset` | string | 开仓 `open`。SHFE、INE 平仓用 `closeToday` 或 `closeYesterday`。其他交易所平仓用 `close` |
| `volume` | integer | 1 至 99 手，同时受柜台合约最小和最大限价申报手数限制 |
| `price` | number | 大于 0 且小于 10000000000，必须是最小变动价位的整倍数，含涨跌停边界 |
| `quoteTime` | integer | 正毫秒时间戳，必须来自同一合约、同一环境的可验证报价，取值规则见[流程表](#flow) |

盘中买入开仓示意

```json
{
  "clientId":"order-20261224-0001", "generation":1, "source":"auto",
  "symbol":"fu2703", "side":"buy", "offset":"open", "volume":2,
  "price":3501, "quoteTime":1798075860000
}
```

回放卖出平今示意。须已有对应合约的可平今多仓

```json
{
  "clientId":"replay-20261225-0002", "generation":1, "source":"openctp-724",
  "symbol":"fu2703", "side":"sell", "offset":"closeToday", "volume":1,
  "price":3501, "quoteTime":1798167107110
}
```

- 盘中报价最多落后 30 秒或超前 5 秒。交易日须与柜台一致并处于合约交易时段，实际行情源、连接代次、限价范围变化后重新确认。回放按接收时间验证，使用独立回放时钟。
- OpenCTP 合约须可交易且未过期。开仓按方向保证金率、合约乘数、价格、手数及按手保证金检查可用资金。参数缺失时本次请求被拒，后端按需发起保证金率查询，需等待并重新确认。平仓校验持仓方向、投机标记、今昨仓、已冻结与在途数量。
- 成功返回 [账户快照](#state)，无 `token`。新订单可能为 `pending`。**HTTP 200 不能证明已成交**，检查 `orders[].status`、`filled` 和 `trades[]`。
- 同一运行目录中，请求在发送前写入 `openctp-actions.sqlite3`，按环境、账号摘要、柜台交易日、`clientId` 去重。报单和撤单共用这套请求号。重复请求返回 `409 duplicate_action`。超时、断线、响应丢失后先查询原记录，重登时使用同一环境和账号，勿更换请求号重复发送。

<a id="cancel"></a>
### 7.5 POST /api/v1/simulation/cancel 和 POST /api/v1/replay/cancel

以下三个字段均必填。`id` 直接取 `state.orders[].id`，格式为 `FrontID:SessionID:OrderRef`。前两段为有符号 32 位整数，最后一段是 1 至 12 位数字。`clientId` 是本次撤单的新操作号，`generation` 取最新账户快照。

```json
{"id":"3:7:9","clientId":"cancel-20261224-0001","generation":1}
```

需 `phase=ready`、`cancelable=true`、`canceling=false`。`canPlace=false` 时仍有可能允许撤已有委托。成功响应为账户快照。`canceling=true` 表示已发送等待确认。10 秒后仍未确认会提示核对，后续柜台复查可能显示撤拒、仍在挂单或进入终态。部分成交后撤销剩余委托，已成交部分保留。

<a id="logout"></a>
### 7.6 POST /api/v1/simulation/logout 和 POST /api/v1/replay/logout

携带当前环境的会话头，无请求体。成功后丢弃本地令牌。以下为盘中响应，回放的 `environment` 为 `openctp-724`。

```json
{"phase":"offline","environment":"openctp-sim"}
```

<a id="errors"></a>
## 8. 错误码与处理建议

业务错误通常含 `detail.code` 和 `detail.message`。部分接口直接返回字符串 `detail`。路由未匹配或 HTTP 方法错误时还要容忍非 JSON 响应。

```json
{"detail":{"code":"duplicate_action","message":"该交易日已处理此请求，请核对原委托，勿重复提交"}}
```

```json
{"detail":"quote is not available for this contract"}
```

| HTTP | code 或 detail 字符串 | 处理 |
| --- | --- | --- |
| 401 | `invalid gateway key`（字符串） | 核对网关密钥和请求头 |
| 401 | `session_lost` | 令牌无效、过期或环境不符。确认环境并重新登录 |
| 403 | `local_only` | 确认请求来自本机原生客户端，检查 Host、Origin 和客户端头 |
| 403 | `market_permission`、`history_permission` | 核对行情或区间权限。后者可能在 `detail` 下提供 `availableStart`、`availableEnd` |
| 404 | `unknown_contract` | 合约无法解析，先查合约目录 |
| 404 | `unknown market source`、`quote is not available for this contract`（字符串） | 检查来源名称，或等待该合约收到有效快照 |
| 409 | `session_busy` | 已有模拟会话，退出原会话或等待闲置过期 |
| 409 | `simulator_refused` | 对照消息检查会话代次、账户同步、资金、持仓、保证金参数、可撤性或流水状态 |
| 409 | `duplicate_action` | 核对相同请求号的委托和待确认操作，不要再发 |
| 409 | `stale_quote` | 刷新同一盘中来源和合约报价，核对交易日及涨跌停价 |
| 422 | `invalid_query`、`invalid_batch`、`invalid_strategy` | 检查参数类型、范围、合约批量数量和策略名 |
| 422 | `start must be less than or equal to end`（字符串） | 修正 K 线区间 |
| 422 | `invalid_simulation_request` | 检查请求体、JSON 类型、额外字段、客户端请求号和环境允许的来源 |
| 422 | `wrong_environment`、`bad_login` | 环境字段不匹配，或密码字符不符合格式要求。柜台认证失败也可能通过 `phase=failed` 反馈 |
| 422 | `invalid_order`、`stale_replay` | 核对合约代码、开平、交易时段、价位及回放确认时间 |
| 502 | `provider_error` | 上游返回异常，先检查行情源状态 |
| 503 | `source_unavailable`、`missing_delivery_year` | 数据源、缓存、流水存储或交割年份不可用。查看具体消息 |
| 503 | `busy`、`ticks_loading`、`signal_storage` | 请求繁忙、成交加载中或信号存储异常。读取类请求可稍后重试 |
| 503 | `simulator_unavailable` | 检查是否离线、SDK 解释器和 OpenCTP TTS 依赖是否可用 |
| 503 | `session_lost` | 交易通道中断。重新登录后核对订单、成交和待确认请求 |
| 504 | `gateway_timeout` | 供应商或网关读取超时，缩小查询范围后再尝试 |

## 9. 维护依据

接口以当前后端的 [HTTP 路由](../src/api.rs)、[行情选源](../src/market.rs)、[历史分页](../src/history.rs)、[信号读取](../src/signals.rs)、[回放行情](../src/replay.rs)、[会话管理](../src/simulation/mod.rs)、[报单校验](../src/simulation/orders.rs) 和 [柜台状态机](../src/simulation/desk.rs) 为准。运行配置见 [项目说明](../README.md)。本手册覆盖 HTTP 接口，SDK 进程间消息属于内部实现。
