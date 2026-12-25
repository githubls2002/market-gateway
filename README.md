# 期货与期权行情网关 · Rust

服务默认监听 `127.0.0.1:8767`。Rust 程序提供 HTTP 接口，维护合约、行情、K 线、策略信号和 OpenCTP 仿真会话。可与 `8766` 上的旧网关并行运行。客户端在「数据源 → 行情网关地址」填写 `http://127.0.0.1:8767`，选择「自动组合行情」后保存。

- [健康检查](http://127.0.0.1:8767/health) 中 `runtime=rust` 表示当前服务由 Rust 提供。`ready` 表示至少有一个行情源连接成功。报价时间和 `isStale` 用于判断记录是否新鲜。
- [中文 HTTP 接口手册](docs/API.md) 覆盖 23 个入口，含请求与响应示例、分页、OpenCTP 仿真流程和错误处理。[OpenAPI 3.1 导入文件](docs/openapi.json) 提供对应的请求和响应模型。
- [服务内置文档](http://127.0.0.1:8767/docs) 和 [内置 OpenAPI](http://127.0.0.1:8767/openapi.json) 展示运行版本的简要定义。

## Windows 启动

已配置的电脑双击 `start.cmd` 即可编译并运行。PowerShell 7 也可用以下命令。

```powershell
Set-Location D:\ls\chuangyelei\lianghua\market-gateway
.\start.ps1
```

在项目根目录直接运行 `.\target\release\market-gateway.exe` 可使用上次的 Release 构建。用 Ctrl+C 退出并保存缓存。每个实例独占自己的运行目录。

## 首次配置

需要 Rust stable、Windows MSVC 构建工具及 Windows SDK。在线模式还需要 uv 和 64 位 Python 3.12。三个 SDK 版本固定在 [sdk/requirements.txt](sdk/requirements.txt)。适配器随 Rust 编译嵌入程序，各自在独立子进程中加载对应 SDK。离线模式可单独运行 Rust 程序。

```powershell
if (-not (Test-Path -LiteralPath .env)) { Copy-Item -LiteralPath .env.example -Destination .env }
.\start.ps1 -InstallSdk
```

在本地 `.env` 里设置 `TQ_USERNAME` 和 `TQ_PASSWORD`。已有行情配置时，也可以将 `MARKET_ENV_FILE` 指向原配置文件，例如 `../../futures-terminal/market_gateway/.env`。仅复用天勤及 CTP 行情登录字段和 `NO_PROXY`。端口、缓存目录和访问密钥来自本项目的环境变量或 `.env`，进程变量优先。

| 配置 | 用途 |
| --- | --- |
| `GATEWAY_HOST`、`GATEWAY_PORT` | 监听地址和端口，命令行 `--port` 优先 |
| `GATEWAY_API_KEY` | 设置后，数据接口要求请求头 `X-Gateway-Key` |
| `GATEWAY_CORS_ORIGINS` | 额外允许的浏览器来源，用逗号分隔 |
| `GATEWAY_RUNTIME` | 缓存根目录，默认 `runtime` |
| `TQ_RUNTIME_DIR`、`CTP_FLOW_DIR` | 分别覆盖天勤和 CTP 缓存目录 |
| `SIMNOW_ENABLED` | 默认开启 SimNow 行情 |
| `BAOCHENG_ENABLED` | 默认开启宝城期货 0001 只读行情。设为 `false` 后重启可关闭 |
| `CTP_MD_FRONT`、`CTP_BROKER_ID`、`CTP_USER_ID`、`CTP_PASSWORD` | 期货公司提供的只读行情接入参数 |
| `SDK_PYTHON` | SDK 解释器路径，Windows 默认 `.venv/Scripts/python.exe` |

## 导入与离线读取

使用 `-ImportCache` 复制旧网关的合约、快照、已知合约的 Parquet 文件和 SQLite 信号历史。已有目标文件自动跳过。下方命令在导入后进入离线模式。

```powershell
.\start.ps1 -ImportCache ..\..\futures-terminal\market_gateway\runtime -Offline
```

也可以分步操作。导入命令执行完即退出，在线和离线实例需要使用各自的缓存目录。

```powershell
.\target\release\market-gateway.exe --import-cache ..\..\futures-terminal\market_gateway\runtime
.\target\release\market-gateway.exe --offline
```

离线时选择 `tqsdk` 查看持久化的合约、报价、K 线及信号。缓存快照标记 `isStale=true`，盘口留空。缓存 K 线返回 `coverage=cache` 和 `complete=false`。没有可用数据时会返回对应的错误。

## 宝城期货五档行情

在终端选择「自动组合行情」，或直接查询 [宝城行情状态](http://127.0.0.1:8767/api/v1/sources/baocheng/status) 和 [宝城自选报价](http://127.0.0.1:8767/api/v1/sources/baocheng/quotes)。宝城单独使用标准 CTP 行情接口，只发送 BrokerID `0001`，不读取其他数据源的账号，不连接期货公司的交易前置。原 `ctp` 仍可独立配置。

- [10 条行情前置](src/baocheng.rs) 来自 [OpenCTP 实盘环境监控](http://www.openctp.cn/env.html)，包括联通 2 条、电信 2 条、张江二席 6 条。默认从联通开始，每次只使用一条。12 秒未登录或连接中断时按列表切换，恢复自选和按需订阅。连续一轮均失败后等待 60 秒。柜台拒绝登录时停止尝试。
- 状态里 `routes` 是候选线路，`activeFront` 是当前已连接线路。用 `subscribed`、`rejected`、`fiveLevelCount` 查看订阅成功数、拒绝数和具备有效双边五档的合约数。自选和按需订阅分开统计展示范围。
- [组合报价示例](http://127.0.0.1:8767/api/v1/sources/auto/quotes/fu2703) 中，`quoteSource` 表示最新价来源。宝城双边五档完整且和最新价时间差不超过 1.5 秒时，优先整本使用宝城盘口，`bookUpdatedAt` 表示盘口时间。查看 `asksSources`、`bidsSources` 判断买卖盘来自哪里。`fiveLevels=true` 要求双边各有五档有效价格和正挂单量。实际档数因品种与时段而异，缺档保留空值。
- 宝城提供实时行情和连接后聚合的成交明细、K 线及策略数据。组合模式继续使用天勤提供历史数据。线路切换会清除旧盘口并重置成交量基准。

## 行情与仿真

- 行情路径为 `/api/v1/sources/{source}`，来源支持 `auto`、`baocheng`、`tqsdk`、`simnow` 和 `ctp`。合约清单及默认自选由 [contracts.json](contracts.json) 配置。天勤连接后另行同步交易所合约目录。
- 合约目录默认列期货。期权用 `/contracts?kind=option` 查看，可加 `underlying=SHFE.au2702` 按标的筛选。`/option-chain/SHFE.au2702` 按到期和行权价列出看涨及看跌合约。用返回的 `symbol` 查询 `/quotes/{symbol}` 和 `/candles/{symbol}`。期权行情由天勤提供，`auto` 和 `tqsdk` 都可查询。目录覆盖六家期货交易所的在市期权，报价与历史取决于天勤权限。
- `/quotes` 返回默认自选，`/quotes?symbols=fu2703,CZCE.MA703` 查询指定合约。自动组合以新鲜度选取报价，买卖盘只取同一个来源的同一份快照。所有候选盘口与主报价最多相差 1.5 秒，已知交易日不一致、价位倒置或买卖交叉的盘口被排除。优先宝城完整五档，其次其他完整盘口，再取最新有效盘口。缺档留空，不用其他快照补档。
- 自动组合的按需订阅在后台完成。已有新鲜报价可直接返回，首次订阅可能先收到部分数据、过期快照或单条查询 404，稍后轮询即可。
- CTP、宝城和 SimNow 订阅在收到成功回报或行情后确认。拒绝后按 2 至 60 秒退避重试，10 秒无回报会重新请求。天勤进程异常退出后按 2 至 60 秒退避重连，明确认证或权限失败时停止。累计成交量按同一交易日已见的最大值计算增量，换日或断线后重新建立基准。
- `/candles/fu2703?period=minute1&limit=1000` 按时间升序返回 K 线。周期可选 `minute1`、`minute5`、`minute15`、`daily`。起止参数 `start`、`end` 为含端点的 Unix 毫秒，向前翻页将 `nextEnd` 作为下一页的 `end`。历史权限不足时会返回部分数据和警告，或 HTTP 403 及 `history_permission`。
- `/signals?strategies=priceCross,volumeBreakout,maCross,breakout20` 为所选策略续期 15 秒。首次最多读取 2,000 条静默历史，增量请求携带上页 `cursor` 作为 `after`，每页最多 200 条。有下一页时继续读取。
- 宝城和 CTP 支持在本机保留的 K 线内按 `start` 和 `end` 翻页，返回 `coverage=liveOnly`、`complete=false`。自动组合或 SimNow 在天勤无可用区间数据时可返回同区间的本地记录。每一页的 `source` 标识实际来源。
- 有收盘时间的 K 线在收盘 5 秒后才用于策略。自动组合的 `cursor` 是含来源和数据库标识的数字，原样回传即可。切源或历史库更换后可能收到 `cursorReset=true`，此页静默补历史，按信号 `id` 去重并使用新游标。

## 三种交易环境

客户端进入「交易」，选择目标环境。第一次进入 7×24 回放时先等待报价，再使用 [OpenCTP 7×24 模拟号](http://www.openctp.cn/Trading.html) 登录。账号请在终端输入，网关不保存交易密码。切换前确认退出旧会话，退出不会撤销已挂委托。

| 入口 | 行情 | 账户和柜台 | API 前缀 |
| --- | --- | --- | --- |
| 盘中仿真 | 自动组合、SimNow 盘中或天勤 | OpenCTP 仿真号，交易 30002 | `/api/v1/simulation` |
| 7×24 回放 | OpenCTP TTS 30011 循环回放 | OpenCTP 7×24 号，交易 30001 | `/api/v1/replay` |
| 实盘 | 期货公司的行情连接仅供看盘 | 未启用真实交易 | 无交易路由 |

两种模拟环境均只接受本机原生客户端，需带 `X-Simulation-Client: futures-terminal`。网关如设置了密钥，还需带 `X-Gateway-Key`。会话不能跨环境使用，同一时间只能登录一个模拟账户。支持 `POST login`、`GET state`、`POST orders`、`POST cancel`、`POST logout`。登录后用 `X-Simulation-Session` 携带令牌。账户会话闲置 120 秒结束，仅支持限价委托。登录后自动确认模拟结算，账户、成交与撤单以柜台回报为准。

7×24 的 `GET /api/v1/replay/quotes` 可选参数 `symbol=rb2705`，未登录也可以看回放。首次请求启动独立 TTS 行情进程，约两分钟无人读取后释放。只共用合约名称、代码、最小变动价位等目录信息。回放报价保存在内存，不进入自动组合、实时图表或策略历史。旧 SimNow 缓存留在 `runtime/simnow`，盘中行情只读写新目录 `runtime/simnow_intraday`，已移除 40011 测试线路。

回放登录体需包含 `environment="openctp-724"`。回放委托使用 `source="openctp-724"` 和回放报价接口实际返回的同一合约 `receivedAt` 作为 `quoteTime`。界面显示的 `replayTime` 来自历史 Tick。报价接收超过 30 秒、行情断开、时间回绕、交易日变化、涨跌停缺失或变化时，旧确认不能提交。回放按柜台开放时间撮合，晚间结算可能短暂停止。

## OpenCTP 交易校验

两套环境各用对应的 OpenCTP 账号，交易前置通过 `openctp_tts` 登录，BrokerID 固定为 `9999`。盘中与回放的账号、资金和订单分开。网关只转发限价单和撤单，状态、成交、资金、持仓由模拟柜台返回。策略信号不会触发委托。

- 登录返回令牌后轮询 `state`。只有 `phase=ready` 且 `canPlace=true` 时才可尝试下单。`/health` 的 `ready` 仅表示行情连接。登录或重连后查询 OpenCTP 期货合约，`instrumentCount` 显示有效记录数。合约查询最多尝试三次，失败时检查 `warning`，仍可查询账户和撤销可撤委托。
- 默认合约的交易时段、最小变动价位和合约乘数来自本项目 2026-12-25 的合约目录快照。未配置天勤且没有缓存时，可用默认合约和独立盘中行情或回放行情。扩展盘中合约时需提供有效交易时段。下单以当前 OpenCTP 会话返回的价位、可交易状态、到期日和手数限制为准。请随合约换月更新默认目录。
- 盘中下单的 `quoteTime` 应原样使用同一行情接口刚返回的同一合约 `updatedAt`。报价 30 秒内有效，允许时钟快 5 秒。实际主报价来源切换、断线、交易日或限价范围变化后需刷新确认。天勤交易日依据交易日历确定。交易日缺失、与柜台不一致、缺任一侧有效涨跌停价时拒绝委托，不从旧合约目录补限价。
- 开仓按柜台合约的方向保证金率、乘数、委托价格和手数预估，扣除在途开仓预计占用 `pendingMargin`。缺少有效参数时，网关请求 OpenCTP 账户保证金率，当前请求不发送，请等待同步后重新确认。预估不含手续费，实际占用以柜台为准。平仓按方向、合约、今昨仓、已冻结与在途数量检查，不以开仓资金为条件。
- 发送请求后，`pending` 表示等待订单回报，`canceling` 表示等待撤单结果。撤单 10 秒后仍无结果会提示核对，只有后续柜台复查或回报确认后才会解除相应状态。不会自动重发交易请求。
- `clientId` 由 12 至 64 位英文字母、数字、下划线或短横线组成。每次新操作分配唯一标识，同一操作保留原标识。请求在发给 SDK 前记入运行目录的 `openctp-actions.sqlite3`，按环境、账号摘要和柜台交易日去重。存储请求标识、操作类型、订单号、时间和处理状态，不存密码或会话令牌。重登和重启沿用同一运行目录才可恢复去重记录。
- `orders[].clientId` 关联已记录的报单，`unresolvedActions` 列出尚未核实的请求。重连后仍有未核对的报单时暂停新委托，先核对柜台当日记录，不要换一个标识重复发送。退出会话不会撤销挂单。

## 开发验证

```powershell
cargo fmt --all -- --check
cargo clippy --locked --release --all-targets -- -D warnings
cargo test --locked --release --all-targets
.\.venv\Scripts\python.exe -I -B -X utf8 tests\test_tts.py -v
```

Rust 测试在临时目录使用模拟数据。Python 测试用已安装的 OpenCTP TTS 类型校验请求字段和回调，阻止建立交易连接。在线行情和仿真柜台联调取决于本机配置、服务时间及账户权限。
