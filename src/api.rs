use crate::{
    catalog::Filter,
    config::Config,
    error::{ApiError, ApiResult},
    feed::Source,
    history,
    market::Market,
    signals,
    simulation::{
        self, Login, Operation, Simulation,
        orders::{Cancel, LimitOrder},
    },
};
use axum::{
    Json, Router,
    extract::{
        ConnectInfo, DefaultBodyLimit, Path, Query, Request, State,
        rejection::{JsonRejection, QueryRejection},
    },
    http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header, uri::Authority},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use subtle::ConstantTimeEq;
use tower_http::cors::{AllowOrigin, CorsLayer};

type Reply = ApiResult<Json<Value>>;
type Params<T> = Result<Query<T>, QueryRejection>;
type Body<T> = Result<Json<T>, JsonRejection>;

#[derive(Clone)]
pub struct Backend {
    pub market: Arc<Market>,
    pub simulation: Arc<Simulation>,
    key: Arc<str>,
}

impl Backend {
    pub fn new(config: &Config, market: Arc<Market>) -> Self {
        let python = (!config.offline).then(|| config.python.clone());
        Self {
            simulation: Arc::new(Simulation::new(python, market.clone())),
            market,
            key: config.api_key.clone().into(),
        }
    }

    pub fn router(&self, origins: Vec<String>) -> Router {
        let cors = CorsLayer::new()
            .allow_origin(AllowOrigin::predicate(move |origin: &HeaderValue, _| {
                origin
                    .to_str()
                    .is_ok_and(|o| local_origin(o) || origins.iter().any(|v| v == o))
            }))
            .allow_methods([Method::GET, Method::OPTIONS])
            .allow_headers([
                header::CONTENT_TYPE,
                header::HeaderName::from_static("x-gateway-key"),
            ]);
        let market = Router::new()
            .route("/status", get(status))
            .route("/quotes", get(quotes))
            .route("/quotes/{symbol}", get(quote))
            .route("/trades/{symbol}", get(trades))
            .route("/contracts", get(contracts))
            .route("/option-chain/{symbol}", get(option_chain))
            .route("/candles/{symbol}", get(candles))
            .route("/signals", get(signal_page))
            .route_layer(middleware::from_fn_with_state(self.clone(), authorize))
            .layer(cors.clone());
        let simulation = Router::new()
            .route("/login", post(login))
            .route("/state", get(sim_state))
            .route("/orders", post(place))
            .route("/cancel", post(cancel))
            .route("/logout", post(logout));
        let protect = |routes: Router<Backend>| {
            routes
                .layer(DefaultBodyLimit::max(16 * 1024))
                .route_layer(middleware::from_fn_with_state(self.clone(), authorize))
                .route_layer(middleware::from_fn(local_only))
        };
        let replay =
            protect(simulation.clone().route("/quotes", get(replay_quotes))).with_state(Backend {
                simulation: Arc::new(self.simulation.replay()),
                ..self.clone()
            });
        Router::new()
            .route("/",get(||async {Json(json!({"service":"futures-market-gateway","health":"/health","docs":"/docs"}))}))
            .route("/health",get(health))
            .route("/docs",get(||async {Html(include_str!("docs.html"))}))
            .route("/openapi.json",get(||async {Json(crate::openapi::spec())}))
            .layer(cors)
            .nest("/api/v1/sources/{source}",market)
            .nest("/api/v1/simulation",protect(simulation))
            .nest("/api/v1/replay",replay)
            .with_state(self.clone())
    }
}

fn local_origin(value: &str) -> bool {
    let Ok(uri) = value.parse::<Uri>() else {
        return false;
    };
    matches!(uri.scheme_str(), Some("http" | "https"))
        && uri.host().is_some_and(is_local_host)
        && uri.authority().is_some_and(|a| !a.as_str().contains('@'))
        && uri.path() == "/"
        && uri.query().is_none()
}

fn is_local_host(name: &str) -> bool {
    matches!(name, "127.0.0.1" | "localhost" | "[::1]" | "::1")
}

fn header_bytes<'a>(headers: &'a HeaderMap, name: &str) -> &'a [u8] {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (Some(value), None) => value.as_bytes(),
        _ => &[],
    }
}

async fn authorize(State(app): State<Backend>, request: Request, next: Next) -> Response {
    let key = header_bytes(request.headers(), "x-gateway-key");
    if !app.key.is_empty() && !bool::from(app.key.as_bytes().ct_eq(key)) {
        return ApiError::plain(StatusCode::UNAUTHORIZED, "invalid gateway key").into_response();
    }
    next.run(request).await
}

async fn local_only(request: Request, next: Next) -> Response {
    let headers = request.headers();
    let peer = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|p| p.0.ip());
    let local = matches!(peer,Some(IpAddr::V4(v)) if v==std::net::Ipv4Addr::LOCALHOST)
        || matches!(peer,Some(IpAddr::V6(v)) if v==std::net::Ipv6Addr::LOCALHOST);
    let host = Authority::try_from(header_bytes(headers, "host"))
        .is_ok_and(|host| is_local_host(host.host()) && !host.as_str().contains('@'));
    let mut response = if !local
        || !host
        || headers.contains_key("origin")
        || header_bytes(headers, "x-simulation-client") != b"futures-terminal"
    {
        ApiError::new(
            StatusCode::FORBIDDEN,
            "local_only",
            "仿真仅向本机原生终端开放",
        )
        .into_response()
    } else {
        next.run(request).await
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn health(State(app): State<Backend>) -> Json<Value> {
    Json(app.market.health())
}

async fn status(State(app): State<Backend>, Path(name): Path<String>) -> Reply {
    Ok(Json(app.market.status(Market::parse_source(&name)?)))
}

fn parse<T>(query: Params<T>) -> ApiResult<T> {
    query.map(|q| q.0).map_err(|_| ApiError::query())
}

fn with_status(app: &Backend, source: Source, mut payload: Value) -> Reply {
    payload["status"] = app.market.status(source);
    Ok(Json(payload))
}

async fn contracts(
    State(app): State<Backend>,
    Path(name): Path<String>,
    query: Params<Filter>,
) -> Reply {
    let source = Market::parse_source(&name)?;
    let mut filters = parse(query)?;
    if filters.kind.trim().eq_ignore_ascii_case("option") || !filters.underlying.trim().is_empty() {
        require_option_source(source)?;
    }
    if !source.supports_options() && filters.kind.trim().eq_ignore_ascii_case("all") {
        filters.kind = "future".into();
    }
    let page = app
        .market
        .directory(source)
        .page(filters, source == Source::Ctp)?;
    with_status(&app, source, page)
}

fn require_option_source(source: Source) -> ApiResult<()> {
    if source.supports_options() {
        return Ok(());
    }
    Err(ApiError::invalid(
        "options_source",
        "请使用 auto 或 tqsdk 查询期权",
    ))
}

async fn option_chain(
    State(app): State<Backend>,
    Path((name, symbol)): Path<(String, String)>,
) -> Reply {
    let source = Market::parse_source(&name)?;
    require_option_source(source)?;
    let chain = app.market.directory(source).option_chain(&symbol)?;
    with_status(&app, source, chain)
}

#[derive(Deserialize)]
struct QuoteQuery {
    symbols: Option<String>,
}

async fn quotes(
    State(app): State<Backend>,
    Path(name): Path<String>,
    query: Params<QuoteQuery>,
) -> Reply {
    let source = Market::parse_source(&name)?;
    let requested = if let Some(value) = parse(query)?.symbols {
        if value.chars().count() > 6000 {
            return Err(ApiError::query());
        }
        let mut seen = HashSet::new();
        let names: Vec<_> = value
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty() && seen.insert(*s))
            .map(str::to_owned)
            .collect();
        if !(1..=100).contains(&names.len()) {
            return Err(ApiError::invalid(
                "invalid_batch",
                "每批可查询 1 至 100 个合约",
            ));
        }
        Some(names)
    } else {
        None
    };
    let rows = app.market.quotes(source, requested).await?;
    with_status(&app, source, json!({"quotes":rows}))
}

async fn quote(State(app): State<Backend>, Path((name, symbol)): Path<(String, String)>) -> Reply {
    let source = Market::parse_source(&name)?;
    let data = app
        .market
        .quotes(source, Some(vec![symbol]))
        .await?
        .pop()
        .ok_or_else(|| {
            ApiError::plain(
                StatusCode::NOT_FOUND,
                "quote is not available for this contract",
            )
        })?;
    with_status(&app, source, json!({"quote":data}))
}

#[derive(Deserialize)]
struct TradesQuery {
    limit: Option<usize>,
}

async fn trades(
    State(app): State<Backend>,
    Path((name, symbol)): Path<(String, String)>,
    query: Params<TradesQuery>,
) -> Reply {
    let source = Market::parse_source(&name)?;
    let limit = parse(query)?.limit.unwrap_or(12);
    if !(1..=50).contains(&limit) {
        return Err(ApiError::query());
    }
    let rows = app.market.trades(source, &symbol, limit).await?;
    with_status(&app, source, json!({"trades":rows}))
}

async fn candles(
    State(app): State<Backend>,
    Path((name, symbol)): Path<(String, String)>,
    query: Params<history::Query>,
) -> Reply {
    let source = Market::parse_source(&name)?;
    let q = parse(query)?;
    let mut page = tokio::time::timeout(
        Duration::from_secs(43),
        app.market.candles(source, &symbol, q),
    )
    .await
    .map_err(|_| ApiError::timeout())??;
    page["symbol"] = json!(symbol);
    page["period"] = json!(q.period);
    page["limit"] = json!(q.limit);
    page["start"] = json!(q.start);
    page["end"] = json!(q.end);
    with_status(&app, source, page)
}

#[derive(Deserialize)]
struct SignalQuery {
    #[serde(default)]
    strategies: String,
    after: Option<i64>,
}

async fn signal_page(
    State(app): State<Backend>,
    Path(name): Path<String>,
    query: Params<SignalQuery>,
) -> Reply {
    let source = Market::parse_source(&name)?;
    let q = parse(query)?;
    if q.after
        .is_some_and(|n| !(0..=9_007_199_254_740_991).contains(&n))
    {
        return Err(ApiError::query());
    }
    let selected = signals::parse(&q.strategies)?;
    Ok(Json(app.market.signals(source, selected, q.after).await?))
}

fn sim_body<T>(body: Body<T>) -> ApiResult<T> {
    body.map(|b| b.0).map_err(|_| simulation::invalid_request())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayQuery {
    symbol: Option<String>,
}

async fn replay_quotes(State(app): State<Backend>, query: Params<ReplayQuery>) -> Reply {
    let symbol = parse(query)?.symbol;
    Ok(Json(
        app.market
            .replay
            .quotes(
                app.market.directory(Source::Tq),
                &app.market.defaults,
                symbol,
            )
            .await?,
    ))
}

async fn login(State(app): State<Backend>, body: Body<Login>) -> Reply {
    Ok(Json(app.simulation.login(sim_body(body)?).await?))
}

async fn action(app: Backend, headers: HeaderMap, op: Operation) -> Reply {
    let token = header_bytes(&headers, "x-simulation-session");
    Ok(Json(app.simulation.act(token, op).await?))
}

async fn sim_state(State(app): State<Backend>, headers: HeaderMap) -> Reply {
    action(app, headers, Operation::State).await
}

async fn logout(State(app): State<Backend>, headers: HeaderMap) -> Reply {
    action(app, headers, Operation::Logout).await
}

async fn place(State(app): State<Backend>, headers: HeaderMap, body: Body<LimitOrder>) -> Reply {
    action(app, headers, Operation::Place(sim_body(body)?)).await
}

async fn cancel(State(app): State<Backend>, headers: HeaderMap, body: Body<Cancel>) -> Reply {
    action(app, headers, Operation::Cancel(sim_body(body)?)).await
}
