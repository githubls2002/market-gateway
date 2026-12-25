#![forbid(unsafe_code)]

use anyhow::{Context, Result, bail};
use market_gateway::{api::Backend, cache, config::Config, market::Market, providers::Providers};
use std::{env, fs::File, net::SocketAddr, path::PathBuf, sync::Arc};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let mut config = Config::load(
        env::args()
            .skip(1)
            .any(|arg| matches!(arg.as_str(), "--offline" | "--import-cache")),
    )?;
    let mut import = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--offline" => config.offline = true,
            "--port" => {
                config.port = args
                    .next()
                    .context("--port 缺少端口号")?
                    .parse()
                    .context("端口号无效")?
            }
            "--import-cache" => {
                import = Some(PathBuf::from(
                    args.next().context("--import-cache 缺少旧 runtime 目录")?,
                ))
            }
            "--help" | "-h" => {
                println!(
                    "market-gateway [--port 8767] [--offline]\nmarket-gateway --import-cache <旧网关 runtime 目录>"
                );
                return Ok(());
            }
            _ => bail!("未知选项，请使用 --help"),
        }
    }
    config.prepare_dirs()?;
    let mut locks = Vec::new();
    for dir in config.directories() {
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("gateway.lock"))?;
        file.try_lock()
            .context("缓存目录已被其他 Rust 网关占用，请使用独立目录")?;
        locks.push(file);
    }
    if let Some(path) = import {
        println!("已导入 {} 份行情缓存文件", cache::import(&config, &path)?);
        return Ok(());
    }
    let address = SocketAddr::new(config.host, config.port);
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("无法监听 {address}"))?;
    let market = Arc::new(Market::open(&config)?);
    let backend = Backend::new(&config, market.clone());
    let router = backend.router(config.origins.clone());
    let providers = Providers::start(market.clone(), &config);
    println!(
        "Rust 期货行情网关已启动  http://{}/health",
        listener.local_addr()?
    );
    let result = axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown())
    .await;
    backend.simulation.close().await;
    providers.close(market, &config).await;
    result.context("HTTP 服务异常退出")
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _=term.recv()=>{},
                _=tokio::signal::ctrl_c()=>{},
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
