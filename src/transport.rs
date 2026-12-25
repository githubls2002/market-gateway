use crate::error::{ApiError, ApiResult};
use anyhow::{Context, Result};
use axum::http::StatusCode;
use serde_json::Value;
use std::{collections::HashMap, env, path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, Command},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, timeout},
};

mod tq_rust;

pub const TQ: &str = concat!(
    include_str!("../sdk/stdio.py"),
    "\n",
    include_str!("../sdk/tq.py")
);
pub const CTP: &str = concat!(
    include_str!("../sdk/stdio.py"),
    "\n",
    include_str!("../sdk/ctp.py")
);
pub const TTS: &str = concat!(
    include_str!("../sdk/stdio.py"),
    "\n",
    include_str!("../sdk/tts.py")
);
pub const REPLAY: &str = concat!(
    include_str!("../sdk/stdio.py"),
    "\n",
    include_str!("../sdk/replay.py")
);

type Reply = oneshot::Sender<ApiResult<Value>>;
struct Request {
    body: Value,
    reply: Reply,
    deadline: Instant,
}

#[derive(Clone)]
pub struct Client(mpsc::Sender<Request>);

pub struct Worker {
    pub client: Client,
    pub task: JoinHandle<()>,
}

pub async fn launch_tq_rust(
    init: Value,
    event: impl FnMut(Value) + Send + 'static,
) -> Result<Worker> {
    tq_rust::launch(init, event).await
}

impl Client {
    pub async fn call(&self, body: Value, seconds: u64) -> ApiResult<Value> {
        let (reply, recv) = oneshot::channel();
        let duration = Duration::from_secs(seconds);
        self.0
            .try_send(Request {
                body,
                reply,
                deadline: Instant::now() + duration,
            })
            .map_err(|err| match err {
                mpsc::error::TrySendError::Full(_) => ApiError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "busy",
                    "行情请求较多，请稍后重试",
                ),
                mpsc::error::TrySendError::Closed(_) => closed(),
            })?;
        timeout(duration, recv)
            .await
            .map_err(|_| ApiError::timeout())?
            .map_err(|_| closed())?
    }

    #[cfg(test)]
    pub fn stub(mut handler: impl FnMut(Value) -> ApiResult<Value> + Send + 'static) -> Self {
        Self::async_stub(move |command| std::future::ready(handler(command)))
    }

    #[cfg(test)]
    pub fn async_stub<F, R>(mut handler: F) -> Self
    where
        F: FnMut(Value) -> R + Send + 'static,
        R: Future<Output = ApiResult<Value>> + Send + 'static,
    {
        let (tx, mut rx) = mpsc::channel::<Request>(48);
        tokio::spawn(async move {
            while let Some(req) = rx.recv().await {
                let _ = req.reply.send(handler(req.body).await);
            }
        });
        Self(tx)
    }
}

fn closed() -> ApiError {
    ApiError::unavailable("供应商连接已关闭")
}

fn response(mut body: Value) -> ApiResult<Value> {
    match body["error"].as_str() {
        None => Ok(body["result"].take()),
        Some("timeout") => Err(ApiError::timeout()),
        Some("history_permission") => Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "history_permission",
            "天勤账号暂无按日期下载权限",
        )),
        Some("market_permission") => Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "market_permission",
            "天勤账号暂无该合约的行情权限",
        )),
        Some("ticks_loading") => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "ticks_loading",
            "正在读取成交明细…",
        )),
        _ => Err(ApiError::provider()),
    }
}

async fn write_line(pipe: &mut ChildStdin, body: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(body)?;
    bytes.push(b'\n');
    pipe.write_all(&bytes).await?;
    Ok(())
}

// Only the adapter process loads vendor DLLs. Its stdin carries configuration
// and commands. The only accepted responses are typed messages on its stdout.
pub async fn launch(
    python: &Path,
    program: &'static str,
    init: Value,
    mut event: impl FnMut(Value) + Send + 'static,
) -> Result<Worker> {
    let mut cmd = Command::new(python);
    cmd.args(["-I", "-u", "-X", "utf8", "-c", program])
        .env_clear()
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    for key in [
        "SYSTEMROOT",
        "WINDIR",
        "PATH",
        "TMP",
        "TEMP",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "PROGRAMDATA",
        "HOME",
        "LANG",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
    ] {
        if let Some(value) = env::var_os(key) {
            cmd.env(key, value);
        }
    }
    #[cfg(windows)]
    cmd.creation_flags(0x08000000); // CREATE_NO_WINDOW
    let mut child = cmd.spawn().context("无法启动 SDK 适配器")?;
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    write_line(&mut input, &init).await?;
    let (tx, mut rx) = mpsc::channel::<Request>(48);
    let task = tokio::spawn(async move {
        let mut sequence: u64 = 0;
        let mut pending: HashMap<u64, (Instant, Reply)> = HashMap::new();
        let mut watchdog = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                line = output.next_line() => {
                    let Ok(Some(line)) = line else { break };
                    let Ok(body) = serde_json::from_str::<Value>(&line) else { break };
                    if let Some(id) = body["rpc"].as_u64() {
                        if let Some((_,sender)) = pending.remove(&id) {
                            let _ = sender.send(response(body));
                        }
                    } else {
                        event(body);
                    }
                }
                request = rx.recv() => {
                    let Some(mut request) = request else { break };
                    if request.reply.is_closed() || request.deadline <= Instant::now() { continue; }
                    if pending.len() >= 48 {
                        let _ = request.reply.send(Err(ApiError::new(
                            StatusCode::SERVICE_UNAVAILABLE,"busy","请求较多，请稍后重试")));
                        continue;
                    }
                    sequence += 1;
                    request.body["rpc"] = Value::from(sequence);
                    pending.insert(sequence, (request.deadline,request.reply));
                    let written = timeout(Duration::from_secs(5), write_line(&mut input,&request.body)).await;
                    if !matches!(written, Ok(Ok(()))) { break; }
                }
                _ = watchdog.tick() => {
                    if pending.values().any(|(due,_)| Instant::now() > *due + Duration::from_secs(3)) {
                        break;
                    }
                }
            }
        }
        rx.close();
        drop(pending);
        drop(input);
        if timeout(Duration::from_secs(2), child.wait()).await.is_err() {
            let _ = child.kill().await;
        }
    });
    Ok(Worker {
        client: Client(tx),
        task,
    })
}
