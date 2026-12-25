mod desk;
mod journal;
pub mod orders;
mod risk;
#[cfg(test)]
mod tests;

use crate::{
    error::{ApiError, ApiResult},
    market::Market,
    time::now_ms,
    transport::{self, Worker},
};
use axum::http::StatusCode;
use desk::Desk;
use journal::Journal;
use orders::{Cancel, LimitOrder, ref_parts, valid_action};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::{
    sync::{Mutex, mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, interval, sleep_until, timeout},
};

const IDLE: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Environment {
    Intraday,
    Replay,
}

impl Environment {
    pub fn id(self) -> &'static str {
        match self {
            Self::Intraday => "openctp-sim",
            Self::Replay => crate::replay::ID,
        }
    }
}

pub fn invalid_request() -> ApiError {
    ApiError::invalid(
        "invalid_simulation_request",
        "请检查仿真账号、密码或委托参数",
    )
}

fn refused(message: &str) -> ApiError {
    ApiError::new(StatusCode::CONFLICT, "simulator_refused", message)
}

fn session_lost() -> ApiError {
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "session_lost",
        "仿真连接中断，请重新登录并核对委托，勿重复提交",
    )
}

fn unavailable() -> ApiError {
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "simulator_unavailable",
        "无法启动 OpenCTP 仿真，请检查网关及 TTS 依赖",
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Login {
    user: String,
    password: String,
    environment: Option<String>,
}

impl Login {
    fn validate(&self, environment: Environment) -> ApiResult<()> {
        if self.environment.as_deref().unwrap_or("openctp-sim") != environment.id() {
            return Err(ApiError::invalid(
                "wrong_environment",
                "登录环境不匹配，请确认账号类型",
            ));
        }
        if !(1..=15).contains(&self.user.len())
            || !self.user.bytes().all(|c| c.is_ascii_digit())
            || !(1..=40).contains(&self.password.len())
        {
            return Err(invalid_request());
        }
        if !self.password.bytes().all(|b| (32..=126).contains(&b)) {
            return Err(ApiError::invalid("bad_login", "请检查仿真密码格式"));
        }
        Ok(())
    }
}

pub enum Operation {
    State,
    Logout,
    Place(LimitOrder),
    Cancel(Cancel),
}

impl Operation {
    fn validate(&self, environment: Environment) -> ApiResult<()> {
        match self {
            Self::Place(order) => order.validate(environment),
            Self::Cancel(cancel)
                if !valid_action(&cancel.client_id, cancel.generation)
                    || ref_parts(&cancel.id).is_none() =>
            {
                Err(invalid_request())
            }
            _ => Ok(()),
        }
    }
}

struct Command {
    op: Operation,
    reply: oneshot::Sender<ApiResult<Value>>,
}

struct Session {
    environment: Environment,
    token: String,
    tx: mpsc::Sender<Command>,
    task: JoinHandle<()>,
}

impl Session {
    async fn send(&self, op: Operation) -> ApiResult<Value> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command { op, reply })
            .await
            .map_err(|_| session_lost())?;
        timeout(Duration::from_secs(7), rx)
            .await
            .map_err(|_| session_lost())?
            .map_err(|_| session_lost())?
    }

    async fn close(self) {
        drop(self.tx);
        let _ = self.task.await;
    }
}

pub struct Simulation {
    environment: Environment,
    session: Arc<Mutex<Option<Session>>>,
    python: Option<PathBuf>,
    market: Arc<Market>,
}

impl Simulation {
    pub fn new(python: Option<PathBuf>, market: Arc<Market>) -> Self {
        Self {
            environment: Environment::Intraday,
            session: Arc::new(Mutex::new(None)),
            python,
            market,
        }
    }

    pub fn replay(&self) -> Self {
        Self {
            environment: Environment::Replay,
            session: self.session.clone(),
            python: self.python.clone(),
            market: self.market.clone(),
        }
    }

    pub async fn login(&self, login: Login) -> ApiResult<Value> {
        login.validate(self.environment)?;
        let mut guard = self.session.lock().await;
        if guard.as_ref().is_some_and(|s| !s.tx.is_closed()) {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "session_busy",
                "已有模拟交易会话，请先退出原环境或等待会话过期",
            ));
        }
        let python = self.python.as_ref().ok_or_else(unavailable)?;
        let alias = format!("••••{}", &login.user[login.user.len().saturating_sub(3)..]);
        let account = format!(
            "{}:{:x}",
            self.environment.id(),
            Sha256::digest(login.user.as_bytes())
        );
        let path = self.market.action_file.clone();
        let journal = tokio::task::spawn_blocking(move || Journal::open(&path, account))
            .await
            .map_err(|_| unavailable())??;
        let (events, rx) = mpsc::unbounded_channel();
        let (ready, started) = oneshot::channel();
        let mut ready = Some(ready);
        let init = json!({"environment":self.environment.id(),"user":login.user,"password":login.password});
        drop(login);
        let worker = transport::launch(python, transport::TTS, init, move |event| {
            if event["event"] == "Started" {
                if let Some(ready) = ready.take() {
                    let _ = ready.send(());
                }
            } else {
                let _ = events.send(event);
            }
        })
        .await
        .map_err(|_| unavailable())?;
        if !matches!(timeout(Duration::from_secs(18), started).await, Ok(Ok(()))) {
            drop(worker.client);
            worker.task.abort();
            return Err(unavailable());
        }
        let (session, response) = self.open(worker, rx, alias, journal).await?;
        *guard = Some(session);
        Ok(response)
    }

    async fn open(
        &self,
        worker: Worker,
        events: mpsc::UnboundedReceiver<Value>,
        alias: String,
        journal: Journal,
    ) -> ApiResult<(Session, Value)> {
        let mut random = [0_u8; 32];
        getrandom::fill(&mut random).map_err(|_| unavailable())?;
        let token: String = random.iter().map(|v| format!("{v:02x}")).collect();
        let (tx, requests) = mpsc::channel(8);
        let market = self.market.clone();
        let environment = self.environment;
        let task = tokio::spawn(async move {
            let desk = Desk::for_environment(worker.client, environment, journal);
            run(desk, market, alias, events, requests).await;
            let _ = worker.task.await;
        });
        let session = Session {
            environment,
            token,
            tx,
            task,
        };
        let mut response = session.send(Operation::State).await?;
        response["token"] = json!(session.token);
        Ok((session, response))
    }

    pub async fn act(&self, token: &[u8], operation: Operation) -> ApiResult<Value> {
        operation.validate(self.environment)?;
        let mut guard = self.session.lock().await;
        let Some(session) = guard.as_ref().filter(|s| {
            s.environment == self.environment
                && !s.tx.is_closed()
                && bool::from(s.token.as_bytes().ct_eq(token))
        }) else {
            return Err(ApiError::new(
                StatusCode::UNAUTHORIZED,
                "session_lost",
                "仿真会话已结束，请重新登录",
            ));
        };
        if matches!(operation, Operation::Logout) {
            if let Some(active) = guard.take() {
                active.close().await;
            }
            return Ok(json!({"phase":"offline","environment":self.environment.id()}));
        }
        let answer = session.send(operation).await;
        let finished = match &answer {
            Ok(result) => result["phase"] == "failed",
            Err(error) => error.detail["code"] == "session_lost",
        };
        if finished && let Some(active) = guard.take() {
            active.close().await;
        }
        answer
    }

    pub async fn close(&self) {
        if let Some(session) = self.session.lock().await.take() {
            session.close().await;
        }
    }
}

async fn run(
    mut desk: Desk,
    market: Arc<Market>,
    alias: String,
    mut events: mpsc::UnboundedReceiver<Value>,
    mut requests: mpsc::Receiver<Command>,
) {
    let mut deadline = Instant::now() + IDLE;
    let mut timer = interval(Duration::from_millis(150));
    while Instant::now() < deadline {
        tokio::select! {
            biased;
            _ = sleep_until(deadline) => break,
            _ = timer.tick() => {
                if desk.tick().await.is_err() { break; }
            }
            event = events.recv() => {
                let Some(event) = event else { break };
                if desk.event(event).await.is_err() { break; }
            }
            request = requests.recv() => {
                let Some(cmd) = request else { break };
                if cmd.reply.is_closed() { continue; }
                deadline = Instant::now() + IDLE;
                let result = execute(&mut desk,&market,cmd.op).await.map(|()| {
                    let mut state = desk.snapshot();
                    state["accountLabel"] = json!(alias);
                    state["environment"] = json!(desk.environment.id());
                    state
                });
                let lost = result.as_ref().is_err_and(|error| error.detail["code"] == "session_lost");
                let _ = cmd.reply.send(result);
                if lost { break; }
            }
        }
    }
}

async fn execute(desk: &mut Desk, market: &Market, op: Operation) -> ApiResult<()> {
    match op {
        Operation::Place(order) => {
            let ticket = order.check_with(market, now_ms(), desk.environment, &desk.rules)?;
            desk.place(&ticket).await
        }
        Operation::Cancel(cancel) => desk.cancel(&cancel).await,
        Operation::State | Operation::Logout => Ok(()),
    }
}
