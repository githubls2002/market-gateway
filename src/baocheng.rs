//! Market data only. Only public MD endpoints are in this list. No credentials
//! from CTP, OpenCTP or the TqSdk configuration are sent to these servers.
use crate::{feed::Source, market::Market, providers::ctp_event, transport};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
pub struct Front {
    pub line: &'static str,
    pub address: &'static str,
}

const fn front(line: &'static str, address: &'static str) -> Front {
    Front { line, address }
}

// http://www.openctp.cn/env.html — 宝城期货 (0001), 行情前置.
// Interleave networks so that a regional outage does not block the next line.
pub const FRONTS: [Front; 10] = [
    front("联通", "tcp://27.115.108.81:31213"),
    front("电信", "tcp://222.68.181.33:31213"),
    front("张江二席", "tcp://27.115.108.83:51213"),
    front("联通", "tcp://27.115.108.82:31213"),
    front("电信", "tcp://222.68.181.34:31213"),
    front("张江二席", "tcp://222.68.181.35:51213"),
    front("张江二席", "tcp://180.167.121.177:51213"),
    front("张江二席", "tcp://27.115.108.84:51213"),
    front("张江二席", "tcp://222.68.181.36:51213"),
    front("张江二席", "tcp://180.167.121.178:51213"),
];

pub fn sdk(dir: &Path) -> Value {
    json!({"production":true, "login":{"BrokerID":"0001"}, "flow":dir.join("md")})
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Waiting,
    Online,
    Lost,
    Denied,
}

async fn end_of_session(mut events: watch::Receiver<State>) -> State {
    let waiting = events.wait_for(|s| *s != State::Waiting);
    if !matches!(timeout(Duration::from_secs(12), waiting).await, Ok(Ok(_))) {
        return State::Lost;
    }
    events
        .wait_for(|s| *s != State::Online)
        .await
        .map(|s| *s)
        .unwrap_or(State::Lost)
}

fn instruments(market: &Market) -> Vec<String> {
    let catalog = market.directory(Source::Baocheng);
    let feed = market.feeds[&Source::Baocheng].read();
    market
        .defaults
        .rows
        .iter()
        .map(|r| r.instrument().to_owned())
        .chain(
            feed.requested
                .iter()
                .filter_map(|symbol| catalog.resolve(symbol))
                .map(|r| r.instrument().to_owned()),
        )
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

// Keep exactly one MD session. Drain the old worker before reusing the flow
// directory, so an old callback cannot update the next connection's book.
pub async fn run(
    market: Arc<Market>,
    python: PathBuf,
    dir: PathBuf,
    mut stop: watch::Receiver<bool>,
) {
    let source = Source::Baocheng;
    let feed = &market.feeds[&source];
    let mut failures = 0;
    for front in FRONTS.into_iter().cycle() {
        if *stop.borrow() {
            return;
        }
        {
            let mut state = feed.write();
            state.front = Some(front);
            state.set_status(false, &format!("正在连接宝城期货 · {}", front.line));
        }
        let mut init = sdk(&dir);
        init["fronts"] = json!([front.address]);
        init["instruments"] = json!(instruments(&market));
        let (tx, rx) = watch::channel(State::Waiting);
        let target = market.clone();
        let worker = transport::launch(&python, transport::CTP, init, move |event| {
            let next = if event["event"] != "status" {
                None
            } else if event["connected"] == true {
                Some(State::Online)
            } else if event["phase"] == "login" {
                Some(State::Denied)
            } else {
                Some(State::Lost)
            };
            if matches!(*tx.borrow(), State::Lost | State::Denied) {
                return;
            }
            ctp_event(&target, source, event);
            if let Some(state) = next {
                tx.send_replace(state);
            }
        })
        .await;
        let Ok(transport::Worker { client, mut task }) = worker else {
            feed.write()
                .set_status(false, "宝城行情适配器启动失败，请检查 SDK_PYTHON");
            return;
        };
        market.clients.write().insert(source, client);
        let started = tokio::time::Instant::now();
        let state = tokio::select! {
            _ = stop.changed() => None,
            result = end_of_session(rx) => Some(result),
        };
        market.clients.write().remove(&source);
        if timeout(Duration::from_secs(4), &mut task).await.is_err() {
            task.abort();
            let _ = task.await;
        }
        market.monitors[&source].reset();
        if state.is_none() || *stop.borrow() || state == Some(State::Denied) {
            return;
        }
        if started.elapsed() > Duration::from_secs(30) {
            failures = 0;
        }
        failures += 1;
        let delay = if failures >= FRONTS.len() {
            failures = 0;
            feed.write()
                .set_status(false, "宝城行情线路暂不可用，稍后重连");
            60
        } else {
            feed.write()
                .set_status(false, "宝城行情连接中断，正在切换线路");
            1
        };
        tokio::select! {
            _ = stop.changed() => return,
            _ = sleep(Duration::from_secs(delay)) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{catalog::Catalog, tests::fixture, transport::Client};
    use std::collections::HashSet;

    #[test]
    fn ten_market_fronts_and_broker_only() {
        assert_eq!(
            FRONTS
                .map(|f| f.address)
                .into_iter()
                .collect::<HashSet<_>>()
                .len(),
            10
        );
        for (line, n) in [("联通", 2), ("电信", 2), ("张江二席", 6)] {
            assert_eq!(FRONTS.iter().filter(|f| f.line == line).count(), n);
        }
        for f in FRONTS {
            assert!(f.address.ends_with(":31213") || f.address.ends_with(":51213"));
        }
        assert_eq!(sdk(Path::new("test"))["login"], json!({"BrokerID":"0001"}));
    }

    #[tokio::test(start_paused = true)]
    async fn connection_timeout_loss_and_login_denial_are_distinct() {
        let (_tx, rx) = watch::channel(State::Waiting);
        assert_eq!(end_of_session(rx).await, State::Lost);
        let (tx, rx) = watch::channel(State::Online);
        let waiting = tokio::spawn(end_of_session(rx));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(40)).await;
        assert!(!waiting.is_finished());
        tx.send_replace(State::Lost);
        assert_eq!(waiting.await.unwrap(), State::Lost);
        let (_tx, rx) = watch::channel(State::Denied);
        assert_eq!(end_of_session(rx).await, State::Denied);
    }

    #[tokio::test]
    async fn extra_contract_survives_switch_without_changing_watchlist() {
        let (_dir, _, market) = fixture();
        let src = Source::Baocheng;
        let mut rows = market.defaults.rows.clone();
        let mut extra = rows[0].clone();
        extra.symbol = "SHFE.rb2705".into();
        extra.tq_symbol = extra.symbol.clone();
        extra.display_code = "rb2705".into();
        extra.is_favorite = false;
        rows.push(extra);
        *market.catalog.write() = Arc::new(Catalog::new(rows, "cache", None).unwrap());
        let client = Client::stub(|cmd| {
            assert_eq!(cmd, json!({"op":"subscribe","instruments":["rb2705"]}));
            Ok(Value::Null)
        });
        market.clients.write().insert(src, client);
        ctp_event(&market, src, json!({"event":"status","connected":true}));
        market
            .quotes(Source::Auto, Some(vec!["rb2705".into()]))
            .await
            .unwrap();
        assert!(
            !market.feeds[&src]
                .read()
                .subscriptions
                .contains("SHFE.rb2705")
        );
        ctp_event(
            &market,
            src,
            json!({"event":"subscription","instrument":"rb2705","ok":true}),
        );
        assert!(
            market.feeds[&src]
                .read()
                .subscriptions
                .contains("SHFE.rb2705")
        );
        ctp_event(&market, src, json!({"event":"status","connected":false}));
        let resumed = instruments(&market);
        assert_eq!(resumed.len(), market.defaults.rows.len() + 1);
        assert!(resumed.contains(&"rb2705".to_owned()));
        assert!(market.defaults.resolve("rb2705").is_none());
    }
}
