//! A durable send barrier. Nothing in this database authorizes a new submission.
//! The account is scoped by environment and a digest, never by credentials.
use super::refused;
use crate::{
    error::{ApiError, ApiResult},
    time::now_ms,
};
use axum::http::StatusCode;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{collections::HashMap, path::Path, time::Duration};

pub struct Journal {
    db: Connection,
    account: String,
    day: String,
    inserts: HashMap<String, String>,
    pending: HashMap<(String, bool), String>,
    pub failed: bool,
}

fn storage_error(_: rusqlite::Error) -> ApiError {
    ApiError::unavailable("无法读写仿真委托流水，未发送新请求，请核对柜台")
}

impl Journal {
    pub fn open(path: &Path, account: String) -> ApiResult<Self> {
        let db = Connection::open(path).map_err(storage_error)?;
        db.busy_timeout(Duration::from_millis(750))
            .map_err(storage_error)?;
        db.execute_batch(
            "PRAGMA synchronous=FULL;
          CREATE TABLE IF NOT EXISTS actions(
            account TEXT NOT NULL, day TEXT NOT NULL, client TEXT NOT NULL,
            order_key TEXT NOT NULL, cancel INTEGER NOT NULL, sent_at INTEGER NOT NULL,
            result TEXT NOT NULL, PRIMARY KEY(account,day,client));",
        )
        .map_err(storage_error)?;
        Ok(Self {
            db,
            account,
            day: String::new(),
            inserts: HashMap::new(),
            pending: HashMap::new(),
            failed: false,
        })
    }

    // Restore associations on explicit login and on an automatic reconnection.
    pub fn restore(&mut self, day: &str) -> ApiResult<()> {
        self.day = day.into();
        self.inserts.clear();
        self.pending.clear();
        self.failed = false;
        let mut stmt = self
            .db
            .prepare(
                "SELECT client, order_key, cancel, result FROM actions
            WHERE account=?1 AND day=?2 ORDER BY rowid",
            )
            .map_err(storage_error)?;
        let rows = stmt
            .query_map(params![self.account, day], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })
            .map_err(storage_error)?;
        for row in rows {
            let (id, key, cancel, result) = row.map_err(storage_error)?;
            if !cancel && result != "not_sent" {
                self.inserts.insert(key.clone(), id.clone());
            }
            if result == "uncertain" {
                self.pending.insert((key, cancel), id);
            }
        }
        Ok(())
    }

    pub fn reserve(&mut self, id: &str, key: &str, cancel: bool) -> ApiResult<()> {
        if self.day.is_empty() || self.failed {
            return Err(refused("仿真委托流水未就绪，请重新登录核对"));
        }
        let count = self
            .db
            .execute(
                "INSERT INTO actions(account,day,client,order_key,cancel,sent_at,result)
            VALUES(?1,?2,?3,?4,?5,?6,'uncertain') ON CONFLICT(account,day,client) DO NOTHING",
                params![self.account, self.day, id, key, cancel, now_ms()],
            )
            .map_err(storage_error)?;
        if count == 0 {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "duplicate_action",
                "该交易日已处理此请求，请核对原委托，勿重复提交",
            ));
        }
        if !cancel {
            self.inserts.insert(key.into(), id.into());
        }
        self.pending.insert((key.into(), cancel), id.into());
        Ok(())
    }

    pub fn resolve(&mut self, key: &str, cancel: bool, result: &str) {
        let action = (key.to_owned(), cancel);
        let Some(id) = self.pending.get(&action) else {
            return;
        };
        let saved = self.db.execute(
            "UPDATE actions SET result=?1 WHERE account=?2 AND day=?3 AND client=?4",
            params![result, self.account, self.day, id],
        );
        if !matches!(saved, Ok(1)) {
            self.failed = true;
            return;
        }
        self.pending.remove(&action);
        if !cancel && result == "not_sent" {
            self.inserts.remove(key);
        }
    }

    pub fn client_id(&self, key: &str) -> Option<&str> {
        self.inserts.get(key).map(String::as_str)
    }

    pub fn pending_cancels(&self) -> impl Iterator<Item = String> + '_ {
        self.pending
            .keys()
            .filter(|(_, cancel)| *cancel)
            .map(|(key, _)| key.clone())
    }

    pub fn unresolved_insert(&self) -> bool {
        self.pending.keys().any(|(_, cancel)| !cancel)
    }

    pub fn max_reference(&self, front: i64, session: i64) -> u64 {
        let prefix = format!("{front}:{session}:");
        self.inserts
            .keys()
            .filter_map(|key| key.strip_prefix(&prefix)?.parse::<u64>().ok())
            .max()
            .unwrap_or_default()
    }

    pub fn unresolved(&self) -> Vec<Value> {
        self.pending
            .iter()
            .map(|((key, cancel), id)| {
                json!({"clientId":id,"orderId":key,
            "action":if *cancel {"cancel"} else {"place"}})
            })
            .collect()
    }
}
