use super::*;
use crate::time::quote_time;

fn contract() -> Contract {
    Contract {
        symbol: "fu2703".into(),
        tq_symbol: "SHFE.fu2703".into(),
        exchange_code: "SHFE".into(),
        trading_time_day: vec![["09:00:00".into(), "11:30:00".into()]],
        ..Contract::default()
    }
}

fn at(clock: &str) -> i64 {
    quote_time(&format!("2026-12-21 {clock}")).unwrap()
}

fn frame(time: i64, id: i64) -> Value {
    json!([time * 1_000_000, id, 100.0, 110.0, 90.0, 102.0, 10.0])
}

fn bounds(start: i64, end: i64) -> Query {
    Query {
        period: Period::Minute1,
        limit: 20,
        start: Some(start),
        end: Some(end),
    }
}

#[tokio::test]
async fn bounded_history_downloads_missing_tail_after_empty_recent() {
    let root = tempfile::tempdir().unwrap();
    let row = contract();
    let from = at("09:00:00");
    let until = at("09:03:00");
    let initial = decode_bars(&[frame(from, 0)], 0, &Calendar::default(), false);
    Key::new(&row, Period::Minute1)
        .unwrap()
        .save(root.path(), &initial.bars)
        .unwrap();
    let history = History::new(root.path().into());
    let client = Client::stub(move |command| {
        if command["op"] == "recent" {
            return Ok(json!([]));
        }
        assert_eq!(command["op"], "range");
        assert_eq!(command["start"], from + 1);
        assert_eq!(command["end"], until);
        Ok(json!([
            frame(from + 60_000, 1),
            frame(from + 120_000, 2),
            frame(until, 3)
        ]))
    });
    let result = history
        .page(Some(&client), &row, bounds(from, until))
        .await
        .unwrap();
    assert_eq!(result["count"], 4);
    assert_eq!(result["availableEnd"], until);
    assert_eq!(result["coverage"], "range");
    assert_eq!(result["complete"], true);
}

#[tokio::test]
async fn bounded_history_marks_denied_tail_partial_and_keeps_recent_cache_on_error() {
    let root = tempfile::tempdir().unwrap();
    let history = History::new(root.path().into());
    let row = contract();
    let from = at("09:00:00");
    let until = at("09:03:00");
    let client = Client::stub(move |command| {
        if command["op"] == "recent" {
            Ok(json!([frame(from, 0)]))
        } else {
            Err(ApiError::new(
                StatusCode::FORBIDDEN,
                "history_permission",
                "test",
            ))
        }
    });
    let request = bounds(from, until);
    let result = history.page(Some(&client), &row, request).await.unwrap();
    assert_eq!(result["count"], 1);
    assert_eq!(result["coverage"], "partial");
    assert_eq!(result["complete"], false);
    let failing_client = Client::stub(|_| Err(ApiError::timeout()));
    let cached = history
        .page(Some(&failing_client), &row, request)
        .await
        .unwrap();
    assert_eq!(cached["count"], 1);
    assert_eq!(cached["coverage"], "cache");
    assert_eq!(cached["complete"], false);
    let error = history
        .page(Some(&failing_client), &row, bounds(from + 60_000, until))
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::GATEWAY_TIMEOUT);
}

#[tokio::test]
async fn bounded_history_accepts_closed_sessions_and_confirmed_sparse_ranges() {
    let root = tempfile::tempdir().unwrap();
    let history = History::new(root.path().into());
    let row = contract();
    let from = at("11:29:00");
    let until = at("12:00:00");
    let closed_client = Client::stub(move |command| {
        assert_eq!(command["op"], "recent");
        Ok(json!([frame(from, 0)]))
    });
    let closed = history
        .page(Some(&closed_client), &row, bounds(from, until))
        .await
        .unwrap();
    assert_eq!(closed["count"], 1);
    assert_eq!(closed["complete"], true);
    let sparse_start = at("09:15:00");
    let sparse_end = at("09:45:00");
    let sparse_client = Client::stub(move |command| {
        if command["op"] == "recent" {
            return Ok(json!([]));
        }
        assert_eq!(command["start"], sparse_start);
        assert_eq!(command["end"], sparse_end);
        Ok(json!([]))
    });
    let sparse_history = History::new(root.path().join("sparse"));
    let sparse = sparse_history
        .page(Some(&sparse_client), &row, bounds(sparse_start, sparse_end))
        .await
        .unwrap();
    assert_eq!(sparse["count"], 0);
    assert_eq!(sparse["coverage"], "range");
    assert_eq!(sparse["complete"], true);
}
