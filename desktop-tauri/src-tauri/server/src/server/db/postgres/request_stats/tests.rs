use serde_json::json;

use super::*;
use crate::server::{db::postgres::PostgresStore, request_stats::NewRequestEntry};

fn example(id: &str, ts: i64, status: i64) -> RequestEntry {
    let mut entry = NewRequestEntry::new("fixture-model", status);
    entry.id = id.to_owned();
    entry.ts = Some(ts);
    entry.total_tokens = 7;
    entry.normalize()
}

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn requests_complete_once_and_keep_order_and_exact_diagnostics() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let (first, second) =
        tokio::try_join!(PostgresStore::connect(&url), PostgresStore::connect(&url))?;
    let first = RequestStatsRepository::new(&first.pool);
    let second = RequestStatsRepository::new(&second.pool);
    let now = 1_735_948_800_000;
    let id = "fixture-request\u{0}_%";
    let mut started = example(id, now, 0);
    started.total_tokens = 0;
    let row_id = first.record_started(&started).await?.expect("row inserted");
    assert_eq!(second.record_started(&started).await?, None);
    let progress = RunningProgress {
        provider: "fixture-provider".into(),
        account_id: String::new(),
        account_name: String::new(),
        upstream_model: "upstream_%\u{0}".into(),
        upstream_reasoning: String::new(),
        upstream_protocol: String::new(),
        downstream_request_id: "x-request-id: down-1\r\n".into(),
        upstream_request_id: "cf-ray: up-1\r\n".into(),
        attempts: 2,
        first_response_ms: Some(20),
        phase: "streaming".into(),
        phase_started_at: Some(now + 20),
        attempt_details: Vec::new(),
        route: Some(json!({"diagnostic\u{0}": "fixture\u{0}value"})),
        sensitive_hits: Vec::new(),
        privacy_hits: Vec::new(),
    };
    assert!(first.update_running(id, &progress).await?);
    let running = second.load(row_id).await?.expect("running row");
    assert_eq!(running.entry.phase, "streaming");
    assert_eq!(running.entry.route, progress.route.clone().unwrap());
    assert_eq!(running.entry.downstream_request_id, "x-request-id: down-1");
    assert_eq!(running.entry.upstream_request_id, "cf-ray: up-1");

    let without_headers = RunningProgress {
        downstream_request_id: String::new(),
        upstream_request_id: String::new(),
        ..progress.clone()
    };
    assert!(first.update_running(id, &without_headers).await?);
    let mut terminal = second.load(row_id).await?.expect("running row").entry;
    assert_eq!(terminal.downstream_request_id, "x-request-id: down-1");
    assert!(terminal.upstream_request_id.is_empty());
    terminal.status = 200;
    terminal.total_tokens = 7;
    terminal.duration_ms = 25;
    terminal.origin = "local_direct".into();
    let (first_outcome, second_outcome) = tokio::try_join!(
        first.record_terminal(&terminal, true),
        second.record_terminal(&terminal, true),
    )?;
    let completed = RecordOutcome::Recorded {
        row_id: Some(row_id),
    };
    assert!(
        first_outcome == completed && second_outcome == RecordOutcome::AlreadyRecorded
            || second_outcome == completed && first_outcome == RecordOutcome::AlreadyRecorded
    );
    assert!(!first.update_running(id, &progress).await?);
    assert!(first.record_started(&started).await?.is_none());
    let terminal = second.load(row_id).await?.expect("completed row");
    assert_eq!(terminal.entry.status, 200);
    assert!(terminal.entry.phase.is_empty());
    assert_eq!(terminal.entry.route, progress.route.clone().unwrap());

    let date = request_day_key(now);
    let day = second.daily(&date).await?.expect("daily aggregate");
    assert_eq!((day.requests, day.successful, day.tokens), (1, 1, 7));
    let filter = RequestQuery {
        model: Some(progress.upstream_model.clone()),
        status: Some(" OK ".into()),
        origin: Some("Local-Direct".into()),
        stream: Some("stream".into()),
        event: Some("retry".into()),
        start: Some(now),
        end: Some(now + 1),
        ..RequestQuery::default()
    };
    let matching = second.list(&filter).await?;
    assert_eq!(matching.len(), 1);
    assert_eq!(matching[0].row_id, row_id);
    assert!(second
        .list(&RequestQuery {
            model: Some("upstream_%".into()),
            ..filter
        })
        .await?
        .is_empty());

    let mut test = example("fixture-test", now, 200);
    test.is_test = true;
    let test_outcome = first.record_terminal(&test, true).await?;
    assert!(
        matches!(test_outcome, RecordOutcome::Recorded { row_id: Some(test_id) } if test_id > row_id)
    );
    let unlogged = example("fixture-unlogged", now, 200);
    assert_eq!(
        second.record_terminal(&unlogged, false).await?,
        RecordOutcome::Recorded { row_id: None }
    );
    let day = second.daily(&date).await?.expect("daily aggregate");
    assert_eq!((day.requests, day.successful, day.tokens), (2, 2, 14));
    let page = second
        .list(&RequestQuery {
            start: Some(now),
            end: Some(now + 1),
            offset: 1,
            limit: Some(1),
            ..RequestQuery::default()
        })
        .await?;
    assert_eq!(page[0].row_id, row_id);

    let interrupted = example("fixture-disconnect", now + 10, 0);
    let interrupted_row = first
        .record_started(&interrupted)
        .await?
        .expect("started row");
    assert!(
        second
            .finalize_interrupted(
                &interrupted.id,
                "disconnect\u{0}fixture",
                &progress,
                now + 30
            )
            .await?
    );
    assert!(
        !first
            .finalize_interrupted(&interrupted.id, "second finish", &progress, now + 31)
            .await?
    );
    let interrupted = second
        .load(interrupted_row)
        .await?
        .expect("interrupted row");
    assert_eq!(interrupted.entry.status, 408);
    assert_eq!(
        interrupted.entry.error.as_deref(),
        Some("disconnect\u{0}fixture")
    );
    assert_eq!(interrupted.entry.duration_ms, 20);
    assert_eq!(interrupted.entry.attempts, 2);

    let stale = example("fixture-stale", now + 11, 0);
    let stale_row = first.record_started(&stale).await?.expect("started row");
    assert!(first.update_running(&stale.id, &progress).await?);
    assert_eq!(second.finish_stale(now + 12, now + 42).await?, 1);
    assert_eq!(first.finish_stale(now + 12, now + 42).await?, 0);
    let stale = first.load(stale_row).await?.expect("stale row");
    assert_eq!(stale.entry.status, 408);
    assert_eq!(stale.entry.error.as_deref(), Some(STALE_ERROR));
    assert_eq!(stale.entry.attempts, 1);
    assert_eq!(stale.entry.duration_ms, 31);
    let day = first.daily(&date).await?.expect("daily aggregate");
    assert_eq!((day.requests, day.successful, day.tokens), (4, 2, 14));
    Ok(())
}

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn slow_capture_does_not_block_completion_or_quota_and_concurrent_days_are_exact() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL").expect("disposable PG fixture");
    let store = PostgresStore::connect(&url).await?;
    let requests = store.request_stats();
    let ts = 2_352_283_200_000;
    let first = example("fixture-capture-independent-1", ts, 200);
    let second = example("fixture-capture-independent-2", ts, 200);
    let upload = begin_capture(&store.pool).await?;
    let unrelated = begin_live_request(&store.pool, "other-request").await?;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        tokio::try_join!(requests.record_terminal(&first, true), requests.record_terminal(&second, true))
    }).await.expect("unrelated requests or capture blocked completion")?;
    unrelated.rollback().await.map_err(storage_error)?;
    upload.rollback().await.map_err(storage_error)?;
    let day = requests.daily(&request_day_key(ts)).await?.expect("daily stats");
    assert_eq!((day.requests, day.tokens), (2, 14));

    let maintenance = begin_request_transaction(&store.pool).await?;
    let event = KeyLedgerEvent {
        request_id: &first.id, key_id: "fixture-key-independent", ts, tokens: 7, requests: 1,
    };
    let ledgers = store.request_ledgers();
    let result = tokio::time::timeout(std::time::Duration::from_secs(3), ledgers.persist(None, Some(&event)))
        .await.expect("quota fallback waited on request history")?;
    assert!(result.key_row_id.is_some());
    maintenance.rollback().await.map_err(storage_error)?;
    assert!(ledgers.persist(None, Some(&event)).await?.key_row_id.is_none());
    Ok(())
}
