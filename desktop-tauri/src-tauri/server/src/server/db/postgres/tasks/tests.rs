use serde_json::{json, Value};

use super::*;
use crate::server::db::postgres::PostgresStore;

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn task_snapshots_recover_and_concurrent_claims_are_exclusive() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let (first, second) =
        tokio::try_join!(PostgresStore::connect(&url), PostgresStore::connect(&url))?;
    let first = TaskRepository::new(&first.pool);
    let second = TaskRepository::new(&second.pool);
    let legacy = json!({
        "updateCheck:fixture": {"retryAt": i64::MAX, "value": "legacy"},
        "pluginOperation:fixture": {"value": {"result": {"pack": {"id": "fixture", "icon": "discard"}}}},
        "damaged": false,
    }).to_string();
    let mut conn = first.pool.acquire().await.map_err(storage_error)?;
    upsert(&mut conn, KV_KEY, legacy.clone()).await?;
    drop(conn);

    let states = first.read_all().await?;
    assert!(!states.contains_key("damaged"));
    assert_eq!(states["updateCheck:fixture"].retry_at, 0);
    assert_eq!(states["updateCheck:fixture"].value, Some(json!("legacy")));
    assert_eq!(
        states["pluginOperation:fixture"].value,
        Some(json!({"result": {"pack": {"id": "fixture"}}}))
    );
    let recovery: String = sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = $1")
        .bind(RECOVERY_KEY)
        .fetch_one(first.pool)
        .await
        .map_err(storage_error)?;
    let recovery: Value = serde_json::from_str(&recovery).expect("task recovery record is JSON");
    assert_eq!(recovery["raw"].as_str(), Some(legacy.as_str()));
    assert_eq!(recovery["retainedTasks"], 2);

    tokio::try_join!(
        first.update("left", |state| state.value = Some(json!("written"))),
        second.update("right", |state| state.value = Some(json!("written"))),
    )?;
    let states = second.read_all().await?;
    assert_eq!(states["left"].value, Some(json!("written")));
    assert_eq!(states["right"].value, Some(json!("written")));

    first
        .update("work", |state| state.retry_at = now_ms() + 60_000)
        .await?;
    let respecting = first
        .claim("work", 60_000, true, ManualBackoff::Respect, 0)
        .await?;
    assert!(matches!(respecting, TaskClaim::Deferred(state) if state.last_attempt_at == 0));
    let (claim_a, claim_b) = tokio::try_join!(
        first.claim("work", 60_000, true, ManualBackoff::Bypass, 0),
        second.claim("work", 60_000, true, ManualBackoff::Bypass, 0),
    )?;
    let (acquired, deferred) = match (claim_a, claim_b) {
        (TaskClaim::Acquired { owner, state }, TaskClaim::Deferred(deferred))
        | (TaskClaim::Deferred(deferred), TaskClaim::Acquired { owner, state }) => {
            assert!(!owner.is_empty());
            (state, deferred)
        }
        _ => panic!("exactly one concurrent claim should acquire the lease"),
    };
    assert!(acquired.running());
    assert_eq!(acquired.next_run_at, acquired.last_attempt_at + 60_000);
    assert_eq!(deferred.last_attempt_at, acquired.last_attempt_at);
    assert_eq!(
        second.read("work").await?.last_attempt_at,
        acquired.last_attempt_at
    );
    assert_eq!(second.read("left").await?.value, Some(json!("written")));

    // Exercise the same scheduler entry points that maintain the heartbeat
    // and release the lease after success or cancellation.
    let runtime_store = super::super::run_blocking(|| PostgresStore::connect(&url))?;
    task_state::install_postgres(runtime_store)?;
    let key = "postgres-scheduler-entry-point";
    let task_state::Claim::Acquired(guard) =
        task_state::claim(key, 60_000, true, ManualBackoff::Respect, 0)?
    else {
        panic!("fresh task should be claimable");
    };
    assert!(second.read(key).await?.running());
    assert!(matches!(
        task_state::claim(key, 60_000, true, ManualBackoff::Bypass, 0)?,
        task_state::Claim::Deferred(_)
    ));
    guard.finish(true, "success".to_owned(), Some(json!("persisted")), 0, 60_000)?;
    let finished = second.read(key).await?;
    assert!(!finished.running());
    assert_eq!(finished.value, Some(json!("persisted")));
    let task_state::Claim::Acquired(cancelled) =
        task_state::claim(key, 60_000, true, ManualBackoff::Respect, 0)?
    else {
        panic!("manual trigger should skip the normal schedule");
    };
    drop(cancelled);
    assert!(!second.read(key).await?.running());
    Ok(())
}
