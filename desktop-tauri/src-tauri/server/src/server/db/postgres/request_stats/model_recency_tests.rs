use std::time::Duration;

use super::*;
use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::request_stats::{NewRequestEntry, RequestStats, Retention};

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn routing_workspace_reads_recent_models_and_resumes_backfill() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let mut url = url::Url::parse(&url).map_err(|_| "invalid disposable PostgreSQL URL")?;
    url.set_path("/agent2api_recency_ddl_fixture");
    let store = PostgresStore::connect(url.as_str()).await?;
    let runtime_store = run_blocking(|| PostgresStore::connect(url.as_str()))?;
    let stats = RequestStats::with_postgres(runtime_store, Retention::default);
    let requests = store.request_stats();
    let before = 2_950_000_000_000;
    let mut entry = NewRequestEntry::new("recency-fixture", 200).normalize();
    entry.id = "recency-fixture-terminal".to_owned();
    entry.model = "  RECENCY-FIXTURE\0x  ".to_owned();
    entry.upstream_model = "recency-fixture\0Y".to_owned();
    entry.provider = "fixture".to_owned();
    entry.ts = before + 3;
    requests.record_terminal(&entry, true).await?;

    // An ordinary test does not count. An assistant image request does.
    entry.id = "recency-fixture-smoke".to_owned();
    entry.model = "recency-fixture-excluded".to_owned();
    entry.upstream_model.clear();
    entry.is_test = true;
    entry.source.client = "assistant_title".to_owned();
    requests.record_terminal(&entry, true).await?;
    entry.id = "recency-fixture-images".to_owned();
    entry.model = "recency-fixture-image".to_owned();
    entry.source.client = "assistant_images".to_owned();
    requests.record_terminal(&entry, true).await?;

    // Load a historical request and the matching unfinished backfill cursor.
    // The DDL lock keeps other tests from observing disabled triggers.
    let mut tx = begin_request_transaction(&store.pool).await?;
    sqlx::query(
        "ALTER TABLE agent2api.requests DISABLE TRIGGER requests_model_recency_insert",
    )
    .execute(&mut *tx)
    .await
    .map_err(storage_error)?;
    entry.id = "recency-fixture-before".to_owned();
    entry.model = "\tRECENCY-FIXTURE-PAST\n".to_owned();
    entry.upstream_model = "recency-fixture\0Z".to_owned();
    entry.ts = before;
    entry.is_test = false;
    let row_id = super::super::persist_request(&mut tx, None, &entry, false).await?;
    sqlx::query(
        "UPDATE agent2api.model_usage_recency_backfill SET before_row_id = $1 WHERE id = 1",
    )
    .bind(row_id)
    .execute(&mut *tx)
    .await
    .map_err(storage_error)?;
    sqlx::query(
        "ALTER TABLE agent2api.requests ENABLE TRIGGER requests_model_recency_insert",
    )
    .execute(&mut *tx)
    .await
    .map_err(storage_error)?;
    tx.commit().await.map_err(storage_error)?;

    let live = stats.model_last_used();
    assert_eq!(live["recency-fixture\0x"], before + 3);
    assert_eq!(live["recency-fixture-image"], before + 3);
    assert!(!live.contains_key("recency-fixture\0y"));
    assert!(!live.contains_key("recency-fixture-excluded"));
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (values, pending) = requests.model_recency().await?;
            if !pending {
                assert_eq!(values["recency-fixture-past"], before);
                assert_eq!(values["recency-fixture\0x"], before + 3);
                assert!(!values.contains_key("recency-fixture\0z"));
                return Ok::<(), String>(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .map_err(|_| "PostgreSQL model recency backfill did not finish".to_owned())??;
    Ok(())
}
