use std::collections::HashMap;

use super::*;
use crate::server::core::maintenance::{self, storage};
use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::logging;

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn postgres_maintenance_history_recovers_paginates_and_prunes() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = run_blocking(|| PostgresStore::connect(&url))?;
    storage::install_postgres(store.clone())?;
    let now = logging::now_ms();
    let task = maintenance::CREDENTIAL;

    run_blocking(|| async {
        sqlx::query(
            "INSERT INTO agent2api.maintenance_runs (id, task_id, source, started_at, heartbeat_at, status)
             VALUES ('maintenance-fixture-prune'::bytea, $1, 'automatic'::bytea, $2, $2, 'completed'::bytea),
                    ('maintenance-fixture-stale'::bytea, $1, 'passive'::bytea, $3, $3, 'running'::bytea)",
        )
        .bind(task.as_bytes())
        .bind(now - (RETENTION_DAYS + 1) * 86_400_000)
        .bind(interrupted_before(now) - 1)
        .execute(&store.pool)
        .await
        .map_err(storage_error)?;
        sqlx::query(
            "INSERT INTO agent2api.maintenance_items (run_id, position, provider, status, data)
             VALUES ('maintenance-fixture-prune'::bytea, 0, ''::bytea, 'refreshed'::bytea, '{}'::bytea)",
        )
        .execute(&store.pool)
        .await
        .map_err(storage_error)?;
        Ok::<(), String>(())
    })?;
    let recorder = storage::Recorder::start(task, "manual", Some("prior\0run"))?;
    let run_id = recorder.run.id.clone();
    assert_eq!(storage::detail(&run_id)?.run.status, "running");

    let snapshots = HashMap::new();
    let results = vec![
        maintenance::types::item(
            &json!({
                "provider": "FiXtUrE", "accountId": "account\0fixture", "status": "refreshed",
                "accountName": "Percent%_Fixture", "message": "first item", "count": 3,
            }),
            0,
            &snapshots,
        ),
        maintenance::types::item(
            &json!({"provider": "fixture", "status": "failed", "message": "second item"}),
            1,
            &snapshots,
        ),
    ];
    let metadata = results[0].clone();
    assert_eq!(recorder.finish(results, Some(metadata))?.run.status, "partial");
    let detail = storage::detail(&run_id)?;
    assert_eq!(detail.run.retry_of.as_deref(), Some("prior\0run"));
    assert_eq!(detail.run.refreshed, 1);
    assert_eq!(detail.run.failed, 1);
    assert_eq!(detail.run.metadata.unwrap().count, Some(3));
    assert_eq!(detail.results[0].account_id.as_deref(), Some("account\0fixture"));
    assert_eq!(detail.results[1].message.as_deref(), Some("second item"));
    assert_eq!(storage::latest()?[task]["id"], run_id);

    let mut query = Query {
        task_id: task.to_string(),
        source: "manual".to_string(),
        status: "failed".to_string(),
        keyword: "  %_FIXTURE  ".to_string(),
        limit: 1,
        ..Query::default()
    };
    let page = storage::list(&query)?;
    assert_eq!(page["total"], 1);
    assert_eq!(page["items"][0]["id"], run_id);
    query.offset = 1;
    let past_end = storage::list(&query)?;
    assert_eq!(past_end["total"], 1);
    assert_eq!(past_end["items"], json!([]));

    let stale = storage::detail("maintenance-fixture-stale")?;
    assert_eq!(stale.run.status, "interrupted");
    assert_eq!(stale.run.finished_at, Some(interrupted_before(now) - 1));
    assert!(storage::detail("maintenance-fixture-prune").is_err());
    let pruned_items = run_blocking(|| async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM agent2api.maintenance_items
             WHERE run_id = 'maintenance-fixture-prune'::bytea",
        )
        .fetch_one(&store.pool)
        .await
        .map_err(storage_error)
    })?;
    assert_eq!(pruned_items, 0);

    let dropped = storage::Recorder::start(task, "passive", Some(&run_id))?;
    let dropped_id = dropped.run.id.clone();
    drop(dropped);
    assert_eq!(storage::detail(&dropped_id)?.run.status, "interrupted");
    Ok(())
}
