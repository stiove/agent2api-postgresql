use serde_json::json;

use super::*;
use crate::server::core::usage_records as core;
use crate::server::db::postgres::{run_blocking, PostgresStore};

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn usage_records_runtime_preserves_latest_balance_on_failure() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = run_blocking(|| PostgresStore::connect(&url))?;
    let account = "fixture-observed-balance";
    let orphan = "fixture-orphan\0account";
    run_blocking(|| async {
        sqlx::query("INSERT INTO agent2api.kv (key, value) VALUES ($1, 'invalid json')")
            .bind(LEGACY_SNAPSHOT_KEY)
            .execute(&store.pool)
            .await
            .map_err(storage_error)?;
        assert!(store
            .usage_records()
            .migrate_legacy_snapshot()
            .await
            .is_err());
        assert_eq!(store.usage_records().load_all().await?.len(), 0);
        let snapshot = json!({
            "at": 81,
            "results": [
                {"id": account, "usage": {"available": 4.5}},
                {"id": orphan, "error": "legacy\0failure", "code": ""},
            ],
        });
        let kept = sqlx::query("UPDATE agent2api.kv SET value = $2 WHERE key = $1")
            .bind(LEGACY_SNAPSHOT_KEY)
            .bind(snapshot.to_string())
            .execute(&store.pool)
            .await
            .map_err(storage_error)?;
        assert_eq!(kept.rows_affected(), 1);
        sqlx::query("INSERT INTO agent2api.accounts (id, provider, priority, data) VALUES ($1, 'fixture-provider', 0, '{}')")
            .bind(account)
            .execute(&store.pool)
            .await
            .map_err(storage_error)?;
        Ok::<(), String>(())
    })?;

    core::install_postgres(store.clone())?;
    assert_eq!(core::balance_facts()[account].remaining, Some(4.5));
    assert_eq!(core::load(account).last_success_at, 81);
    assert_eq!(core::load(orphan).error.as_deref(), Some("legacy\0failure"));
    assert_eq!(core::load(orphan).code.as_deref(), Some(""));
    assert_eq!(
        run_blocking(|| async { store.usage_records().migrate_legacy_snapshot().await })?,
        0
    );

    let revision = core::revision();
    let snapshot = core::cached_snapshot();
    core::mark_attempt(account);
    assert_ne!(core::revision(), revision);
    let marked = core::cached_snapshot();
    assert!(marked[account].last_attempt_at > snapshot[account].last_attempt_at);
    assert_eq!(marked[account].last_success_at, 81);
    assert_eq!(marked[account].remaining, Some(4.5));

    let success = UsageOutcome {
        usage: Some(json!({"available": 1.25, "detail": "balance\0text"})),
        error: None,
        code: None,
        diagnostics: None,
    };
    assert!(core::write_result(
        account,
        &success,
        "config\0id",
        "request-success"
    ));
    let saved = core::load(account);
    assert_eq!(saved.usage, success.usage);
    assert_eq!(saved.remaining, Some(1.25));
    assert_eq!(core::balance_facts()[account].remaining, Some(1.25));

    let failure = UsageOutcome {
        usage: None,
        error: Some("new\0failure".to_string()),
        code: Some("failed".to_string()),
        diagnostics: Some(json!({"detail": "network"})),
    };
    assert!(core::write_result(
        account,
        &failure,
        "ignored",
        "request-failure"
    ));
    let failed = core::cached_snapshot()[account].clone();
    assert_eq!(failed.error, failure.error);
    assert_eq!(failed.diagnostics, failure.diagnostics);
    assert_eq!(failed.usage, saved.usage);
    assert_eq!(failed.remaining, saved.remaining);
    assert_eq!(failed.last_success_at, saved.last_success_at);
    assert_eq!(failed.query_config, "config\0id");
    assert_eq!(failed.query_request_id, "request-failure");
    assert_eq!(core::balance_facts()[account].remaining, Some(1.25));

    core::prune_orphans();
    assert!(core::load(orphan).error.is_none());
    assert_eq!(core::load(account).remaining, Some(1.25));
    run_blocking(|| async {
        sqlx::query("DELETE FROM agent2api.accounts WHERE id = $1")
            .bind(account)
            .execute(&store.pool)
            .await
            .map_err(storage_error)
    })?;
    core::prune_orphans();
    core::reload_facts();
    assert!(core::cached_snapshot().is_empty());
    assert!(!core::balance_facts().contains_key(account));
    Ok(())
}
