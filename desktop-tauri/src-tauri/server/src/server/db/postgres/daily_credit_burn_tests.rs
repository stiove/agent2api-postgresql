use super::*;
use crate::server::core::daily_credit_burn as core;
use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::logging;
use serde_json::json;

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn postgres_daily_burn_restores_samples_and_looks_up_legacy_wallets() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    crate::test_support::isolated_with_env(
        "server::db::postgres::daily_credit_burn::tests::postgres_daily_burn_restores_samples_and_looks_up_legacy_wallets",
        &[("AGENT2API_TEST_POSTGRES_URL", url.as_str())],
        || fixture(&url).expect("daily burn fixture"),
    );
    Ok(())
}

fn fixture(url: &str) -> Result<(), String> {
    let store = run_blocking(|| PostgresStore::connect(&url))?;
    let now = logging::now_ms();
    // Use tomorrow for the legacy wallet query so a concurrent credit report
    // never includes these synthetic balances in today's aggregates.
    let tomorrow = crate::server::core::credit_snapshots::day_of_local(now)
        .succ_opt()
        .expect("fixture date");
    let (start, _) = crate::server::core::credit_snapshots::day_bounds(
        tomorrow,
    )
    .expect("fixture day");
    let legacy = "fixture-daily-legacy\0wallet";
    let current = "fixture-daily-current";
    run_blocking(|| async {
        sqlx::query(
            "INSERT INTO agent2api.account_credit_snapshots
             (account_id, wallet_type, ts, credit_used, credit_remaining, credit_total)
             VALUES ($1, $2, $3, 2, 8, 10), ($1, $2, $4, 5, 5, 10),
                    ($5, $2, $3, 20, 80, 100), ($5, $2, $4, 50, 50, 100)",
        )
        .bind(legacy.as_bytes())
        .bind(TOTAL_WALLET.as_bytes())
        .bind(start + 1)
        .bind(start + 2)
        .bind(current.as_bytes())
        .execute(&store.pool)
        .await
        .map_err(storage_error)?;
        sqlx::query(
            "INSERT INTO agent2api.accounts (id, provider, priority, data)
             VALUES ($1, 'fixture', 0, '{}')",
        )
        .bind(current)
        .execute(&store.pool)
        .await
        .map_err(storage_error)?;
        sqlx::query(
            "INSERT INTO agent2api.account_daily_balance_samples
             (account_id, day, ts, remaining, unit)
             VALUES ($1, '1999-01-02'::bytea, 0, 42, ''::bytea)",
        )
        .bind(current.as_bytes())
        .execute(&store.pool)
        .await
        .map_err(storage_error)?;
        Ok::<(), String>(())
    })?;

    core::install_postgres(store.clone())?;
    let fixture_now = start + 3;
    assert_eq!(core::snapshot_all(fixture_now)[legacy]["used"], 3.0);
    let sample = |available| json!({"available": available, "unit": "credits\0fixture"});
    core::record(current, &sample(11), fixture_now);
    core::record(current, &sample(8), fixture_now + 1);
    core::snapshot_all(now);
    let active = core::snapshot_for_ids(&[current.to_string()], fixture_now);
    assert_eq!(active[current]["used"], 3.0);
    assert_eq!(active[current]["unit"], "credits\0fixture");
    assert_eq!(core::group_summary(&[current], fixture_now)["counted"], 1);

    let remaining = run_blocking(|| async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM agent2api.account_daily_balance_samples WHERE account_id = $1",
        )
        .bind(current.as_bytes())
        .fetch_one(&store.pool)
        .await
        .map_err(storage_error)
    })?;
    assert_eq!(remaining, 2);

    run_blocking(|| async {
        sqlx::query("DELETE FROM agent2api.accounts WHERE id = $1")
            .bind(current)
            .execute(&store.pool)
            .await
            .map_err(storage_error)?;
        sqlx::query("DELETE FROM agent2api.account_credit_snapshots WHERE account_id = $1 OR account_id = $2")
            .bind(current.as_bytes()).bind(legacy.as_bytes())
            .execute(&store.pool)
            .await
            .map_err(storage_error)?;
        Ok::<(), String>(())
    })?;
    core::prune_orphans();
    assert!(!core::snapshot_all(fixture_now).contains_key(current));
    Ok(())
}
