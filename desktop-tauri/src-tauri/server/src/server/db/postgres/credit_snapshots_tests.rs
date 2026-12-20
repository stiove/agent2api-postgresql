use super::*;
use crate::server::core::credit_snapshots::{self, MIN_GAP_MS};
use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::logging;
use crate::server::request_stats::{RequestStats, Retention};
use serde_json::json;

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn postgres_credit_report_combines_rolled_history_and_new_samples() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = run_blocking(|| PostgresStore::connect(&url))?;
    credit_snapshots::install_postgres(store.clone())?;
    let stats = RequestStats::with_postgres(store.clone(), Retention::default);
    let now = logging::now_ms();
    let yesterday = day_of_local(now).pred_opt().expect("fixture date");
    let (start, _) = day_bounds(yesterday).expect("fixture time interval");
    let account = "fixture-credit-account";
    let removed = "fixture-credit-removed\0account";
    let old_day = yesterday.pred_opt().expect("fixture history date");
    let sample = |used| json!({
        "wallets": [{"type": TOTAL_WALLET, "creditUsed": used, "creditRemaining": 12, "creditTotal": 20}]
    });
    credit_snapshots::record(account, &sample(2), start + 60_000);
    credit_snapshots::record(account, &sample(4), start + 120_000);
    credit_snapshots::record(account, &sample(8), start + 60_000 + MIN_GAP_MS);

    run_blocking(|| async {
        sqlx::query(
            "INSERT INTO agent2api.account_credit_daily (account_id, day, credit_used, resets, samples)
             VALUES ($1, '1999-01-02'::bytea, 7, 1, 2)",
        )
        .bind(removed.as_bytes())
        .execute(&store.pool)
        .await
        .map_err(storage_error)?;
        sqlx::query("INSERT INTO agent2api.request_daily (date, entry) VALUES ($1, $2)")
            .bind(date_key(old_day))
            .bind(json!({
                "date": date_key(old_day),
                "accountStats": [{
                    "accountId": removed,
                    "accountName": "Removed historical credit account",
                    "provider": "fixture-history",
                }]
            }).to_string())
            .execute(&store.pool)
            .await
            .map_err(storage_error)?;
        sqlx::query(
            "INSERT INTO agent2api.accounts (id, provider, priority, data)
             VALUES ($1, 'fixture', 0, $2)",
        )
        .bind(account)
        .bind(json!({"id": account, "provider": "fixture", "name": "Fixture credit account"}).to_string())
        .execute(&store.pool)
        .await
        .map_err(storage_error)?;
        Ok::<(), String>(())
    })?;

    let report = stats.credit_report("all", None).expect("PostgreSQL report");
    assert_eq!(report["startDate"], "1999-01-02");
    assert_eq!(report["firstSnapshotAt"], start + 60_000);
    assert_eq!(report["totalCreditUsed"], 13.0);
    assert_eq!(report["accounts"][0]["id"], removed);
    assert_eq!(report["accounts"][0]["label"], "Removed historical credit account");
    assert_eq!(report["accounts"][0]["provider"], "fixture-history");
    assert_eq!(report["accounts"][1]["label"], "Fixture credit account");
    assert_eq!(report["accounts"][1]["provider"], "fixture");
    assert_eq!(report["accounts"][1]["creditUsed"], 6.0);

    let outside_history = stats.credit_report_with_hints(
        "custom",
        Some((NaiveDate::from_ymd_opt(1999, 1, 2).unwrap(), NaiveDate::from_ymd_opt(1999, 1, 2).unwrap())),
        Some(&[]),
    ).expect("historical credit report");
    assert_eq!(outside_history["accounts"][0]["label"], "Removed historical credit account");
    assert_eq!(outside_history["accounts"][0]["provider"], "fixture-history");

    let hints = [CreditAccountHint {
        id: account.to_string(),
        label: "Live public account label".to_string(),
        provider: "fixture-current".to_string(),
    }];
    let with_hints = stats.credit_report_with_hints("custom", Some((yesterday, yesterday)), Some(&hints))
        .expect("credit report using live hints");
    assert_eq!(with_hints["accounts"][0]["label"], "Live public account label");
    assert_eq!(with_hints["accounts"][0]["provider"], "fixture-current");

    let aggregate = run_blocking(|| async {
        sqlx::query_as::<_, (f64, i64)>(
            "SELECT credit_used, samples FROM agent2api.account_credit_daily
             WHERE account_id = $1 AND day = $2",
        )
        .bind(account.as_bytes())
        .bind(date_key(yesterday).into_bytes())
        .fetch_one(&store.pool)
        .await
        .map_err(storage_error)
    })?;
    assert_eq!(aggregate, (6.0, 2));
    run_blocking(|| async {
        sqlx::query("DELETE FROM agent2api.accounts WHERE id = $1")
            .bind(account)
            .execute(&store.pool)
            .await
            .map(|_| ())
            .map_err(storage_error)
    })
}
