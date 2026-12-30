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

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn postgres_expiry_survives_throttling_and_repairs_only_reconciled_rollups() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL").expect("disposable PG fixture");
    let mut url = url::Url::parse(&url).map_err(|_| "invalid fixture URL")?;
    url.set_path("/agent2api_expiry_fixture");
    let store = PostgresStore::connect(url.as_str()).await?;
    let repo = store.credit_snapshots();
    let date = NaiveDate::from_ymd_opt(2026, 11, 1).unwrap();
    let ts = day_start(date).unwrap() + 12 * 3_600_000;
    let key = date_key(date);
    sqlx::query("INSERT INTO agent2api.request_daily (date, entry) VALUES ($1, $2)")
        .bind(&key).bind(json!({"date":key,"accountStats":[{"accountId":"active","requests":1,"successful":1}]}).to_string())
        .execute(&store.pool).await.map_err(storage_error)?;
    let sample = |remaining| CreditSnapshot {
        wallet_type: BALANCE_WALLET.into(), credit_used: 0.0, credit_remaining: remaining, credit_total: 100.0,
    };
    for id in ["active", "inactive", "partial"] {
        assert!(repo.record(id, &[sample(100.0)], &json!({}), ts).await?);
    }
    let event = json!({"credits":[{"at":ts + 1500,"amount":-6,"name":"expired","record":true}]});
    assert!(!repo.record("active", &[sample(94.0)], &event, ts + 2000).await?);
    let reopened = PostgresStore::connect(url.as_str()).await?;
    for id in ["active", "inactive", "partial"] {
        assert!(reopened.credit_snapshots().record(id, &[sample(90.0)], &json!({}), ts + MIN_GAP_MS).await?);
    }
    sqlx::query("INSERT INTO agent2api.account_credit_daily (account_id, day, credit_used, resets, samples)
                 VALUES ('active'::bytea,$1,10,0,2), ('inactive'::bytea,$1,10,0,2), ('partial'::bytea,$1,15,0,3)")
        .bind(key.as_bytes()).execute(&store.pool).await.map_err(storage_error)?;
    sqlx::query("INSERT INTO agent2api.account_credit_daily_days (day) VALUES ($1)")
        .bind(key.as_bytes()).execute(&store.pool).await.map_err(storage_error)?;
    for _ in 0..2 {
        repo.refresh_rollups(ts + 86_400_000).await?;
        let rows: Vec<(f64, f64)> = sqlx::query_as(
            "SELECT credit_used,credit_expired FROM agent2api.account_credit_daily ORDER BY account_id",
        ).fetch_all(&store.pool).await.map_err(storage_error)?;
        assert_eq!(rows, vec![(4.0, 6.0), (0.0, 10.0), (15.0, 0.0)]);
    }
    Ok(())
}
