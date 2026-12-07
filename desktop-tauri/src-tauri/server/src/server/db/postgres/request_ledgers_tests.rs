use super::*;
use crate::server::db::postgres::{run_blocking, PostgresStore, RecordOutcome};
use crate::server::request_stats::{
    request_day_key, NewRequestEntry, RequestQuery, RequestStats, Retention,
};

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn quota_ledgers_dedupe_and_read_coherent_windows() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = PostgresStore::connect(&url).await?;
    let repo = RequestLedgerRepository::new(&store.pool);
    let limiter = LimiterEvent {
        account: "fixture-usage-acct\u{0}",
        request: "fixture-usage-req\u{0}",
        model: "fixture-model\u{0}",
        channel: "paid",
        tokens: 12,
        started_at: 100,
        finished_at: 300,
    };
    let key = KeyLedgerEvent {
        request_id: limiter.request,
        key_id: "fixture-usage-key\u{0}",
        ts: limiter.started_at,
        tokens: 12,
        requests: 1,
    };
    let bounds = PeriodBounds {
        day_start: 100,
        day_end: 200,
        week_start: 0,
        week_end: 100,
        month_start: 0,
        month_end: 200,
    };
    let mut transaction = begin_request_transaction(&store.pool).await?;
    let rolled_back = insert_usage_ledgers(&mut transaction, Some(&limiter), Some(&key)).await?;
    assert!(rolled_back.limiter_row_id.is_some());
    assert!(rolled_back.key_row_id.is_some());
    transaction.rollback().await.map_err(storage_error)?;
    assert_eq!(
        repo.key_snapshot(key.key_id, bounds).await?,
        KeyUsageSnapshot::empty(bounds)
    );

    let first = repo.persist(Some(&limiter), Some(&key)).await?;
    let second = repo.persist(Some(&limiter), Some(&key)).await?;
    assert!(first.limiter_row_id > rolled_back.limiter_row_id);
    assert!(first.key_row_id > rolled_back.key_row_id);
    assert_eq!(second, LedgerOutcome::default());
    let daily = WindowTotals {
        tokens: 12,
        requests: 1,
    };
    let totals = repo.key_snapshot(key.key_id, bounds).await?;
    assert_eq!(totals.daily, daily);
    assert_eq!(totals.weekly, WindowTotals::default());
    assert_eq!(totals.monthly, daily);
    assert_eq!(totals.total, daily);
    assert_eq!(
        repo.key_snapshots(bounds).await?.get(key.key_id),
        Some(&totals)
    );

    let windows = [
        LimiterReadWindow {
            account_id: limiter.account,
            start: 100,
            end: 200,
            channel: "paid",
        },
        LimiterReadWindow {
            account_id: limiter.account,
            start: 0,
            end: 100,
            channel: "",
        },
        LimiterReadWindow {
            account_id: limiter.account,
            start: 50,
            end: 0,
            channel: "free",
        },
        LimiterReadWindow {
            account_id: limiter.account,
            start: 50,
            end: 0,
            channel: "",
        },
    ];
    let snapshot = repo.limiter_snapshot(&windows).await?;
    assert!(Some(snapshot.watermark) >= first.limiter_row_id);
    assert_eq!(
        snapshot.events[0],
        vec![LimiterLedgerEvent {
            ts: 100,
            model: limiter.model.to_owned(),
            tokens: 12,
            requests: 1,
        }]
    );
    assert!(snapshot.events[1].is_empty());
    assert!(snapshot.events[2].is_empty());
    assert_eq!(snapshot.events[3], snapshot.events[0]);
    repo.clear_key(key.key_id).await?;
    assert_eq!(
        repo.key_snapshot(key.key_id, bounds).await?,
        KeyUsageSnapshot::empty(bounds)
    );
    assert_eq!(
        repo.limiter_snapshot(&windows).await?.events,
        snapshot.events
    );
    Ok(())
}

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn key_quota_admission_and_reset_use_postgres_and_fail_closed() {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    crate::test_support::isolated_with_env(
        concat!(module_path!(), "::key_quota_admission_and_reset_use_postgres_and_fail_closed"),
        &[("AGENT2API_TEST_POSTGRES_URL", &url)],
        || {
            use crate::server::core::key_usage::{self, KeyUsageLimit, UsageLimitMetric};

            let store = run_blocking(|| PostgresStore::connect(&url)).expect("fixture database");
            key_usage::install_postgres(store.clone());
            let request = KeyLedgerEvent {
                request_id: "fixture-admission-event",
                key_id: "fixture-admission-key",
                ts: crate::server::logging::now_ms(),
                tokens: 2,
                requests: 1,
            };
            let limit = KeyUsageLimit {
                metric: UsageLimitMetric::Requests,
                daily: None,
                weekly: None,
                monthly: None,
                total: Some(1),
            };
            let reserve = || key_usage::check_and_reserve(request.key_id, "fixture", Some(&limit), None);
            let lease = reserve().expect("empty ledger should allow a request");
            assert_eq!(reserve().expect_err("in-flight request reserves quota").status_code, 429);
            run_blocking(|| async { store.request_ledgers().persist(None, Some(&request)).await })
                .expect("insert synthetic usage");
            drop(lease);
            let (_, snapshots) = key_usage::snapshots_all().expect("bulk usage snapshot");
            assert_eq!(snapshots[request.key_id].total.requests, 1);
            assert_eq!(reserve().expect_err("stored request consumes quota").status_code, 429);

            key_usage::clear_key(request.key_id).expect("reset fixture usage");
            assert!(reserve().is_ok());
            run_blocking(|| store.pool.close());
            assert_eq!(reserve().expect_err("quota unavailable").status_code, 503);
            assert!(key_usage::snapshots_all().is_err());
            assert!(key_usage::clear_key(request.key_id).is_err());
            assert!(key_usage::check_and_reserve(request.key_id, "fixture", None, Some(1)).is_ok());
        },
    );
}

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn request_completion_and_quota_commit_together_and_recover_delayed_usage() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let mut url = url::Url::parse(&url).map_err(|_| "invalid disposable PostgreSQL URL")?;
    url.set_path("/agent2api_request_ddl_fixture");
    let store = PostgresStore::connect(url.as_str()).await?;
    let runtime_store = run_blocking(|| PostgresStore::connect(url.as_str()))?;
    let repository = store.request_stats();
    let ledgers = store.request_ledgers();
    let id = "fixture-terminal-ledger-delayed";
    let ts = 2_546_726_400_000;
    let date = request_day_key(ts);
    let mut stale = NewRequestEntry::new("fixture-terminal-model", 408);
    stale.id = id.to_owned();
    stale.ts = Some(ts);
    let mut fresh = stale.clone();
    fresh.status = 503;
    fresh.total_tokens = 12;
    fresh.source.api_key.id = "fixture-terminal-delayed-key".to_owned();
    fresh.source.api_key.source = "key".to_owned();

    let RecordOutcome::Recorded {
        row_id: Some(row_id),
    } = repository.record_terminal(&stale.normalize(), true).await?
    else {
        panic!("expected a persisted stale row");
    };
    let stats = RequestStats::with_postgres(runtime_store, || Retention {
        request_log_enabled: true,
        ..Retention::default()
    });
    let limiter = || LimiterEvent {
        account: "fixture-terminal-delayed-account",
        request: id,
        model: "fixture-terminal-model",
        channel: "paid",
        tokens: 12,
        started_at: ts,
        finished_at: ts + 50,
    };
    stats.record_with_limiter(fresh.clone(), Some(limiter()));
    stats.record_with_limiter(fresh.clone(), Some(limiter()));
    let stored = repository
        .load(row_id)
        .await?
        .expect("stale row is still present");
    assert_eq!(stored.entry.status, 408);
    assert_eq!(repository.daily(&date).await?.expect("one day").requests, 1);
    // Failed request normalization clears display tokens, but quota records use
    // the raw counters supplied by the upstream response.
    assert_eq!(fresh.clone().normalize().total_tokens, 0);
    let key = ledgers
        .key_snapshot(&fresh.source.api_key.id, PeriodBounds::for_now(ts))
        .await?;
    assert_eq!(
        key.total,
        WindowTotals {
            tokens: 12,
            requests: 1,
        }
    );
    let windows = [LimiterReadWindow {
        account_id: limiter().account,
        start: ts,
        end: ts + 1,
        channel: "paid",
    }];
    assert_eq!(ledgers.limiter_snapshot(&windows).await?.events[0].len(), 1);

    let rejected_id = "fixture-terminal-ledger-rejected";
    let rollback_ts = ts + 86_400_000;
    let mut rejected = fresh;
    rejected.id = rejected_id.to_owned();
    rejected.ts = Some(rollback_ts);
    rejected.status = 200;
    rejected.source.api_key.id = "fixture-terminal-rejected-key".to_owned();
    let reject_limiter = LimiterEvent {
        account: "fixture-terminal-rejected-account",
        request: rejected_id,
        started_at: rollback_ts,
        finished_at: rollback_ts + 2,
        ..limiter()
    };
    let reject_key = KeyLedgerEvent {
        request_id: rejected_id,
        key_id: &rejected.source.api_key.id,
        ts: rollback_ts,
        tokens: 12,
        requests: 1,
    };

    sqlx::query(
        "ALTER TABLE agent2api.api_key_usage_events ADD CONSTRAINT fixture_rejected_ledger
         CHECK (id <> convert_to('fixture-terminal-ledger-rejected', 'UTF8')) NOT VALID",
    )
    .execute(&store.pool)
    .await
    .map_err(storage_error)?;
    let rolled_back = repository
        .record_terminal_with_usage(
            &rejected.clone().normalize(),
            true,
            Some(&reject_limiter),
            Some(&reject_key),
        )
        .await;
    let after_combined = ledgers
        .limiter_snapshot(&[LimiterReadWindow {
            account_id: reject_limiter.account,
            start: rollback_ts,
            end: rollback_ts + 1,
            channel: "paid",
        }])
        .await;
    stats.record_with_limiter(rejected, Some(reject_limiter));
    let drop_result = sqlx::query(
        "ALTER TABLE agent2api.api_key_usage_events DROP CONSTRAINT fixture_rejected_ledger",
    )
    .execute(&store.pool)
    .await;
    drop_result.map_err(storage_error)?;

    assert!(rolled_back.is_err());
    assert!(after_combined?.events[0].is_empty());
    assert!(repository
        .daily(&request_day_key(rollback_ts))
        .await?
        .is_none());
    assert!(repository
        .list(&RequestQuery {
            start: Some(rollback_ts),
            end: Some(rollback_ts + 1),
            ..RequestQuery::default()
        })
        .await?
        .is_empty());
    let fallback = ledgers
        .limiter_snapshot(&[LimiterReadWindow {
            account_id: "fixture-terminal-rejected-account",
            start: rollback_ts,
            end: rollback_ts + 1,
            channel: "paid",
        }])
        .await?;
    assert_eq!(fallback.events[0].len(), 1);
    Ok(())
}
