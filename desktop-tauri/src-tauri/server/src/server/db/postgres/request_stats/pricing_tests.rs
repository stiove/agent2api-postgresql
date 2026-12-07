use super::*;
use crate::server::core::model_pricing::{self, fx, ModelPrice};
use crate::server::db::postgres::PostgresStore;
use crate::server::request_stats::{NewRequestEntry, RequestStats, Retention};

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn postgres_repricing_preserves_partial_daily_history_and_request_diagnostics() {
    let name = "AGENT2API_TEST_POSTGRES_URL";
    let url = std::env::var(name).expect("start the disposable PostgreSQL fixture");
    crate::test_support::isolated_with_env(
        concat!(
            module_path!(),
            "::postgres_repricing_preserves_partial_daily_history_and_request_diagnostics"
        ),
        &[(name, &url)],
        || check_repricing(&url).expect("verify PostgreSQL repricing"),
    );
}

fn check_repricing(url: &str) -> Result<(), String> {
    use crate::server::db::postgres::run_blocking;

    let mut url = url::Url::parse(url).map_err(|_| "invalid fixture URL")?;
    url.set_path("/agent2api_pricing_fixture");
    let store = run_blocking(|| PostgresStore::connect(url.as_str()))?;
    // A fresh FX cache keeps the tariff computation entirely local.
    let cached_fx = json!({"rate": 7.2, "updatedAt": crate::server::logging::now_ms()}).to_string();
    run_blocking(|| store.set_reserved_value(fx::FX_CACHE_KV_KEY, &cached_fx))?;
    model_pricing::install_postgres(store.clone());
    crate::server::config::init_postgres(store.clone())?;
    assert!(crate::server::config::set_models_dev_enabled(false));
    let stats = RequestStats::with_postgres(store.clone(), Retention::default);
    let repository = store.request_stats();
    let first = NaiveDate::from_ymd_opt(2024, 8, 1).unwrap();
    let next = first.succ_opt().unwrap();
    let (first_ts, _) = request_date_bounds(first, first).unwrap();
    let (next_ts, _) = request_date_bounds(next, next).unwrap();
    let first_key = first.format("%Y-%m-%d").to_string();
    let next_key = next.format("%Y-%m-%d").to_string();
    let (complete, partial, running, test_row) = run_blocking(|| async {
        let complete = record(&repository, "complete", first_ts, 200, true, false)
            .await?
            .ok_or("missing complete request")?;
        let partial = record(&repository, "partial", next_ts, 200, true, false)
            .await?
            .ok_or("missing partial request")?;
        // This completed request was aggregated while detail logging was off.
        assert_eq!(
            record(
                &repository,
                "without-detail",
                next_ts + 1,
                200,
                false,
                false
            )
            .await?,
            None
        );
        let test_row = record(&repository, "test", first_ts + 1, 200, true, true)
            .await?
            .ok_or("missing test request")?;
        let running = repository
            .record_started(&entry("running", first_ts + 2, 0, false))
            .await?
            .ok_or("missing running row")?;
        let unknown = "safe\u{0}diagnostic";
        let row: String =
            sqlx::query_scalar("SELECT entry FROM agent2api.requests WHERE row_id = $1")
                .bind(complete)
                .fetch_one(&store.pool)
                .await
                .map_err(storage_error)?;
        let mut value: Value = decode(&row)?;
        value["unrecognizedFixtureField"] = json!(unknown);
        sqlx::query("UPDATE agent2api.requests SET entry = $1 WHERE row_id = $2")
            .bind(encode(&value)?)
            .bind(complete)
            .execute(&store.pool)
            .await
            .map_err(storage_error)?;
        Ok::<_, String>((complete, partial, running, test_row))
    })?;

    let mut settings = ModelPricingSettings::default();
    let pricing_key = "fixture-provider/fixture-model".to_owned();
    settings.model_prices.insert(
        pricing_key.clone(),
        ModelPrice {
            input: 2.0,
            ..ModelPrice::default()
        },
    );
    let first_sweep = run_blocking(|| repository.reprice_retained(&settings, true))?;
    assert_eq!(first_sweep, (true, true));
    assert_eq!(
        run_blocking(|| store.reserved_value(MODEL_PRICING_BACKFILL_MARKER))?.as_deref(),
        Some("true")
    );

    settings.model_prices.get_mut(&pricing_key).unwrap().input = 4.0;
    let skipped_sweep = run_blocking(|| repository.reprice_retained(&settings, true))?;
    assert_eq!(skipped_sweep, (false, false));
    assert_eq!(
        run_blocking(|| repository.load(complete))?
            .unwrap()
            .entry
            .cost_usd,
        Some(2.0)
    );
    model_pricing::save_settings(settings).map_err(|error| error.message)?;
    stats.reprice_recent_days();

    assert_eq!(
        run_blocking(|| repository.load(complete))?
            .unwrap()
            .entry
            .cost_usd,
        Some(4.0)
    );
    assert_eq!(
        run_blocking(|| repository.load(partial))?
            .unwrap()
            .entry
            .cost_usd,
        Some(4.0)
    );
    assert_eq!(
        run_blocking(|| repository.load(test_row))?
            .unwrap()
            .entry
            .cost_usd,
        Some(4.0)
    );
    assert_eq!(
        run_blocking(|| repository.load(running))?
            .unwrap()
            .entry
            .cost_usd,
        Some(11.0)
    );
    let day = run_blocking(|| repository.daily(&first_key))?.unwrap();
    assert_eq!((day.requests, day.cost_usd), (1, 4.0));
    let retained = run_blocking(|| repository.daily(&next_key))?.unwrap();
    assert_eq!((retained.requests, retained.cost_usd), (2, 22.0));
    let raw_entry: String = run_blocking(|| async {
        sqlx::query_scalar("SELECT entry FROM agent2api.requests WHERE row_id = $1")
            .bind(complete)
            .fetch_one(&store.pool)
            .await
            .map_err(storage_error)
    })?;
    let raw_entry: Value = decode(&raw_entry)?;
    assert_eq!(raw_entry["unrecognizedFixtureField"], "safe\u{0}diagnostic");
    assert_eq!(raw_entry["route"]["fixture"], "safe\u{0}route");

    // The public startup entry must honor the persisted marker.
    stats.backfill_pricing_once();
    assert_eq!(
        run_blocking(|| repository.load(complete))?
            .unwrap()
            .entry
            .cost_usd,
        Some(4.0)
    );
    Ok(())
}

fn entry(id: &str, ts: i64, status: i64, is_test: bool) -> RequestEntry {
    let mut entry = NewRequestEntry::new("fixture-model", status);
    entry.id = id.to_owned();
    entry.ts = Some(ts);
    entry.provider = Some("fixture-provider".to_owned());
    entry.prompt_tokens = 1_000_000;
    entry.total_tokens = 1_000_000;
    entry.is_test = is_test;
    let mut entry = entry.normalize();
    entry.cost_usd = Some(11.0);
    entry.route = json!({"fixture": "safe\u{0}route"});
    entry
}

async fn record(
    repo: &RequestStatsRepository<'_>,
    id: &str,
    ts: i64,
    status: i64,
    log: bool,
    is_test: bool,
) -> Result<Option<i64>, String> {
    match repo
        .record_terminal(&entry(id, ts, status, is_test), log)
        .await?
    {
        super::super::RecordOutcome::Recorded { row_id } => Ok(row_id),
        _ => Err("already recorded fixture request".into()),
    }
}
