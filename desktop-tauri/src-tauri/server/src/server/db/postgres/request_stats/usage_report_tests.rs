use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::request_stats::{NewRequestEntry, RequestQuery, RequestStats, Retention};
use chrono::NaiveDate;
use serde_json::json;

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn postgres_reports_use_daily_rows_and_list_details() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let pg = run_blocking(|| PostgresStore::connect(&url))?;
    let stats = RequestStats::with_postgres(pg.clone(), Retention::default);
    // Custom reports clamp their end date to today.
    let date = NaiveDate::from_ymd_opt(1996, 12, 7).unwrap();
    let (from, _) = crate::server::request_stats::request_date_bounds(date, date).unwrap();
    let model = "report-fixture-model";
    let mut entry = NewRequestEntry::new(model, 200).normalize();
    entry.id = "report-fixture-id".to_string();
    entry.ts = from + 180_000;
    entry.total_tokens = 17;
    entry.prompt_tokens = 12;
    entry.completion_tokens = 5;
    entry.cache_read_tokens = 4;
    entry.provider = "report-fixture-provider".to_string();
    entry.source.client = "report-fixture-client".to_string();
    entry.route = json!({"internal": "route\0detail"});
    run_blocking(|| async { pg.request_stats().record_terminal(&entry, true).await })?;

    let page = stats.query_requests(&RequestQuery {
        model: Some(model.to_string()),
        list_only: true,
        ..Default::default()
    });
    assert_eq!(page["matched"], 1);
    assert_eq!(page["entries"][0]["id"], entry.id);
    assert_eq!(page["entries"][0]["detailsLoaded"], false);
    assert_eq!(page["entries"][0]["hasRoute"], true);
    assert!(page["entries"][0].get("route").is_none());
    assert_eq!(page["summary"]["ok"], 1);

    let filters = stats.filter_options();
    assert!(filters["models"].as_array().unwrap().iter().any(|value| value == model));
    let report = stats.usage_summary("custom", Some((date, date)), None, None, None);
    assert_eq!(report["overview"]["requests"], 1);
    assert_eq!(report["overview"]["totalTokens"], 17);
    assert_eq!(report["heatmapRange"]["slots"], 371);
    assert_eq!(report["heatmapRange"]["buckets"][0]["requests"], 1);
    assert_eq!(report["heatmapRange"]["buckets"][0]["tokens"], 17);
    assert_eq!(report["clientDetail"]["id"], "report-fixture-client");
    assert_eq!(report["clientDetail"]["requests"], 1);
    let detail = stats.usage_source_detail(
        "custom", Some((date, date)), None, Some("report-fixture-client"), Some("gateway"),
    );
    assert_eq!(detail["clientDetail"]["requests"], 1);
    assert_eq!(detail["clientDetail"]["totalTokens"], 17);
    let other_day = date.succ_opt().unwrap();
    let detail = stats.usage_source_detail(
        "custom", Some((other_day, other_day)), None, Some("report-fixture-client"), None,
    );
    assert_eq!(detail["clientDetail"]["requests"], 0);
    let snapshot = run_blocking(|| async {
        pg.request_stats()
            .usage_snapshot(entry.ts + 1, from, &[300_000], None)
            .await
    })?;
    assert!(snapshot.trend.iter().any(|row| row.model == model && row.cache_read_tokens == 4));
    assert!(stats.stats()["dailyDays"].as_u64().unwrap_or(0) >= 1);
    Ok(())
}
