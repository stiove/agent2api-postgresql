use serde_json::json;

use super::*;
use crate::server::db::postgres::PostgresStore;
use crate::server::request_stats::NewRequestEntry;

fn example(
    id: &str,
    model: &str,
    ts: i64,
    status: i64,
) -> crate::server::request_stats::RequestEntry {
    let mut entry = NewRequestEntry::new(model, status);
    entry.id = id.to_owned();
    entry.ts = Some(ts);
    entry.normalize()
}

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn combined_page_counts_match_filters_and_preserve_full_cost() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = PostgresStore::connect(&url).await?;
    let requests = store.request_stats();
    let model = "fixture-filter%_model";
    let ts = 1_736_122_000_100;
    let mut good = example("fixture-filter-good", model, ts, 200);
    good.is_stream = Some(true);
    good.cost_usd = Some(0.125);
    good.route = json!({"diagnostic": "\u{0}value"});
    requests.record_terminal(&good, true).await?;

    let mut failed = example("fixture-filter-failed", model, ts, 200);
    failed.error = Some("upstream failed after sending response".to_owned());
    failed.is_stream = Some(false);
    failed.cost_usd = Some(512.0);
    failed.attempts = 2;
    requests.record_terminal(&failed, true).await?;
    requests
        .record_started(&example("fixture-filter-active", model, ts, 0))
        .await?;

    let mut filter = RequestQuery {
        model: Some(model.to_owned()),
        start: Some(ts),
        end: Some(ts + 1),
        status: Some("error".to_owned()),
        event: Some("retry".to_owned()),
        limit: Some(1),
        list_only: true,
        ..RequestQuery::default()
    };
    let page = requests.query_page(&filter).await?;
    assert_eq!((page.matched, page.running), (1, 0));
    assert_eq!(page.entries[0].entry.id, failed.id);
    assert!(page.total >= 3);
    let summary = page.summary.expect("full summary");
    assert_eq!(
        (
            summary.total,
            summary.completed,
            summary.ok,
            summary.failed,
            summary.running
        ),
        (3, 2, 1, 1, 1)
    );
    assert_eq!(
        (summary.stream, summary.non_stream, summary.retried),
        (1, 1, 1)
    );
    assert_eq!(summary.cost_usd, Some(0.125));

    filter.summary_mode = SummaryMode::Facets;
    let facets = requests.query_page(&filter).await?.summary.expect("facets");
    assert_eq!(
        facets,
        RequestSummary {
            cost_usd: None,
            stream: 0,
            ..summary
        }
    );
    filter.summary_mode = SummaryMode::None;
    let page = requests.query_page(&filter).await?;
    assert_eq!((page.total, page.matched, page.running), (0, 1, 0));
    assert!(page.summary.is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn clear_deduplicates_raw_by_id_keeps_daily_and_removes_local_refs() -> Result<(), String>
{
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = PostgresStore::connect(&url).await?;
    // Keep the entire synthetic fixture in a transaction so other repository
    // tests never see the extra raw records.
    let mut tx = begin_request_transaction(&store.pool).await?;
    let id = "fixture-query-cleanup\u{0}shared";
    let model = "fixture-query-cleanup-model";
    let ts = 1_735_970_400_123;
    super::super::persist_request(&mut tx, None, &example(id, model, ts, 200), false).await?;
    super::super::persist_request(
        &mut tx,
        None,
        &example(id, "fixture-other-model", ts, 200),
        false,
    )
    .await?;

    let date = "1900-01-02";
    let day = crate::server::request_stats::DailyEntry::new(date.to_owned());
    super::super::import_daily_row(&mut tx, &day).await?;
    for sql in [
        "INSERT INTO agent2api.debug_traffic (id, ts) VALUES ($1, $2)",
        "INSERT INTO agent2api.request_raw (id, ts) VALUES ($1, $2)",
    ] {
        sqlx::query(sql)
            .bind(id.as_bytes())
            .bind(ts)
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
    }
    let filter = RequestQuery {
        model: Some(model.to_owned()),
        ..RequestQuery::default()
    };
    let expected_raw = TrafficCounts {
        requests: 1,
        upstream: 1,
        downstream: 1,
    };
    assert_eq!(raw_counts(&mut tx, &filter, false).await?, expected_raw);
    assert_eq!(
        clear_in(&mut tx, &filter, ClearOptions { clear_raw: true, ..Default::default() }).await?,
        RequestClearResult {
            deleted: 1,
            raw: expected_raw
        }
    );
    assert_eq!(matching_counts(&mut tx, &filter).await?, (1, 0));
    assert_eq!(
        raw_counts(&mut tx, &filter, false).await?,
        TrafficCounts::default()
    );

    let mut local = example("fixture-query-local", model, ts, 200);
    local.origin = "local_direct".into();
    super::super::persist_request(&mut tx, None, &local, false).await?;
    sqlx::query(
        "INSERT INTO agent2api.local_direct_refs (request_id, agent_id, source_key, ts)
         VALUES ($1, 'fixture'::bytea, 'fixture-source'::bytea, $2)",
    )
    .bind(local.id.as_bytes())
    .bind(ts)
    .execute(&mut *tx)
    .await
    .map_err(storage_error)?;
    assert_eq!(matching_counts(&mut tx, &filter).await?, (2, 0));

    assert_eq!(
        clear_in(&mut tx, &filter, ClearOptions { clear_requests: true, ..Default::default() }).await?,
        RequestClearResult {
            deleted: 2,
            raw: TrafficCounts::default(),
        }
    );
    assert_eq!(matching_counts(&mut tx, &filter).await?, (0, 0));
    let reference_exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agent2api.local_direct_refs WHERE request_id = $1)")
            .bind(local.id.as_bytes())
            .fetch_one(&mut *tx)
            .await
            .map_err(storage_error)?;
    assert!(!reference_exists);
    let surviving_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM agent2api.requests WHERE id = $1 AND NOT log_cleared")
            .bind(id.as_bytes())
            .fetch_one(&mut *tx)
            .await
            .map_err(storage_error)?;
    assert_eq!(surviving_count, 1);
    let daily_exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agent2api.request_daily WHERE date = $1)")
            .bind(date)
            .fetch_one(&mut *tx)
            .await
            .map_err(storage_error)?;
    assert!(daily_exists);
    tx.rollback().await.map_err(storage_error)
}
