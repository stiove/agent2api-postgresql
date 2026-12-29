use serde_json::json;

use super::*;
use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::request_stats::{RequestStats, Retention};

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn traffic_preserves_payload_and_order_and_rejects_late_writes() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = PostgresStore::connect(&url).await?;
    let runtime_store = run_blocking(|| PostgresStore::connect(&url))?;
    crate::server::core::debug_traffic::init_postgres(runtime_store.clone())?;
    let stats = RequestStats::with_postgres(runtime_store, || Retention {
        request_log_enabled: true,
        ..Retention::default()
    });
    let pool = &store.pool;
    let traffic = store.traffic();
    let id = "postgres-traffic-request\0id";
    let upstream_only = "postgres-traffic-upstream-only";

    assert!(!traffic.record_downstream(id, 90, Some("orphan"), None).await?);
    let mut tx = begin_request_transaction(pool).await?;
    sqlx::query(
        "INSERT INTO agent2api.requests (
             entry, id, ts, model, upstream_model, provider, status, has_error, is_test,
             origin, client, api_key_source, api_key_id, had_retry, had_sensitive, had_privacy
         )
         SELECT '{}', $1, 90, ''::bytea, ''::bytea, ''::bytea, 200, false, false,
             ''::bytea, ''::bytea, ''::bytea, ''::bytea, false, false, false
         FROM generate_series(1, 2)",
    )
    .bind(id.as_bytes())
    .execute(&mut *tx)
    .await
    .map_err(storage_error)?;
    tx.commit().await.map_err(storage_error)?;

    assert!(!traffic.record_downstream(id, 90, Some(""), None).await?);
    stats.store_raw(id, 90, None, Some("\0原始回复"));
    assert_eq!(stats.raw_body(id), Some(json!({
        "id": id,
        "requestBody": "",
        "responseBody": "\0原始回复",
        "truncated": false,
    })));
    let raw = traffic.downstream(id).await?.expect("matching downstream body");
    assert_eq!(raw.id, id);
    assert_eq!(raw.request_body, "");
    assert_eq!(raw.response_body, "\0原始回复");
    assert!(!raw.truncated);

    let mut upstream = TrafficEntry {
        id: id.to_owned(),
        ts: 90,
        url: "https://example.invalid/".to_owned(),
        provider: "test\0provider".to_owned(),
        request_headers: json!({"authorization": "fixture-token"}),
        request_body: json!({"content": "fixture\0body"}),
        status: Some(200),
        response_headers: Some(json!({})),
        response_body: Some(String::new()),
        truncated: true,
        capture_mode: "all".to_owned(),
        error_attempts: Vec::new(),
    };
    crate::server::core::debug_traffic::record(upstream.clone());
    let entry = crate::server::core::debug_traffic::get(id).expect("matching upstream body");
    assert_eq!(entry.provider, "test\0provider");
    assert_eq!(entry.request_headers["authorization"], "[redacted]");
    assert_eq!(entry.request_body, upstream.request_body);
    assert_eq!(entry.response_headers, Some(json!({})));
    assert_eq!(entry.response_body.as_deref(), Some(""));
    assert_eq!(entry.status, Some(200));
    assert!(entry.truncated);

    upstream.id = upstream_only.to_owned();
    upstream.response_headers = None;
    upstream.response_body = None;
    upstream.status = None;
    traffic.record_upstream(upstream).await?;
    let orphan = traffic.upstream(upstream_only).await?.expect("upstream-only record");
    assert!(orphan.response_headers.is_none());
    assert!(orphan.response_body.is_none());
    assert!(orphan.status.is_none());
    assert_eq!(crate::server::core::debug_traffic::count(), 2);
    assert_eq!(traffic.counts().await?, TrafficCounts { requests: 2, upstream: 2, downstream: 1 });

    let mut tx = begin_request_transaction(pool).await?;
    sqlx::query("DELETE FROM agent2api.requests WHERE id = $1")
        .bind(id.as_bytes())
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
    sqlx::query("DELETE FROM agent2api.request_raw WHERE id = $1")
        .bind(id.as_bytes())
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
    tx.commit().await.map_err(storage_error)?;
    assert!(!traffic.record_downstream(id, 91, None, Some("late reply")).await?);
    stats.store_raw(id, 91, None, Some("late reply"));
    assert!(stats.raw_body(id).is_none());

    // Equal timestamps must use the preserved insertion order, not lexical ID.
    let mut tx = begin_request_transaction(pool).await?;
    sqlx::query(
        "INSERT INTO agent2api.request_raw (id, ts, request_body)
         SELECT convert_to('postgres-traffic-tie-' || n::text, 'UTF8'), 100, convert_to('x', 'UTF8')
         FROM generate_series($1::integer, 1, -1) AS n ORDER BY n DESC",
    )
    .bind(MAX_RAW_ROWS as i32 + 1)
    .execute(&mut *tx)
    .await
    .map_err(storage_error)?;
    tx.commit().await.map_err(storage_error)?;
    assert_eq!(traffic.prune_downstream().await?, 1);
    let oldest = format!("postgres-traffic-tie-{}", MAX_RAW_ROWS + 1);
    assert!(traffic.downstream(&oldest).await?.is_none());
    assert!(traffic.downstream("postgres-traffic-tie-1").await?.is_some());
    assert_eq!(traffic.counts().await?.downstream, MAX_RAW_ROWS as i64);

    let mut tx = begin_request_transaction(pool).await?;
    sqlx::query(
        "DELETE FROM agent2api.request_raw WHERE id IN (
             SELECT convert_to('postgres-traffic-tie-' || n::text, 'UTF8')
             FROM generate_series(1, $1::integer) AS n
         )",
    )
    .bind(MAX_RAW_ROWS as i32)
    .execute(&mut *tx)
    .await
    .map_err(storage_error)?;
    sqlx::query("DELETE FROM agent2api.debug_traffic WHERE id = $1 OR id = $2")
        .bind(id.as_bytes())
        .bind(upstream_only.as_bytes())
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
    tx.commit().await.map_err(storage_error)?;
    Ok(())
}
