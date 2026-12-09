use rusqlite::params;

use super::*;
use crate::server::db::schema;

fn fixture() -> (tempfile::TempDir, PathBuf, Connection) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot #旧库%.db");
    let conn = Connection::open(&path).unwrap();
    schema::migrate(&conn).unwrap();
    (dir, path, conn)
}

#[test]
fn streams_exact_typed_rows_and_the_retention_high_water() {
    let (_dir, path, conn) = fixture();
    conn.execute_batch(
        "ALTER TABLE requests DROP COLUMN downstream_request_id;
         ALTER TABLE requests DROP COLUMN upstream_request_id;
         PRAGMA user_version = 45;",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO requests
           (row_id, id, ts, model, is_test, is_stream, route, privacy_hits, credit,
            first_response_ms, decode_status, total_tokens)
         VALUES (-2, ?1, 100, 'synthetic', -1, 2, ?2, '[3]', 0.25, 0, 'complete', -4)",
        params!["duplicate\0id", r#"{"trace":"prefix\u0000suffix"}"#],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO requests (row_id, id, ts, model, route)
         VALUES (7, ?1, 100, 'synthetic', 'invalid route'), (41, '', 1, 'pruned', NULL)",
        ["duplicate\0id"],
    )
    .unwrap();
    conn.execute_batch(
        "DELETE FROM requests WHERE row_id = 41;
         INSERT INTO request_daily
           (date, requests, successful, tokens, cost_usd, unpriced_requests,
            source_stats_version, model_tokens, provider_stats)
         VALUES ('2000-01-02', 900, 800, 7000, 12.75, 40, 3,
                 '[{\"model\":\"historical\",\"tokens\":6000}]', '{\"invalid\":0}');",
    )
    .unwrap();
    drop(conn);
    let original = fs::read(&path).unwrap();
    let mut ids = Vec::new();
    let mut requests = Vec::new();
    let mut days = Vec::new();
    let stats = visit(&path, |row| {
        match row {
            SnapshotRow::Request { row_id, entry } => {
                ids.push(row_id);
                requests.push(entry.clone());
            }
            SnapshotRow::Daily(day) => days.push(day.clone()),
        }
        Ok(())
    })
    .unwrap();

    assert_eq!(ids, [-2, 7]);
    assert_eq!(
        stats,
        SnapshotStats {
            requests: 2,
            days: 1,
            next_request_row_id: 42
        }
    );
    assert_eq!(requests[0].id, "duplicate\0id");
    assert_eq!(requests[0].id, requests[1].id);
    assert!(requests[0].is_test);
    assert_eq!(requests[0].is_stream, Some(true));
    assert_eq!(requests[1].is_stream, None);
    assert_eq!(requests[0].route["trace"], "prefix\0suffix");
    assert!(requests[1].route.is_null());
    assert!(requests[0].privacy_hits.is_empty());
    assert_eq!(requests[0].credit, Some(0.25));
    assert_eq!(requests[0].first_response_ms, Some(0));
    assert_eq!(requests[0].total_tokens, -4);
    assert_eq!(requests[0].decode_status, "complete");
    assert!(requests[0].downstream_request_id.is_empty());
    assert!(requests[0].upstream_request_id.is_empty());
    assert_eq!(days[0].date, "2000-01-02");
    assert_eq!(days[0].requests, 900);
    assert_eq!(days[0].successful, 800);
    assert_eq!(days[0].tokens, 7000);
    assert_eq!(days[0].source_stats_version, 3);
    assert_eq!(days[0].cost_usd, 12.75);
    assert_eq!(days[0].unpriced_requests, 40);
    assert_eq!(days[0].model_tokens[0].tokens, 6000);
    assert!(days[0].provider_stats.is_empty());
    assert_eq!(fs::read(&path).unwrap(), original);
}

#[test]
fn rejects_unsupported_version_and_snapshot_sidecars() {
    let (_dir, path, conn) = fixture();
    conn.pragma_update(None, "user_version", 44).unwrap();
    drop(conn);
    assert_eq!(
        visit(&path, |_| panic!("Unexpected source row")).unwrap_err(),
        "Request statistics require a v45 or v46 SQLite snapshot."
    );
    let mut wal = path.as_os_str().to_os_string();
    wal.push("-wal");
    fs::write(PathBuf::from(wal), b"synthetic WAL").unwrap();
    assert_eq!(
        visit(&path, |_| panic!("Unexpected source row")).unwrap_err(),
        "SQLite sidecars found. Use a standalone, consistent backup."
    );
}

#[test]
fn rejects_sidecars_appearing_after_a_row_was_staged() {
    let (_dir, path, conn) = fixture();
    conn.execute_batch("INSERT INTO request_daily (date) VALUES ('2000-03-03');")
        .unwrap();
    drop(conn);
    let mut journal = path.as_os_str().to_os_string();
    journal.push("-journal");
    let journal = PathBuf::from(journal);
    assert_eq!(
        visit(&path, |_| {
            fs::write(&journal, b"synthetic journal").unwrap();
            Ok(())
        })
        .unwrap_err(),
        "SQLite sidecars found. Use a standalone, consistent backup."
    );
}

#[test]
fn rejects_non_finite_values_and_exhausted_identity() {
    let (_dir, path, conn) = fixture();
    conn.execute_batch("INSERT INTO requests (ts, model, credit) VALUES (1, '', 1e999);")
        .unwrap();
    drop(conn);
    assert_eq!(
        visit(&path, |_| panic!("Unexpected source row")).unwrap_err(),
        "A SQLite request contains a non-finite numeric value."
    );
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "DELETE FROM requests;
         UPDATE sqlite_sequence SET seq = 9223372036854775807 WHERE name = 'requests';",
    )
    .unwrap();
    drop(conn);
    assert_eq!(
        visit(&path, |_| panic!("Unexpected source row")).unwrap_err(),
        "The SQLite request identity is exhausted."
    );
}

#[cfg(feature = "postgres-backend")]
#[test]
fn emits_exact_runtime_projections_and_a_verified_receipt() {
    let (_dir, path, conn) = fixture();
    conn.execute(
        "INSERT INTO requests (row_id, id, ts, model, attempts, is_stream,
                               downstream_request_id, upstream_request_id)
         VALUES (7, ?1, 5, '', 2, -1, 'x-request-id: down-1', 'cf-ray: up-1')",
        ["synthetic\0id"],
    )
    .unwrap();
    conn.execute_batch(
        "UPDATE sqlite_sequence SET seq = 77 WHERE name = 'requests';
         INSERT INTO request_daily (date, requests) VALUES ('2000-03-03', 999);",
    )
    .unwrap();
    drop(conn);

    let mut output = Vec::new();
    write_offline_stats(&path, &mut output).unwrap();
    let frames: Vec<serde_json::Value> = serde_json::Deserializer::from_slice(&output)
        .into_iter()
        .map(Result::unwrap)
        .collect();

    assert_eq!(frames[0], serde_json::json!(["agent2api-stats-v45", 1]));
    assert_eq!(frames[1][0], "request");
    assert_eq!(frames[1][1], 7);
    assert_eq!(frames[1][2]["id"], serde_json::json!(b"synthetic\0id"));
    assert_eq!(frames[1][2]["had_retry"], true);
    assert_eq!(frames[1][2]["is_stream"], true);
    let entry: serde_json::Value =
        serde_json::from_str(frames[1][2]["entry"].as_str().unwrap()).unwrap();
    assert_eq!(entry["id"], "synthetic\0id");
    assert_eq!(entry["downstreamRequestId"], "x-request-id: down-1");
    assert_eq!(entry["upstreamRequestId"], "cf-ray: up-1");
    assert_eq!(frames[2][0], "daily");
    assert_eq!(frames[2][1], "2000-03-03");
    let day: serde_json::Value = serde_json::from_str(frames[2][2].as_str().unwrap()).unwrap();
    assert_eq!(day["requests"], 999);
    assert_eq!(frames[3], serde_json::json!(["complete", 1, 1, 78]));
}
