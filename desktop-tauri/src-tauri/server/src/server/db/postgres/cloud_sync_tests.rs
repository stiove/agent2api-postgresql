use super::*;
use crate::server::core::{cloud_sync::snapshot, crypto};
use crate::server::db::test_temp::TempDb;

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn snapshot_matches_sqlite_rows_filters_and_semantic_fingerprint() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL").expect("start the disposable fixture");
    let store = PostgresStore::connect(&url).await?;
    let (sqlite, _dir) = TempDb::open("cloud-sync-parity");
    let key = [7; 32];
    let account = crypto::seal_with_key(br#"{"id":"cloud-sync-a","provider":"fixture"}"#, &key)?;
    let preview = "fixture\0你好";
    let row_id = -714_321;
    sqlite
        .with(|conn| {
            conn.execute(
                "INSERT INTO accounts (id,provider,priority,enabled,added_at,data)
                 VALUES ('cloud-sync-a','fixture',-3,1,45,?1)",
                [&account],
            )?;
            conn.execute(
                "INSERT INTO account_usage_records (account_id,usage,remaining,unlimited,diagnostics)
                 VALUES ('cloud-sync-a',?1,12.25,0,'')",
                [preview],
            )?;
            conn.execute(
                "INSERT INTO checkin_records (row_id,ts,account_id,ok,kept_active,error)
                 VALUES (?1,123,'cloud-sync-a',1,0,?2)",
                rusqlite::params![row_id, preview],
            )?;
            conn.execute(
                "INSERT INTO account_limiter_events (row_id,id,account_id,model,ts,tokens)
                 VALUES (?1,'cloud-sync-limit','cloud-sync-a',?2,128,10)",
                rusqlite::params![row_id, preview],
            )?;
            conn.execute(
                "INSERT INTO api_key_usage_events (row_id,id,key_id,ts,tokens)
                 VALUES (?1,'cloud-sync-key',?2,128,12)",
                rusqlite::params![row_id, preview],
            )?;
            conn.execute(
                "INSERT INTO kv VALUES ('cloudSyncFixture','{\"data\":[1,2]}'),
                  ('cloudSync','{}'), ('logDir','\"/synthetic\"'), ('panelTokens','[]')",
                [],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .expect("SQLite fixture connection")
        .expect("SQLite fixture rows");
    let expected = snapshot::build(&sqlite)?;

    // Use a transaction so other tests have no access to these fixed fixture
    // IDs and the test can read them without a separate database.
    let mut tx = store.pool.begin().await.map_err(snapshot_error)?;
    sqlx::query(
        "INSERT INTO agent2api.accounts (id,provider,priority,enabled,added_at,data)
         VALUES ('cloud-sync-a','fixture',-3,true,45,$1)",
    ).bind(&account).execute(&mut *tx).await.map_err(snapshot_error)?;
    sqlx::query(
        "INSERT INTO agent2api.account_usage_records (account_id,usage,remaining,unlimited,diagnostics)
         VALUES ('cloud-sync-a'::bytea,$1,12.25,false,''::bytea)",
    ).bind(preview.as_bytes()).execute(&mut *tx).await.map_err(snapshot_error)?;
    sqlx::query(
        "INSERT INTO agent2api.checkin_records (row_id,ts,account_id,ok,kept_active,error)
         VALUES ($1,123,'cloud-sync-a'::bytea,true,false,$2)",
    ).bind(row_id).bind(preview.as_bytes()).execute(&mut *tx).await.map_err(snapshot_error)?;
    sqlx::query(
        "INSERT INTO agent2api.account_limiter_events (row_id,id,account_id,model,ts,tokens)
         VALUES ($1,'cloud-sync-limit'::bytea,'cloud-sync-a'::bytea,$2,128,10)",
    ).bind(row_id).bind(preview.as_bytes()).execute(&mut *tx).await.map_err(snapshot_error)?;
    sqlx::query(
        "INSERT INTO agent2api.api_key_usage_events (row_id,id,key_id,ts,tokens)
         VALUES ($1,'cloud-sync-key'::bytea,$2,128,12)",
    ).bind(row_id).bind(preview.as_bytes()).execute(&mut *tx).await.map_err(snapshot_error)?;
    sqlx::query("INSERT INTO agent2api.kv VALUES ('cloudSyncFixture','{\"data\":[1,2]}')")
        .execute(&mut *tx).await.map_err(snapshot_error)?;

    let mut actual = build_snapshot(&mut tx, expected.exported_at).await?;
    for (table, rows) in &mut actual.tables {
        rows.retain(|row| match table.as_str() {
            "accounts" => row["id"] == "cloud-sync-a",
            "account_usage_records" => row["account_id"] == "cloud-sync-a",
            _ => row["row_id"] == row_id,
        });
    }
    assert!(actual.kv.keys().all(|key| is_synced_kv_key(key)));
    assert!(!actual.kv.contains_key("cloudSync"));
    assert!(!actual.kv.contains_key("panelTokens"));
    actual.kv.retain(|key, _| expected.kv.contains_key(key));
    assert_eq!(serde_json::to_value(&actual).unwrap(), serde_json::to_value(&expected).unwrap());
    assert_eq!(actual.content_hash(Some(&key))?, expected.content_hash(Some(&key))?);
    tx.rollback().await.map_err(snapshot_error)?;

    let readonly = store.build_cloud_snapshot().await?;
    assert!(!readonly.kv.contains_key("cloudSyncFixture"));
    Ok(())
}
