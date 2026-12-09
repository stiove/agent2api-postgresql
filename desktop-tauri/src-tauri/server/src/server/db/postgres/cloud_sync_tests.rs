use super::*;
use crate::server::core::{cloud_sync::snapshot, crypto};
use crate::server::db::test_temp::TempDb;

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn snapshot_apply_preserves_local_state_and_rolls_back_invalid_business_rows() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL").expect("start the disposable fixture");
    let mut url = url::Url::parse(&url).expect("parse fixture URL");
    url.set_path("/agent2api_cloud_sync_fixture");
    let store = PostgresStore::connect(url.as_str()).await?;
    let backups = tempfile::tempdir().expect("create isolated safety backup directory");
    sqlx::raw_sql(
        "INSERT INTO agent2api.kv VALUES ('panelTokens','[]'), ('sidebarLayout','{}');
         INSERT INTO agent2api.logs (ts,level,category,message) VALUES (1,'info','fixture','log'::bytea);
         INSERT INTO agent2api.checkin_records (row_id,ts) VALUES (10,123);
         ALTER SEQUENCE agent2api.checkin_records_row_id_seq RESTART WITH 81",
    ).execute(&store.pool).await.map_err(snapshot_error)?;
    let old = store.build_cloud_snapshot().await?;
    let mut incoming = old.clone();
    incoming.kv.insert("sidebarLayout".to_owned(), r#"{"fixture":1}"#.to_owned());
    incoming.kv.insert("panelTokens".to_owned(), r#"["remote"]"#.to_owned());
    incoming.kv.insert("accountCredentialEpoch".to_owned(), "remote-epoch".to_owned());
    incoming.tables.get_mut("checkin_records").unwrap()[0]
        .insert("message".to_owned(), json!("来自远端\0fixture"));

    let epoch = store.advance_cloud_account_epoch().await?;
    assert!(store.apply_cloud_snapshot(&incoming, None, backups.path(), "stale").await.is_err());
    let (applied, hash, safety) = store.apply_cloud_snapshot(&incoming, None, backups.path(), &epoch).await?;
    assert_eq!(applied["checkin_records"], 1);
    let backup_file = backups.path().join("backups").join(safety);
    let saved_safety: Snapshot = serde_json::from_slice(
        &std::fs::read(backup_file).expect("read old safety snapshot"),
    ).expect("parse old safety snapshot");
    assert_eq!(saved_safety.tables, old.tables);
    assert_eq!(saved_safety.kv, old.kv);
    let restored = store.build_cloud_snapshot().await?;
    assert_eq!(restored.content_hash(None)?, hash);
    assert_eq!(restored.tables["checkin_records"][0]["message"], "来自远端\0fixture");
    assert_eq!(store.reserved_value("panelTokens").await?.as_deref(), Some("[]"));
    assert_eq!(store.reserved_value("accountCredentialEpoch").await?.as_deref(), Some(epoch.as_str()));
    let (next, called): (i64, bool) = sqlx::query_as(
        "SELECT last_value,is_called FROM agent2api.checkin_records_row_id_seq",
    ).fetch_one(&store.pool).await.map_err(snapshot_error)?;
    assert_eq!((next, called), (81, false));
    let log_count: i64 = sqlx::query_scalar("SELECT count(*) FROM agent2api.logs")
        .fetch_one(&store.pool).await.map_err(snapshot_error)?;
    assert_eq!(log_count, 1);

    let mut invalid = restored.clone();
    let repeated = invalid.tables["checkin_records"][0].clone();
    invalid.tables.get_mut("checkin_records").unwrap().push(repeated);
    invalid.kv.insert("sidebarLayout".to_owned(), "{}".to_owned());
    let newer_epoch = store.advance_cloud_account_epoch().await?;
    assert_ne!(newer_epoch, epoch);
    let second_backups = tempfile::tempdir().expect("create failure safety backup directory");
    assert!(store.apply_cloud_snapshot(&invalid, None, second_backups.path(), &newer_epoch).await.is_err());
    let retained = store.build_cloud_snapshot().await?;
    assert_eq!(retained.tables, restored.tables);
    assert_eq!(retained.kv, restored.kv);
    assert_eq!(store.reserved_value("accountCredentialEpoch").await?.as_deref(), Some(newer_epoch.as_str()));
    Ok(())
}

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
