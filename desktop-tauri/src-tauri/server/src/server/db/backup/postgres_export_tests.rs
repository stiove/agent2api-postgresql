use std::io::{Read, Seek, SeekFrom};

use super::*;

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn postgres_panel_archive_round_trips_typed_rows_and_preserves_history_filter() {
    let name = "AGENT2API_TEST_POSTGRES_URL";
    let url = std::env::var(name).expect("start the disposable fixture");
    crate::test_support::isolated_with_env(
        concat!(
            module_path!(),
            "::postgres_panel_archive_round_trips_typed_rows_and_preserves_history_filter"
        ),
        &[(name, url.as_str())],
        || check_roundtrip(&url).expect("verify PostgreSQL panel archive"),
    );
}

fn check_roundtrip(url: &str) -> Result<(), String> {
    use crate::server::core::crypto;

    let mut url = url::Url::parse(url).expect("parse fixture URL");
    url.set_path("/agent2api_backup_fixture");
    let store = run_blocking(|| PostgresStore::connect(url.as_str()))?;
    let account = crypto::seal(br#"{"fixture":true}"#, SecretScope::Accounts)?;
    run_blocking(|| async {
        sqlx::raw_sql(
            "INSERT INTO agent2api.logs (id,ts,level,category,message)
                 VALUES (17,1,'info','fixture',decode('e5ad9700ff', 'hex'));
             ALTER SEQUENCE agent2api.logs_id_seq RESTART WITH 91;
             INSERT INTO agent2api.model_usage_recency (model,last_used_at)
                 VALUES (decode('466f6f0042', 'hex'),123)",
        )
        .execute(store.backup_pool())
        .await
        .map_err(db_error)?;
        sqlx::query(
            "INSERT INTO agent2api.accounts (id,provider,priority,data)
                     VALUES ('backup-fixture','test',1,$1)",
        )
        .bind(&account)
        .execute(store.backup_pool())
        .await
        .map_err(db_error)
    })?;
    let config = tempfile::tempdir().map_err(file_error)?;
    let source = config.path().join("backup.a2ab");
    let password = "fixture-panel-backup-password";
    let mut writer = File::create(&source).map_err(file_error)?;
    let receipt = export(&store, &mut writer, true, password, config.path())?;
    drop(writer);
    assert_eq!(receipt["format"], archive::POSTGRES_FORMAT);
    assert_eq!(receipt["tables"].as_array().unwrap().len(), TABLES.len());
    assert!(archive::read(&source, password, config.path()).is_err());

    let restored =
        archive::read_payload(&source, password, config.path(), archive::POSTGRES_FORMAT)?;
    assert_eq!(restored.schema_version, Some(crate::server::db::postgres::SCHEMA_VERSION));
    let source_keys = restored.keys.expect("backup contains key artifacts");
    assert!(source_keys
        .names()
        .contains(&SecretScope::Accounts.key_file().to_owned()));
    let mut payload = restored.sql;
    let (index, data_end) = read_index(&mut payload)?;
    assert_eq!(index.schema_version, crate::server::db::postgres::SCHEMA_VERSION);
    assert_eq!(index.tables.len(), 32);
    assert_eq!(index.sequences.len(), 10);
    let last_log = index
        .sequences
        .iter()
        .find(|sequence| sequence.name == "logs_id_seq")
        .unwrap();
    assert_eq!((last_log.last_value, last_log.is_called), (91, false));

    run_blocking(|| async {
        let mut tx = store.backup_pool().begin().await.map_err(db_error)?;
        let mut expected_offset = PAYLOAD_MAGIC.len() as u64;
        for (table, &name) in index.tables.iter().zip(TABLES) {
            assert_eq!(table.name, name);
            assert_eq!(table.offset, expected_offset, "{name}");
            expected_offset += table.bytes;
            let mut copy_data = vec![0; usize::try_from(table.bytes).unwrap()];
            payload
                .seek(SeekFrom::Start(table.offset))
                .map_err(file_error)?;
            payload.read_exact(&mut copy_data).map_err(file_error)?;
            let columns = table
                .columns
                .iter()
                .map(|(column, _)| quote_identifier(column))
                .collect::<Vec<_>>()
                .join(", ");
            let relation = quote_identifier(name);
            sqlx::query(&format!(
                "CREATE TEMP TABLE restored_backup_table AS
                     SELECT {columns} FROM agent2api.{relation} WITH NO DATA",
            ))
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            let mut stream = tx
                .copy_in_raw("COPY pg_temp.restored_backup_table FROM STDIN (FORMAT BINARY)")
                .await
                .map_err(db_error)?;
            stream.send(copy_data.as_slice()).await.map_err(db_error)?;
            assert_eq!(
                stream.finish().await.map_err(db_error)?,
                table.row_count as u64,
                "{name}"
            );
            if name == "logs" {
                let (id, bytes, data): (i64, Vec<u8>, Option<String>) =
                    sqlx::query_as("SELECT id, message, data FROM pg_temp.restored_backup_table")
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(db_error)?;
                assert_eq!(
                    (id, bytes, data),
                    (17, vec![0xe5, 0xad, 0x97, 0, 0xff], None)
                );
            }
            if name == "accounts" {
                let ciphertext: String =
                    sqlx::query_scalar("SELECT data FROM pg_temp.restored_backup_table")
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(db_error)?;
                assert_eq!(ciphertext, account);
                source_keys.validator().value(
                    &mut Value::String(ciphertext),
                    SecretScope::Accounts,
                    "fixture",
                    true,
                )?;
            }
            if name == "model_usage_recency" {
                assert_eq!(
                    table.columns,
                    [
                        ("model".to_owned(), "bytea".to_owned()),
                        ("last_used_at".to_owned(), "bigint".to_owned())
                    ]
                );
            }
            sqlx::query("DROP TABLE pg_temp.restored_backup_table")
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
        }
        assert_eq!(expected_offset, data_end);
        tx.rollback().await.map_err(db_error)
    })?;

    let keys = keys::BackupKeys::collect()?;
    let mut slim = temp::anonymous_file(config.path()).map_err(file_error)?;
    let index = run_blocking(|| stage(&store, &keys, false, &mut slim))?;
    assert_eq!(index.tables.len(), TABLES.len() - LOG_TABLES.len());
    assert!(index
        .tables
        .iter()
        .all(|table| !LOG_TABLES.contains(&table.name.as_str())));

    run_blocking(|| async {
        // Clear is a DELETE, so an older export snapshot still contains the
        // log after the clear transaction resets the allocator.
        let mut snapshot = store.backup_pool().begin().await.map_err(db_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *snapshot)
            .await
            .map_err(db_error)?;
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent2api.logs")
            .fetch_one(&mut *snapshot)
            .await
            .map_err(db_error)?;
        assert_eq!(rows, 1);
        store.logs().clear_all().await?;
        let sequences = stage_sequences(&mut snapshot, true).await?;
        let log = sequences.iter().find(|sequence| sequence.name == "logs_id_seq").unwrap();
        assert_eq!((log.last_value, log.is_called), (17, true));
        snapshot.rollback().await.map_err(db_error)
    })?;
    Ok(())
}

fn read_index(payload: &mut File) -> Result<(Index, u64), String> {
    let mut header = [0; PAYLOAD_MAGIC.len()];
    payload.read_exact(&mut header).map_err(file_error)?;
    assert_eq!(&header, PAYLOAD_MAGIC);
    let end = payload.seek(SeekFrom::End(-8)).map_err(file_error)?;
    let mut length = [0; 8];
    payload.read_exact(&mut length).map_err(file_error)?;
    let length = u64::from_be_bytes(length);
    assert!(length <= MAX_INDEX_BYTES as u64);
    let start = end.checked_sub(length).expect("index follows table data");
    let mut encoded = vec![0; usize::try_from(length).unwrap()];
    payload.seek(SeekFrom::Start(start)).map_err(file_error)?;
    payload.read_exact(&mut encoded).map_err(file_error)?;
    let index = serde_json::from_slice(&encoded).expect("parse typed backup index");
    Ok((index, start))
}
