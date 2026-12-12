use super::*;
use crate::server::core::crypto::{self, SecretScope};
use crate::server::db::postgres::PostgresStore;
use base64::{engine::general_purpose::STANDARD, Engine as _};

const PASSWORD: &str = "fixture-cold-restore-password";

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn postgres_panel_archive_cold_restore_is_atomic_and_requires_matching_keys() {
    let name = "AGENT2API_TEST_POSTGRES_URL";
    let url = std::env::var(name).expect("start the disposable fixture");
    crate::test_support::isolated_with_env(
        concat!(
            module_path!(),
            "::postgres_panel_archive_cold_restore_is_atomic_and_requires_matching_keys"
        ),
        &[(name, url.as_str())],
        || check_cold_restore(&url).expect("verify PostgreSQL panel archive cold restore"),
    );
}

fn check_cold_restore(url: &str) -> Result<(), String> {
    let mut source_url = url::Url::parse(url).map_err(index_error)?;
    source_url.set_path("/agent2api_restore_source_fixture");
    let mut target_url = source_url.clone();
    target_url.set_path("/agent2api_restore_fixture");
    let account = crypto::seal(br#"{"fixture":true}"#, SecretScope::Accounts)?;
    let store = run_blocking(|| PostgresStore::connect(source_url.as_str()))?;
    run_blocking(|| async {
        sqlx::raw_sql(
            "INSERT INTO agent2api.kv (key,value) VALUES
                 ('panelTokens','[]'), ('panelAccessSessions','[]'),
                 ('accountCredentialEpoch','archived-epoch'), ('language','zh-CN');
             INSERT INTO agent2api.logs (id,ts,level,category,message)
                 VALUES (17,1,'info','cold-restore-fixture',decode('e5ad9700ff', 'hex'));
             ALTER SEQUENCE agent2api.logs_id_seq RESTART WITH 91;
             INSERT INTO agent2api.model_usage_recency (model,last_used_at)
                 VALUES (decode('466f6f0042', 'hex'),123)",
        )
        .execute(store.backup_pool())
        .await
        .map_err(db_error)?;
        sqlx::query("INSERT INTO agent2api.accounts (id,provider,priority,data) VALUES ('cold-restore-fixture','test',1,$1)")
            .bind(&account).execute(store.backup_pool()).await.map_err(db_error)?;
        Ok::<_, String>(())
    })?;
    let directory = tempfile::tempdir().map_err(index_error)?;
    let valid = directory.path().join("valid.a2ab");
    let mut output = File::create(&valid).map_err(index_error)?;
    postgres_export::export(&store, &mut output, true, PASSWORD, directory.path())?;
    drop(output);

    assert!(restore_postgres_cold(target_url.as_str(), &valid, "wrong-password").is_err());
    let wrong_key = directory.path().join("wrong-key.a2ab");
    write_wrong_key_archive(&valid, &wrong_key, directory.path())?;
    let error = restore_postgres_cold(target_url.as_str(), &wrong_key, PASSWORD)
        .expect_err("restoring with a different account key must fail");
    assert!(error.contains("缺失或与备份不匹配"));
    let bad = directory.path().join("bad.a2ab");
    write_corrupt_archive(&valid, &bad, directory.path())?;
    // The bad column is in the last relation. Earlier binary COPY writes and
    // schema initialization must roll back rather than leave a partial DB.
    assert!(restore_postgres_cold(target_url.as_str(), &bad, PASSWORD).is_err());
    run_blocking(|| async {
        let mut conn = PgConnection::connect(target_url.as_str())
            .await
            .map_err(db_error)?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'agent2api')",
        )
        .fetch_one(&mut conn)
        .await
        .map_err(db_error)?;
        assert!(!exists);
        Ok::<_, String>(())
    })?;

    let restored = restore_postgres_cold(target_url.as_str(), &valid, PASSWORD)?;
    assert_eq!(restored["schemaVersion"], RESTORED_SCHEMA);
    assert_eq!(restored["tables"], 32);
    assert!(restore_postgres_cold(target_url.as_str(), &valid, PASSWORD).is_err());
    run_blocking(|| async {
        let mut conn = PgConnection::connect(target_url.as_str())
            .await
            .map_err(db_error)?;
        let log: (i64, Vec<u8>) = sqlx::query_as(
            "SELECT id, message FROM agent2api.logs WHERE category = 'cold-restore-fixture'",
        )
        .fetch_one(&mut conn)
        .await
        .map_err(db_error)?;
        assert_eq!(log, (17, vec![0xe5, 0xad, 0x97, 0, 0xff]));
        let stored: String = sqlx::query_scalar(
            "SELECT data FROM agent2api.accounts WHERE id = 'cold-restore-fixture'",
        )
        .fetch_one(&mut conn)
        .await
        .map_err(db_error)?;
        assert_eq!(stored, account);
        let next: i64 = sqlx::query_scalar("SELECT nextval('agent2api.logs_id_seq')")
            .fetch_one(&mut conn)
            .await
            .map_err(db_error)?;
        assert_eq!(next, 91);
        let old_authority: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM agent2api.kv WHERE key IN ('panelTokens','panelAccessSessions')
                 OR (key = 'accountCredentialEpoch' AND value = 'archived-epoch'))",
        ).fetch_one(&mut conn).await.map_err(db_error)?;
        assert!(!old_authority);
        let triggers: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_trigger WHERE tgrelid = 'agent2api.requests'::regclass
                 AND NOT tgisinternal AND tgenabled = 'O'",
        )
        .fetch_one(&mut conn)
        .await
        .map_err(db_error)?;
        assert_eq!(triggers, 2);
        Ok(())
    })
}

fn write_wrong_key_archive(valid: &Path, bad: &Path, staging: &Path) -> Result<(), String> {
    let mut backup = archive::read_payload(valid, PASSWORD, staging, archive::POSTGRES_FORMAT)?;
    let scope = SecretScope::Accounts;
    let mut key = crypto::backup_key(scope)?.ok_or(INDEX_ERROR)?;
    key[0] ^= 1;
    let mut artifacts = backup.keys.ok_or(INDEX_ERROR)?.artifacts();
    artifacts.insert(
        scope.key_file().to_owned(),
        serde_json::from_value(json!({
            "key": STANDARD.encode(key),
            "fingerprint": crypto::fingerprint_of(&key),
        }))
        .map_err(index_error)?,
    );
    let wrong_keys = keys::BackupKeys::from_artifacts(artifacts)?;
    let mut output = File::create(bad).map_err(index_error)?;
    write_fixture_payload(&mut output, &mut backup.sql, &wrong_keys)
}

fn write_corrupt_archive(valid: &Path, bad: &Path, staging: &Path) -> Result<(), String> {
    use std::io::Write as _;
    let mut backup = archive::read_payload(valid, PASSWORD, staging, archive::POSTGRES_FORMAT)?;
    let mut index = read_index(&mut backup.sql, true)?;
    let last = index.tables.last_mut().ok_or(INDEX_ERROR)?;
    let end = last.offset + last.bytes;
    last.columns[0].0 = "not_a_reviewed_column".to_owned();
    let index_data = serde_json::to_vec(&index).map_err(index_error)?;
    backup.sql.set_len(end).map_err(index_error)?;
    backup.sql.seek(SeekFrom::Start(end)).map_err(index_error)?;
    backup.sql.write_all(&index_data).map_err(index_error)?;
    backup
        .sql
        .write_all(&(index_data.len() as u64).to_be_bytes())
        .map_err(index_error)?;
    let mut output = File::create(bad).map_err(index_error)?;
    write_fixture_payload(
        &mut output,
        &mut backup.sql,
        &backup.keys.ok_or(INDEX_ERROR)?,
    )
}

fn write_fixture_payload(
    output: &mut File,
    payload: &mut File,
    keys: &keys::BackupKeys,
) -> Result<(), String> {
    archive::write_payload(
        output,
        payload,
        PASSWORD,
        keys,
        archive::ArchiveInfo {
            format: archive::POSTGRES_FORMAT,
            schema_version: RESTORED_SCHEMA,
            include_logs: true,
            tables: Vec::new(),
        },
    )?;
    Ok(())
}
