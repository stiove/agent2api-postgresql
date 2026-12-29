//! Cold restore of the panel's data-only PostgreSQL archive.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use serde_json::{json, Value};
use sqlx::{postgres::PgConnectOptions, Connection, PgConnection};

use super::postgres_export::{
    self, Index, Table, MAX_INDEX_BYTES, PAYLOAD_MAGIC, SEQUENCES, TABLES,
};
use super::{archive, keys, quote_identifier, LOG_TABLES};
use crate::server::db::postgres::{initialize_restore, run_blocking, SCHEMA_VERSION};

const INDEX_ERROR: &str = "PostgreSQL 备份索引损坏或与当前版本不兼容";
const RESTORE_ERROR: &str = "恢复 PostgreSQL 备份失败，本次恢复未完成";
const RESTORED_SCHEMA: i64 = SCHEMA_VERSION;
const COPY_CHUNK_BYTES: usize = 64 * 1024;

/// Restore into a newly created database. The application schema, imported
/// data, sequence restarts and new credential epoch commit together. The
/// configured data directory must already have the archive's matching keys.
pub fn restore_postgres_cold(
    database_url: &str,
    source: &Path,
    password: &str,
) -> Result<Value, String> {
    let mut backup = archive::read_payload(
        source,
        password,
        &crate::server::config::config_dir(),
        archive::POSTGRES_FORMAT,
    )?;
    if !matches!(backup.schema_version, Some(17..=RESTORED_SCHEMA)) || SCHEMA_VERSION != RESTORED_SCHEMA {
        return Err("PostgreSQL 备份 schema 版本不受当前恢复程序支持".to_owned());
    }
    let archive_keys = backup.keys.ok_or(INDEX_ERROR)?;
    archive_keys.require_matching_local()?;
    let index = read_index(&mut backup.sql, backup.include_logs)?;
    if Some(index.schema_version) != backup.schema_version {
        return Err(INDEX_ERROR.to_owned());
    }
    run_blocking(move || async move {
        restore(database_url, &mut backup.sql, &index, &archive_keys).await?;
        Ok(json!({"schemaVersion": RESTORED_SCHEMA, "tables": index.tables.len()}))
    })
}

fn read_index(payload: &mut File, include_logs: bool) -> Result<Index, String> {
    let mut header = [0; PAYLOAD_MAGIC.len()];
    payload.read_exact(&mut header).map_err(index_error)?;
    if &header != PAYLOAD_MAGIC {
        return Err(INDEX_ERROR.to_owned());
    }
    let end = payload.seek(SeekFrom::End(-8)).map_err(index_error)?;
    let mut length = [0; 8];
    payload.read_exact(&mut length).map_err(index_error)?;
    let length = u64::from_be_bytes(length);
    if length == 0 || length > MAX_INDEX_BYTES as u64 {
        return Err(INDEX_ERROR.to_owned());
    }
    let start = end.checked_sub(length).ok_or(INDEX_ERROR)?;
    payload.seek(SeekFrom::Start(start)).map_err(index_error)?;
    let mut data = vec![0_u8; length as usize];
    payload.read_exact(&mut data).map_err(index_error)?;
    let index: Index = serde_json::from_slice(&data).map_err(index_error)?;
    validate_index(&index, start, include_logs)?;
    Ok(index)
}

fn validate_index(index: &Index, data_end: u64, include_logs: bool) -> Result<(), String> {
    let expected = TABLES
        .iter()
        .copied()
        .filter(|table| include_logs || !LOG_TABLES.contains(table));
    if !(17..=RESTORED_SCHEMA).contains(&index.schema_version)
        || !index
            .tables
            .iter()
            .map(|table| table.name.as_str())
            .eq(expected)
        || !index
            .sequences
            .iter()
            .map(|sequence| sequence.name.as_str())
            .eq(SEQUENCES.iter().map(|(name, _, _)| *name))
    {
        return Err(INDEX_ERROR.to_owned());
    }
    let mut offset = PAYLOAD_MAGIC.len() as u64;
    for table in &index.tables {
        // A binary COPY stream has a header and end marker even when empty.
        if table.offset != offset || table.row_count < 0 || table.bytes < 21 {
            return Err(INDEX_ERROR.to_owned());
        }
        offset = offset.checked_add(table.bytes).ok_or(INDEX_ERROR)?;
    }
    if offset != data_end {
        return Err(INDEX_ERROR.to_owned());
    }
    if index.sequences.iter().any(|sequence| {
        sequence.last_value < 1 || (sequence.is_called && sequence.last_value == i64::MAX)
    }) {
        return Err(INDEX_ERROR.to_owned());
    }
    Ok(())
}

async fn restore(
    database_url: &str,
    payload: &mut File,
    index: &Index,
    archive_keys: &keys::BackupKeys,
) -> Result<(), String> {
    let explicit_url = url::Url::parse(database_url).map_err(|_| "PostgreSQL 恢复目标地址无效")?;
    let options =
        PgConnectOptions::from_str(database_url).map_err(|_| "PostgreSQL 恢复目标地址无效")?;
    if !matches!(explicit_url.scheme(), "postgres" | "postgresql")
        || explicit_url.path().trim_matches('/').is_empty()
        || !options
            .get_database()
            .is_some_and(|name| !matches!(name, "postgres" | "template0" | "template1"))
    {
        return Err("请为恢复指定专用 PostgreSQL 数据库".to_owned());
    }
    let mut connection = tokio::time::timeout(
        Duration::from_secs(5),
        PgConnection::connect_with(&options.application_name("agent2api-cold-restore")),
    )
    .await
    .map_err(|_| "连接 PostgreSQL 恢复目标超时")?
    .map_err(|_| "无法连接 PostgreSQL 恢复目标")?;
    let mut tx = connection.begin().await.map_err(db_error)?;
    initialize_restore(&mut tx).await?;
    // The only destination state at this point comes from our migrations.
    // A snapshot may contain its own persisted cursor, including no row.
    sqlx::query("DELETE FROM agent2api.model_usage_recency_backfill")
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
    sqlx::query("SET LOCAL synchronous_commit = on")
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
    sqlx::raw_sql(
        "ALTER TABLE agent2api.requests DISABLE TRIGGER requests_model_recency_insert;
         ALTER TABLE agent2api.requests DISABLE TRIGGER requests_model_recency_update;",
    )
    .execute(&mut *tx)
    .await
    .map_err(db_error)?;
    let mut chunk = vec![0; COPY_CHUNK_BYTES];
    for table in &index.tables {
        restore_table(&mut tx, payload, table, index.schema_version, &mut chunk).await?;
    }
    sqlx::raw_sql(
        "ALTER TABLE agent2api.requests ENABLE TRIGGER requests_model_recency_insert;
         ALTER TABLE agent2api.requests ENABLE TRIGGER requests_model_recency_update;",
    )
    .execute(&mut *tx)
    .await
    .map_err(db_error)?;
    postgres_export::validate_secrets(&mut tx, archive_keys).await?;
    restore_sequences(&mut tx, index).await?;
    rotate_authority(&mut tx).await?;
    tx.commit()
        .await
        .map_err(|_| "无法确认 PostgreSQL 恢复是否提交，请检查目标库状态后再启动网关".to_owned())
}

#[cfg(test)]
#[path = "postgres_restore_tests.rs"]
mod tests;

fn expected_columns_for_source(
    mut expected: Vec<(String, String)>,
    table: &str,
    source_schema: i64,
) -> Vec<(String, String)> {
    if source_schema == 17 && table == "task_plugins" {
        // Restore older binary COPY streams with the migration's defaults for new columns.
        expected.retain(|(name, _)| !matches!(name.as_str(), "declares_captcha" | "captcha_allowed"));
    }
    if source_schema < 19 && table == "requests" {
        expected.retain(|(name, _)| !matches!(name.as_str(), "log_cleared" | "stats_cleared" | "client_ip"));
    }
    if source_schema < 20 && table == "debug_traffic" {
        expected.retain(|(name, _)| !matches!(name.as_str(), "capture_mode" | "error_attempts"));
    }
    if source_schema < 20 && matches!(table, "account_credit_snapshots" | "account_credit_daily") {
        expected.retain(|(name, _)| name != "credit_expired");
    }
    expected
}

async fn restore_table(
    connection: &mut PgConnection,
    payload: &mut File,
    table: &Table,
    source_schema: i64,
    chunk: &mut [u8],
) -> Result<(), String> {
    let relation = format!("agent2api.{}", quote_identifier(&table.name));
    // Build identifiers only from the fixed table inventory and the columns
    // of the just-created schema. User data never enters a SQL statement.
    let expected = expected_columns_for_source(
        postgres_export::table_columns(connection, &relation).await?,
        &table.name,
        source_schema,
    );
    if table.columns != expected {
        return Err(INDEX_ERROR.to_owned());
    }
    let columns = expected
        .iter()
        .map(|(name, _)| quote_identifier(name))
        .collect::<Vec<_>>()
        .join(", ");
    let copy = format!("COPY {relation} ({columns}) FROM STDIN (FORMAT BINARY)");
    payload
        .seek(SeekFrom::Start(table.offset))
        .map_err(index_error)?;
    let mut stream = connection.copy_in_raw(&copy).await.map_err(db_error)?;
    let mut remaining = table.bytes;
    while remaining > 0 {
        let size = remaining.min(chunk.len() as u64) as usize;
        payload
            .read_exact(&mut chunk[..size])
            .map_err(index_error)?;
        stream.send(&chunk[..size]).await.map_err(db_error)?;
        remaining -= size as u64;
    }
    let rows = stream.finish().await.map_err(db_error)?;
    if rows != table.row_count as u64 {
        return Err(INDEX_ERROR.to_owned());
    }
    Ok(())
}

async fn restore_sequences(connection: &mut PgConnection, index: &Index) -> Result<(), String> {
    for (sequence, &(name, table, column)) in index.sequences.iter().zip(SEQUENCES) {
        let next = sequence.last_value + i64::from(sequence.is_called);
        let column = quote_identifier(column);
        let table = quote_identifier(table);
        let max: Option<i64> =
            sqlx::query_scalar(&format!("SELECT MAX({column}) FROM agent2api.{table}"))
                .fetch_one(&mut *connection)
                .await
                .map_err(db_error)?;
        if max.is_some_and(|highest| highest >= next) {
            return Err("PostgreSQL 备份序列低于已恢复行的编号".to_owned());
        }
        let name = quote_identifier(name);
        // ALTER SEQUENCE is transactional. Its numeric argument is a validated
        // positive i64, and the identifier comes from the v17 inventory.
        sqlx::query(&format!(
            "ALTER SEQUENCE agent2api.{name} RESTART WITH {next}"
        ))
        .execute(&mut *connection)
        .await
        .map_err(db_error)?;
    }
    Ok(())
}

async fn rotate_authority(connection: &mut PgConnection) -> Result<(), String> {
    sqlx::query("DELETE FROM agent2api.kv WHERE key IN ('panelTokens', 'panelAccessSessions')")
        .execute(&mut *connection)
        .await
        .map_err(db_error)?;
    let mut bytes = [0_u8; 32];
    getrandom::getrandom(&mut bytes).map_err(|_| "无法生成恢复后的凭据隔离代次")?;
    if bytes.iter().all(|byte| *byte == 0) {
        return Err("无法生成恢复后的凭据隔离代次".to_owned());
    }
    let epoch: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    let affected = sqlx::query(
        "INSERT INTO agent2api.kv (key, value) VALUES ('accountCredentialEpoch', $1)
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
         WHERE agent2api.kv.value <> EXCLUDED.value",
    )
    .bind(epoch)
    .execute(connection)
    .await
    .map_err(db_error)?
    .rows_affected();
    if affected != 1 {
        return Err("无法生成不同的恢复凭据隔离代次".to_owned());
    }
    Ok(())
}

fn db_error(_: sqlx::Error) -> String {
    RESTORE_ERROR.to_owned()
}

fn index_error(_: impl std::error::Error) -> String {
    INDEX_ERROR.to_owned()
}
