//! Typed, data-only PostgreSQL panel backups inside the shared encrypted envelope.

use std::fs::File;
use std::io::{self, Write};
use std::path::Path;

use futures::TryStreamExt as _;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Connection, PgConnection};

use super::{archive, keys, quote_identifier, temp, LOG_TABLES};
use crate::server::core::crypto::SecretScope;
use crate::server::db::postgres::{run_blocking, PostgresStore};

pub(super) const PAYLOAD_MAGIC: &[u8; 8] = b"A2PGD001";
pub(super) const MAX_INDEX_BYTES: usize = 64 * 1024;
pub(super) const TABLES: &[&str] = &[
    "kv",
    "accounts",
    "logs",
    "assistant_sessions",
    "assistant_images",
    "requests",
    "request_daily",
    "debug_traffic",
    "request_raw",
    "api_key_usage_events",
    "account_limiter_events",
    "checkin_records",
    "local_direct_refs",
    "local_direct_files",
    "account_usage_records",
    "model_usage_recency",
    "model_usage_recency_backfill",
    "maintenance_runs",
    "maintenance_items",
    "account_credit_snapshots",
    "account_credit_seen",
    "account_credit_daily",
    "account_credit_daily_days",
    "account_credit_meta",
    "account_daily_balance_samples",
    "task_plugins",
    "task_jobs",
    "task_job_runs",
    "coding_submissions",
    "coding_thread_settings",
    "tool_image_jobs",
    "tool_image_files",
];

// (sequence, exported table, column) for every v17 allocator. The snapshot
// can contain rows which a concurrent DELETE and sequence restart removed.
pub(super) const SEQUENCES: &[(&str, &str, &str)] = &[
    ("account_limiter_events_row_id_seq", "account_limiter_events", "row_id"),
    ("account_revision", "accounts", "revision"),
    ("accounts_storage_order_seq", "accounts", "storage_order"),
    ("api_key_usage_events_row_id_seq", "api_key_usage_events", "row_id"),
    ("checkin_records_row_id_seq", "checkin_records", "row_id"),
    ("debug_traffic_row_id_seq", "debug_traffic", "row_id"),
    ("logs_id_seq", "logs", "id"),
    ("request_raw_row_id_seq", "request_raw", "row_id"),
    ("requests_row_id_seq", "requests", "row_id"),
    ("task_job_runs_id_seq", "task_job_runs", "id"),
];

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Index {
    pub(super) schema_version: i64,
    pub(super) tables: Vec<Table>,
    pub(super) sequences: Vec<Sequence>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Table {
    pub(super) name: String,
    pub(super) columns: Vec<(String, String)>,
    pub(super) row_count: i64,
    pub(super) offset: u64,
    pub(super) bytes: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Sequence {
    pub(super) name: String,
    pub(super) last_value: i64,
    pub(super) is_called: bool,
}

pub(super) fn export(
    store: &PostgresStore,
    writer: &mut impl Write,
    include_logs: bool,
    password: &str,
    config_dir: &Path,
) -> Result<Value, String> {
    archive::validate_password(password, true)?;
    let keys = keys::BackupKeys::collect()?;
    let mut payload = temp::anonymous_file(config_dir).map_err(file_error)?;
    let index = run_blocking(|| stage(store, &keys, include_logs, &mut payload))?;
    let tables = index
        .tables
        .iter()
        .map(|table| json!({"table": table.name, "rows": table.row_count}))
        .collect();
    archive::write_payload(
        writer,
        &mut payload,
        password,
        &keys,
        archive::ArchiveInfo {
            format: archive::POSTGRES_FORMAT,
            schema_version: index.schema_version,
            include_logs,
            tables,
        },
    )
}

async fn stage(
    store: &PostgresStore,
    keys: &keys::BackupKeys,
    include_logs: bool,
    payload: &mut File,
) -> Result<Index, String> {
    let mut connection = store.backup_pool().acquire().await.map_err(db_error)?;
    let result = stage_snapshot(&mut connection, keys, include_logs, payload).await;
    if result.is_err() {
        // COPY may still be streaming if a file write failed. Do not return
        // the connection with unconsumed COPY data to the shared pool.
        connection.close_on_drop();
    }
    result
}

async fn stage_snapshot(
    connection: &mut PgConnection,
    keys: &keys::BackupKeys,
    include_logs: bool,
    payload: &mut File,
) -> Result<Index, String> {
    let mut tx = connection.begin().await.map_err(db_error)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
    let relations: Vec<String> = sqlx::query_scalar(
        "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'agent2api'",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db_error)?;
    if relations.len() != TABLES.len() + 1
        || !relations.iter().any(|name| name == "schema_migrations")
        || !TABLES
            .iter()
            .all(|table| relations.iter().any(|name| name.as_str() == *table))
    {
        return Err("PostgreSQL 库包含未支持的备份表结构".into());
    }
    let schema_version = sqlx::query_scalar("SELECT MAX(version) FROM agent2api.schema_migrations")
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
    validate_secrets(&mut tx, keys).await?;

    payload.write_all(PAYLOAD_MAGIC).map_err(file_error)?;
    let mut bytes_written = PAYLOAD_MAGIC.len() as u64;
    let mut tables = Vec::new();
    for &name in TABLES {
        if !include_logs && LOG_TABLES.contains(&name) {
            continue;
        }
        let table = stage_table(&mut tx, name, payload, &mut bytes_written).await?;
        tables.push(table);
    }
    let sequences = stage_sequences(&mut tx, include_logs).await?;
    tx.commit().await.map_err(db_error)?;
    let index = Index {
        schema_version,
        tables,
        sequences,
    };
    let encoded = serde_json::to_vec(&index).map_err(|_| "无法序列化 PostgreSQL 备份索引")?;
    if encoded.len() > MAX_INDEX_BYTES {
        return Err("PostgreSQL 备份索引超过大小上限".into());
    }
    write_bounded(payload, &mut bytes_written, &encoded)?;
    write_bounded(
        payload,
        &mut bytes_written,
        &(encoded.len() as u64).to_be_bytes(),
    )?;
    Ok(index)
}

async fn stage_sequences(
    connection: &mut PgConnection,
    include_logs: bool,
) -> Result<Vec<Sequence>, String> {
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT sequencename FROM pg_catalog.pg_sequences WHERE schemaname = 'agent2api'",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(db_error)?;
    if names.len() != SEQUENCES.len()
        || !SEQUENCES
            .iter()
            .all(|(name, _, _)| names.iter().any(|actual| actual.as_str() == *name))
    {
        return Err("PostgreSQL 库包含未支持的备份序列结构".into());
    }
    let mut sequences = Vec::with_capacity(SEQUENCES.len());
    for &(name, table, column) in SEQUENCES {
        let relation = quote_identifier(name);
        let (mut last_value, mut is_called): (i64, bool) =
            sqlx::query_as(&format!("SELECT last_value, is_called FROM agent2api.{relation}"))
                .fetch_one(&mut *connection)
                .await
                .map_err(db_error)?;
        // Sequence allocation is outside MVCC, so retain the current high
        // water mark and every ID or version in the repeatable-read snapshot.
        if include_logs || !LOG_TABLES.contains(&table) {
            let relation = quote_identifier(table);
            let column = quote_identifier(column);
            let exported_max: Option<i64> =
                sqlx::query_scalar(&format!("SELECT MAX({column}) FROM agent2api.{relation}"))
                    .fetch_one(&mut *connection)
                    .await
                    .map_err(db_error)?;
            if let Some(max) = exported_max.filter(|max| *max >= last_value) {
                last_value = max;
                is_called = true;
            }
        }
        sequences.push(Sequence {
            name: name.to_owned(),
            last_value,
            is_called,
        });
    }
    Ok(sequences)
}

async fn stage_table(
    connection: &mut PgConnection,
    name: &str,
    payload: &mut File,
    bytes_written: &mut u64,
) -> Result<Table, String> {
    let relation = format!("agent2api.{}", quote_identifier(name));
    // Generated columns are rebuilt by the destination schema. Identities
    // are retained because application IDs are observable in the gateway.
    let columns = table_columns(connection, &relation).await?;
    let names = columns
        .iter()
        .map(|(name, _)| quote_identifier(name))
        .collect::<Vec<_>>()
        .join(", ");
    let row_count = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {relation}"))
        .fetch_one(&mut *connection)
        .await
        .map_err(db_error)?;
    let copy = format!("COPY (SELECT {names} FROM {relation}) TO STDOUT (FORMAT BINARY)");
    let offset = *bytes_written;
    let mut chunks = connection.copy_out_raw(&copy).await.map_err(db_error)?;
    while let Some(chunk) = chunks.try_next().await.map_err(db_error)? {
        write_bounded(payload, bytes_written, &chunk)?;
    }
    Ok(Table {
        name: name.to_owned(),
        columns,
        row_count,
        offset,
        bytes: *bytes_written - offset,
    })
}

pub(super) async fn table_columns(
    connection: &mut PgConnection,
    relation: &str,
) -> Result<Vec<(String, String)>, String> {
    let columns: Vec<(String, String)> = sqlx::query_as(
        "SELECT attname::text, pg_catalog.format_type(atttypid, atttypmod)
         FROM pg_catalog.pg_attribute
         WHERE attrelid = $1::text::regclass AND attnum > 0 AND NOT attisdropped AND attgenerated = ''
         ORDER BY attnum",
    )
    .bind(relation)
    .fetch_all(connection)
    .await
    .map_err(db_error)?;
    if columns.is_empty() {
        return Err("PostgreSQL 备份表缺少列定义".into());
    }
    Ok(columns)
}

pub(super) async fn validate_secrets(
    connection: &mut PgConnection,
    keys: &keys::BackupKeys,
) -> Result<(), String> {
    let mut validator = keys.validator();
    let mut accounts = sqlx::query_scalar::<_, String>("SELECT data FROM agent2api.accounts")
        .fetch(&mut *connection);
    while let Some(data) = accounts.try_next().await.map_err(db_error)? {
        validator.value(
            &mut Value::String(data),
            SecretScope::Accounts,
            "账号凭证",
            true,
        )?;
    }
    drop(accounts);
    let configs: Vec<(String, String)> =
        sqlx::query_as("SELECT key, value FROM agent2api.kv WHERE key = ANY($1)")
            .bind(keys::SECRET_CONFIG_KEYS)
            .fetch_all(&mut *connection)
            .await
            .map_err(db_error)?;
    for (key, raw) in configs {
        let mut value: Value = serde_json::from_str(&raw).map_err(|_| "备份加密配置格式异常")?;
        validator.config(&key, &mut value)?;
    }
    let mut jobs = sqlx::query_as::<_, (Vec<u8>, Vec<u8>)>(
        "SELECT secrets_enc, storage_enc FROM agent2api.task_jobs",
    )
    .fetch(connection);
    while let Some((secrets, storage)) = jobs.try_next().await.map_err(db_error)? {
        for (value, label) in [(secrets, "定时任务密钥"), (storage, "定时任务状态")] {
            let text = String::from_utf8(value).map_err(|_| "备份定时任务凭证格式异常")?;
            validator.value(
                &mut Value::String(text),
                SecretScope::TaskPlugins,
                label,
                false,
            )?;
        }
    }
    Ok(())
}

fn write_bounded(file: &mut File, total: &mut u64, bytes: &[u8]) -> Result<(), String> {
    let next = total.saturating_add(bytes.len() as u64);
    if next > archive::MAX_SQL_BYTES {
        return Err("PostgreSQL 备份超过 8GB 上限，请改用精简导出".into());
    }
    file.write_all(bytes).map_err(file_error)?;
    *total = next;
    Ok(())
}

fn db_error(_: sqlx::Error) -> String {
    "读取 PostgreSQL 备份快照失败".to_owned()
}

fn file_error(_: io::Error) -> String {
    "写入 PostgreSQL 备份暂存文件失败".to_owned()
}

#[cfg(test)]
#[path = "postgres_export_tests.rs"]
mod tests;
