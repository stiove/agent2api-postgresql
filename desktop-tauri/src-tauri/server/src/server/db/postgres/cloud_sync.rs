//! PostgreSQL projections of the portable SQLite-v45 cloud-sync rows.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::path::Path;

use serde_json::{json, Map, Value};
use sqlx::postgres::PgRow;
use sqlx::{Column, Executor, PgConnection, Postgres, QueryBuilder, Row, TypeInfo};

use super::PostgresStore;
use crate::server::core::cloud_sync::snapshot::{self,
    is_synced_kv_key, Snapshot, SNAPSHOT_FORMAT, SNAPSHOT_VERSION,
};
use crate::server::db::schema::SCHEMA_VERSION;

// Keep the v1 wire columns, including SQLite's integer flags. PostgreSQL
// account row revisions and durable order columns are not wire fields.
const PROJECTIONS: &[(&str, &str)] = &[
    (
        "accounts",
        "SELECT id, provider, priority, enabled::int::bigint AS enabled, added_at, data
         FROM agent2api.accounts ORDER BY storage_order",
    ),
    (
        "account_usage_records",
        "SELECT account_id, usage, error, code, remaining, unlimited::int::bigint AS unlimited,
                last_success_at, last_attempt_at, updated_at, query_config, query_request_id, diagnostics
         FROM agent2api.account_usage_records ORDER BY account_id",
    ),
    (
        "checkin_records",
        "SELECT row_id, ts, date, source, reason, account_id, account_name, provider, outcome,
                ok::int::bigint AS ok, message, error, kept_active::int::bigint AS kept_active
         FROM agent2api.checkin_records ORDER BY row_id",
    ),
    (
        "account_limiter_events",
        "SELECT row_id, id, account_id, model, channel, ts, tokens, requests
         FROM agent2api.account_limiter_events ORDER BY row_id",
    ),
    (
        "api_key_usage_events",
        "SELECT row_id, id, key_id, ts, tokens, requests
         FROM agent2api.api_key_usage_events ORDER BY row_id",
    ),
];

impl PostgresStore {
    pub(crate) async fn restored_script_identities(&self) -> Result<(Vec<String>, Option<String>), String> {
        let mut tx = self.pool.begin().await.map_err(snapshot_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(snapshot_error)?;
        let providers = sqlx::query_scalar("SELECT DISTINCT provider FROM agent2api.accounts")
            .fetch_all(&mut *tx)
            .await
            .map_err(snapshot_error)?;
        let identity_key = crate::server::core::plugin_host::script::identities::KV_KEY;
        let identities = sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = $1")
            .bind(identity_key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(snapshot_error)?;
        tx.commit().await.map_err(snapshot_error)?;
        Ok((providers, identities))
    }

    pub(crate) async fn build_cloud_snapshot(&self) -> Result<Snapshot, String> {
        let exported_at = crate::server::logging::now_ms();
        let mut transaction = self.pool.begin().await.map_err(snapshot_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *transaction)
            .await
            .map_err(snapshot_error)?;
        let snapshot = build_snapshot(&mut transaction, exported_at).await?;
        transaction.commit().await.map_err(snapshot_error)?;
        Ok(snapshot)
    }

    /// Commit an irreversible epoch change before touching the portable data.
    pub(crate) async fn advance_cloud_account_epoch(&self) -> Result<String, String> {
        let mut bytes = [0_u8; 32];
        getrandom::getrandom(&mut bytes).map_err(|_| "无法生成云同步凭据隔离代次".to_owned())?;
        if bytes.iter().all(|byte| *byte == 0) {
            return Err("无法生成云同步凭据隔离代次".to_owned());
        }
        let mut epoch = String::with_capacity(64);
        for byte in bytes {
            write!(epoch, "{byte:02x}").expect("write to string");
        }
        let mut tx = self.pool.begin().await.map_err(snapshot_error)?;
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx).await.map_err(snapshot_error)?;
        sqlx::query("SET LOCAL synchronous_commit = on")
            .execute(&mut *tx).await.map_err(snapshot_error)?;
        sqlx::query("LOCK TABLE agent2api.kv, agent2api.accounts IN SHARE ROW EXCLUSIVE MODE")
            .execute(&mut *tx).await.map_err(snapshot_error)?;
        let prior: Option<String> = sqlx::query_scalar(
            "SELECT value FROM agent2api.kv WHERE key = 'accountCredentialEpoch'",
        ).fetch_optional(&mut *tx).await.map_err(snapshot_error)?;
        if prior.as_deref() == Some(epoch.as_str()) {
            return Err("无法生成新的云同步凭据隔离代次".to_owned());
        }
        let committed_epoch: String = sqlx::query_scalar(
            "INSERT INTO agent2api.kv (key,value) VALUES ('accountCredentialEpoch',$1)
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value RETURNING value",
        ).bind(&epoch).fetch_one(&mut *tx).await.map_err(snapshot_error)?;
        if committed_epoch != epoch {
            return Err("无法确认云同步凭据隔离代次".to_owned());
        }
        tx.commit().await.map_err(|_| {
            "无法确认云同步前的凭据隔离提交，未应用同步快照".to_owned()
        })?;
        Ok(epoch)
    }

    pub(crate) async fn apply_cloud_snapshot(
        &self,
        incoming: &Snapshot,
        key: Option<&[u8; 32]>,
        config_dir: &Path,
        epoch: &str,
    ) -> Result<(Value, String, String), String> {
        snapshot::validate_snapshot(incoming)?;
        let mut tx = self.pool.begin().await.map_err(snapshot_error)?;
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx).await.map_err(snapshot_error)?;
        sqlx::query(
            "LOCK TABLE agent2api.kv, agent2api.accounts, agent2api.account_usage_records,
                        agent2api.checkin_records, agent2api.account_limiter_events,
                        agent2api.api_key_usage_events IN SHARE ROW EXCLUSIVE MODE",
        ).execute(&mut *tx).await.map_err(snapshot_error)?;
        let isolated: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM agent2api.kv WHERE key = 'accountCredentialEpoch' AND value = $1)",
        ).bind(epoch).fetch_one(&mut *tx).await.map_err(snapshot_error)?;
        if !isolated {
            return Err("云同步凭据隔离代次已变更，未应用同步快照".to_owned());
        }

        let current = build_snapshot(&mut tx, crate::server::logging::now_ms()).await?;
        let safety = snapshot::safety_backup(&current, config_dir)?;
        let applied = replace_portable_tables(&mut tx, incoming).await?;
        let hash = build_snapshot(&mut tx, incoming.exported_at).await?.content_hash(key)?;
        tx.commit().await.map_err(|_| "无法确认 PostgreSQL 云同步快照提交".to_owned())?;
        Ok((applied, hash, safety))
    }
}

async fn replace_portable_tables(connection: &mut PgConnection, incoming: &Snapshot) -> Result<Value, String> {
    let mut applied = Map::new();
    for (table, projection) in PROJECTIONS {
        let Some(rows) = incoming.tables.get(*table) else { continue };
        let description = connection.describe(projection).await.map_err(snapshot_error)?;
        sqlx::query(&format!("DELETE FROM agent2api.{table}"))
            .execute(&mut *connection).await.map_err(snapshot_error)?;
        for row in rows {
            insert_portable_row(connection, table, description.columns(), row).await?;
        }
        if let Some(sequence) = match *table {
            "checkin_records" => Some("checkin_records_row_id_seq"),
            "account_limiter_events" => Some("account_limiter_events_row_id_seq"),
            "api_key_usage_events" => Some("api_key_usage_events_row_id_seq"),
            _ => None,
        } {
            restore_identity(connection, table, sequence).await?;
        }
        applied.insert((*table).to_owned(), json!(rows.len()));
    }

    let current: Vec<String> = sqlx::query_scalar("SELECT key FROM agent2api.kv")
        .fetch_all(&mut *connection).await.map_err(snapshot_error)?;
    let stale: Vec<_> = current.into_iter().filter(|key| is_synced_kv_key(key)).collect();
    sqlx::query("DELETE FROM agent2api.kv WHERE key = ANY($1)")
        .bind(&stale).execute(&mut *connection).await.map_err(snapshot_error)?;
    for (key, value) in incoming.kv.iter().filter(|(key, _)| is_synced_kv_key(key)) {
        sqlx::query("INSERT INTO agent2api.kv (key,value) VALUES ($1,$2)")
            .bind(key).bind(value).execute(&mut *connection).await.map_err(snapshot_error)?;
    }
    applied.insert("kv".to_owned(), json!(incoming.kv.len()));
    Ok(Value::Object(applied))
}

async fn insert_portable_row(
    connection: &mut PgConnection,
    table: &str,
    columns: &[sqlx::postgres::PgColumn],
    row: &Map<String, Value>,
) -> Result<(), String> {
    let fields: Vec<_> = columns.iter()
        .filter_map(|column| row.get(column.name()).map(|value| (column, value)))
        .collect();
    if fields.is_empty() {
        return Ok(());
    }
    let names = fields.iter().map(|(column, _)| format!("\"{}\"", column.name())).collect::<Vec<_>>().join(",");
    let mut query = QueryBuilder::<Postgres>::new(format!("INSERT INTO agent2api.{table} ({names}) VALUES ("));
    let mut bindings = query.separated(", ");
    for (column, value) in fields {
        if matches!((table, column.name()),
            ("accounts", "enabled") | ("account_usage_records", "unlimited")
            | ("checkin_records", "ok" | "kept_active"))
        {
            bindings.push_bind(portable_flag(value)?);
        } else {
            match column.type_info().name() {
                "INT8" => bindings.push_bind(optional_value(value, Value::as_i64)?),
                "FLOAT8" => bindings.push_bind(optional_value(value, Value::as_f64)?),
                "TEXT" => bindings.push_bind(optional_value(value, text_value)?),
                "BYTEA" => bindings.push_bind(optional_value(value, text_value)?.map(String::into_bytes)),
                _ => return Err("云同步快照含有未支持的 PostgreSQL 列类型".to_owned()),
            };
        }
    }
    bindings.push_unseparated(")");
    query.build().execute(connection).await.map_err(snapshot_error)?;
    Ok(())
}

fn text_value(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        _ => Some(value.to_string()),
    }
}

fn optional_value<T>(value: &Value, decode: impl FnOnce(&Value) -> Option<T>) -> Result<Option<T>, String> {
    if value.is_null() {
        Ok(None)
    } else {
        decode(value).map(Some).ok_or_else(|| "云同步快照列的值无效".to_owned())
    }
}

fn portable_flag(value: &Value) -> Result<Option<bool>, String> {
    optional_value(value, |value| value.as_bool().or_else(|| value.as_i64().map(|flag| flag != 0)))
}

async fn restore_identity(connection: &mut PgConnection, table: &str, sequence: &str) -> Result<(), String> {
    let (last, called): (i64, bool) = sqlx::query_as(
        &format!("SELECT last_value, is_called FROM agent2api.{sequence}"),
    ).fetch_one(&mut *connection).await.map_err(snapshot_error)?;
    let latest: Option<i64> = sqlx::query_scalar(&format!("SELECT MAX(row_id) FROM agent2api.{table}"))
        .fetch_one(&mut *connection).await.map_err(snapshot_error)?;
    let next = last.checked_add(i64::from(called))
        .zip(latest.unwrap_or(0).checked_add(1))
        .map(|(local, remote)| local.max(remote))
        .ok_or_else(|| "云同步历史记录的序列已耗尽".to_owned())?;
    sqlx::query(&format!("ALTER SEQUENCE agent2api.{sequence} RESTART WITH {next}"))
        .execute(connection).await.map_err(snapshot_error)?;
    Ok(())
}

async fn build_snapshot(connection: &mut PgConnection, exported_at: i64) -> Result<Snapshot, String> {
    let mut tables = BTreeMap::new();
    for (table, projection) in PROJECTIONS {
        let rows = sqlx::query(projection)
            .fetch_all(&mut *connection)
            .await
            .map_err(snapshot_error)?;
        let rows = rows.iter().map(portable_row).collect::<Result<Vec<_>, _>>()?;
        tables.insert((*table).to_owned(), rows);
    }
    let rows: Vec<(String, String)> = sqlx::query_as("SELECT key, value FROM agent2api.kv")
        .fetch_all(connection)
        .await
        .map_err(snapshot_error)?;
    let kv = rows
        .into_iter()
        .filter(|(key, _)| is_synced_kv_key(key))
        .collect();
    Ok(Snapshot {
        format: SNAPSHOT_FORMAT.to_owned(),
        version: SNAPSHOT_VERSION,
        schema_version: SCHEMA_VERSION,
        exported_at,
        tables,
        kv,
    })
}

fn portable_row(row: &PgRow) -> Result<Map<String, Value>, String> {
    let mut values = Map::new();
    for (index, column) in row.columns().iter().enumerate() {
        let value = match column.type_info().name() {
            "INT8" => json!(row.try_get::<Option<i64>, _>(index).map_err(snapshot_error)?),
            "FLOAT8" => json!(row.try_get::<Option<f64>, _>(index).map_err(snapshot_error)?),
            "TEXT" => json!(row.try_get::<Option<String>, _>(index).map_err(snapshot_error)?),
            // These columns correspond to TEXT on SQLite, including their
            // encoding and NULL fallback for invalid stored UTF-8.
            "BYTEA" => {
                let bytes = row.try_get::<Option<Vec<u8>>, _>(index).map_err(snapshot_error)?;
                json!(bytes.and_then(|bytes| String::from_utf8(bytes).ok()))
            }
            _ => return Err("云同步快照含有未支持的 PostgreSQL 列类型".to_owned()),
        };
        values.insert(column.name().to_owned(), value);
    }
    Ok(values)
}

fn snapshot_error(_: sqlx::Error) -> String {
    "无法读取 PostgreSQL 云同步快照".to_owned()
}

#[cfg(test)]
#[path = "cloud_sync_tests.rs"]
mod tests;
