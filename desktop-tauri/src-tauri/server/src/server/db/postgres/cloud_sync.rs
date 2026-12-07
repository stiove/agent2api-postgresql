//! PostgreSQL projections of the portable SQLite-v45 cloud-sync rows.

use std::collections::BTreeMap;

use serde_json::{json, Map, Value};
use sqlx::postgres::PgRow;
use sqlx::{Column, PgConnection, Row, TypeInfo};

use super::PostgresStore;
use crate::server::core::cloud_sync::snapshot::{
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
