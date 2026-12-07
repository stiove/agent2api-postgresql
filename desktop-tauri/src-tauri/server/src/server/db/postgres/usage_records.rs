use std::collections::HashMap;

use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, PgPool, Row};

use crate::server::core::usage_records::{
    extract_remaining, UsageOutcome, UsageRecord, LEGACY_SNAPSHOT_KEY,
};

#[cfg(test)]
#[path = "usage_records_tests.rs"]
mod tests;

const RECORD_COLUMNS: &str =
    "usage, error, code, diagnostics, remaining, unlimited, last_success_at, last_attempt_at, query_config, query_request_id";

pub(crate) struct UsageRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> UsageRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn load(&self, account_id: &str) -> Result<Option<UsageRecord>, String> {
        let sql = format!(
            "SELECT {RECORD_COLUMNS} FROM agent2api.account_usage_records WHERE account_id = $1"
        );
        sqlx::query(&sql)
            .bind(account_id.as_bytes())
            .fetch_optional(self.pool)
            .await
            .map_err(storage_error)?
            .map(decode_record)
            .transpose()
    }

    pub(crate) async fn load_all(&self) -> Result<HashMap<String, UsageRecord>, String> {
        let sql =
            format!("SELECT account_id, {RECORD_COLUMNS} FROM agent2api.account_usage_records");
        let rows = sqlx::query(&sql)
            .fetch_all(self.pool)
            .await
            .map_err(storage_error)?;
        Ok(rows
            .into_iter()
            .filter_map(|row| {
                let account_id: Vec<u8> = row.try_get("account_id").ok()?;
                let account_id = String::from_utf8(account_id).ok()?;
                Some((account_id, decode_record(row).ok()?))
            })
            .collect())
    }

    pub(crate) async fn mark_attempt(&self, account_id: &str, now: i64) -> Result<(), String> {
        sqlx::query(
            "INSERT INTO agent2api.account_usage_records (account_id, last_attempt_at, updated_at)
             VALUES ($1, $2, $2)
             ON CONFLICT (account_id) DO UPDATE SET
                last_attempt_at = EXCLUDED.last_attempt_at, updated_at = EXCLUDED.updated_at",
        )
        .bind(account_id.as_bytes())
        .bind(now)
        .execute(self.pool)
        .await
        .map(|_| ())
        .map_err(storage_error)
    }

    pub(crate) async fn write_result(
        &self,
        account_id: &str,
        outcome: &UsageOutcome,
        query_config: &str,
        request_id: &str,
        now: i64,
    ) -> Result<(bool, Option<f64>), String> {
        let mut conn = self.pool.acquire().await.map_err(storage_error)?;
        match &outcome.usage {
            Some(usage) => {
                let remaining = write_success(
                    &mut conn,
                    account_id,
                    usage,
                    Some((query_config, request_id)),
                    now,
                )
                .await?;
                Ok((true, remaining))
            }
            None => {
                write_failure(
                    &mut conn,
                    account_id,
                    outcome.error.as_deref().unwrap_or("查询失败"),
                    outcome.code.as_deref(),
                    Some(request_id),
                    outcome.diagnostics.as_ref(),
                    now,
                )
                .await?;
                Ok((false, None))
            }
        }
    }

    pub(crate) async fn prune_orphans(&self) -> Result<u64, String> {
        sqlx::query(
            "DELETE FROM agent2api.account_usage_records AS record
             WHERE NOT EXISTS (
                SELECT 1 FROM agent2api.accounts AS account
                WHERE convert_to(account.id, 'UTF8') = record.account_id
             )",
        )
        .execute(self.pool)
        .await
        .map(|result| result.rows_affected())
        .map_err(storage_error)
    }

    pub(crate) async fn migrate_legacy_snapshot(&self) -> Result<usize, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        let text: Option<String> =
            sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = $1 FOR UPDATE")
                .bind(LEGACY_SNAPSHOT_KEY)
                .fetch_optional(&mut *tx)
                .await
                .map_err(storage_error)?;
        let Some(text) = text else { return Ok(0) };
        let snapshot: Value =
            serde_json::from_str(&text).map_err(|_| "旧余额快照格式错误".to_string())?;
        let at = snapshot
            .get("at")
            .and_then(Value::as_i64)
            .unwrap_or_default();
        let rows = snapshot
            .get("results")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let mut imported = 0;
        for row in rows {
            let Some(id) = row
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            else {
                continue;
            };
            if let Some(usage) = row.get("usage").filter(|value| !value.is_null()) {
                write_success(&mut tx, id, usage, None, at).await?;
            } else {
                let error = row
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("查询失败");
                let code = row.get("code").and_then(Value::as_str);
                write_failure(&mut tx, id, error, code, None, None, at).await?;
            }
            imported += 1;
        }
        sqlx::query("DELETE FROM agent2api.kv WHERE key = $1")
            .bind(LEGACY_SNAPSHOT_KEY)
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)?;
        Ok(imported)
    }
}

async fn write_success(
    conn: &mut PgConnection,
    account_id: &str,
    usage: &Value,
    query: Option<(&str, &str)>,
    now: i64,
) -> Result<Option<f64>, String> {
    let (remaining, unlimited) = extract_remaining(usage);
    let encoded = serde_json::to_vec(usage).map_err(|_| "无法序列化账号余额".to_string())?;
    // Legacy imports predate the query configuration and request ID fields.
    sqlx::query(
        "INSERT INTO agent2api.account_usage_records AS record
            (account_id, usage, remaining, unlimited, last_success_at, last_attempt_at,
             updated_at, query_config, query_request_id)
         VALUES ($1, $2, $3, $4, $5, $5, $5, COALESCE($6, ''::bytea), COALESCE($7, ''::bytea))
         ON CONFLICT (account_id) DO UPDATE SET
            usage = EXCLUDED.usage,
            error = NULL,
            code = NULL,
            diagnostics = CASE WHEN $7 IS NULL THEN record.diagnostics ELSE NULL END,
            remaining = EXCLUDED.remaining,
            unlimited = EXCLUDED.unlimited,
            last_success_at = EXCLUDED.last_success_at,
            last_attempt_at = EXCLUDED.last_attempt_at,
            updated_at = EXCLUDED.updated_at,
            query_config = COALESCE($6, record.query_config),
            query_request_id = COALESCE($7, record.query_request_id)",
    )
    .bind(account_id.as_bytes())
    .bind(encoded)
    .bind(remaining)
    .bind(unlimited)
    .bind(now)
    .bind(query.map(|(config, _)| config.as_bytes()))
    .bind(query.map(|(_, request)| request.as_bytes()))
    .execute(conn)
    .await
    .map_err(storage_error)?;
    Ok(remaining)
}

async fn write_failure(
    conn: &mut PgConnection,
    account_id: &str,
    error: &str,
    code: Option<&str>,
    request_id: Option<&str>,
    diagnostics: Option<&Value>,
    now: i64,
) -> Result<(), String> {
    let diagnostics = diagnostics
        .filter(|value| value.is_object())
        .and_then(|value| serde_json::to_vec(value).ok());
    sqlx::query(
        "INSERT INTO agent2api.account_usage_records AS record
            (account_id, error, code, last_attempt_at, updated_at, query_request_id, diagnostics)
         VALUES ($1, $2, $3, $4, $4, COALESCE($5, ''::bytea), $6)
         ON CONFLICT (account_id) DO UPDATE SET
            error = EXCLUDED.error,
            code = EXCLUDED.code,
            last_attempt_at = EXCLUDED.last_attempt_at,
            updated_at = EXCLUDED.updated_at,
            query_request_id = COALESCE($5, record.query_request_id),
            diagnostics = CASE WHEN $5 IS NULL THEN record.diagnostics ELSE EXCLUDED.diagnostics END",
    )
    .bind(account_id.as_bytes())
    .bind(error.as_bytes())
    .bind(code.map(str::as_bytes))
    .bind(now)
    .bind(request_id.map(str::as_bytes))
    .bind(diagnostics)
    .execute(conn)
    .await
    .map(|_| ())
    .map_err(storage_error)
}

fn decode_record(row: PgRow) -> Result<UsageRecord, String> {
    let raw = |name: &str| {
        row.try_get::<Option<Vec<u8>>, _>(name)
            .map_err(storage_error)
    };
    let json =
        |name| raw(name).map(|raw| raw.and_then(|bytes| serde_json::from_slice(&bytes).ok()));
    let text = |name| {
        raw(name).and_then(|raw| {
            raw.map(String::from_utf8)
                .transpose()
                .map_err(|_| "账号余额文本不是 UTF-8".to_string())
        })
    };
    let mut record = UsageRecord {
        usage: json("usage")?,
        error: text("error")?,
        code: text("code")?,
        diagnostics: json("diagnostics")?,
        remaining: row.try_get("remaining").map_err(storage_error)?,
        unlimited: row.try_get("unlimited").map_err(storage_error)?,
        last_success_at: row.try_get("last_success_at").map_err(storage_error)?,
        last_attempt_at: row.try_get("last_attempt_at").map_err(storage_error)?,
        query_config: text("query_config")?.unwrap_or_default(),
        query_request_id: text("query_request_id")?.unwrap_or_default(),
    };
    record.fill_legacy_balance();
    Ok(record)
}

fn storage_error(error: sqlx::Error) -> String {
    error
        .as_database_error()
        .and_then(|error| error.code())
        .map_or_else(
            || "账号余额数据库不可用".to_string(),
            |code| format!("账号余额数据库操作失败（SQLSTATE {code}）"),
        )
}
