use serde_json::{json, Map, Value};
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};

use crate::server::core::maintenance::storage::{
    history_page, interrupted_before, MAX_RECORDS, RETENTION_DAYS,
};
use crate::server::core::maintenance::types::{Detail, Item, Query, Run};
use crate::server::core::maintenance::ALL_TASKS;

#[cfg(test)]
#[path = "maintenance_history_tests.rs"]
mod tests;

const RUN_COLUMNS: &str = "id, task_id, source, retry_of, started_at, finished_at, status,
    refreshed, skipped, failed, total, error, metadata, duration_ms";

const FILTER: &str = "($1 = ''::bytea OR r.task_id = $1)
    AND ($2 = ''::bytea
        OR ($2 = 'automatic'::bytea AND r.source IN ('automatic'::bytea, 'passive'::bytea))
        OR ($2 = 'manual'::bytea AND r.source = 'manual'::bytea))
    AND ($3 = ''::bytea
        OR ($3 = 'failed'::bytea AND r.status IN ('partial'::bytea, 'failed'::bytea, 'interrupted'::bytea))
        OR ($3 = 'success'::bytea AND r.status IN ('completed'::bytea, 'skipped'::bytea)))
    AND ($4 = ''::bytea OR EXISTS (
        SELECT 1 FROM agent2api.maintenance_items i
        WHERE i.run_id = r.id AND (
            position($4 IN agent2api.maintenance_ascii_lower(i.provider)) > 0
            OR position($4 IN agent2api.maintenance_ascii_lower(coalesce(i.account_name, ''::bytea))) > 0
            OR position($4 IN agent2api.maintenance_ascii_lower(coalesce(i.account_id, ''::bytea))) > 0
            OR position($4 IN agent2api.maintenance_ascii_lower(i.data)) > 0
        )
    ))";

pub(crate) struct MaintenanceHistory<'a> {
    pool: &'a PgPool,
}

impl<'a> MaintenanceHistory<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn start(&self, run: &Run) -> Result<(), String> {
        sqlx::query(
            "INSERT INTO agent2api.maintenance_runs
             (id, task_id, source, retry_of, started_at, heartbeat_at, status)
             VALUES ($1, $2, $3, $4, $5, $5, 'running'::bytea)",
        )
        .bind(run.id.as_bytes())
        .bind(run.task_id.as_bytes())
        .bind(run.source.as_bytes())
        .bind(run.retry_of.as_deref().map(str::as_bytes))
        .bind(run.started_at)
        .execute(self.pool)
        .await
        .map(|_| ())
        .map_err(storage_error)
    }

    pub(crate) async fn heartbeat(&self, id: &str, now: i64) -> Result<bool, String> {
        sqlx::query(
            "UPDATE agent2api.maintenance_runs SET heartbeat_at = $2
             WHERE id = $1 AND status = 'running'::bytea",
        )
        .bind(id.as_bytes())
        .bind(now)
        .execute(self.pool)
        .await
        .map(|result| result.rows_affected() != 0)
        .map_err(storage_error)
    }

    pub(crate) async fn interrupt(&self, id: &str, now: i64, message: &str) -> Result<(), String> {
        sqlx::query(
            "UPDATE agent2api.maintenance_runs
             SET status = 'interrupted'::bytea, finished_at = $2, error = $3
             WHERE id = $1 AND status = 'running'::bytea",
        )
        .bind(id.as_bytes())
        .bind(now)
        .bind(message.as_bytes())
        .execute(self.pool)
        .await
        .map(|_| ())
        .map_err(storage_error)
    }

    pub(crate) async fn finish(
        &self,
        run: &Run,
        results: &[Item],
        encoded_metadata: Option<&str>,
        encoded_items: &[String],
        now: i64,
    ) -> Result<(), String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        // Serialize completions through recovery and pruning, like the SQLite connection.
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(i64::from_be_bytes(*b"a2imhist"))
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        let updated = sqlx::query(
            "UPDATE agent2api.maintenance_runs
             SET finished_at = $2, status = $3, refreshed = $4, skipped = $5, failed = $6,
                 total = $7, metadata = $8, duration_ms = $9, error = NULL
             WHERE id = $1",
        )
        .bind(run.id.as_bytes())
        .bind(run.finished_at)
        .bind(run.status.as_bytes())
        .bind(run.refreshed as i64)
        .bind(run.skipped as i64)
        .bind(run.failed as i64)
        .bind(run.total as i64)
        .bind(encoded_metadata.map(str::as_bytes))
        .bind(run.duration_ms)
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
        if updated.rows_affected() == 0 {
            return Err("维护记录不存在或已清理".to_string());
        }
        for (position, (item, data)) in results.iter().zip(encoded_items).enumerate() {
            sqlx::query(
                "INSERT INTO agent2api.maintenance_items
                 (run_id, position, provider, account_id, account_name, status, data)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(run.id.as_bytes())
            .bind(position as i64)
            .bind(item.provider.as_bytes())
            .bind(item.account_id.as_deref().map(str::as_bytes))
            .bind(item.account_name.as_deref().map(str::as_bytes))
            .bind(item.status.as_bytes())
            .bind(data.as_bytes())
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        }
        recover_interrupted(&mut tx, now).await?;
        sqlx::query(
            "DELETE FROM agent2api.maintenance_runs
             WHERE status <> 'running'::bytea AND (started_at < $1 OR id IN (
                SELECT id FROM agent2api.maintenance_runs WHERE status <> 'running'::bytea
                ORDER BY started_at DESC, id DESC OFFSET $2
             ))",
        )
        .bind(now.saturating_sub(RETENTION_DAYS * 86_400_000))
        .bind(MAX_RECORDS)
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)
    }

    pub(crate) async fn list(&self, query: &Query, now: i64) -> Result<Value, String> {
        let (limit, offset, keyword) = history_page(query);
        self.recover(now).await?;
        let mut tx = self.read_snapshot().await?;
        let count_sql = format!("SELECT count(*) FROM agent2api.maintenance_runs r WHERE {FILTER}");
        let total: i64 = sqlx::query_scalar(&count_sql)
            .bind(query.task_id.as_bytes())
            .bind(query.source.as_bytes())
            .bind(query.status.as_bytes())
            .bind(keyword.as_bytes())
            .fetch_one(&mut *tx)
            .await
            .map_err(storage_error)?;
        let rows_sql = format!(
            "SELECT {RUN_COLUMNS} FROM agent2api.maintenance_runs r WHERE {FILTER}
             ORDER BY started_at DESC, id DESC LIMIT $5 OFFSET $6"
        );
        let items = sqlx::query(&rows_sql)
            .bind(query.task_id.as_bytes())
            .bind(query.source.as_bytes())
            .bind(query.status.as_bytes())
            .bind(keyword.as_bytes())
            .bind(limit)
            .bind(offset)
            .fetch_all(&mut *tx)
            .await
            .map_err(storage_error)?
            .into_iter()
            .map(decode_run)
            .collect::<Result<Vec<_>, _>>()?;
        tx.commit().await.map_err(storage_error)?;
        Ok(json!({ "items": items, "total": total, "offset": offset, "limit": limit }))
    }

    pub(crate) async fn latest(&self) -> Result<Value, String> {
        let query = format!(
            "SELECT DISTINCT ON (task_id) {RUN_COLUMNS}
             FROM agent2api.maintenance_runs WHERE task_id = ANY($1)
             ORDER BY task_id, started_at DESC, id DESC"
        );
        let task_ids: Vec<Vec<u8>> = ALL_TASKS.iter().map(|id| id.as_bytes().to_vec()).collect();
        let rows = sqlx::query(&query)
            .bind(task_ids)
            .fetch_all(self.pool)
            .await
            .map_err(storage_error)?;
        let items = rows
            .into_iter()
            .map(|row| {
                let run = decode_run(row)?;
                Ok((run.task_id.clone(), json!(run)))
            })
            .collect::<Result<Map<String, Value>, String>>()?;
        Ok(Value::Object(items))
    }

    pub(crate) async fn detail(&self, id: &str, now: i64) -> Result<Detail, String> {
        self.recover(now).await?;
        let mut tx = self.read_snapshot().await?;
        let rows_sql =
            format!("SELECT {RUN_COLUMNS} FROM agent2api.maintenance_runs WHERE id = $1");
        let row = sqlx::query(&rows_sql)
            .bind(id.as_bytes())
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?
            .ok_or_else(|| "维护记录不存在或已清理".to_string())?;
        let run = decode_run(row)?;
        let results = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT data FROM agent2api.maintenance_items WHERE run_id = $1 ORDER BY position",
        )
        .bind(id.as_bytes())
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?
        .into_iter()
        .map(|bytes| decode_item(&bytes))
        .collect::<Result<Vec<_>, _>>()?;
        tx.commit().await.map_err(storage_error)?;
        Ok(Detail { run, results })
    }

    async fn recover(&self, now: i64) -> Result<(), String> {
        let mut conn = self.pool.acquire().await.map_err(storage_error)?;
        recover_interrupted(&mut conn, now).await
    }

    async fn read_snapshot(&self) -> Result<Transaction<'_, Postgres>, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        Ok(tx)
    }
}

async fn recover_interrupted(conn: &mut PgConnection, now: i64) -> Result<(), String> {
    sqlx::query(
        "UPDATE agent2api.maintenance_runs
         SET status = 'interrupted'::bytea, finished_at = heartbeat_at, error = $2
         WHERE status = 'running'::bytea AND heartbeat_at < $1",
    )
    .bind(interrupted_before(now))
    .bind("上次执行中断，没有完整结果；请核对账号状态".as_bytes())
    .execute(conn)
    .await
    .map(|_| ())
    .map_err(storage_error)
}

fn decode_run(row: PgRow) -> Result<Run, String> {
    let text = |column: &str| row.try_get::<Vec<u8>, _>(column).map_err(storage_error).and_then(utf8);
    let nullable_text = |column: &str| {
        row.try_get::<Option<Vec<u8>>, _>(column)
            .map_err(storage_error)?
            .map(utf8)
            .transpose()
    };
    let count = |column: &str| {
        row.try_get::<i64, _>(column)
            .map(|value| value.max(0) as usize)
            .map_err(storage_error)
    };
    let metadata = row.try_get::<Option<Vec<u8>>, _>("metadata").map_err(storage_error)?;
    Ok(Run {
        id: text("id")?,
        task_id: text("task_id")?,
        source: text("source")?,
        retry_of: nullable_text("retry_of")?,
        started_at: row.try_get("started_at").map_err(storage_error)?,
        finished_at: row.try_get("finished_at").map_err(storage_error)?,
        duration_ms: row.try_get("duration_ms").map_err(storage_error)?,
        status: text("status")?,
        refreshed: count("refreshed")?,
        skipped: count("skipped")?,
        failed: count("failed")?,
        total: count("total")?,
        error: nullable_text("error")?,
        metadata: metadata.as_deref().map(decode_item).transpose()?,
    })
}

fn decode_item(bytes: &[u8]) -> Result<Item, String> {
    serde_json::from_slice(bytes).map_err(|_| "维护明细数据格式无效".to_string())
}

fn utf8(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes).map_err(|_| "维护记录数据格式无效".to_string())
}

fn storage_error(error: sqlx::Error) -> String {
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => format!("维护记录读写失败（SQLSTATE {code}）"),
        None => "维护记录读写失败".to_string(),
    }
}
