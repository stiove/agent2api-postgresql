//! Raw event log persistence. The caller applies presentation enrichment and grouping.

#[cfg(test)]
#[path = "logs_tests.rs"]
mod tests;

use sqlx::{PgConnection, PgPool, Postgres, QueryBuilder, Transaction};

use crate::server::config::{RETENTION_MAX_COUNT, RETENTION_MIN_COUNT};
use crate::server::logs_store::{
    clamp_message, level_capacity, normalize_category, normalize_data, normalize_level,
    prepare_entry, squeeze_whitespace, LogEntry, LogView, NewEntry, CATEGORIES, LEVELS, MAX_ENTRIES,
};

const LOG_WRITE_LOCK: i64 = i64::from_be_bytes(*b"A2APILOG");
type LogRow = (i64, i64, String, String, Vec<u8>, Option<String>);

pub struct LogRepository<'a> {
    pool: &'a PgPool,
}

#[derive(Clone, Copy, Debug)]
pub struct LogRetention {
    pub cutoff_ms: i64,
    pub debug_cutoff_ms: i64,
    pub max_entries: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogOrder {
    Ascending,
    #[default]
    Descending,
}

#[derive(Clone, Debug, Default)]
pub struct LogPage<'a> {
    pub since_id: Option<u64>,
    pub until_id: Option<u64>,
    pub start_ms: Option<i64>,
    pub end_ms: Option<i64>,
    pub level: Option<&'a str>,
    pub category: Option<&'a str>,
    pub view: LogView,
    pub order: LogOrder,
    pub limit: Option<usize>,
    pub offset: usize,
}

impl<'a> LogRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    /// The caller supplies retention at the maintenance interval. The result
    /// includes the committed entry and number of older rows removed.
    pub async fn append(
        &self,
        entry: NewEntry<'_>,
        retention: Option<LogRetention>,
    ) -> Result<Option<(LogEntry, usize)>, String> {
        let message = clamp_message(&squeeze_whitespace(entry.message));
        if message.is_empty() {
            return Ok(None);
        }
        let mut entry = prepare_entry(LogEntry {
            id: 0,
            ts: entry.ts.unwrap_or_else(crate::server::logging::now_ms),
            level: normalize_level(entry.level),
            category: normalize_category(entry.category),
            message,
            data: normalize_data(entry.data),
        });
        let mut tx = self.begin_write().await.map_err(storage_error)?;
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO agent2api.logs (ts, level, category, message, data, routine)
             VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
        )
        .bind(entry.ts)
        .bind(&entry.level)
        .bind(&entry.category)
        .bind(entry.message.as_bytes())
        .bind(entry.data.as_ref().map(ToString::to_string))
        .bind(entry.is_routine())
        .fetch_one(&mut *tx)
        .await
        .map_err(storage_error)?;
        entry.id = id as u64;
        let removed = if let Some(retention) = retention {
            prune_rows(&mut tx, retention, Some(&entry))
                .await
                .map_err(storage_error)?
        } else {
            0
        };
        tx.commit().await.map_err(storage_error)?;
        Ok(Some((entry, removed)))
    }

    /// Read a bounded raw page. ID bounds are (since_id, until_id] and
    /// timestamp bounds are [start_ms, end_ms).
    pub async fn read_page(&self, page: &LogPage<'_>) -> Result<Vec<LogEntry>, String> {
        let mut query = QueryBuilder::<Postgres>::new(
            "SELECT id, ts, level, category, message, data FROM agent2api.logs WHERE TRUE",
        );
        if let Some(id) = page.since_id {
            query
                .push(" AND id > ")
                .push_bind(id.min(i64::MAX as u64) as i64);
        }
        if let Some(id) = page.until_id {
            query
                .push(" AND id <= ")
                .push_bind(id.min(i64::MAX as u64) as i64);
        }
        if let Some(ts) = page.start_ms {
            query.push(" AND ts >= ").push_bind(ts);
        }
        if let Some(ts) = page.end_ms {
            query.push(" AND ts < ").push_bind(ts);
        }
        if let Some(category) = page.category.map(|value| value.trim().to_lowercase()) {
            if CATEGORIES.iter().any(|(key, _)| *key == category) {
                query.push(" AND category = ").push_bind(category);
            }
        }
        query.push(match page.view {
            LogView::Important => " AND level <> 'debug' AND NOT routine",
            LogView::Debug => " AND level = 'debug'",
            LogView::All => "",
        });
        if let Some(level) = page.level.map(|value| value.trim().to_lowercase()) {
            query.push(match level.as_str() {
                "info" => " AND level <> 'debug'",
                "warn" => " AND level IN ('warn', 'error')",
                "error" => " AND level = 'error'",
                _ => "",
            });
        }
        query.push(match page.order {
            LogOrder::Ascending => " ORDER BY id ASC",
            LogOrder::Descending => " ORDER BY id DESC",
        });
        let limit = page.limit.unwrap_or(200).clamp(1, MAX_ENTRIES) as i64;
        let offset = i64::try_from(page.offset).unwrap_or(i64::MAX);
        query.push(" LIMIT ").push_bind(limit);
        query.push(" OFFSET ").push_bind(offset);
        query
            .build_query_as::<LogRow>()
            .fetch_all(self.pool)
            .await
            .map_err(storage_error)?
            .into_iter()
            .map(decode)
            .collect()
    }

    pub async fn prune(&self, retention: LogRetention) -> Result<usize, String> {
        let mut tx = self.begin_write().await.map_err(storage_error)?;
        let removed = prune_rows(&mut tx, retention, None)
            .await
            .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)?;
        Ok(removed)
    }

    async fn begin_write(&self) -> Result<Transaction<'a, Postgres>, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx)
            .await?;
        // Serialize allocation through commit. A reader advancing its cursor
        // must never skip a lower ID that is still in an uncommitted write.
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(LOG_WRITE_LOCK)
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }
}

fn decode((id, ts, level, category, message, data): LogRow) -> Result<LogEntry, String> {
    let message = String::from_utf8(message).map_err(|_| "PostgreSQL log message is not UTF-8")?;
    Ok(prepare_entry(LogEntry {
        id: id.max(0) as u64,
        ts,
        level,
        category,
        message,
        data: data.and_then(|value| serde_json::from_str(&value).ok()),
    }))
}

async fn prune_rows(
    conn: &mut PgConnection,
    retention: LogRetention,
    just_inserted: Option<&LogEntry>,
) -> Result<usize, sqlx::Error> {
    let capacity = retention
        .max_entries
        .clamp(RETENTION_MIN_COUNT as usize, RETENTION_MAX_COUNT as usize);
    let keep_id = just_inserted.map(|entry| entry.id as i64);
    let debug_cutoff_ms = retention.debug_cutoff_ms.max(retention.cutoff_ms);
    let mut removed = sqlx::query(
        "DELETE FROM agent2api.logs
         WHERE ts < $1 AND id IS DISTINCT FROM $2",
    )
    .bind(retention.cutoff_ms)
    .bind(keep_id)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    removed += sqlx::query(
        "DELETE FROM agent2api.logs
         WHERE level = 'debug' AND ts < $1 AND id IS DISTINCT FROM $2",
    )
    .bind(debug_cutoff_ms)
    .bind(keep_id)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    let appended_level = just_inserted.map(|entry| entry.level.as_str());
    for level in LEVELS {
        if appended_level.is_some_and(|inserted| inserted != level) {
            continue;
        }
        removed += sqlx::query(
            "DELETE FROM agent2api.logs WHERE level = $1 AND id <= (
                 SELECT id FROM agent2api.logs WHERE level = $1
                 ORDER BY id DESC LIMIT 1 OFFSET $2
             )",
        )
        .bind(level)
        .bind(level_capacity(capacity, level) as i64)
        .execute(&mut *conn)
        .await?
        .rows_affected();
    }
    removed += sqlx::query(
        "DELETE FROM agent2api.logs WHERE id <= (
             SELECT id FROM agent2api.logs ORDER BY id DESC LIMIT 1 OFFSET $1
         )",
    )
    .bind(capacity as i64)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(removed as usize)
}

fn storage_error(error: sqlx::Error) -> String {
    match error.as_database_error().and_then(|error| error.code()) {
        Some(code) => format!("PostgreSQL event log operation failed (SQLSTATE {code})"),
        None => "Could not read or write PostgreSQL event logs".to_owned(),
    }
}
