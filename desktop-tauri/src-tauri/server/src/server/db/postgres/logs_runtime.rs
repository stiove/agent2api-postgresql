use futures::TryStreamExt;
use sqlx::QueryBuilder;

use super::{
    decode, storage_error, LogOrder, LogPage, LogRepository, LogRow, Postgres, Transaction,
};
use crate::server::logs_store::{LogEntry, LogView, CATEGORIES, MAX_ENTRIES};

const SELECT_ROWS: &str =
    "SELECT id, ts, level, category, message, data FROM agent2api.logs WHERE TRUE";
const DELETE_BATCH: usize = 256;

pub(crate) type StatsSnapshot = (usize, u64, Vec<(String, String, i64)>);

pub(crate) struct LogRead<'a> {
    tx: Transaction<'a, Postgres>,
}

impl<'a> LogRepository<'a> {
    pub(crate) async fn begin_read(&self) -> Result<LogRead<'a>, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        Ok(LogRead { tx })
    }

    pub(crate) async fn len(&self) -> Result<usize, String> {
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM agent2api.logs")
            .fetch_one(self.pool)
            .await
            .map(|count| count as usize)
            .map_err(storage_error)
    }

    pub(crate) async fn clear_all(&self) -> Result<(), String> {
        let mut tx = self.begin_write().await.map_err(storage_error)?;
        // Keep the DELETE visible to old MVCC snapshots, and restart the
        // sequence transactionally. The table and sequence are schema-owned.
        sqlx::query("DELETE FROM agent2api.logs")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        sqlx::query("ALTER SEQUENCE agent2api.logs_id_seq RESTART WITH 1")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)
    }

    pub(crate) async fn clear_filtered(
        &self,
        page: &LogPage<'_>,
        matches: Option<impl FnMut(LogEntry) -> bool>,
    ) -> Result<usize, String> {
        let mut tx = self.begin_write().await.map_err(storage_error)?;
        let removed = if let Some(matches) = matches {
            delete_keyword_rows(&mut tx, page, matches).await?
        } else {
            let mut query = QueryBuilder::new("DELETE FROM agent2api.logs WHERE TRUE");
            push_filters(&mut query, page);
            query
                .build()
                .execute(&mut *tx)
                .await
                .map_err(storage_error)?
                .rows_affected() as usize
        };
        tx.commit().await.map_err(storage_error)?;
        Ok(removed)
    }
}

impl LogRead<'_> {
    pub(crate) async fn watermark(&mut self) -> Result<(usize, u64), String> {
        sqlx::query_as::<_, (i64, Option<i64>)>("SELECT COUNT(*), MAX(id) FROM agent2api.logs")
            .fetch_one(&mut *self.tx)
            .await
            .map(|(count, last_id)| (count as usize, last_id.unwrap_or(0).max(0) as u64))
            .map_err(storage_error)
    }

    pub(crate) async fn stats(&mut self) -> Result<StatsSnapshot, String> {
        let rows = sqlx::query_as::<_, (String, String, i64, i64)>(
            "SELECT level, category, COUNT(*), MAX(id) FROM agent2api.logs GROUP BY level, category",
        )
        .fetch_all(&mut *self.tx)
        .await
        .map_err(storage_error)?;
        let mut total = 0;
        let mut last_id = 0;
        let buckets = rows
            .into_iter()
            .map(|(level, category, count, max_id)| {
                total += count as usize;
                last_id = last_id.max(max_id.max(0) as u64);
                (level, category, count)
            })
            .collect();
        Ok((total, last_id, buckets))
    }

    pub(crate) async fn count_levels(
        &mut self,
        page: &LogPage<'_>,
    ) -> Result<Vec<(String, i64)>, String> {
        let mut query = QueryBuilder::new("SELECT level, COUNT(*) FROM agent2api.logs WHERE TRUE");
        push_filters(&mut query, page);
        query.push(" GROUP BY level");
        query
            .build_query_as()
            .fetch_all(&mut *self.tx)
            .await
            .map_err(storage_error)
    }

    pub(crate) async fn page(&mut self, page: &LogPage<'_>) -> Result<Vec<LogEntry>, String> {
        page_query(page)
            .build_query_as::<LogRow>()
            .fetch_all(&mut *self.tx)
            .await
            .map_err(storage_error)?
            .into_iter()
            .map(decode)
            .collect()
    }

    pub(crate) async fn scan(
        &mut self,
        page: &LogPage<'_>,
        mut visit: impl FnMut(LogEntry),
    ) -> Result<(), String> {
        let mut query = select_rows(page);
        let mut rows = query.build_query_as::<LogRow>().fetch(&mut *self.tx);
        while let Some(row) = rows.try_next().await.map_err(storage_error)? {
            visit(decode(row)?);
        }
        Ok(())
    }

    pub(crate) async fn finish(self) -> Result<(), String> {
        self.tx.commit().await.map_err(storage_error)
    }
}

async fn delete_keyword_rows(
    tx: &mut Transaction<'_, Postgres>,
    page: &LogPage<'_>,
    mut matches: impl FnMut(LogEntry) -> bool,
) -> Result<usize, String> {
    let mut below: Option<i64> = None;
    let mut removed = 0;
    loop {
        let mut query = QueryBuilder::new(SELECT_ROWS);
        push_filters(&mut query, page);
        if let Some(id) = below {
            query.push(" AND id < ").push_bind(id);
        }
        query
            .push(" ORDER BY id DESC LIMIT ")
            .push_bind(DELETE_BATCH as i64);
        let rows = query
            .build_query_as::<LogRow>()
            .fetch_all(&mut **tx)
            .await
            .map_err(storage_error)?;
        let count = rows.len();
        below = rows.last().map(|row| row.0);
        let mut matched = Vec::new();
        for row in rows {
            let id = row.0;
            if matches(decode(row)?) {
                matched.push(id);
            }
        }
        if !matched.is_empty() {
            removed += sqlx::query("DELETE FROM agent2api.logs WHERE id = ANY($1)")
                .bind(matched)
                .execute(&mut **tx)
                .await
                .map_err(storage_error)?
                .rows_affected() as usize;
        }
        if count < DELETE_BATCH {
            return Ok(removed);
        }
    }
}

pub(super) fn page_query(page: &LogPage<'_>) -> QueryBuilder<'static, Postgres> {
    let mut query = select_rows(page);
    query
        .push(" LIMIT ")
        .push_bind(page.limit.unwrap_or(200).clamp(1, MAX_ENTRIES) as i64);
    query
        .push(" OFFSET ")
        .push_bind(i64::try_from(page.offset).unwrap_or(i64::MAX));
    query
}

fn select_rows(page: &LogPage<'_>) -> QueryBuilder<'static, Postgres> {
    let mut query = QueryBuilder::new(SELECT_ROWS);
    push_filters(&mut query, page);
    query.push(match page.order {
        LogOrder::Ascending => " ORDER BY id ASC",
        LogOrder::Descending => " ORDER BY id DESC",
    });
    query
}

fn push_filters(query: &mut QueryBuilder<'_, Postgres>, page: &LogPage<'_>) {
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
}
