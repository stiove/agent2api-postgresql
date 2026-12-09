use sqlx::{PgPool, Postgres, QueryBuilder};

use crate::server::core::checkin_records::{Entry, Filters, Kind, RawRecord};

#[cfg(test)]
#[path = "checkin_records_tests.rs"]
mod tests;

const ROWS_SQL: &str = "SELECT row_id, ts, date, source, reason, account_id, account_name,
            provider, outcome, ok, message, error, kept_active
     FROM agent2api.checkin_records WHERE true";
const COUNT_SQL: &str = "SELECT COUNT(*) FROM agent2api.checkin_records WHERE true";

pub(crate) struct CheckinRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> CheckinRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn append(
        &self,
        ts: i64,
        date: &str,
        entry: &Entry<'_>,
    ) -> Result<i64, String> {
        sqlx::query_scalar(
            "INSERT INTO agent2api.checkin_records
                (ts, date, source, reason, account_id, account_name, provider,
                 outcome, ok, message, error, kept_active)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
             RETURNING row_id",
        )
        .bind(ts)
        .bind(date.as_bytes())
        .bind(entry.source.as_bytes())
        .bind(entry.reason.as_bytes())
        .bind(entry.account_id.as_bytes())
        .bind(entry.account_name.as_bytes())
        .bind(entry.provider.as_bytes())
        .bind(entry.outcome.as_bytes())
        .bind(entry.ok)
        .bind(entry.message.as_deref().map(str::as_bytes))
        .bind(entry.error.as_deref().map(str::as_bytes))
        .bind(entry.kept_active)
        .fetch_one(self.pool)
        .await
        .map_err(storage_error)
    }

    pub(crate) async fn count(&self) -> Result<i64, String> {
        sqlx::query_scalar(COUNT_SQL)
            .fetch_one(self.pool)
            .await
            .map_err(storage_error)
    }

    pub(crate) async fn query(
        &self,
        filters: &Filters<'_>,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<RawRecord>, i64), String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        let mut count = QueryBuilder::<Postgres>::new(COUNT_SQL);
        push_filters(&mut count, filters);
        let total = count
            .build_query_scalar()
            .fetch_one(&mut *tx)
            .await
            .map_err(storage_error)?;
        let mut rows = QueryBuilder::<Postgres>::new(ROWS_SQL);
        push_filters(&mut rows, filters);
        rows.push(" ORDER BY ts DESC, row_id DESC LIMIT ")
            .push_bind(limit.clamp(1, 1000) as i64)
            .push(" OFFSET ")
            .push_bind(i64::try_from(offset).unwrap_or(i64::MAX));
        let records = rows
            .build_query_as::<StoredRecord>()
            .fetch_all(&mut *tx)
            .await
            .map_err(storage_error)?
            .into_iter()
            .filter_map(|row| RawRecord::try_from(row).ok())
            .collect();
        tx.commit().await.map_err(storage_error)?;
        Ok((records, total))
    }

    pub(crate) async fn clear_where(&self, filters: &Filters<'_>) -> Result<usize, String> {
        if filters.is_empty() {
            return Err("签到记录删除缺少有效筛选条件".to_string());
        }
        let mut delete =
            QueryBuilder::<Postgres>::new("DELETE FROM agent2api.checkin_records WHERE true");
        push_filters(&mut delete, filters);
        delete
            .build()
            .execute(self.pool)
            .await
            .map(removed)
            .map_err(storage_error)
    }

    pub(crate) async fn clear_all(&self) -> Result<usize, String> {
        sqlx::query("DELETE FROM agent2api.checkin_records")
            .execute(self.pool)
            .await
            .map(removed)
            .map_err(storage_error)
    }
}

fn removed(result: sqlx::postgres::PgQueryResult) -> usize {
    usize::try_from(result.rows_affected()).unwrap_or(usize::MAX)
}

fn push_filters<'a>(query: &mut QueryBuilder<'a, Postgres>, filters: &Filters<'a>) {
    if let Some(outcome) = filters.outcome {
        query.push(" AND outcome = ").push_bind(outcome.as_bytes());
    }
    match filters.kind {
        Some(Kind::Manual) => {
            query.push(" AND source IN ('manual'::bytea, 'single'::bytea, 'activity'::bytea)");
        }
        Some(Kind::Schedule) => {
            query.push(
                " AND source = 'schedule'::bytea
                         AND agent2api.checkin_search_text(reason) COLLATE \"C\" NOT LIKE '补签%'",
            );
        }
        Some(Kind::Makeup) => {
            query.push(" AND (source IN ('makeup'::bytea, 'startup'::bytea)
                         OR (source = 'schedule'::bytea
                             AND agent2api.checkin_search_text(reason) COLLATE \"C\" LIKE '补签%'))");
        }
        None => {}
    }
    if let Some(provider) = filters.provider {
        query
            .push(" AND provider = ")
            .push_bind(provider.as_bytes());
    }
    if let Some(pattern) = &filters.pattern {
        let pattern = pattern
            .split_once('\0')
            .map_or(pattern.as_str(), |(prefix, _)| prefix)
            .to_ascii_lowercase();
        // A trailing unpaired escape makes SQLite LIKE return false.
        let escapes = pattern
            .bytes()
            .rev()
            .take_while(|byte| *byte == b'\\')
            .count();
        if escapes % 2 != 0 {
            query.push(" AND false");
        } else {
            query.push(" AND (");
            let mut terms = query.separated(" OR ");
            for column in ["account_name", "message", "error", "reason"] {
                terms
                    .push(format!(
                        "agent2api.checkin_search_text({column}) COLLATE \"C\" LIKE "
                    ))
                    .push_bind_unseparated(pattern.clone())
                    .push_unseparated(" ESCAPE chr(92)");
            }
            query.push(")");
        }
    }
    if let Some(start) = filters.start {
        query.push(" AND ts >= ").push_bind(start);
    }
    if let Some(end) = filters.end {
        query.push(" AND ts <= ").push_bind(end);
    }
}

type StoredRecord = (
    i64,
    i64,
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
    bool,
    Option<Vec<u8>>,
    Option<Vec<u8>>,
    bool,
);

impl TryFrom<StoredRecord> for RawRecord {
    type Error = std::string::FromUtf8Error;

    fn try_from(row: StoredRecord) -> Result<Self, Self::Error> {
        let (
            row_id,
            ts,
            date,
            source,
            reason,
            account_id,
            account_name,
            provider,
            outcome,
            ok,
            message,
            error,
            kept_active,
        ) = row;
        Ok(Self {
            row_id,
            ts,
            date: String::from_utf8(date)?,
            source: String::from_utf8(source)?,
            reason: String::from_utf8(reason)?,
            account_id: String::from_utf8(account_id)?,
            account_name: String::from_utf8(account_name)?,
            provider_id: String::from_utf8(provider)?,
            outcome: String::from_utf8(outcome)?,
            ok,
            message: message.map(String::from_utf8).transpose()?,
            error: error.map(String::from_utf8).transpose()?,
            kept_active,
        })
    }
}

fn storage_error(error: sqlx::Error) -> String {
    error
        .as_database_error()
        .and_then(|error| error.code())
        .map_or_else(
            || "签到记录数据库不可用".to_string(),
            |code| format!("签到记录数据库操作失败（SQLSTATE {code}）"),
        )
}
