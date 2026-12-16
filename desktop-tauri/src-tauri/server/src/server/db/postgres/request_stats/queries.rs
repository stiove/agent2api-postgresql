use futures::TryStreamExt;
use serde::Deserialize;

use super::{
    apply_filters, begin_request_transaction, decode, list_requests, storage_error, PgConnection,
    PgPool, Postgres, QueryBuilder, RequestQuery, RequestRecord, RequestStatsRepository,
    Transaction,
};
use crate::server::db::postgres::TrafficCounts;
use crate::server::request_stats::{ClearOptions, SummaryMode};

#[derive(Debug)]
pub struct RequestPage {
    pub entries: Vec<RequestRecord>,
    pub local_devices: std::collections::HashMap<String, (String, String)>,
    pub total: i64,
    pub matched: i64,
    pub running: i64,
    pub summary: Option<RequestSummary>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RequestSummary {
    pub total: i64,
    pub completed: i64,
    pub ok: i64,
    pub failed: i64,
    pub running: i64,
    pub stream: i64,
    pub non_stream: i64,
    pub retried: i64,
    pub sensitive: i64,
    pub privacy: i64,
    pub cost_usd: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestClearPreview {
    pub matched: i64,
    pub raw: TrafficCounts,
    pub report_days: i64,
    pub report_tokens: i64,
    pub credit_rows: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestClearResult {
    pub deleted: u64,
    pub raw: TrafficCounts,
}

impl RequestStatsRepository<'_> {
    pub(crate) async fn history_counts(
        &self,
    ) -> Result<(i64, i64, Option<i64>, Option<i64>, i64, i64), String> {
        sqlx::query_as(
            "SELECT COUNT(*),
                    (SELECT COUNT(*) FROM agent2api.request_daily),
                    MIN(ts), MAX(ts),
                    (SELECT COUNT(*) FROM agent2api.request_raw),
                    (SELECT COUNT(*) FROM agent2api.debug_traffic)
             FROM agent2api.requests WHERE NOT log_cleared",
        )
        .fetch_one(self.pool)
        .await
        .map_err(storage_error)
    }

    pub(crate) async fn storage_bytes(&self) -> Result<u64, String> {
        let bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::bigint
             FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'agent2api' AND c.relkind = 'r'",
        )
        .fetch_one(self.pool)
        .await
        .map_err(storage_error)?;
        Ok(bytes.max(0) as u64)
    }

    /// Read the page and its counts from the same PostgreSQL snapshot.
    pub async fn query_page(&self, filter: &RequestQuery) -> Result<RequestPage, String> {
        let mut tx = begin_request_read(self.pool).await?;
        let entries = list_requests(&mut tx, filter).await?;
        let local_devices = super::local_direct::devices_for_page(&mut tx, &entries).await?;
        let summary = if filter.list_only && filter.summary_mode != SummaryMode::None {
            let base_filter = RequestQuery {
                status: None,
                stream: None,
                event: None,
                ..filter.clone()
            };
            Some(summarize(&mut tx, &base_filter).await?)
        } else {
            None
        };
        let facet_selection =
            filter.status.is_some() || filter.stream.is_some() || filter.event.is_some();
        let (matched, running) = match summary {
            Some(summary) if !facet_selection => (summary.total, summary.running),
            _ => matching_counts(&mut tx, filter).await?,
        };
        let total = match (filter.has_filters(), filter.summary_mode) {
            (false, _) => matched,
            (true, SummaryMode::None) => 0,
            (true, _) => sqlx::query_scalar("SELECT COUNT(*) FROM agent2api.requests WHERE NOT log_cleared")
                .fetch_one(&mut *tx)
                .await
                .map_err(storage_error)?,
        };
        tx.commit().await.map_err(storage_error)?;
        Ok(RequestPage {
            entries,
            local_devices,
            total,
            matched,
            running,
            summary,
        })
    }

    pub async fn clear_preview(
        &self,
        filter: &RequestQuery,
    ) -> Result<RequestClearPreview, String> {
        let mut tx = begin_request_read(self.pool).await?;
        let (matched, _) = matching_counts(&mut tx, filter).await?;
        let raw = raw_counts(&mut tx, filter, false).await?;
        #[derive(Deserialize)]
        struct DayTotal {
            #[serde(default)]
            tokens: i64,
        }
        let days = sqlx::query_scalar::<_, String>("SELECT entry FROM agent2api.request_daily")
            .fetch_all(&mut *tx).await.map_err(storage_error)?;
        let mut report_tokens = 0_i64;
        for day in &days {
            report_tokens = report_tokens.saturating_add(decode::<DayTotal>(day)?.tokens);
        }
        let credit_rows = sqlx::query_scalar(
            "SELECT (SELECT count(*) FROM agent2api.account_credit_daily)
                  + (SELECT count(*) FROM agent2api.account_credit_snapshots)",
        ).fetch_one(&mut *tx).await.map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)?;
        Ok(RequestClearPreview { matched, raw, report_days: days.len() as i64, report_tokens, credit_rows })
    }

    /// Delete captured traffic and optional details as one lifecycle operation.
    /// Clearing a selection preserves daily totals. Clearing the whole history
    /// drops both the detailed and daily history.
    pub async fn clear_requests(
        &self,
        filter: &RequestQuery,
        raw_only: bool,
    ) -> Result<RequestClearResult, String> {
        self.clear_with_options(filter, ClearOptions {
            clear_raw: true,
            clear_requests: !raw_only,
            clear_reports: !raw_only && !filter.has_filters(),
        }).await
    }

    pub(crate) async fn clear_with_options(
        &self,
        filter: &RequestQuery,
        options: ClearOptions,
    ) -> Result<RequestClearResult, String> {
        let mut tx = begin_request_transaction(self.pool).await?;
        let result = clear_in(&mut tx, filter, options).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(result)
    }
}

pub(super) async fn begin_request_read(pool: &PgPool) -> Result<Transaction<'_, Postgres>, String> {
    let mut tx = pool.begin().await.map_err(storage_error)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
    Ok(tx)
}

async fn matching_counts(
    conn: &mut PgConnection,
    filter: &RequestQuery,
) -> Result<(i64, i64), String> {
    let mut query = QueryBuilder::<Postgres>::new(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE status = 0) FROM agent2api.requests WHERE true",
    );
    apply_filters(&mut query, filter);
    query
        .build_query_as()
        .fetch_one(conn)
        .await
        .map_err(storage_error)
}

const SUCCESS: &str = "status >= 200 AND status < 300 AND NOT has_error";

async fn summarize(
    conn: &mut PgConnection,
    filter: &RequestQuery,
) -> Result<RequestSummary, String> {
    let full = filter.summary_mode == SummaryMode::Full;
    let mut query = QueryBuilder::<Postgres>::new(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE status <> 0),
            COUNT(*) FILTER (WHERE ",
    );
    query
        .push(SUCCESS)
        .push("), COUNT(*) FILTER (WHERE status = 0), ");
    if full {
        query.push("COUNT(*) FILTER (WHERE is_stream = true), ");
    } else {
        query.push("0::bigint, ");
    }
    query.push(
        "COUNT(*) FILTER (WHERE is_stream = false), COUNT(*) FILTER (WHERE had_retry),
         COUNT(*) FILTER (WHERE had_sensitive), COUNT(*) FILTER (WHERE had_privacy)
         FROM agent2api.requests WHERE true",
    );
    apply_filters(&mut query, filter);
    let (total, completed, ok, running, stream, non_stream, retried, sensitive, privacy) = query
        .build_query_as()
        .fetch_one(&mut *conn)
        .await
        .map_err(storage_error)?;
    let cost_usd = if full {
        total_cost(conn, filter).await?
    } else {
        None
    };
    Ok(RequestSummary {
        total,
        completed,
        ok,
        failed: completed - ok,
        running,
        stream,
        non_stream,
        retried,
        sensitive,
        privacy,
        cost_usd,
    })
}

async fn total_cost(conn: &mut PgConnection, filter: &RequestQuery) -> Result<Option<f64>, String> {
    #[derive(Deserialize)]
    struct StoredCost {
        #[serde(rename = "costUsd")]
        cost_usd: Option<f64>,
    }
    let mut query = QueryBuilder::<Postgres>::new("SELECT entry FROM agent2api.requests WHERE ");
    query.push(SUCCESS);
    apply_filters(&mut query, filter);
    // Parse only the cost field on this less common summary path. PostgreSQL
    // JSON extraction can reject escapes in unrelated stored diagnostics.
    let mut rows = query.build_query_scalar::<String>().fetch(conn);
    let mut total = None;
    while let Some(row) = rows.try_next().await.map_err(storage_error)? {
        let StoredCost { cost_usd } = decode(&row)?;
        if let Some(cost) = cost_usd.filter(|cost| cost.is_finite() && *cost >= 0.0) {
            total = Some(total.unwrap_or(0.0) + cost);
        }
    }
    Ok(total.filter(|cost| cost.is_finite()))
}

async fn clear_in(
    conn: &mut PgConnection,
    filter: &RequestQuery,
    options: ClearOptions,
) -> Result<RequestClearResult, String> {
    if options.clear_reports && filter.has_filters() {
        return Err("存在筛选条件时不支持部分重置用量统计与报表".to_owned());
    }
    let raw = if options.clear_raw || options.clear_requests {
        raw_counts(conn, filter, true).await?
    } else {
        TrafficCounts::default()
    };
    let deleted = if options.clear_requests {
        hide_log_entries(conn, filter, options.clear_reports).await?
    } else {
        raw.requests as u64
    };
    if options.clear_reports {
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(i64::from_be_bytes(*b"a2credit"))
            .execute(&mut *conn).await.map_err(storage_error)?;
        sqlx::raw_sql(
            "DELETE FROM agent2api.request_daily;
             DELETE FROM agent2api.requests WHERE log_cleared;
             UPDATE agent2api.requests SET stats_cleared = true WHERE NOT stats_cleared AND status <> 0;
             DELETE FROM agent2api.account_credit_daily;
             DELETE FROM agent2api.account_credit_snapshots;
             DELETE FROM agent2api.account_credit_seen;
             DELETE FROM agent2api.account_credit_daily_days;
             DELETE FROM agent2api.account_credit_meta;",
        ).execute(&mut *conn).await.map_err(storage_error)?;
    }
    Ok(RequestClearResult { deleted, raw })
}

async fn hide_log_entries(
    conn: &mut PgConnection,
    filter: &RequestQuery,
    clear_reports: bool,
) -> Result<u64, String> {
    let mut references = QueryBuilder::<Postgres>::new("DELETE FROM agent2api.local_direct_refs");
    if filter.has_filters() {
        references.push(" WHERE request_id IN (SELECT id FROM agent2api.requests WHERE true");
        apply_filters(&mut references, filter);
        references.push(")");
    }
    references
        .build()
        .execute(&mut *conn)
        .await
        .map_err(storage_error)?;
    if clear_reports {
        return sqlx::query("DELETE FROM agent2api.requests")
            .execute(conn).await.map(|result| result.rows_affected()).map_err(storage_error);
    }
    let mut query = QueryBuilder::<Postgres>::new("DELETE FROM agent2api.requests WHERE stats_cleared");
    apply_filters(&mut query, filter);
    let mut deleted = query
        .build()
        .execute(&mut *conn)
        .await
        .map_err(storage_error)?
        .rows_affected();
    // Never cast the entire stored entry to jsonb. Diagnostic strings can contain escaped NULs.
    loop {
        let mut batch = QueryBuilder::<Postgres>::new(
            "SELECT row_id, entry FROM agent2api.requests WHERE NOT stats_cleared",
        );
        apply_filters(&mut batch, filter);
        batch.push(" ORDER BY row_id LIMIT 500 FOR UPDATE");
        let rows: Vec<(i64, String)> = batch.build_query_as()
            .fetch_all(&mut *conn).await.map_err(storage_error)?;
        if rows.is_empty() { break; }
        let mut ids = Vec::with_capacity(rows.len());
        let mut entries = Vec::with_capacity(rows.len());
        for (id, text) in rows {
            let mut entry: serde_json::Map<String, serde_json::Value> = decode(&text)?;
            for field in ["route", "attemptDetails", "sensitiveHits", "privacyHits",
                          "downstreamRequestId", "upstreamRequestId", "clientEvidence"] {
                entry.remove(field);
            }
            ids.push(id);
            entries.push(super::encode(&entry)?);
        }
        deleted += sqlx::query(
            "UPDATE agent2api.requests r SET log_cleared = true, entry = cleaned.entry
             FROM unnest($1::bigint[], $2::text[]) AS cleaned(row_id, entry)
             WHERE r.row_id = cleaned.row_id",
        )
        .bind(ids)
        .bind(entries)
        .execute(&mut *conn).await.map_err(storage_error)?.rows_affected();
    }
    Ok(deleted)
}

async fn raw_counts(
    conn: &mut PgConnection,
    filter: &RequestQuery,
    delete: bool,
) -> Result<TrafficCounts, String> {
    let mut query = QueryBuilder::<Postgres>::new("WITH ");
    let filtered = filter.has_filters();
    if filtered {
        query.push("matching AS (SELECT id FROM agent2api.requests WHERE true");
        apply_filters(&mut query, filter);
        query.push("), ");
    }
    let select = if delete {
        " AS (DELETE FROM "
    } else {
        " AS (SELECT id FROM "
    };
    for (name, table) in [
        ("upstream", "agent2api.debug_traffic"),
        ("downstream", "agent2api.request_raw"),
    ] {
        query.push(name).push(select).push(table);
        if filtered {
            query.push(" WHERE id IN (SELECT id FROM matching)");
        }
        if delete {
            query.push(" RETURNING id");
        }
        query.push("), ");
    }
    query.push(
        "distinct_ids AS (SELECT id FROM upstream UNION SELECT id FROM downstream)
         SELECT (SELECT COUNT(*) FROM distinct_ids), (SELECT COUNT(*) FROM upstream),
                (SELECT COUNT(*) FROM downstream)",
    );
    let (requests, upstream, downstream) = query
        .build_query_as()
        .fetch_one(conn)
        .await
        .map_err(storage_error)?;
    Ok(TrafficCounts {
        requests,
        upstream,
        downstream,
    })
}

#[cfg(test)]
#[path = "queries_tests.rs"]
mod tests;
