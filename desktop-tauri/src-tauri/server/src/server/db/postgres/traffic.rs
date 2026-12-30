//! Upstream debug traffic and downstream request bodies. Capture decisions
//! stay at the caller. Writes share the capture lock with other uploads so
//! a concurrent history cleanup cannot reintroduce removed downstream rows.

use serde_json::Value;
use sqlx::{PgConnection, PgPool};

use super::request_stats::begin_capture;
#[cfg(test)]
use super::request_stats::begin_request_transaction;
use crate::server::core::debug_traffic::{TrafficEntry, MAX_ENTRIES};
use crate::server::request_stats::MAX_RAW_ROWS;

#[cfg(test)]
#[path = "traffic_tests.rs"]
mod tests;

pub struct TrafficRepository<'a> {
    pool: &'a PgPool,
    slots: &'a tokio::sync::Semaphore,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TrafficCounts {
    pub requests: i64,
    pub upstream: i64,
    pub downstream: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DownstreamBody {
    pub id: String,
    pub request_body: String,
    pub response_body: String,
    pub truncated: bool,
}

type UpstreamRow = (
    Vec<u8>,
    i64,
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
    Option<i64>,
    Option<Vec<u8>>,
    Option<Vec<u8>>,
    bool,
    Vec<u8>,
    Vec<u8>,
);

impl<'a> TrafficRepository<'a> {
    pub(super) fn new(pool: &'a PgPool, slots: &'a tokio::sync::Semaphore) -> Self {
        Self { pool, slots }
    }

    /// Save the latest upstream exchange, even if its request row has not
    /// been recorded. Keep the original sort position if its ID was reused.
    pub async fn record_upstream(&self, mut entry: TrafficEntry) -> Result<(), String> {
        let _slot = self.slots.acquire().await.map_err(|_| "调试报文写入已停止")?;
        entry.redact_for_storage();
        let headers = entry.request_headers.to_string();
        let body = entry.request_body.to_string();
        let response_headers = entry.response_headers.as_ref().map(Value::to_string);
        let capture_mode = if entry.capture_mode.trim().is_empty() {
            "all".to_owned()
        } else {
            entry.capture_mode.clone()
        };
        let error_attempts = serde_json::to_string(&entry.error_attempts)
            .map_err(|_| "Could not serialize PostgreSQL traffic error attempts".to_owned())?;
        let size = body_size(&[
            &entry.id,
            &entry.url,
            &entry.provider,
            &headers,
            &body,
            response_headers.as_deref().unwrap_or(""),
            entry.response_body.as_deref().unwrap_or(""),
            &capture_mode,
            &error_attempts,
        ])?;

        let mut tx = begin_capture(self.pool).await?;
        sqlx::query(
            "INSERT INTO agent2api.debug_traffic
                 (id, ts, url, provider, request_headers, request_body,
                  status, response_headers, response_body, truncated, size,
                  capture_mode, error_attempts)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
             ON CONFLICT (id) DO UPDATE SET
                 ts = EXCLUDED.ts, url = EXCLUDED.url, provider = EXCLUDED.provider,
                 request_headers = EXCLUDED.request_headers, request_body = EXCLUDED.request_body,
                 status = EXCLUDED.status, response_headers = EXCLUDED.response_headers,
                 response_body = EXCLUDED.response_body, truncated = EXCLUDED.truncated,
                 size = EXCLUDED.size, capture_mode = EXCLUDED.capture_mode,
                 error_attempts = EXCLUDED.error_attempts",
        )
        .bind(entry.id.as_bytes())
        .bind(entry.ts)
        .bind(entry.url.as_bytes())
        .bind(entry.provider.as_bytes())
        .bind(headers.as_bytes())
        .bind(body.as_bytes())
        .bind(entry.status.map(i64::from))
        .bind(response_headers.as_deref().map(str::as_bytes))
        .bind(entry.response_body.as_deref().map(str::as_bytes))
        .bind(entry.truncated)
        .bind(size)
        .bind(capture_mode.as_bytes())
        .bind(error_attempts.as_bytes())
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;

        tx.commit().await.map_err(storage_error)?;
        // Trim separately, after the upload releases its row lock. Concurrent
        // captures must not deadlock by trying to delete each other's rows.
        let mut tx = begin_capture(self.pool).await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(i64::from_be_bytes(*b"a2itrimu"))
            .execute(&mut *tx).await.map_err(storage_error)?;
        sqlx::query(
            "DELETE FROM agent2api.debug_traffic WHERE id IN (
                 SELECT id FROM agent2api.debug_traffic ORDER BY ts DESC, row_id DESC OFFSET $1
             )",
        )
        .bind(MAX_ENTRIES as i64)
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)
    }

    pub async fn upstream(&self, id: &str) -> Result<Option<TrafficEntry>, String> {
        let row = sqlx::query_as::<_, UpstreamRow>(
            "SELECT id, ts, url, provider, request_headers, request_body,
                    status, response_headers, response_body, truncated,
                    capture_mode, error_attempts
             FROM agent2api.debug_traffic WHERE id = $1",
        )
        .bind(id.as_bytes())
        .fetch_optional(self.pool)
        .await
        .map_err(storage_error)?;
        row.map(decode_upstream).transpose()
    }

    /// Returns the stored row count and logical payload size in bytes.
    pub async fn upstream_usage(&self) -> Result<(i64, i64), String> {
        sqlx::query_as(
            "SELECT COUNT(*), GREATEST(COALESCE(SUM(size), 0), 0)::bigint
             FROM agent2api.debug_traffic",
        )
        .fetch_one(self.pool)
        .await
        .map_err(storage_error)
    }

    /// Store a downstream body only while at least one request row still
    /// has this ID. Missing individual bodies use the existing empty-string
    /// representation, and a pair of empty bodies consumes no row.
    pub async fn record_downstream(
        &self,
        id: &str,
        ts: i64,
        request_body: Option<&str>,
        response_body: Option<&str>,
    ) -> Result<bool, String> {
        let id = id.trim();
        let request = request_body.unwrap_or("");
        let response = response_body.unwrap_or("");
        if id.is_empty() || (request.is_empty() && response.is_empty()) {
            return Ok(false);
        }
        let _slot = self.slots.acquire().await.map_err(|_| "调试报文写入已停止")?;
        let size = body_size(&[request, response])?;
        let mut tx = begin_capture(self.pool).await?;
        let inserted = sqlx::query(
            "INSERT INTO agent2api.request_raw (id, ts, request_body, response_body, size, truncated)
             SELECT $1, $2, $3, $4, $5, false
             WHERE EXISTS (SELECT 1 FROM agent2api.requests WHERE id = $1 AND NOT log_cleared)
             ON CONFLICT (id) DO UPDATE SET ts = EXCLUDED.ts,
                 request_body = EXCLUDED.request_body, response_body = EXCLUDED.response_body,
                 size = EXCLUDED.size, truncated = false",
        )
        .bind(id.as_bytes())
        .bind(ts)
        .bind(request.as_bytes())
        .bind(response.as_bytes())
        .bind(size)
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?
        .rows_affected() != 0;
        tx.commit().await.map_err(storage_error)?;
        Ok(inserted)
    }

    pub async fn downstream(&self, id: &str) -> Result<Option<DownstreamBody>, String> {
        let id = id.trim();
        if id.is_empty() {
            return Ok(None);
        }
        let row: Option<(Vec<u8>, Vec<u8>, Vec<u8>, bool)> = sqlx::query_as(
            "SELECT id, request_body, response_body, truncated
             FROM agent2api.request_raw WHERE id = $1",
        )
        .bind(id.as_bytes())
        .fetch_optional(self.pool)
        .await
        .map_err(storage_error)?;
        row.map(|(id, request_body, response_body, truncated)| -> Result<DownstreamBody, String> {
            Ok(DownstreamBody {
                id: decode_text(id)?,
                request_body: decode_text(request_body)?,
                response_body: decode_text(response_body)?,
                truncated,
            })
        })
        .transpose()
    }

    /// Both sides can store the same request ID. The combined count deduplicates it.
    pub async fn counts(&self) -> Result<TrafficCounts, String> {
        let (requests, upstream, downstream) = sqlx::query_as(
            "SELECT COUNT(DISTINCT id), COUNT(*) FILTER (WHERE is_upstream),
                    COUNT(*) FILTER (WHERE NOT is_upstream)
             FROM (SELECT id, true AS is_upstream FROM agent2api.debug_traffic
                   UNION ALL SELECT id, false FROM agent2api.request_raw) AS raw",
        )
        .fetch_one(self.pool)
        .await
        .map_err(storage_error)?;
        Ok(TrafficCounts { requests, upstream, downstream })
    }

    /// Trim at the maintenance interval, separately from capturing a body.
    pub async fn prune_downstream(&self) -> Result<u64, String> {
        let mut tx = begin_capture(self.pool).await?;
        let removed = Self::prune_downstream_in(&mut tx).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(removed)
    }

    /// The caller holds the shared capture lock for this transaction.
    pub(super) async fn prune_downstream_in(conn: &mut PgConnection) -> Result<u64, String> {
        sqlx::query(
            "DELETE FROM agent2api.request_raw WHERE id IN (
                 SELECT id FROM agent2api.request_raw ORDER BY ts DESC, row_id DESC OFFSET $1
             )",
        )
        .bind(MAX_RAW_ROWS as i64)
        .execute(conn)
        .await
        .map(|result| result.rows_affected())
        .map_err(storage_error)
    }
}

fn decode_upstream(row: UpstreamRow) -> Result<TrafficEntry, String> {
    let (
        id,
        ts,
        url,
        provider,
        request_headers,
        request_body,
        status,
        response_headers,
        response_body,
        truncated,
        capture_mode,
        error_attempts,
    ) = row;
    let capture_mode = decode_text(capture_mode)?;
    let capture_mode = if capture_mode.trim().is_empty() { "all".to_owned() } else { capture_mode };
    Ok(TrafficEntry {
        id: decode_text(id)?,
        ts,
        url: decode_text(url)?,
        provider: decode_text(provider)?,
        request_headers: serde_json::from_slice(&request_headers).unwrap_or(Value::Null),
        request_body: serde_json::from_slice(&request_body).unwrap_or(Value::Null),
        status: status.and_then(|status| u16::try_from(status).ok()),
        response_headers: response_headers
            .and_then(|headers| serde_json::from_slice(&headers).ok()),
        response_body: response_body.map(decode_text).transpose()?,
        truncated,
        capture_mode,
        error_attempts: serde_json::from_slice(&error_attempts).unwrap_or_default(),
    })
}

fn body_size(parts: &[&str]) -> Result<i64, String> {
    parts.iter().try_fold(0_i64, |size, part| {
        i64::try_from(part.len())
            .ok()
            .and_then(|part_size| size.checked_add(part_size))
            .ok_or_else(|| "PostgreSQL traffic payload exceeds the size limit".to_owned())
    })
}

fn decode_text(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes).map_err(|_| "Invalid UTF-8 in PostgreSQL traffic record".to_owned())
}

fn storage_error(error: sqlx::Error) -> String {
    // Driver messages may contain request data or credentials.
    match error.as_database_error().and_then(|error| error.code()) {
        Some(code) => format!("PostgreSQL traffic operation failed (SQLSTATE {code})"),
        None => "PostgreSQL traffic operation failed".to_owned(),
    }
}
