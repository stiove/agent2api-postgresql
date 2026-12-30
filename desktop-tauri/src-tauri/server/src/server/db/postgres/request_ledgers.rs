use std::borrow::Cow;
use std::collections::HashMap;

use futures::TryStreamExt;
use serde::Deserialize;
use sqlx::{PgConnection, PgPool};

use super::request_stats::begin_write;
#[cfg(test)]
use super::request_stats::begin_request_transaction;
use crate::server::core::key_usage::{KeyUsageSnapshot, PeriodBounds, WindowTotals};
use crate::server::core::limiter::TokenFact;
use crate::server::request_stats::LimiterEvent;

#[cfg(test)]
#[path = "request_ledgers_tests.rs"]
mod tests;

pub(crate) struct RequestLedgerRepository<'a> {
    pool: &'a PgPool,
}

pub(crate) struct KeyLedgerEvent<'a> {
    pub request_id: &'a str,
    pub key_id: &'a str,
    pub ts: i64,
    pub tokens: i64,
    pub requests: i64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct LedgerOutcome {
    pub limiter_row_id: Option<i64>,
    pub key_row_id: Option<i64>,
}

pub(crate) struct LimiterReadWindow<'a> {
    pub account_id: &'a str,
    pub start: i64,
    pub end: i64,
    pub channel: &'a str,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct LimiterLedgerEvent {
    pub ts: i64,
    pub model: String,
    pub tokens: i64,
    pub requests: i64,
}

pub(crate) struct LimiterLedgerSnapshot {
    pub watermark: i64,
    /// Each entry holds the events for the input window at the same index.
    pub events: Vec<Vec<LimiterLedgerEvent>>,
}

impl<'a> RequestLedgerRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    /// Keep quota usage after a failure in request-detail or daily storage.
    pub(crate) async fn persist(
        &self,
        limiter: Option<&LimiterEvent<'_>>,
        key: Option<&KeyLedgerEvent<'_>>,
    ) -> Result<LedgerOutcome, String> {
        let mut tx = begin_write(self.pool).await?;
        let outcome = insert_usage_ledgers(&mut tx, limiter, key).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(outcome)
    }

    pub(crate) async fn key_snapshot(
        &self,
        key_id: &str,
        bounds: PeriodBounds,
    ) -> Result<KeyUsageSnapshot, String> {
        let mut values = self.key_totals(Some(key_id), bounds).await?;
        Ok(values
            .remove(key_id)
            .unwrap_or_else(|| KeyUsageSnapshot::empty(bounds)))
    }

    pub(crate) async fn key_snapshots(
        &self,
        bounds: PeriodBounds,
    ) -> Result<HashMap<String, KeyUsageSnapshot>, String> {
        self.key_totals(None, bounds).await
    }

    async fn key_totals(
        &self,
        key_id: Option<&str>,
        bounds: PeriodBounds,
    ) -> Result<HashMap<String, KeyUsageSnapshot>, String> {
        let selection = if key_id.is_some() {
            "WHERE key_id = $7"
        } else {
            ""
        };
        let sql = format!(
            "SELECT key_id,
                    COALESCE(SUM(tokens) FILTER (WHERE ts >= $1 AND ts < $2), 0)::bigint,
                    COALESCE(SUM(requests) FILTER (WHERE ts >= $1 AND ts < $2), 0)::bigint,
                    COALESCE(SUM(tokens) FILTER (WHERE ts >= $3 AND ts < $4), 0)::bigint,
                    COALESCE(SUM(requests) FILTER (WHERE ts >= $3 AND ts < $4), 0)::bigint,
                    COALESCE(SUM(tokens) FILTER (WHERE ts >= $5 AND ts < $6), 0)::bigint,
                    COALESCE(SUM(requests) FILTER (WHERE ts >= $5 AND ts < $6), 0)::bigint,
                    SUM(tokens)::bigint, SUM(requests)::bigint
             FROM agent2api.api_key_usage_events
             {selection}
             GROUP BY key_id",
        );
        let mut query = sqlx::query_as::<_, KeyTotalsRow>(&sql)
            .bind(bounds.day_start)
            .bind(bounds.day_end)
            .bind(bounds.week_start)
            .bind(bounds.week_end)
            .bind(bounds.month_start)
            .bind(bounds.month_end);
        if let Some(key_id) = key_id {
            query = query.bind(key_id.as_bytes());
        }
        let rows = query.fetch_all(self.pool).await.map_err(storage_error)?;
        rows.into_iter()
            .map(|row| decode_key_totals(bounds, row))
            .collect()
    }

    pub(crate) async fn clear_key(&self, key_id: &str) -> Result<(), String> {
        if key_id.is_empty() {
            return Ok(());
        }
        let mut tx = begin_write(self.pool).await?;
        lock_ledgers(&mut tx).await?;
        sqlx::query("DELETE FROM agent2api.api_key_usage_events WHERE key_id = $1")
            .bind(key_id.as_bytes())
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)
    }

    /// Legacy Token windows use retained request details, including entries
    /// outside the independent limiter ledger's accounting rules.
    pub(crate) async fn legacy_token_facts(
        &self,
        mut windows: Vec<(i64, i64)>,
    ) -> Result<HashMap<(String, i64), TokenFact>, String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct StoredUsage {
            #[serde(default)]
            account_id: String,
            #[serde(default)]
            total_tokens: i64,
        }

        let mut facts = HashMap::new();
        windows.sort_unstable_by_key(|(_, start)| std::cmp::Reverse(*start));
        let Some(&(_, earliest)) = windows.last() else {
            return Ok(facts);
        };
        let mut windows = windows.into_iter().peekable();
        let query = sqlx::query_as::<_, (i64, String)>(
            "SELECT ts, entry FROM agent2api.requests WHERE ts >= $1 ORDER BY ts DESC",
        )
        .bind(earliest);
        let mut rows = query.fetch(self.pool);
        let mut totals: HashMap<String, i64> = HashMap::new();
        // Emit each window only after reading every included request. A
        // single statement also gives all windows a coherent read snapshot.
        while let Some((ts, encoded)) = rows.try_next().await.map_err(storage_error)? {
            while let Some(&(kind, start)) = windows.peek().filter(|(_, start)| *start > ts) {
                add_legacy_window(&mut facts, &totals, kind, start);
                windows.next();
            }
            let row: StoredUsage = serde_json::from_str(&encoded)
                .map_err(|_| "Invalid stored PostgreSQL request usage".to_owned())?;
            if !row.account_id.is_empty() {
                let total = totals.entry(row.account_id).or_default();
                *total = total.saturating_add(row.total_tokens);
            }
        }
        for (kind, start) in windows {
            add_legacy_window(&mut facts, &totals, kind, start);
        }
        Ok(facts)
    }

    /// A single read snapshot pairs the watermark with the rows counted from
    /// it. Committed inserts are applied to the cache after this snapshot.
    pub(crate) async fn limiter_snapshot(
        &self,
        windows: &[LimiterReadWindow<'_>],
    ) -> Result<LimiterLedgerSnapshot, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        let watermark = sqlx::query_scalar(
            "SELECT COALESCE(MAX(row_id), 0) FROM agent2api.account_limiter_events",
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(storage_error)?;
        let account_ids: Vec<Vec<u8>> = windows
            .iter()
            .map(|window| window.account_id.as_bytes().to_vec())
            .collect();
        let starts: Vec<i64> = windows.iter().map(|window| window.start).collect();
        let ends: Vec<i64> = windows.iter().map(|window| window.end).collect();
        let channels: Vec<Vec<u8>> = windows
            .iter()
            .map(|window| window.channel.as_bytes().to_vec())
            .collect();
        let rows: Vec<(i64, i64, Vec<u8>, i64, i64)> = sqlx::query_as(
            "SELECT wanted.ordinality, events.ts, events.model, events.tokens, events.requests
             FROM UNNEST($1::bytea[], $2::bigint[], $3::bigint[], $4::bytea[]) WITH ORDINALITY
                  AS wanted(account_id, start_at, end_before, channel, ordinality)
             JOIN agent2api.account_limiter_events AS events ON events.account_id = wanted.account_id
                  AND events.ts >= wanted.start_at AND (wanted.end_before = 0 OR events.ts < wanted.end_before)
                  AND (wanted.channel = ''::bytea OR events.channel = wanted.channel)
             ORDER BY wanted.ordinality, events.ts, events.row_id",
        )
        .bind(&account_ids)
        .bind(&starts)
        .bind(&ends)
        .bind(&channels)
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)?;

        let mut events: Vec<Vec<LimiterLedgerEvent>> = windows.iter().map(|_| Vec::new()).collect();
        for (ordinality, ts, model, tokens, requests) in rows {
            let index = usize::try_from(ordinality - 1)
                .map_err(|_| "Invalid PostgreSQL limiter window index".to_owned())?;
            let window = events
                .get_mut(index)
                .ok_or_else(|| "Invalid PostgreSQL limiter window index".to_owned())?;
            window.push(LimiterLedgerEvent {
                ts,
                model: decode_bytes(model)?,
                tokens,
                requests,
            });
        }
        Ok(LimiterLedgerSnapshot { watermark, events })
    }
}

fn add_legacy_window(
    facts: &mut HashMap<(String, i64), TokenFact>,
    totals: &HashMap<String, i64>,
    kind: i64,
    start: i64,
) {
    for (account, &used) in totals {
        facts.insert((account.clone(), kind), TokenFact { window_start: start, used });
    }
}

// Keep sequence allocation in commit order for the limiter watermark. Acquire
// this lock last, independent of request history, including during fallback.
async fn lock_ledgers(conn: &mut PgConnection) -> Result<(), String> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(i64::from_be_bytes(*b"a2ledger"))
        .execute(conn).await.map_err(storage_error)?;
    Ok(())
}

/// An earlier completion can still receive previously unrecorded usage.
pub(super) async fn insert_usage_ledgers(
    conn: &mut PgConnection,
    limiter: Option<&LimiterEvent<'_>>,
    key: Option<&KeyLedgerEvent<'_>>,
) -> Result<LedgerOutcome, String> {
    if limiter.is_none() && key.is_none() {
        return Ok(LedgerOutcome::default());
    }
    lock_ledgers(conn).await?;
    let limiter_row_id = match limiter {
        Some(event) => insert_limiter_event(conn, event).await?,
        None => None,
    };
    let key_row_id = match key {
        Some(event) => insert_key_event(conn, event).await?,
        None => None,
    };
    Ok(LedgerOutcome {
        limiter_row_id,
        key_row_id,
    })
}

async fn insert_limiter_event(
    conn: &mut PgConnection,
    event: &LimiterEvent<'_>,
) -> Result<Option<i64>, String> {
    if event.account.is_empty() {
        return Ok(None);
    }
    let id = if event.request.is_empty() {
        Cow::Owned(format!(
            "{}:{}:{}",
            event.account, event.started_at, event.model
        ))
    } else {
        Cow::Borrowed(event.request)
    };
    sqlx::query_scalar(
        "INSERT INTO agent2api.account_limiter_events (id, account_id, model, channel, ts, tokens, requests)
         VALUES ($1, $2, $3, $4, $5, $6, 1)
         ON CONFLICT (id) DO NOTHING RETURNING row_id",
    )
    .bind(id.as_bytes())
    .bind(event.account.as_bytes())
    .bind(event.model.as_bytes())
    .bind(event.channel.as_bytes())
    .bind(event.started_at)
    .bind(event.tokens.max(0))
    .fetch_optional(conn)
    .await
    .map_err(storage_error)
}

async fn insert_key_event(
    conn: &mut PgConnection,
    event: &KeyLedgerEvent<'_>,
) -> Result<Option<i64>, String> {
    if event.key_id.is_empty() {
        return Ok(None);
    }
    let id = if event.request_id.is_empty() {
        Cow::Owned(format!("{}:{}:{}", event.key_id, event.ts, event.tokens))
    } else {
        Cow::Borrowed(event.request_id)
    };
    sqlx::query_scalar(
        "INSERT INTO agent2api.api_key_usage_events (id, key_id, ts, tokens, requests)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (id) DO NOTHING RETURNING row_id",
    )
    .bind(id.as_bytes())
    .bind(event.key_id.as_bytes())
    .bind(event.ts)
    .bind(event.tokens.max(0))
    .bind(event.requests.max(0))
    .fetch_optional(conn)
    .await
    .map_err(storage_error)
}

type KeyTotalsRow = (Vec<u8>, i64, i64, i64, i64, i64, i64, i64, i64);

fn decode_key_totals(
    bounds: PeriodBounds,
    row: KeyTotalsRow,
) -> Result<(String, KeyUsageSnapshot), String> {
    let (
        key_id,
        daily_tokens,
        daily_requests,
        weekly_tokens,
        weekly_requests,
        monthly_tokens,
        monthly_requests,
        total_tokens,
        total_requests,
    ) = row;
    let snapshot = KeyUsageSnapshot {
        bounds,
        daily: WindowTotals {
            tokens: daily_tokens,
            requests: daily_requests,
        },
        weekly: WindowTotals {
            tokens: weekly_tokens,
            requests: weekly_requests,
        },
        monthly: WindowTotals {
            tokens: monthly_tokens,
            requests: monthly_requests,
        },
        total: WindowTotals {
            tokens: total_tokens,
            requests: total_requests,
        },
    };
    Ok((decode_bytes(key_id)?, snapshot))
}

fn decode_bytes(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes).map_err(|_| "Invalid stored PostgreSQL request ledger text".to_owned())
}

fn storage_error(error: sqlx::Error) -> String {
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => format!("PostgreSQL request ledger operation failed (SQLSTATE {code})"),
        None => "Could not read or write PostgreSQL request ledger".to_owned(),
    }
}
