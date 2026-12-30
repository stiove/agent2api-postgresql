use serde::{de::DeserializeOwned, Serialize};
use sqlx::{PgConnection, PgPool, Postgres, QueryBuilder, Transaction};

use super::request_ledgers::{insert_usage_ledgers, KeyLedgerEvent, LedgerOutcome};
use crate::server::request_stats::{
    fold_request_into_day, request_day_key, ApiKeyIdentity, DailyEntry, LimiterEvent, RequestEntry,
    RequestQuery, RetentionBounds, RunningProgress, DEFAULT_LIMIT, MAX_LIMIT,
};

mod local_direct;
mod model_recency;
mod panel_reads;
mod pricing;
mod queries;
mod retention;
mod usage_report;
pub use queries::{RequestClearPreview, RequestClearResult, RequestPage, RequestSummary};

const REQUEST_LOCK_ID: i64 = i64::from_be_bytes(*b"a2ireqst");
const CAPTURE_LOCK_ID: i64 = i64::from_be_bytes(*b"a2icaptu");
const STALE_ERROR: &str = "网关重启或流中断，请求未能完成";

pub struct RequestStatsRepository<'a> {
    pool: &'a PgPool,
}

#[derive(Debug)]
pub struct RequestRecord {
    pub row_id: i64,
    pub entry: RequestEntry,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RecordOutcome {
    Recorded { row_id: Option<i64> },
    AlreadyRecorded,
}

impl<'a> RequestStatsRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    /// Accept a normalized started entry and keep at most one active row per ID.
    pub async fn record_started(&self, entry: &RequestEntry) -> Result<Option<i64>, String> {
        let mut tx = begin_live_request(self.pool, &entry.id).await?;
        let row_id = record_started_in(&mut tx, entry).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(row_id)
    }

    pub(crate) async fn start_and_maintain(
        &self,
        entry: &RequestEntry,
        stale_before: i64,
        now: i64,
        bounds: Option<&RetentionBounds>,
    ) -> Result<(Vec<RequestEntry>, bool), String> {
        self.record_started(entry).await?;
        // A cleanup failure must not roll back a newly started request.
        let Some(bounds) = bounds else { return Ok((Vec::new(), false)) };
        let finished = self.finish_stale_with_retention(stale_before, now, None)
            .await.unwrap_or_else(|error| {
                eprintln!("[Stats] 清理已中断请求失败: {error}");
                Vec::new()
            });
        Ok((finished, self.maintain_history(bounds).await))
    }

    pub async fn update_running(
        &self,
        id: &str,
        progress: &RunningProgress,
    ) -> Result<bool, String> {
        if id.is_empty() {
            return Ok(false);
        }
        let mut tx = begin_live_request(self.pool, id).await?;
        let records = running_records(&mut tx, id).await?;
        let updated = !records.is_empty();
        for mut record in records {
            apply_progress(&mut record.entry, progress);
            write(&mut tx, record.row_id, &record.entry).await?;
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(updated)
    }

    /// Preserve the running row's cursor while completing it and folding the
    /// production result into its day in the same transaction.
    pub async fn record_terminal(
        &self,
        entry: &RequestEntry,
        log_enabled: bool,
    ) -> Result<RecordOutcome, String> {
        self.record_terminal_with_usage(entry, log_enabled, None, None)
            .await
            .map(|(outcome, _)| outcome)
    }

    /// Commit completion, daily statistics, and both quota ledgers together.
    /// An earlier completion suppresses another daily increment but can still
    /// receive usage from a delayed final response.
    pub(crate) async fn record_terminal_with_usage(
        &self,
        entry: &RequestEntry,
        log_enabled: bool,
        limiter: Option<&LimiterEvent<'_>>,
        key: Option<&KeyLedgerEvent<'_>>,
    ) -> Result<(RecordOutcome, LedgerOutcome), String> {
        self.record_terminal_with_retention(entry, log_enabled, limiter, key, None)
            .await
            .map(|(outcome, usage, _)| (outcome, usage))
    }

    pub(crate) async fn record_terminal_with_retention(
        &self,
        entry: &RequestEntry,
        log_enabled: bool,
        limiter: Option<&LimiterEvent<'_>>,
        key: Option<&KeyLedgerEvent<'_>>,
        retention: Option<(&RetentionBounds, bool)>,
    ) -> Result<(RecordOutcome, LedgerOutcome, bool), String> {
        if entry.status == 0 {
            return Err("Expected a terminal request status".to_owned());
        }
        let mut tx = begin_live_request(self.pool, &entry.id).await?;
        let outcome = record_terminal_in(&mut tx, entry, log_enabled).await?;
        let usage = insert_usage_ledgers(&mut tx, limiter, key).await?;
        tx.commit().await.map_err(storage_error)?;
        let trimmed = match (&outcome, retention) {
            (RecordOutcome::Recorded { .. }, Some((bounds, true))) => self.maintain_history(bounds).await,
            _ => false,
        };
        Ok((outcome, usage, trimmed))
    }

    pub async fn finalize_interrupted(
        &self,
        id: &str,
        error: &str,
        progress: &RunningProgress,
        finished_at: i64,
    ) -> Result<bool, String> {
        self.finalize_interrupted_with_retention(id, error, progress, finished_at, None)
            .await
            .map(|entries| !entries.is_empty())
    }

    pub(crate) async fn finalize_interrupted_with_retention(
        &self,
        id: &str,
        error: &str,
        progress: &RunningProgress,
        finished_at: i64,
        first_day: Option<&str>,
    ) -> Result<Vec<RequestEntry>, String> {
        let id = id.trim();
        if id.is_empty() {
            return Ok(Vec::new());
        }
        let mut tx = begin_live_request(self.pool, id).await?;
        let records = running_records(&mut tx, id).await?;
        let mut finished = Vec::with_capacity(records.len());
        for mut record in records {
            apply_progress(&mut record.entry, progress);
            finished.push(finish_interrupted(&mut tx, record, error, finished_at).await?);
        }
        if let Some(day) = first_day {
            retention::prune_daily(&mut tx, day).await?;
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(finished)
    }

    pub async fn finish_stale(&self, cutoff: i64, now: i64) -> Result<usize, String> {
        self.finish_stale_with_retention(cutoff, now, None)
            .await
            .map(|entries| entries.len())
    }

    pub(crate) async fn finish_stale_with_retention(
        &self,
        cutoff: i64,
        now: i64,
        first_day: Option<&str>,
    ) -> Result<Vec<RequestEntry>, String> {
        let mut tx = begin_request_transaction(self.pool).await?;
        let finished = finish_stale_in(&mut tx, cutoff, now).await?;
        if let Some(day) = first_day {
            retention::prune_daily(&mut tx, day).await?;
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(finished)
    }

    pub async fn load(&self, row_id: i64) -> Result<Option<RequestRecord>, String> {
        sqlx::query_as("SELECT row_id, entry::text FROM agent2api.requests WHERE row_id = $1 AND NOT log_cleared")
            .bind(row_id)
            .fetch_optional(self.pool)
            .await
            .map_err(storage_error)?
            .map(decode_record)
            .transpose()
    }

    pub async fn list(&self, filter: &RequestQuery) -> Result<Vec<RequestRecord>, String> {
        let mut conn = self.pool.acquire().await.map_err(storage_error)?;
        list_requests(&mut conn, filter).await
    }

    pub async fn daily(&self, date: &str) -> Result<Option<DailyEntry>, String> {
        sqlx::query_scalar::<_, String>(
            "SELECT entry::text FROM agent2api.request_daily WHERE date = $1",
        )
        .bind(date)
        .fetch_optional(self.pool)
        .await
        .map_err(storage_error)?
        .map(|value| decode(&value))
        .transpose()
    }
}

async fn record_started_in(
    conn: &mut PgConnection,
    entry: &RequestEntry,
) -> Result<Option<i64>, String> {
    if entry.id.is_empty() || entry.status != 0 {
        return Err("Expected a running request with a non-empty ID".to_owned());
    }
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM agent2api.requests WHERE id = $1)",
    )
    .bind(entry.id.as_bytes())
    .fetch_one(&mut *conn)
    .await
    .map_err(storage_error)?;
    if exists {
        return Ok(None);
    }
    let mut started = entry.clone();
    started.phase = "connecting".to_owned();
    started.phase_started_at = Some(started.ts);
    persist_request(conn, None, &started, false).await.map(Some)
}

async fn finish_stale_in(
    conn: &mut PgConnection,
    cutoff: i64,
    now: i64,
) -> Result<Vec<RequestEntry>, String> {
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT row_id, entry FROM agent2api.requests
         WHERE status = 0 AND ts < $1 ORDER BY row_id FOR UPDATE",
    )
    .bind(cutoff)
    .fetch_all(&mut *conn)
    .await
    .map_err(storage_error)?;
    let mut finished = Vec::with_capacity(rows.len());
    for row in rows {
        let mut record = decode_record(row)?;
        record.entry.attempts = 1;
        record.entry.attempt_details.clear();
        record.entry.sensitive_hits.clear();
        record.entry.privacy_hits.clear();
        finished.push(finish_interrupted(conn, record, STALE_ERROR, now).await?);
    }
    Ok(finished)
}

async fn record_terminal_in(
    conn: &mut PgConnection,
    entry: &RequestEntry,
    log_enabled: bool,
) -> Result<RecordOutcome, String> {
    let mut terminal = entry.clone();
    terminal.phase.clear();
    terminal.phase_started_at = None;
    let running = if entry.id.is_empty() {
        Vec::new()
    } else {
        running_records(conn, &entry.id).await?
    };
    let row_id = if let Some(first) = running.first() {
        for record in &running {
            write(conn, record.row_id, &terminal).await?;
        }
        Some(first.row_id)
    } else if log_enabled {
        let terminal_exists: bool = !entry.id.is_empty()
            && sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM agent2api.requests WHERE id = $1 AND status <> 0)",
            )
            .bind(entry.id.as_bytes())
            .fetch_one(&mut *conn)
            .await
            .map_err(storage_error)?;
        if terminal_exists {
            return Ok(RecordOutcome::AlreadyRecorded);
        }
        Some(persist_request(conn, None, &terminal, false).await?)
    } else {
        None
    };
    add_to_daily(conn, &terminal).await?;
    Ok(RecordOutcome::Recorded { row_id })
}

async fn list_requests(
    conn: &mut PgConnection,
    filter: &RequestQuery,
) -> Result<Vec<RequestRecord>, String> {
    let mut query =
        QueryBuilder::<Postgres>::new("SELECT row_id, entry FROM agent2api.requests WHERE true");
    apply_filters(&mut query, filter);
    let limit = filter.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT) as i64;
    let offset = i64::try_from(filter.offset).unwrap_or(i64::MAX);
    query
        .push(" ORDER BY ts DESC, row_id DESC LIMIT ")
        .push_bind(limit);
    query.push(" OFFSET ").push_bind(offset);
    query
        .build_query_as::<(i64, String)>()
        .fetch_all(conn)
        .await
        .map_err(storage_error)?
        .into_iter()
        .map(decode_record)
        .collect()
}

pub(super) async fn begin_write(pool: &PgPool) -> Result<Transaction<'_, Postgres>, String> {
    let mut tx = pool.begin().await.map_err(storage_error)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx).await.map_err(storage_error)?;
    sqlx::query("SET LOCAL lock_timeout = '5s'")
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
    Ok(tx)
}

// Bulk edits exclude live writes. A live write only serializes its own ID,
// including requests without a row yet. The two-int namespace is independent
// of the bigint locks used for maintenance and quota accounting.
async fn begin_live_request<'a>(pool: &'a PgPool, id: &str) -> Result<Transaction<'a, Postgres>, String> {
    let mut tx = begin_write(pool).await?;
    // Only retry a failed lock acquisition before any writes. Never replay a
    // transaction after a commit with an unknown outcome.
    if let Err(error) = lock_request_id(&mut tx, id).await {
        if error.as_database_error().and_then(|e| e.code()).as_deref() != Some("55P03") {
            return Err(storage_error(error));
        }
        tx.rollback().await.map_err(storage_error)?;
        tx = begin_write(pool).await?;
        lock_request_id(&mut tx, id).await.map_err(storage_error)?;
    }
    Ok(tx)
}

async fn lock_request_id(conn: &mut PgConnection, id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
        .bind(REQUEST_LOCK_ID)
        .execute(&mut *conn).await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext(encode($2::bytea, 'hex')))")
        .bind(i32::from_be_bytes(*b"a2id"))
        .bind(id.as_bytes())
        .execute(conn).await?;
    Ok(())
}

pub(super) async fn begin_request_transaction(
    pool: &PgPool,
) -> Result<Transaction<'_, Postgres>, String> {
    let mut tx = begin_write(pool).await?;
    lock_history(&mut tx).await?;
    Ok(tx)
}

async fn lock_history(conn: &mut PgConnection) -> Result<(), String> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(REQUEST_LOCK_ID)
        .execute(conn).await.map_err(storage_error)?;
    Ok(())
}

// Body uploads can span megabytes. Only cleanup needs to wait for them, and
// it must finish waiting before taking the request history lock.
pub(super) async fn begin_capture(pool: &PgPool) -> Result<Transaction<'_, Postgres>, String> {
    let mut tx = begin_write(pool).await?;
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
        .bind(CAPTURE_LOCK_ID)
        .execute(&mut *tx).await.map_err(storage_error)?;
    Ok(tx)
}

async fn begin_cleanup(pool: &PgPool) -> Result<Transaction<'_, Postgres>, String> {
    let mut tx = begin_write(pool).await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(CAPTURE_LOCK_ID)
        .execute(&mut *tx).await.map_err(storage_error)?;
    lock_history(&mut tx).await?;
    Ok(tx)
}

fn apply_filters<'a>(query: &mut QueryBuilder<'a, Postgres>, filter: &'a RequestQuery) {
    query.push(" AND NOT log_cleared");
    if let Some(ip) = filter.client_ip.as_deref().map(str::trim).filter(|ip| !ip.is_empty()) {
        let ip = if ip == "__unknown__" { "" } else { ip };
        query.push(" AND client_ip = ").push_bind(ip.as_bytes());
    }
    if let Some(model) = filter
        .model
        .as_deref()
        .filter(|value| !value.is_empty())
        .map(str::as_bytes)
    {
        query.push(" AND (model = ").push_bind(model);
        query
            .push(" OR upstream_model = ")
            .push_bind(model)
            .push(")");
    }
    if let Some(provider) = filter.provider.as_deref().filter(|value| !value.is_empty()) {
        query
            .push(" AND provider = ")
            .push_bind(provider.as_bytes());
    }
    if let Some(client) = filter.client.as_deref() {
        query.push(" AND client = ").push_bind(client.as_bytes());
    }
    if let Some(key) = filter
        .api_key
        .as_deref()
        .and_then(ApiKeyIdentity::from_filter)
    {
        query
            .push(" AND api_key_source = ")
            .push_bind(key.source.into_bytes());
        query
            .push(" AND api_key_id = ")
            .push_bind(key.id.into_bytes());
    }
    if filter.production_only {
        query.push(" AND NOT is_test");
    }
    if filter.completed_only {
        query.push(" AND status <> 0");
    }
    match filter
        .status
        .as_deref()
        .map(str::trim)
        .map(str::to_lowercase)
        .as_deref()
    {
        Some("ok") => query.push(" AND status >= 200 AND status < 300 AND NOT has_error"),
        Some("error") => {
            query.push(" AND status <> 0 AND (status < 200 OR status >= 300 OR has_error)")
        }
        Some("running") => query.push(" AND status = 0"),
        _ => query,
    };
    if let Some(start) = filter.start {
        query.push(" AND ts >= ").push_bind(start);
    }
    if let Some(end) = filter.end {
        query.push(" AND ts < ").push_bind(end);
    }
    let origin: Option<&[u8]> = match filter
        .origin
        .as_deref()
        .map(str::trim)
        .map(str::to_lowercase)
        .as_deref()
    {
        Some("gateway") => Some(b"gateway"),
        Some("local_direct" | "local-direct" | "localdirect") => Some(b"local_direct"),
        _ => None,
    };
    if let Some(origin) = origin {
        query.push(" AND origin = ").push_bind(origin);
    }
    match lower_filter(&filter.stream).as_deref() {
        Some("stream") => query.push(" AND is_stream = true"),
        Some("non_stream") => query.push(" AND is_stream = false"),
        _ => query,
    };
    match lower_filter(&filter.event).as_deref() {
        Some("retry") => query.push(" AND had_retry"),
        Some("sensitive") => query.push(" AND had_sensitive"),
        Some("privacy") => query.push(" AND had_privacy"),
        _ => query,
    };
}

fn lower_filter(filter: &Option<String>) -> Option<String> {
    filter
        .as_deref()
        .map(str::trim)
        .map(str::to_ascii_lowercase)
}

fn apply_progress(entry: &mut RequestEntry, progress: &RunningProgress) {
    use crate::server::core::upstream::usage::{clamp_request_id, normalize_protocol};

    entry.provider.clone_from(&progress.provider);
    entry.account_id.clone_from(&progress.account_id);
    entry.account_name.clone_from(&progress.account_name);
    entry.upstream_model.clone_from(&progress.upstream_model);
    entry
        .upstream_reasoning
        .clone_from(&progress.upstream_reasoning);
    entry.upstream_protocol = normalize_protocol(&progress.upstream_protocol);
    let downstream_request_id = clamp_request_id(&progress.downstream_request_id);
    if !downstream_request_id.is_empty() {
        entry.downstream_request_id = downstream_request_id;
    }
    entry.upstream_request_id = clamp_request_id(&progress.upstream_request_id);
    entry.attempts = progress.attempts;
    entry.first_response_ms = progress.first_response_ms;
    entry.attempt_details.clone_from(&progress.attempt_details);
    entry.sensitive_hits.clone_from(&progress.sensitive_hits);
    entry.privacy_hits.clone_from(&progress.privacy_hits);
    entry.phase.clone_from(&progress.phase);
    entry.phase_started_at = progress.phase_started_at;
    if let Some(route) = &progress.route {
        entry.route = route.clone();
    }
}

async fn finish_interrupted(
    conn: &mut PgConnection,
    mut record: RequestRecord,
    error: &str,
    now: i64,
) -> Result<RequestEntry, String> {
    let entry = &mut record.entry;
    entry.status = 408;
    entry.error = Some(error.to_owned());
    entry.duration_ms = now.saturating_sub(entry.ts).max(0);
    entry.attempts = entry.attempts.max(1);
    entry.phase.clear();
    entry.phase_started_at = None;
    write(conn, record.row_id, entry).await?;
    let mut usage = record.entry;
    usage.prompt_tokens = 0;
    usage.completion_tokens = 0;
    usage.total_tokens = 0;
    usage.cache_read_tokens = 0;
    usage.cache_creation_tokens = 0;
    usage.cache_creation_1h_tokens = 0;
    usage.credit = None;
    usage.cost_usd = None;
    add_to_daily(conn, &usage).await?;
    Ok(usage)
}

async fn add_to_daily(conn: &mut PgConnection, entry: &RequestEntry) -> Result<(), String> {
    if entry.is_test || entry.status == 0 {
        return Ok(());
    }
    let date = request_day_key(entry.ts);
    // Lock the day even for the first completion after midnight. Take the
    // lock in a separate statement so READ COMMITTED sees the winning insert.
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(i32::from_be_bytes(*b"a2dy"))
        .bind(&date)
        .execute(&mut *conn).await.map_err(storage_error)?;
    let stored = sqlx::query_scalar::<_, String>(
        "SELECT entry::text FROM agent2api.request_daily WHERE date = $1",
    )
    .bind(&date)
    .fetch_optional(&mut *conn)
    .await
    .map_err(storage_error)?;
    let mut day = match stored {
        Some(value) => decode(&value)?,
        None => DailyEntry::new(date),
    };
    fold_request_into_day(&mut day, entry);
    write_daily(conn, &day).await
}

async fn write_daily(conn: &mut PgConnection, day: &DailyEntry) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO agent2api.request_daily (date, entry) VALUES ($1, $2)
         ON CONFLICT (date) DO UPDATE SET entry = EXCLUDED.entry",
    )
    .bind(&day.date)
    .bind(encode(day)?)
    .execute(conn)
    .await
    .map_err(storage_error)?;
    Ok(())
}

async fn running_records(conn: &mut PgConnection, id: &str) -> Result<Vec<RequestRecord>, String> {
    let rows = sqlx::query_as(
        "SELECT row_id, entry::text FROM agent2api.requests
         WHERE id = $1 AND status = 0 ORDER BY row_id FOR UPDATE",
    )
    .bind(id.as_bytes())
    .fetch_all(conn)
    .await
    .map_err(storage_error)?;
    rows.into_iter().map(decode_record).collect()
}

#[derive(Serialize)]
pub(crate) struct RequestProjection<'a> {
    pub entry: String,
    pub id: &'a [u8],
    pub ts: i64,
    pub model: &'a [u8],
    pub upstream_model: &'a [u8],
    pub provider: &'a [u8],
    pub status: i64,
    pub has_error: bool,
    pub is_test: bool,
    pub origin: &'a [u8],
    pub client: &'a [u8],
    pub api_key_source: &'a [u8],
    pub api_key_id: &'a [u8],
    pub is_stream: Option<bool>,
    pub had_retry: bool,
    pub had_sensitive: bool,
    pub had_privacy: bool,
}

pub(crate) fn encode_request_projection(
    entry: &RequestEntry,
) -> Result<RequestProjection<'_>, String> {
    let is_stream = entry.is_stream.or_else(|| {
        let first_response = entry.first_response_ms?;
        (first_response > 0 && entry.duration_ms > first_response).then_some(true)
    });
    let had_retry = entry.attempts > 1
        || entry
            .attempt_details
            .iter()
            .any(|attempt| !attempt.retries.is_empty() || attempt.notice.is_some());
    Ok(RequestProjection {
        entry: encode(entry)?,
        id: entry.id.as_bytes(),
        ts: entry.ts,
        model: entry.model.as_bytes(),
        upstream_model: entry.upstream_model.as_bytes(),
        provider: entry.provider.as_bytes(),
        status: entry.status,
        has_error: entry.error.is_some(),
        is_test: entry.is_test,
        origin: entry.origin.as_bytes(),
        client: entry.source.client.as_bytes(),
        api_key_source: entry.source.api_key.source.as_bytes(),
        api_key_id: entry.source.api_key.id.as_bytes(),
        is_stream,
        had_retry,
        had_sensitive: !entry.sensitive_hits.is_empty(),
        had_privacy: !entry.privacy_hits.is_empty(),
    })
}

async fn persist_request(
    conn: &mut PgConnection,
    row_id: Option<i64>,
    entry: &RequestEntry,
    replace: bool,
) -> Result<i64, String> {
    let row = encode_request_projection(entry)?;
    // A live write without a cursor advances the identity sequence. Imports
    // supply explicit row IDs and advance the high-water mark after the load.
    sqlx::query_scalar(
        "INSERT INTO agent2api.requests (
            row_id, entry, id, ts, model, upstream_model, provider, status, has_error,
            is_test, origin, client, api_key_source, api_key_id, is_stream, had_retry,
            had_sensitive, had_privacy, client_ip
         ) VALUES (
            COALESCE($1, nextval(pg_get_serial_sequence('agent2api.requests', 'row_id'))),
            $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19
         )
         ON CONFLICT (row_id) DO UPDATE SET
            entry = EXCLUDED.entry, id = EXCLUDED.id, ts = EXCLUDED.ts, model = EXCLUDED.model,
            upstream_model = EXCLUDED.upstream_model, provider = EXCLUDED.provider,
            status = EXCLUDED.status, has_error = EXCLUDED.has_error, is_test = EXCLUDED.is_test,
            origin = EXCLUDED.origin, client = EXCLUDED.client, api_key_source = EXCLUDED.api_key_source,
            api_key_id = EXCLUDED.api_key_id, is_stream = EXCLUDED.is_stream,
            had_retry = EXCLUDED.had_retry, had_sensitive = EXCLUDED.had_sensitive,
            had_privacy = EXCLUDED.had_privacy, client_ip = EXCLUDED.client_ip
         WHERE $20
         RETURNING row_id",
    )
        .bind(row_id)
        .bind(row.entry)
        .bind(row.id)
        .bind(row.ts)
        .bind(row.model)
        .bind(row.upstream_model)
        .bind(row.provider)
        .bind(row.status)
        .bind(row.has_error)
        .bind(row.is_test)
        .bind(row.origin)
        .bind(row.client)
        .bind(row.api_key_source)
        .bind(row.api_key_id)
        .bind(row.is_stream)
        .bind(row.had_retry)
        .bind(row.had_sensitive)
        .bind(row.had_privacy)
        .bind(entry.source.client_ip.as_bytes())
        .bind(replace)
        .fetch_optional(conn)
        .await
        .map_err(storage_error)?
        .ok_or_else(|| "PostgreSQL request row ID already exists".to_owned())
}

async fn write(conn: &mut PgConnection, row_id: i64, entry: &RequestEntry) -> Result<(), String> {
    persist_request(conn, Some(row_id), entry, true).await?;
    Ok(())
}

pub(crate) async fn import_request_row(
    conn: &mut PgConnection,
    row_id: i64,
    entry: &RequestEntry,
) -> Result<(), String> {
    persist_request(conn, Some(row_id), entry, false).await?;
    Ok(())
}

pub(crate) async fn import_daily_row(
    conn: &mut PgConnection,
    day: &DailyEntry,
) -> Result<(), String> {
    sqlx::query("INSERT INTO agent2api.request_daily (date, entry) VALUES ($1, $2)")
        .bind(&day.date)
        .bind(encode(day)?)
        .execute(conn)
        .await
        .map_err(storage_error)?;
    Ok(())
}

fn encode(value: &impl Serialize) -> Result<String, String> {
    serde_json::to_string(value).map_err(|_| "Could not encode request statistics".to_owned())
}

fn decode<T: DeserializeOwned>(value: &str) -> Result<T, String> {
    serde_json::from_str(value).map_err(|_| "Invalid stored request statistics".to_owned())
}

fn decode_record((row_id, value): (i64, String)) -> Result<RequestRecord, String> {
    Ok(RequestRecord {
        row_id,
        entry: decode(&value)?,
    })
}

fn storage_error(error: sqlx::Error) -> String {
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => format!("PostgreSQL request statistics operation failed (SQLSTATE {code})"),
        None => "Could not read or write PostgreSQL request statistics".to_owned(),
    }
}

#[cfg(test)]
mod tests;
