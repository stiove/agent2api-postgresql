use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::NaiveDate;
use futures::TryStreamExt;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    begin_request_transaction, decode, queries::begin_request_read, storage_error, write_daily,
    PgConnection, RequestStatsRepository,
};
use crate::server::request_stats::{
    client_label, fold_request_into_day, key_label, merge_recovered_sources, request_date_bounds,
    request_day_key, ApiKeyIdentity, DailyEntry, RecoveredDay, RequestEntry, RequestSource, SummaryRow,
};

#[cfg(test)]
#[path = "usage_report_tests.rs"]
mod tests;

pub(crate) struct UsageSnapshot {
    pub daily: BTreeMap<String, DailyEntry>,
    pub cache_totals: Vec<(i64, i64)>,
    pub trend: Vec<SummaryRow>,
    pub has_local_direct: bool,
}

// Use a narrow Serde projection of persisted JSON text. PostgreSQL JSON
// operators can reject embedded NUL characters permitted by imported data.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct UsageFields {
    total_tokens: i64,
    cache_read_tokens: i64,
    prompt_tokens: i64,
    completion_tokens: i64,
    cost_usd: Option<f64>,
    origin: String,
    is_stream: Option<bool>,
    decode_tokens: Option<i64>,
    decode_ms: Option<i64>,
    decode_status: String,
    duration_ms: i64,
    first_response_ms: Option<i64>,
}

impl RequestStatsRepository<'_> {
    pub(crate) async fn backfill_sources(&self, version: i64) -> Result<(), String> {
        let dates = sqlx::query_scalar::<_, String>(
            "SELECT date FROM agent2api.request_daily ORDER BY date DESC",
        )
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)?;
        for key in dates {
            let Some(day) = self.daily(&key).await? else { continue };
            if day.source_stats_version >= version {
                continue;
            }
            let Ok(date) = NaiveDate::parse_from_str(&key, "%Y-%m-%d") else { continue };
            let Some((start, end)) = request_date_bounds(date, date) else { continue };
            // Scan a day without holding the request writer lock, then merge into
            // the latest totals. A concurrent reset must never recreate a day.
            let mut recovered = RecoveredDay::new(key.clone());
            {
                let mut rows = sqlx::query_scalar::<_, String>(
                    "SELECT entry FROM agent2api.requests
                     WHERE ts >= $1 AND ts < $2 AND status <> 0 AND NOT is_test AND NOT stats_cleared
                     ORDER BY ts, row_id",
                )
                .bind(start)
                .bind(end)
                .fetch(self.pool);
                while let Some(text) = rows.try_next().await.map_err(storage_error)? {
                    recovered.record(&decode::<RequestEntry>(&text)?);
                }
            }
            let mut tx = begin_request_transaction(self.pool).await?;
            let current = sqlx::query_scalar::<_, String>(
                "SELECT entry FROM agent2api.request_daily WHERE date = $1 FOR UPDATE",
            )
            .bind(&key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?;
            if let Some(text) = current {
                let mut day: DailyEntry = decode(&text)?;
                if day.source_stats_version < version {
                    merge_recovered_sources(&mut day, Some(&recovered));
                    write_daily(&mut tx, &day).await?;
                }
            }
            tx.commit().await.map_err(storage_error)?;
        }
        Ok(())
    }

    pub(crate) async fn daily_for_source(
        &self,
        origin: Option<&str>,
        dates: Option<(&str, &str)>,
    ) -> Result<BTreeMap<String, DailyEntry>, String> {
        let mut tx = begin_request_read(self.pool).await?;
        let (daily, _) = load_daily(&mut tx, origin, dates).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(daily)
    }

    pub(crate) async fn usage_snapshot(
        &self,
        now: i64,
        trend_from: i64,
        windows: &[i64],
        origin: Option<&str>,
    ) -> Result<UsageSnapshot, String> {
        let mut tx = begin_request_read(self.pool).await?;
        let (daily, has_local_direct) = load_daily(&mut tx, origin, None).await?;
        let mut trend = Vec::new();
        let mut cache_totals = vec![(0_i64, 0_i64); windows.len()];
        {
            let earliest = now.saturating_sub(windows.iter().copied().max().unwrap_or(0));
            type WindowRow = (i64, Vec<u8>, Vec<u8>, i64, bool, String);
            let mut rows = sqlx::query_as::<_, WindowRow>(
                "SELECT ts, model, upstream_model, status, has_error, entry
                 FROM agent2api.requests WHERE ts BETWEEN $1 AND $2 AND NOT is_test AND NOT stats_cleared
                   AND ($3::bytea IS NULL OR origin = $3)",
            )
            .bind(earliest.min(trend_from))
            .bind(now)
            .bind(origin.map(str::as_bytes))
            .fetch(&mut *tx);
            while let Some((ts, model, upstream, status, failed, entry)) =
                rows.try_next().await.map_err(storage_error)?
            {
                let usage: UsageFields = decode(&entry)?;
                for (window, (hits, input)) in windows.iter().zip(&mut cache_totals) {
                    if ts >= now.saturating_sub(*window) {
                        *hits = hits.saturating_add(usage.cache_read_tokens);
                        *input = input.saturating_add(usage.prompt_tokens);
                    }
                }
                if ts >= trend_from && status != 0 {
                    trend.push(SummaryRow {
                        ts,
                        model: text(model)?,
                        upstream_model: text(upstream)?,
                        total_tokens: usage.total_tokens,
                        cache_read_tokens: usage.cache_read_tokens,
                        prompt_tokens: usage.prompt_tokens,
                        completion_tokens: usage.completion_tokens,
                        successful: (200..300).contains(&status) && !failed,
                        origin: usage.origin,
                        is_stream: usage.is_stream,
                        decode_tokens: usage.decode_tokens,
                        decode_ms: usage.decode_ms,
                        decode_status: usage.decode_status,
                        duration_ms: usage.duration_ms,
                        first_response_ms: usage.first_response_ms,
                    });
                }
            }
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(UsageSnapshot { daily, cache_totals, trend, has_local_direct })
    }

    pub(crate) async fn heatmap_buckets(
        &self,
        from: i64,
        to: i64,
        slots: i64,
        origin: Option<&str>,
    ) -> Result<Vec<(i64, i64, i64, f64)>, String> {
        let span = (to - from).max(1);
        let slots = slots.max(1);
        let mut buckets = BTreeMap::new();
        let mut rows = sqlx::query_as::<_, (i64, String)>(
            "SELECT ((ts - $1::bigint) * $3::bigint) / $4::bigint, entry
             FROM agent2api.requests
             WHERE ts >= $1 AND ts < $2 AND status <> 0 AND NOT is_test AND NOT stats_cleared
               AND ($5::bytea IS NULL OR origin = $5)",
        )
        .bind(from)
        .bind(to)
        .bind(slots)
        .bind(span)
        .bind(origin.map(str::as_bytes))
        .fetch(self.pool);
        while let Some((index, entry)) = rows.try_next().await.map_err(storage_error)? {
            let usage: UsageFields = decode(&entry)?;
            let bucket = buckets.entry(index.clamp(0, slots - 1)).or_insert((0_i64, 0_i64, 0_f64));
            bucket.0 = bucket.0.saturating_add(1);
            bucket.1 = bucket.1.saturating_add(usage.total_tokens);
            bucket.2 += usage.cost_usd.filter(|cost| *cost > 0.0).unwrap_or(0.0);
        }
        Ok(buckets
            .into_iter()
            .map(|(index, (requests, tokens, cost))| (index, requests, tokens, cost))
            .collect())
    }

    pub(crate) async fn account_providers(
        &self,
        ids: &[String],
    ) -> Result<HashMap<String, String>, String> {
        let mut tx = begin_request_read(self.pool).await?;
        let utf8_ids: Vec<String> = ids.iter().filter(|id| !id.contains('\0')).cloned().collect();
        let accounts: Vec<(String, String)> =
            sqlx::query_as("SELECT id, provider FROM agent2api.accounts WHERE id = ANY($1)")
                .bind(utf8_ids)
                .fetch_all(&mut *tx)
                .await
                .map_err(storage_error)?;
        let mut providers: HashMap<String, String> = accounts.into_iter()
            .filter_map(|(id, provider)| {
                let trimmed = provider.trim();
                (!trimmed.is_empty() && trimmed != "local-direct")
                    .then(|| (id, trimmed.to_string()))
            })
            .collect();
        let mut missing: HashSet<&str> = ids.iter().map(String::as_str)
            .filter(|id| !id.is_empty() && !providers.contains_key(*id))
            .collect();
        if !missing.is_empty() {
            #[derive(Deserialize)]
            struct AccountField {
                #[serde(rename = "accountId", default)]
                account_id: String,
            }

            let mut rows = sqlx::query_as::<_, (Vec<u8>, String)>(
                "SELECT provider, entry FROM agent2api.requests
                 WHERE NOT stats_cleared AND provider NOT IN (''::bytea, 'local-direct'::bytea)
                 ORDER BY ts DESC, row_id DESC",
            )
            .fetch(&mut *tx);
            while let Some((provider, entry)) = rows.try_next().await.map_err(storage_error)? {
                let account: AccountField = decode(&entry)?;
                if missing.remove(account.account_id.as_str()) {
                    providers.insert(account.account_id, text(provider)?);
                    if missing.is_empty() {
                        break;
                    }
                }
            }
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(providers)
    }

    pub(crate) async fn filter_options(
        &self,
        limit: usize,
    ) -> Result<(Vec<String>, Vec<String>, Vec<Value>, Vec<Value>), String> {
        let mut tx = begin_request_read(self.pool).await?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let models = labels(
            &mut tx,
            "SELECT model FROM (
                SELECT model FROM agent2api.requests WHERE NOT log_cleared AND model <> ''::bytea
                UNION ALL
                SELECT upstream_model FROM agent2api.requests WHERE NOT log_cleared AND upstream_model <> ''::bytea
             ) names GROUP BY model ORDER BY COUNT(*) DESC, model ASC LIMIT $1",
            limit,
        ).await?;
        let providers = labels(
            &mut tx,
            "SELECT provider FROM agent2api.requests WHERE NOT log_cleared AND provider <> ''::bytea
             GROUP BY provider ORDER BY COUNT(*) DESC, provider ASC LIMIT $1",
            limit,
        ).await?;
        let clients: Vec<(Vec<u8>, String)> = sqlx::query_as(
            "SELECT grouped.client, r.entry FROM (
                SELECT client, MAX(row_id) AS latest, COUNT(*) AS n FROM agent2api.requests WHERE NOT log_cleared
                GROUP BY client ORDER BY n DESC, client ASC LIMIT $1
             ) grouped JOIN agent2api.requests r ON r.row_id = grouped.latest
             ORDER BY grouped.n DESC, grouped.client ASC",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?;
        let mut clients = clients.into_iter().filter(|(client, _)| !client.is_empty())
            .map(|(client, entry)| {
                let client = text(client)?;
                let source: RequestSource = decode(&entry)?;
                let recorded = source.recorded_client_name();
                let label = if recorded.is_empty() { client_label(&client) } else { recorded };
                Ok(json!({
                    "value": client,
                    "label": crate::server::core::client::display_name(&client, label),
                }))
            }).collect::<Result<Vec<_>, String>>()?;
        clients.push(json!({ "value": "", "label": "未记录客户端" }));
        let identities: Vec<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT api_key_source, api_key_id FROM agent2api.requests WHERE NOT log_cleared
             GROUP BY api_key_source, api_key_id
             ORDER BY COUNT(*) DESC, api_key_source ASC, api_key_id ASC LIMIT $1",
        )
        .bind(limit)
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?;
        let mut keys = Vec::with_capacity(identities.len());
        for (source, id) in identities {
            let mut identity = ApiKeyIdentity { id: text(id)?, source: text(source)?, name: String::new() };
            if identity.source == "key" {
                let mut entries = sqlx::query_scalar::<_, String>(
                    "SELECT entry FROM agent2api.requests WHERE NOT log_cleared AND api_key_source=$1 AND api_key_id=$2
                     ORDER BY ts DESC, row_id DESC",
                )
                .bind(identity.source.as_bytes())
                .bind(identity.id.as_bytes())
                .fetch(&mut *tx);
                while let Some(entry) = entries.try_next().await.map_err(storage_error)? {
                    let source: RequestSource = decode(&entry)?;
                    if !source.api_key.name.is_empty() {
                        identity.name = source.api_key.name;
                        break;
                    }
                }
            }
            keys.push(json!({ "value": identity.filter_value(), "label": key_label(&identity) }));
        }
        tx.commit().await.map_err(storage_error)?;
        Ok((models, providers, clients, keys))
    }
}

async fn load_daily(
    conn: &mut PgConnection,
    origin: Option<&str>,
    dates: Option<(&str, &str)>,
) -> Result<(BTreeMap<String, DailyEntry>, bool), String> {
    let has_local_direct: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM agent2api.requests WHERE origin = 'local_direct'::bytea AND NOT stats_cleared)",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(storage_error)?;
    let daily = match origin {
        Some(origin) if has_local_direct => daily_for_origin(conn, origin, dates).await?,
        Some("local_direct") => BTreeMap::new(),
        _ => {
            let rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT date, entry FROM agent2api.request_daily
                 WHERE ($1::text IS NULL OR date >= $1) AND ($2::text IS NULL OR date <= $2)
                 ORDER BY date",
            )
            .bind(dates.map(|(start, _)| start))
            .bind(dates.map(|(_, end)| end))
            .fetch_all(&mut *conn)
            .await
            .map_err(storage_error)?;
            rows.into_iter()
                .map(|(date, entry)| Ok((date, decode(&entry)?)))
                .collect::<Result<_, String>>()?
        }
    };
    Ok((daily, has_local_direct))
}

async fn daily_for_origin(
    conn: &mut PgConnection,
    origin: &str,
    dates: Option<(&str, &str)>,
) -> Result<BTreeMap<String, DailyEntry>, String> {
    let bounds = dates.and_then(|(start, end)| {
        let start = NaiveDate::parse_from_str(start, "%Y-%m-%d").ok()?;
        let end = NaiveDate::parse_from_str(end, "%Y-%m-%d").ok()?;
        request_date_bounds(start, end)
    });
    let mut rows = sqlx::query_scalar::<_, String>(
        "SELECT entry FROM agent2api.requests WHERE origin=$1 AND NOT is_test AND NOT stats_cleared AND status<>0
         AND ($2::bigint IS NULL OR ts >= $2) AND ($3::bigint IS NULL OR ts < $3)
         ORDER BY ts ASC, row_id ASC",
    )
    .bind(origin.as_bytes())
    .bind(bounds.map(|(start, _)| start))
    .bind(bounds.map(|(_, end)| end))
    .fetch(conn);
    let mut days = BTreeMap::new();
    while let Some(entry) = rows.try_next().await.map_err(storage_error)? {
        let entry: RequestEntry = decode(&entry)?;
        let key = request_day_key(entry.ts);
        let day = days.entry(key.clone()).or_insert_with(|| DailyEntry::new(key));
        fold_request_into_day(day, &entry);
    }
    Ok(days)
}

async fn labels(conn: &mut PgConnection, query: &str, limit: i64) -> Result<Vec<String>, String> {
    sqlx::query_scalar::<_, Vec<u8>>(query)
        .bind(limit)
        .fetch_all(conn)
        .await
        .map_err(storage_error)?
        .into_iter()
        .map(text)
        .collect()
}

fn text(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes).map_err(|_| "请求统计文本数据格式无效".to_string())
}
