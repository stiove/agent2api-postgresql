use std::collections::{BTreeSet, HashMap, HashSet};

use futures::TryStreamExt;
use serde::Deserialize;

use super::{
    add_to_daily, begin_request_transaction, decode, decode_record, persist_request, storage_error,
    write, PgConnection, RequestRecord, RequestStatsRepository,
};
use crate::server::request_stats::{
    gateway_candidate_matches, gateway_dedup_bounds, is_placeholder_local_direct_model,
    normalize_file_state_path, request_day, request_date_bounds, fold_request_into_day, DailyEntry, GatewayCandidate,
    LocalDirectAgentStats, LocalDirectFileState, LocalDirectIngestReport, LocalDirectReasoningCandidate,
    LocalDirectRef, RequestEntry,
};

#[cfg(test)]
#[path = "local_direct_tests.rs"]
mod tests;

const LOCAL: &[u8] = b"local_direct";
const GATEWAY: &[u8] = b"gateway";
const REF_COLUMNS: &str = "request_id, agent_id, root_kind, source_key, conversation_id,
    conversation_title, workspace_uri, db_path, transcript_path, step_index, response_id, ts,
    created_at, device_id, device_name";

pub(super) async fn devices_for_page(
    conn: &mut PgConnection,
    entries: &[RequestRecord],
) -> Result<HashMap<String, (String, String)>, String> {
    let ids: Vec<&[u8]> = entries.iter()
        .filter(|row| row.entry.origin.as_bytes() == LOCAL && !row.entry.id.is_empty())
        .map(|row| row.entry.id.as_bytes())
        .collect();
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> = sqlx::query_as(
        "SELECT request_id, device_id, device_name FROM agent2api.local_direct_refs
         WHERE request_id = ANY($1::bytea[])",
    )
    .bind(ids)
    .fetch_all(conn)
    .await
    .map_err(storage_error)?;
    rows.into_iter().map(|(id, device, name)| {
        Ok((text(id)?, (text(device)?, text(name)?)))
    }).collect()
}

impl RequestStatsRepository<'_> {
    pub(crate) async fn rename_local_direct_device(
        &self,
        id: &str,
        name: &str,
    ) -> Result<usize, String> {
        let mut tx = begin_request_transaction(self.pool).await?;
        let updated = sqlx::query(
            "UPDATE agent2api.local_direct_refs SET device_name = $1 WHERE device_id = $2",
        )
        .bind(name.as_bytes())
        .bind(id.as_bytes())
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?
        .rows_affected();
        tx.commit().await.map_err(storage_error)?;
        Ok(updated as usize)
    }

    pub(crate) async fn detail(
        &self,
        row_id: Option<i64>,
        id: Option<&str>,
        ts: Option<i64>,
    ) -> Result<Option<(RequestRecord, Option<LocalDirectRef>)>, String> {
        let mut tx = super::queries::begin_request_read(self.pool).await?;
        let row = if let Some(row_id) = row_id.filter(|value| *value > 0) {
            sqlx::query_as("SELECT row_id, entry FROM agent2api.requests WHERE row_id = $1 AND NOT log_cleared")
                .bind(row_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(storage_error)?
        } else if let Some(id) = id.map(str::trim).filter(|id| !id.is_empty()) {
            sqlx::query_as(
                "SELECT row_id, entry FROM agent2api.requests WHERE id = $1 AND NOT log_cleared
                 AND ($2::bigint IS NULL OR ts = $2)
                 ORDER BY (status = 0) DESC, ts DESC, row_id DESC LIMIT 1",
            )
            .bind(id.as_bytes())
            .bind(ts)
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?
        } else {
            None
        };
        let result = if let Some(record) = row.map(decode_record).transpose()? {
            let reference = if record.entry.origin.as_bytes() == LOCAL {
                select_ref(&mut tx, record.entry.id.as_bytes()).await?
            } else {
                None
            };
            Some((record, reference))
        } else {
            None
        };
        tx.commit().await.map_err(storage_error)?;
        Ok(result)
    }

    pub(crate) async fn local_direct_ref(
        &self,
        row_id: Option<i64>,
        id: Option<&str>,
    ) -> Result<Option<LocalDirectRef>, String> {
        let mut tx = super::queries::begin_request_read(self.pool).await?;
        let row_id_value: Option<Vec<u8>> = match row_id.filter(|id| *id > 0) {
            Some(row_id) => sqlx::query_scalar("SELECT id FROM agent2api.requests WHERE row_id = $1 AND NOT log_cleared")
                .bind(row_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(storage_error)?,
            None => None,
        };
        let id = row_id_value
            .as_deref()
            .filter(|value| !value.is_empty())
            .or_else(|| id.map(str::trim).filter(|value| !value.is_empty()).map(str::as_bytes));
        let reference = match id {
            Some(id) => select_ref(&mut tx, id).await?,
            None => None,
        };
        tx.commit().await.map_err(storage_error)?;
        Ok(reference)
    }

    pub(crate) async fn local_direct_file_states(
        &self,
        agent_id: &str,
    ) -> Result<Vec<LocalDirectFileState>, String> {
        let rows = sqlx::query_as::<_, (Vec<u8>, Vec<u8>, i64, i64, i64, i64)>(
            "SELECT file_path, agent_id, mtime_ms, size_bytes, last_step_idx, updated_at
             FROM agent2api.local_direct_files WHERE agent_id = $1",
        )
        .bind(agent_id.as_bytes())
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)?;
        rows.into_iter()
            .map(|(file, agent, mtime_ms, size_bytes, last_step_idx, updated_at)| {
                Ok(LocalDirectFileState {
                    file_path: text(file)?,
                    agent_id: text(agent)?,
                    mtime_ms,
                    size_bytes,
                    last_step_idx,
                    updated_at,
                })
            })
            .collect()
    }

    pub(crate) async fn clear_local_direct_file_states(&self, agent_id: Option<&str>) -> Result<(), String> {
        let mut tx = begin_request_transaction(self.pool).await?;
        sqlx::query(
            "DELETE FROM agent2api.local_direct_files WHERE $1::bytea IS NULL OR agent_id = $1",
        )
        .bind(agent_id.map(str::trim).filter(|id| !id.is_empty()).map(str::as_bytes))
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)
    }

    pub(crate) async fn local_direct_agent_stats(
        &self,
        device_id: &str,
    ) -> Result<HashMap<String, LocalDirectAgentStats>, String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Usage {
            #[serde(default)]
            total_tokens: i64,
        }
        let query = sqlx::query_as::<_, (Vec<u8>, i64, String)>(
            "SELECT l.agent_id, r.ts, r.entry FROM agent2api.local_direct_refs l
             JOIN agent2api.requests r ON r.id = l.request_id WHERE l.device_id = $1",
        )
        .bind(device_id.trim().as_bytes());
        let mut rows = query.fetch(self.pool);
        let mut stats = HashMap::<String, LocalDirectAgentStats>::new();
        while let Some((agent_id, ts, encoded)) = rows.try_next().await.map_err(storage_error)? {
            let usage: Usage = decode(&encoded)?;
            let stat = stats.entry(text(agent_id)?).or_default();
            stat.requests = stat.requests.saturating_add(1);
            stat.total_tokens = stat.total_tokens.saturating_add(usage.total_tokens);
            stat.last_ts = Some(stat.last_ts.map_or(ts, |previous| previous.max(ts)));
        }
        Ok(stats)
    }

    pub(crate) async fn local_direct_missing_reasoning(
        &self,
        agent_id: &str,
    ) -> Result<Vec<LocalDirectReasoningCandidate>, String> {
        type CandidateRow = (i64, Vec<u8>, Vec<u8>, i64, Vec<u8>, String);
        let query = sqlx::query_as::<_, CandidateRow>(
            "SELECT r.row_id, l.db_path, l.transcript_path, l.step_index, l.response_id, r.entry
             FROM agent2api.local_direct_refs l JOIN agent2api.requests r ON r.id = l.request_id
             WHERE l.agent_id = $1 AND l.device_id = ''::bytea AND r.origin = $2
             ORDER BY r.row_id",
        )
        .bind(agent_id.as_bytes())
        .bind(LOCAL);
        let mut rows = query.fetch(self.pool);
        let mut candidates = Vec::new();
        while let Some((row_id, db_path, transcript_path, step_index, response_id, encoded)) =
            rows.try_next().await.map_err(storage_error)?
        {
            let entry: RequestEntry = decode(&encoded)?;
            if entry.client_reasoning.is_empty() && entry.upstream_reasoning.is_empty() {
                candidates.push(LocalDirectReasoningCandidate {
                    row_id,
                    db_path: text(db_path)?,
                    transcript_path: text(transcript_path)?,
                    step_index,
                    response_id: text(response_id)?,
                    model: entry.model,
                });
            }
        }
        Ok(candidates)
    }

    pub(crate) async fn update_local_direct_reasoning(
        &self,
        updates: &[(i64, &str)],
    ) -> Result<usize, String> {
        let mut tx = begin_request_transaction(self.pool).await?;
        let mut changed = 0;
        for &(row_id, reasoning) in updates {
            let row = sqlx::query_as(
                "SELECT row_id, entry FROM agent2api.requests WHERE row_id = $1 AND origin = $2",
            )
            .bind(row_id)
            .bind(LOCAL)
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?;
            if let Some(mut row) = row.map(decode_record).transpose()? {
                let client = fill_empty(&mut row.entry.client_reasoning, reasoning);
                let upstream = fill_empty(&mut row.entry.upstream_reasoning, reasoning);
                if client || upstream {
                    write(&mut tx, row.row_id, &row.entry).await?;
                    changed += 1;
                }
            }
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(changed)
    }

    pub(crate) async fn ingest_local_direct_chunk(
        &self,
        chunk: &[(RequestEntry, LocalDirectRef)],
        file_updates: &[LocalDirectFileState],
        seen_keys: &mut HashSet<String>,
    ) -> Result<(LocalDirectIngestReport, usize, usize, Vec<RequestEntry>), String> {
        let mut tx = begin_request_transaction(self.pool).await?;
        let mut report = LocalDirectIngestReport::default();
        let mut updated = 0;
        let mut repaired_days = BTreeSet::new();
        let mut inserted_entries = Vec::new();
        for (entry, reference) in chunk {
            if reference.source_key.is_empty()
                || entry.id.is_empty()
                || !seen_keys.insert(reference.source_key.clone())
            {
                report.deduped_existing += 1;
                continue;
            }
            let existing = sqlx::query_scalar::<_, Vec<u8>>(
                "SELECT request_id FROM agent2api.local_direct_refs
                 WHERE source_key = $1 OR request_id = $2
                 ORDER BY (source_key = $1) DESC LIMIT 1",
            )
            .bind(reference.source_key.as_bytes())
            .bind(entry.id.as_bytes())
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?;
            if let Some(id) = existing {
                updated += backfill_existing(&mut tx, &id, &reference.agent_id, entry, &mut repaired_days).await?;
                report.deduped_existing += 1;
                continue;
            }
            if matches_gateway(&mut tx, entry).await? {
                report.deduped_gateway += 1;
                continue;
            }
            persist_request(&mut tx, None, entry, false).await?;
            insert_ref(&mut tx, reference).await?;
            if !entry.is_test && entry.status != 0 {
                add_to_daily(&mut tx, entry).await?;
                inserted_entries.push(entry.clone());
            }
            report.inserted += 1;
        }
        for file in file_updates {
            upsert_file(&mut tx, file).await?;
        }
        for day in &repaired_days {
            rebuild_complete_day(&mut tx, *day).await?;
        }
        tx.commit().await.map_err(storage_error)?;
        Ok((report, updated, repaired_days.len(), inserted_entries))
    }
}

type RefRow = (
    Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, i64,
    Vec<u8>, i64, i64, Vec<u8>, Vec<u8>,
);

async fn select_ref(conn: &mut PgConnection, id: &[u8]) -> Result<Option<LocalDirectRef>, String> {
    let query = format!("SELECT {REF_COLUMNS} FROM agent2api.local_direct_refs WHERE request_id = $1");
    sqlx::query_as::<_, RefRow>(&query)
        .bind(id)
        .fetch_optional(conn)
        .await
        .map_err(storage_error)?
        .map(decode_ref)
        .transpose()
}

fn decode_ref(row: RefRow) -> Result<LocalDirectRef, String> {
    let (request, agent, root, source, conversation, title, workspace, db, transcript, step_index,
        response, ts, created_at, device, name) = row;
    Ok(LocalDirectRef {
        request_id: text(request)?,
        agent_id: text(agent)?,
        root_kind: text(root)?,
        source_key: text(source)?,
        conversation_id: text(conversation)?,
        conversation_title: text(title)?,
        workspace_uri: text(workspace)?,
        db_path: text(db)?,
        transcript_path: text(transcript)?,
        step_index,
        response_id: text(response)?,
        ts,
        created_at,
        device_id: text(device)?,
        device_name: text(name)?,
    })
}

async fn insert_ref(conn: &mut PgConnection, reference: &LocalDirectRef) -> Result<(), String> {
    let query = format!(
        "INSERT INTO agent2api.local_direct_refs ({REF_COLUMNS})
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
    );
    sqlx::query(&query)
        .bind(reference.request_id.as_bytes())
        .bind(reference.agent_id.as_bytes())
        .bind(reference.root_kind.as_bytes())
        .bind(reference.source_key.as_bytes())
        .bind(reference.conversation_id.as_bytes())
        .bind(reference.conversation_title.as_bytes())
        .bind(reference.workspace_uri.as_bytes())
        .bind(reference.db_path.as_bytes())
        .bind(reference.transcript_path.as_bytes())
        .bind(reference.step_index)
        .bind(reference.response_id.as_bytes())
        .bind(reference.ts)
        .bind(reference.created_at)
        .bind(reference.device_id.as_bytes())
        .bind(reference.device_name.as_bytes())
        .execute(conn)
        .await
        .map_err(storage_error)?;
    Ok(())
}

async fn upsert_file(conn: &mut PgConnection, file: &LocalDirectFileState) -> Result<(), String> {
    let path = normalize_file_state_path(&file.file_path);
    sqlx::query(
        "INSERT INTO agent2api.local_direct_files AS current
         (file_path, agent_id, mtime_ms, size_bytes, last_step_idx, updated_at)
         VALUES ($1,$2,$3,$4,$5,$6)
         ON CONFLICT (file_path) DO UPDATE SET agent_id = excluded.agent_id, mtime_ms = excluded.mtime_ms,
           size_bytes = excluded.size_bytes, last_step_idx = GREATEST(current.last_step_idx, excluded.last_step_idx),
           updated_at = excluded.updated_at",
    )
    .bind(path.as_bytes())
    .bind(file.agent_id.as_bytes())
    .bind(file.mtime_ms)
    .bind(file.size_bytes)
    .bind(file.last_step_idx)
    .bind(file.updated_at)
    .execute(&mut *conn)
    .await
    .map_err(storage_error)?;
    #[cfg(windows)]
    if !path.starts_with(r"\\") {
        let verbatim = format!(r"\\?\{path}");
        sqlx::query("DELETE FROM agent2api.local_direct_files WHERE file_path = $1")
            .bind(verbatim.as_bytes())
            .execute(conn)
            .await
            .map_err(storage_error)?;
    }
    Ok(())
}

async fn matches_gateway(conn: &mut PgConnection, entry: &RequestEntry) -> Result<bool, String> {
    let (start, end) = gateway_dedup_bounds(entry);
    let query = sqlx::query_scalar::<_, String>(
        "SELECT entry FROM agent2api.requests
         WHERE origin = $1 AND ts BETWEEN $2 AND $3 AND status <> 0 AND NOT is_test",
    )
    .bind(GATEWAY)
    .bind(start)
    .bind(end);
    let mut rows = query.fetch(conn);
    while let Some(encoded) = rows.try_next().await.map_err(storage_error)? {
        let row: RequestEntry = decode(&encoded)?;
        let candidate = GatewayCandidate {
            ts: row.ts,
            duration_ms: row.duration_ms,
            model: row.model,
            upstream_model: row.upstream_model,
            client_model: row.client_model,
            prompt_tokens: row.prompt_tokens,
            completion_tokens: row.completion_tokens,
            cache_read_tokens: row.cache_read_tokens,
            cache_creation_tokens: row.cache_creation_tokens,
        };
        if gateway_candidate_matches(entry, &candidate) {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn backfill_existing(
    conn: &mut PgConnection,
    id: &[u8],
    agent_id: &str,
    next: &RequestEntry,
    repaired_days: &mut BTreeSet<chrono::NaiveDate>,
) -> Result<usize, String> {
    let real_model = !is_placeholder_local_direct_model(&next.model, &next.provider, agent_id);
    if next.client_reasoning.is_empty() && next.upstream_reasoning.is_empty()
        && next.client_protocol.is_empty() && next.upstream_protocol.is_empty() && !real_model
    {
        return Ok(0);
    }
    let rows = sqlx::query_as(
        "SELECT row_id, entry FROM agent2api.requests WHERE id = $1 AND origin = $2 AND NOT log_cleared",
    )
    .bind(id)
    .bind(LOCAL)
    .fetch_all(&mut *conn)
    .await
    .map_err(storage_error)?;
    let mut changed = 0;
    for row in rows {
        let mut row = decode_record(row)?;
        let entry = &mut row.entry;
        let client_r = fill_empty(&mut entry.client_reasoning, &next.client_reasoning);
        let upstream_r = fill_empty(&mut entry.upstream_reasoning, &next.upstream_reasoning);
        let client_p = fill_empty(&mut entry.client_protocol, &next.client_protocol);
        let upstream_p = fill_empty(&mut entry.upstream_protocol, &next.upstream_protocol);
        let repair = real_model && is_placeholder_local_direct_model(&entry.model, &entry.provider, agent_id);
        if repair {
            entry.model.clone_from(&next.model);
            if is_placeholder_local_direct_model(&entry.client_model, &entry.provider, agent_id) {
                entry.client_model.clone_from(&next.client_model);
            }
            if is_placeholder_local_direct_model(&entry.upstream_model, &entry.provider, agent_id) {
                entry.upstream_model.clone_from(&next.upstream_model);
            }
            if !entry.is_test && entry.status != 0 {
                repaired_days.insert(request_day(entry.ts));
            }
        }
        if repair || client_r || upstream_r || client_p || upstream_p {
            write(conn, row.row_id, entry).await?;
            changed += 1;
        }
    }
    Ok(changed)
}

async fn rebuild_complete_day(conn: &mut PgConnection, day: chrono::NaiveDate) -> Result<(), String> {
    let Some((start, end)) = request_date_bounds(day, day) else { return Ok(()) };
    let key = day.to_string();
    let Some(old) = sqlx::query_scalar::<_, String>(
        "SELECT entry FROM agent2api.request_daily WHERE date = $1 FOR UPDATE",
    )
    .bind(&key)
    .fetch_optional(&mut *conn).await.map_err(storage_error)? else { return Ok(()) };
    let expected = decode::<DailyEntry>(&old)?.requests;
    let mut daily = DailyEntry::new(key);
    {
        let mut rows = sqlx::query_scalar::<_, String>(
            "SELECT entry FROM agent2api.requests WHERE ts >= $1 AND ts < $2 AND status <> 0
             AND NOT is_test AND NOT stats_cleared ORDER BY ts, row_id",
        ).bind(start).bind(end).fetch(&mut *conn);
        while let Some(text) = rows.try_next().await.map_err(storage_error)? {
            fold_request_into_day(&mut daily, &decode::<RequestEntry>(&text)?);
        }
    }
    if expected > 0 && daily.requests >= expected {
        super::write_daily(conn, &daily).await?;
    }
    Ok(())
}

fn fill_empty(value: &mut String, replacement: &str) -> bool {
    if value.is_empty() && !replacement.is_empty() {
        value.push_str(replacement);
        true
    } else {
        false
    }
}

fn text(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes).map_err(|_| "Invalid stored PostgreSQL local-direct text".to_owned())
}
