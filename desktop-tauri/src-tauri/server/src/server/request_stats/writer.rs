use crate::server::core::limiter;
#[cfg(feature = "postgres-backend")]
use crate::server::db::postgres::{
    run_blocking, KeyLedgerEvent, LedgerOutcome, PostgresStore, RecordOutcome,
};

use super::record::{clamp_model_cow, MAX_MODEL_CHARS};
use super::{daily, lifecycle, now_ms, retention, sql, stale_cutoff, NewRequestEntry, RequestSource, RequestStats, RunningProgress, MAX_RAW_ROWS};
#[cfg(feature = "postgres-backend")]
use super::RequestEntry;

pub(crate) struct LimiterEvent<'a> {
    pub account: &'a str,
    pub request: &'a str,
    pub model: &'a str,
    pub channel: &'a str,
    pub tokens: i64,
    pub started_at: i64,
    pub finished_at: i64,
}

impl LimiterEvent<'_> {
    fn insert(&self, conn: &rusqlite::Connection) -> rusqlite::Result<Option<i64>> {
        limiter::counter::insert_event(conn, self.account, self.request, self.model,
            self.channel, self.tokens, self.started_at)
    }

    fn committed(&self, row_id: i64) {
        limiter::counter::update_facts(self.account, self.model, self.channel,
            self.tokens, self.started_at, row_id);
        limiter::note_request_tokens(self.account, self.tokens, self.finished_at);
    }

    fn persist_without_stats(&self) {
        if limiter::counter::note(self.account, self.request, self.model, self.channel,
            self.tokens, self.started_at)
        {
            limiter::note_request_tokens(self.account, self.tokens, self.finished_at);
        }
    }
}

impl RequestStats {
    pub fn record(&self, entry: NewRequestEntry) {
        self.record_with_limiter(entry, None);
    }

    pub(crate) fn record_with_limiter(&self, entry: NewRequestEntry, limiter_event: Option<LimiterEvent<'_>>) {
        let raw_tokens = entry.total_tokens.max(0);
        let succeeded = (200..300).contains(&entry.status)
            && entry.error.as_deref().is_none_or(|text| text.is_empty());
        let key_usage_event = (entry.source.api_key.source == "key"
            && !entry.source.api_key.id.is_empty()
            && (succeeded || raw_tokens > 0))
            .then(|| (
                entry.id.clone(),
                entry.source.api_key.id.clone(),
                entry.ts.unwrap_or_else(now_ms),
                raw_tokens,
            ));
        let retention = self.retention();
        let had_running = !entry.id.is_empty() && self.take_logged_running(&entry.id);
        let write_request_row = retention.request_log_enabled || had_running;
        let needs_daily = !entry.is_test;
        if !write_request_row && !needs_daily && limiter_event.is_none() && key_usage_event.is_none() {
            return;
        }
        let record = entry.normalize();
        let bounds = retention::RetentionBounds::of(retention);
        let maintain = write_request_row && self.should_maintain();
        #[cfg(feature = "postgres-backend")]
        if let Some(postgres) = &self.postgres {
            let key = key_usage_event
                .as_ref()
                .map(|(req_id, key_id, ts, tokens)| KeyLedgerEvent {
                    request_id: req_id,
                    key_id,
                    ts: *ts,
                    tokens: *tokens,
                    requests: 1,
                });
            self.record_postgres(
                postgres,
                &record,
                write_request_row,
                (&bounds, maintain),
                limiter_event.as_ref(),
                key.as_ref(),
            );
            return;
        }
        let outcome = {
            let guard = self.guard();
            self.with_conn_mut(&guard, |conn| {
                let tx = conn.transaction()?;
                let terminal_exists = write_request_row
                    && !record.id.is_empty()
                    && sql::terminal_record_exists(&tx, &record.id)?;
                let mut trimmed = 0usize;
                if !terminal_exists {
                    if write_request_row {
                        let updated = sql::update_running_request(&tx, &record)?;
                        if updated == 0 {
                            sql::insert_request(&tx, &record)?;
                        }
                        if maintain {
                            trimmed += sql::delete_expired_requests(&tx, bounds.requests_ms)?;
                            trimmed += retention::trim_requests(&tx, bounds.request_count)?;
                        }
                    }
                    if !record.is_test {
                        lifecycle::add_to_daily(&tx, &record)?;
                    }
                    if write_request_row || !record.is_test {
                        daily::delete_daily_before(&tx, &bounds.daily_key)?;
                    }
                    // 正文仅用于排障，其裁剪失败不能撤销请求记账。
                    if maintain {
                        if let Ok(raw_rows) = sql::count_raw(&tx) {
                            if raw_rows > MAX_RAW_ROWS {
                                let _ = sql::trim_raw_rows(&tx, raw_rows - MAX_RAW_ROWS);
                            }
                        }
                    }
                }
                // 僵尸收尾可能先于真实用量到达；终态不覆盖，额度仍按请求 ID 幂等补记。
                let row_id = limiter_event.as_ref().map(|event| event.insert(&tx)).transpose()?.flatten();
                let key_usage_inserted = key_usage_event
                    .as_ref()
                    .map(|(req_id, key_id, ts, tokens)| {
                        crate::server::core::key_usage::insert_event(&tx, req_id, key_id, *ts, *tokens, 1)
                    })
                    .transpose()?
                    .unwrap_or(false);
                tx.commit()?;
                Ok((row_id, key_usage_inserted, terminal_exists, trimmed > 0))
            })
        };
        if let Some((_, _, terminal_exists, did_trim)) = outcome {
            if !terminal_exists
                && !record.is_test
                && !record.account_id.is_empty()
                && (record.status == 0
                    || (200..400).contains(&record.status)
                    || record.total_tokens > 0)
            {
                crate::server::core::credit_expiry::note_real_request(&record.account_id, record.ts);
            }
            if did_trim {
                self.origin_daily_cache.invalidate();
            } else if !terminal_exists {
                self.origin_daily_cache.note_recorded(&record);
            }
            if write_request_row {
                self.filters_cache.note_written(
                    &record.model,
                    &record.upstream_model,
                    &record.provider,
                    &record.source.client,
                    &record.source.api_key.filter_value(),
                );
                crate::server::core::panel_events::notify_requests();
            }
        }
        if let Some(event) = limiter_event {
            match outcome {
                Some((Some(row_id), _, _, _)) => event.committed(row_id),
                // 日报等统计失败时保留独立额度台账的降级路径，不能因此漏计真实消耗。
                None => event.persist_without_stats(),
                Some((None, _, _, _)) => {}
            }
        }
        if let Some((req_id, key_id, ts, tokens)) = key_usage_event {
            match outcome {
                Some((_, true, _, _)) => crate::server::core::key_usage::note_committed(&key_id, ts, tokens, 1),
                None => crate::server::core::key_usage::persist_without_stats(&req_id, &key_id, ts, tokens, 1),
                Some((_, false, _, _)) => {}
            }
        }
    }

    #[cfg(feature = "postgres-backend")]
    fn record_postgres(
        &self,
        postgres: &PostgresStore,
        record: &RequestEntry,
        write_request_row: bool,
        retention: (&retention::RetentionBounds, bool),
        limiter: Option<&LimiterEvent<'_>>,
        key: Option<&KeyLedgerEvent<'_>>,
    ) {
        let result = {
            let _guard = self.guard();
            run_blocking(|| async {
                postgres
                    .request_stats()
                    .record_terminal_with_retention(record, write_request_row, limiter, key, Some(retention))
                    .await
            })
        };
        let usage = match result {
            Ok((outcome, usage, trimmed)) => {
                if trimmed {
                    self.origin_daily_cache.invalidate();
                } else if matches!(outcome, RecordOutcome::Recorded { .. }) {
                    self.origin_daily_cache.note_recorded(record);
                }
                if retention.1 && matches!(outcome, RecordOutcome::Recorded { row_id: Some(_) }) {
                    // A cleanup failure must leave committed statistics and usage intact.
                    if let Err(error) = run_blocking(|| async { postgres.traffic().prune_downstream().await }) {
                        eprintln!("[Stats] 清理调试请求正文失败: {error}");
                    }
                }
                if write_request_row
                    || matches!(outcome, RecordOutcome::Recorded { row_id: Some(_) })
                {
                    self.filters_cache.note_written(
                        &record.model,
                        &record.upstream_model,
                        &record.provider,
                        &record.source.client,
                        &record.source.api_key.filter_value(),
                    );
                    crate::server::core::panel_events::notify_requests();
                }
                usage
            }
            Err(error) => {
                eprintln!("[Stats] 统计数据库操作失败: {error}");
                // Each ledger remains independently writable after rollback.
                let mut usage = LedgerOutcome::default();
                if let Some(limiter) = limiter {
                    match run_blocking(|| async {
                        postgres.request_ledgers().persist(Some(limiter), None).await
                    }) {
                        Ok(outcome) => usage.limiter_row_id = outcome.limiter_row_id,
                        Err(error) => eprintln!("[Stats] 账号限流台账写入失败: {error}"),
                    }
                }
                if let Some(key) = key {
                    match run_blocking(|| async {
                        postgres.request_ledgers().persist(None, Some(key)).await
                    }) {
                        Ok(outcome) => usage.key_row_id = outcome.key_row_id,
                        Err(error) => eprintln!("[Stats] API Key 用量台账写入失败: {error}"),
                    }
                }
                usage
            }
        };
        if let (Some(event), Some(row_id)) = (limiter, usage.limiter_row_id) {
            event.committed(row_id);
        }
        if usage.key_row_id.is_some() {
            // A concurrent reader may have loaded a snapshot after commit.
            // Invalidate instead of applying the same event to it twice.
            crate::server::core::key_usage::invalidate();
        }
    }

    pub fn record_started(
        &self,
        id: &str,
        ts: i64,
        model: &str,
        client_model: &str,
        client_reasoning: &str,
        client_protocol: &str,
        source: &RequestSource,
        is_test: bool,
    ) {
        if id.is_empty() || !self.retention().request_log_enabled {
            return;
        }
        let model = clamp_model_cow(model);
        let client_model = clamp_model_cow(client_model);
        let bounds = self.retention_bounds();
        let maintain = self.should_maintain();
        let guard = self.guard();
        let sqlite_outcome = || self.with_conn_mut(&guard, |conn| {
            let tx = conn.transaction()?;
            sql::insert_started_request(&tx, id, ts, &model, &client_model, client_reasoning, client_protocol, source, is_test)?;
            let finished = lifecycle::finish_stale(&tx, stale_cutoff(), now_ms())?;
            let mut trimmed = 0usize;
            if maintain {
                trimmed += sql::delete_expired_requests(&tx, bounds.requests_ms)?;
                trimmed += retention::trim_requests(&tx, bounds.request_count)?;
            }
            tx.commit()?;
            Ok((finished, trimmed > 0))
        });
        #[cfg(feature = "postgres-backend")]
        let outcome = if let Some(postgres) = &self.postgres {
            let mut started = NewRequestEntry::new(model.as_ref(), 0);
            started.ts = Some(ts);
            let mut started = started.normalize();
            started.id = id.to_owned();
            started.client_model = client_model.to_string();
            started.client_reasoning = client_reasoning.to_owned();
            started.client_protocol = crate::server::core::upstream::usage::normalize_protocol(client_protocol);
            started.source = source.clone();
            started.is_test = is_test;
            run_blocking(|| async {
                postgres.request_stats().start_and_maintain(
                    &started, stale_cutoff(), now_ms(), maintain.then_some(&bounds),
                ).await
            })
            .inspect_err(|error| eprintln!("[Stats] 记录在途请求失败: {error}"))
            .ok()
        } else {
            sqlite_outcome()
        };
        #[cfg(not(feature = "postgres-backend"))]
        let outcome = sqlite_outcome();
        if let Some((finished, did_trim)) = outcome {
            self.note_logged_running(id);
            self.clear_logged_running(&finished);
            if did_trim {
                self.origin_daily_cache.invalidate();
            } else {
                self.origin_daily_cache.note_recorded_many(&finished);
            }
            self.filters_cache.note_written(
                &model,
                "",
                "",
                &source.client,
                &source.api_key.filter_value(),
            );
            crate::server::core::panel_events::notify_requests();
        }
    }

    pub fn sweep_stale_running(&self) {
        let bounds = self.retention_bounds();
        let guard = self.guard();
        let sqlite_finish = || self.with_conn_mut(&guard, |conn| {
            let tx = conn.transaction()?;
            let finished = lifecycle::finish_stale(&tx, stale_cutoff(), now_ms())?;
            daily::delete_daily_before(&tx, &bounds.daily_key)?;
            tx.commit()?;
            Ok(finished)
        });
        #[cfg(feature = "postgres-backend")]
        let finished = if let Some(postgres) = &self.postgres {
            run_blocking(|| async {
                postgres.request_stats().finish_stale_with_retention(
                    stale_cutoff(), now_ms(), Some(&bounds.daily_key),
                ).await
            })
            .inspect_err(|error| eprintln!("[Stats] 清理已中断请求失败: {error}"))
            .ok()
        } else {
            sqlite_finish()
        };
        #[cfg(not(feature = "postgres-backend"))]
        let finished = sqlite_finish();
        if let Some(entries) = finished {
            if !entries.is_empty() {
                self.clear_logged_running(&entries);
                self.origin_daily_cache.note_recorded_many(&entries);
                crate::server::core::panel_events::notify_requests();
            }
        }
    }

    pub fn update_running(&self, id: &str, progress: &RunningProgress) -> bool {
        if id.is_empty() || !self.should_update_running(id) {
            return true;
        }
        let clamped_progress = (progress.upstream_model.chars().nth(MAX_MODEL_CHARS).is_some()).then(|| {
            let mut copy = progress.clone();
            copy.upstream_model = clamp_model_cow(&progress.upstream_model).into_owned();
            copy
        });
        let progress = clamped_progress.as_ref().unwrap_or(progress);
        let guard = self.guard();
        let sqlite_update = || self
            .with_conn_mut(&guard, |conn| sql::update_running_progress(conn, id, progress))
            .map(|rows| rows > 0);
        #[cfg(feature = "postgres-backend")]
        let result = if let Some(postgres) = &self.postgres {
            run_blocking(|| async { postgres.request_stats().update_running(id, progress).await })
                .inspect_err(|error| eprintln!("[Stats] 更新在途请求失败: {error}"))
                .ok()
        } else {
            sqlite_update()
        };
        #[cfg(not(feature = "postgres-backend"))]
        let result = sqlite_update();
        match result {
            Some(updated) => {
                if updated {
                    self.filters_cache.note_written("", &progress.upstream_model, &progress.provider, "", "");
                    crate::server::core::panel_events::notify_requests();
                }
                true
            }
            None => false,
        }
    }
}
