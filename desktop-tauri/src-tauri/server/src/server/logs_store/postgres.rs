use std::collections::HashMap;

use crate::server::core::plugin_host::startup::log_names;
use crate::server::db::postgres::{run_blocking, LogOrder, LogPage, LogRetention, PostgresStore};

use super::query_stream::StreamFolder;
use super::{level_map, plugin_events, sql, LogEntry, LogGroup, LogStore, Query, QueryResult};

impl LogStore {
    pub(super) fn postgres_retention(&self) -> LogRetention {
        LogRetention {
            cutoff_ms: self.retention_cutoff_ms(),
            debug_cutoff_ms: self.debug_cutoff_ms(),
            max_entries: super::retention_capacity(),
        }
    }
}

pub(super) fn logged_result<T>(result: Result<T, String>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(error) => {
            eprintln!("[Logs] {error}");
            None
        }
    }
}

pub(super) fn query(
    store: &PostgresStore,
    query: &Query,
    plan: &sql::FilterPlan,
    limit: usize,
) -> Result<QueryResult, String> {
    run_blocking(|| async {
        let mut read = store.logs().begin_read().await?;
        let (total, last_id) = read.watermark().await?;
        let page = log_page(query);
        let names = log_names();
        let (matched, grouped, counts, groups) = if plan.keyword.is_none() {
            let counts = read.count_levels(&page).await?;
            let matched = counts.iter().map(|(_, count)| *count as usize).sum();
            let (grouped, groups) = if query.aggregate {
                let mut folder = StreamFolder::new(query.offset, limit, false);
                read.scan(&page, |mut entry| {
                    plugin_events::enrich(&mut entry, &names);
                    folder.push_entry(entry);
                })
                .await?;
                folder.into_page()
            } else {
                let mut groups = Vec::new();
                if query.offset < matched {
                    for mut entry in read.page(&page).await? {
                        plugin_events::enrich(&mut entry, &names);
                        groups.push(single_group(entry));
                    }
                }
                (matched, groups)
            };
            (matched, grouped, level_map(counts), groups)
        } else {
            let mut counts: HashMap<String, i64> = HashMap::new();
            let mut matched = 0;
            let mut groups = Vec::new();
            let mut folder = query
                .aggregate
                .then(|| StreamFolder::new(query.offset, limit, false));
            read.scan(&page, |mut entry| {
                plugin_events::enrich(&mut entry, &names);
                if !plan.matches(&entry) {
                    return;
                }
                *counts.entry(entry.level.clone()).or_insert(0) += 1;
                if let Some(folder) = folder.as_mut() {
                    folder.push_entry(entry);
                } else if matched >= query.offset && groups.len() < limit {
                    groups.push(single_group(entry));
                }
                matched += 1;
            })
            .await?;
            let (grouped, groups) = match folder {
                Some(folder) => folder.into_page(),
                None => (matched, groups),
            };
            (matched, grouped, level_map(counts), groups)
        };
        read.finish().await?;
        let entries = groups.iter().map(|group| group.entry.clone()).collect();
        Ok(QueryResult {
            entries,
            groups,
            total,
            matched,
            grouped,
            offset: query.offset,
            limit,
            by_level: counts,
            last_id,
        })
    })
}

pub(super) fn clear_where(
    store: &PostgresStore,
    query: &Query,
    plan: &sql::FilterPlan,
) -> Result<usize, String> {
    if plan.is_empty() {
        return Ok(0);
    }
    run_blocking(|| async {
        let matches = plan.keyword.is_some().then(|| {
            let names = log_names();
            move |mut entry: LogEntry| {
                plugin_events::enrich(&mut entry, &names);
                plan.matches(&entry)
            }
        });
        store.logs().clear_filtered(&log_page(query), matches).await
    })
}

pub(super) fn export(store: &PostgresStore, query: Option<&Query>) -> Result<String, String> {
    run_blocking(|| async {
        let mut read = store.logs().begin_read().await?;
        let mut page = query.map(log_page).unwrap_or_default();
        page.order = LogOrder::Ascending;
        let plan = query.map(sql::FilterPlan::of);
        let names = log_names();
        let mut text = String::new();
        read.scan(&page, |mut entry| {
            plugin_events::enrich(&mut entry, &names);
            if plan.as_ref().is_none_or(|plan| plan.matches(&entry)) {
                super::append_jsonl_line(&mut text, &entry);
            }
        })
        .await?;
        read.finish().await?;
        Ok(text)
    })
}

fn log_page(query: &Query) -> LogPage<'_> {
    LogPage {
        since_id: query.since_id,
        until_id: query.until_id,
        start_ms: query.start,
        end_ms: query.end,
        level: query.level.as_deref(),
        category: query.category.as_deref(),
        view: query.view,
        order: LogOrder::Descending,
        limit: query.limit,
        offset: query.offset,
    }
}

fn single_group(entry: LogEntry) -> LogGroup {
    LogGroup {
        id: entry.id,
        first_ts: entry.ts,
        last_ts: entry.ts,
        count: 1,
        entries: vec![entry.clone()],
        entry,
    }
}
