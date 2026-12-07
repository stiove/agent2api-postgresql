use serde_json::json;

use super::{LogOrder, LogPage, LogRepository, LogRetention, LogView, NewEntry};
use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::logging;
use crate::server::logs_store::{LogEntry, Query};

async fn add(
    logs: &LogRepository<'_>,
    level: &str,
    message: &str,
    ts: i64,
    routine: bool,
) -> Result<u64, String> {
    let data = json!({"routine": routine});
    let entry = NewEntry {
        level,
        category: "server",
        message,
        data: Some(&data),
        ts: Some(ts),
    };
    Ok(logs.append(entry, None).await?.expect("fixture log").0.id)
}

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn log_pages_and_retention_preserve_cursors() {
    let name = "AGENT2API_TEST_POSTGRES_URL";
    let url = std::env::var(name)
        .expect("start the disposable PostgreSQL fixture");
    crate::test_support::isolated_with_env(
        concat!(module_path!(), "::log_pages_and_retention_preserve_cursors"),
        &[(name, &url)],
        || crate::test_support::runtime().block_on(check_log_pages(&url)).expect("verify PostgreSQL logs"),
    );
}

async fn check_log_pages(url: &str) -> Result<(), String> {
    let store = PostgresStore::connect(url).await?;
    let logs = store.logs();
    let oldest = add(&logs, "info", "expired event", 100, false).await?;
    let debug = add(&logs, "trace", "expired debug event", 150, false).await?;
    let warn = add(&logs, "warn", "warning\0with a zero byte", 200, false).await?;
    let routine = add(&logs, "warn", "routine warning", 250, true).await?;
    let latest = add(&logs, "warn", "latest warning", 300, false).await?;

    let mut page = LogPage {
        since_id: Some(oldest),
        until_id: Some(routine),
        start_ms: Some(150),
        end_ms: Some(250),
        limit: Some(2),
        ..LogPage::default()
    };
    let descending = logs.read_page(&page).await?;
    assert_eq!(descending.iter().map(|row| row.id).collect::<Vec<_>>(), [warn, debug]);
    assert_eq!(descending[0].message, "warning\0with a zero byte");
    assert_eq!(descending[1].level, "debug");
    page.order = LogOrder::Ascending;
    let ascending = logs.read_page(&page).await?;
    assert_eq!(ascending.iter().map(|row| row.id).collect::<Vec<_>>(), [debug, warn]);
    let important = logs.read_page(&LogPage {
        view: LogView::Important,
        level: Some("WARN"),
        ..LogPage::default()
    }).await?;
    assert_eq!(important.iter().map(|row| row.id).collect::<Vec<_>>(), [latest, warn]);

    let removed = logs.prune(LogRetention {
        cutoff_ms: 150,
        debug_cutoff_ms: 200,
        max_entries: 16,
    }).await?;
    assert_eq!(removed, 3, "age limits and the warn quota each remove one entry");
    let retained = logs.read_page(&LogPage::default()).await?;
    assert_eq!(retained.iter().map(|row| row.id).collect::<Vec<_>>(), [latest, routine]);

    logs.prune(LogRetention {
        cutoff_ms: 301,
        debug_cutoff_ms: 301,
        max_entries: 16,
    }).await?;
    assert!(logs.read_page(&LogPage::default()).await?.is_empty());
    let refreshed = add(&logs, "info", "after pruning", 400, false).await?;
    assert!(refreshed > latest, "pruning must not reuse a cursor ID");

    verify_runtime_logs(url)?;
    Ok(())
}

fn verify_runtime_logs(url: &str) -> Result<(), String> {
    let store = run_blocking(|| PostgresStore::connect(url))?;
    assert!(logging::init_postgres_store(store, false));
    let logs = logging::store_ref().expect("PostgreSQL log store initialized");
    assert!(logs.file().as_os_str().is_empty());
    assert!(logs.is_empty(), "startup prunes the fixture's historic log");

    let visible = logging::log_event(
        "warn",
        "server",
        "ÉCHEC de synchronisation",
        Some(json!({"accountId":"fixture"})),
    )
    .expect("panel event retained");
    let duplicate = logging::log_event(
        "warn",
        "server",
        &visible.message,
        Some(json!({"accountId":"fixture"})),
    )
    .expect("repeat event retained");
    let routine = logging::log_event(
        "info",
        "server",
        "Routine health check",
        Some(json!({"routine":true})),
    )
    .expect("routine event retained");
    assert!(logging::log_event("debug", "server", "discarded trace", None).is_none());

    let all = logs.stats();
    assert_eq!(all.total, 3);
    assert_eq!(all.last_id, routine.id);
    assert_eq!(all.by_level["warn"], json!(2));
    assert_eq!(all.by_category["server"], json!(3));

    let mut query = Query {
        aggregate: true,
        view: LogView::Important,
        keyword: Some(" échec ".to_owned()),
        ..Query::default()
    };
    let group = logs.query(&query);
    assert_eq!((group.total, group.matched, group.grouped), (3, 2, 1));
    assert_eq!(group.groups[0].id, duplicate.id);
    assert_eq!(group.groups[0].count, 2);
    assert_eq!(group.by_level["warn"], json!(2));

    let filtered = logs.to_jsonl_where(&query);
    let ids: Vec<_> = filtered
        .lines()
        .map(|line| serde_json::from_str::<LogEntry>(line).expect("JSONL log").id)
        .collect();
    assert_eq!(ids, [visible.id, duplicate.id]);
    assert_eq!(logs.to_jsonl().lines().count(), 3);

    query.keyword = None;
    query.aggregate = false;
    query.offset = 1;
    query.limit = Some(1);
    let page = logs.query(&query);
    assert_eq!((page.total, page.matched, page.grouped), (3, 2, 2));
    assert_eq!(page.entries[0].id, visible.id);

    query.keyword = Some("échec".to_owned());
    let (removed, stats) = logs.clear_where(&query);
    assert_eq!(removed, 2, "delete respects filters, not pagination");
    assert_eq!(stats.total, 1);
    assert_eq!(logs.query(&query).matched, 0, "delete invalidates cached queries");
    let late = logging::log_event("info", "server", "After filtered clear", None)
        .expect("new log retained");
    assert!(late.id > routine.id);
    assert_eq!(logs.clear().total, 0);
    let first = logging::log_event("info", "server", "After full clear", None)
        .expect("new log retained");
    assert_eq!(first.id, 1);
    assert_eq!(logs.clear().total, 0);
    Ok(())
}
