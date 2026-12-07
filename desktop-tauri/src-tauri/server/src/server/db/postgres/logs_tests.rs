use serde_json::json;

use super::{LogOrder, LogPage, LogRepository, LogRetention, LogView, NewEntry};
use crate::server::db::postgres::PostgresStore;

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

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn log_pages_and_retention_preserve_cursors() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = PostgresStore::connect(&url).await?;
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
    Ok(())
}
