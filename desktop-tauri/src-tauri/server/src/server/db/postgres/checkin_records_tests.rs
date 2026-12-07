use serde_json::json;

use super::*;
use crate::server::core::{beijing, checkin_records as core};
use crate::server::db::postgres::{run_blocking, PostgresStore};

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn checkin_records_runtime_preserves_queries_and_cleanup() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = run_blocking(|| PostgresStore::connect(&url))?;
    core::install_postgres(store.clone())?;

    let mut entry = Entry {
        account_id: "deleted-account".to_string(),
        account_name: "Álice _%\0hidden".to_string(),
        provider: "fixture-provider".to_string(),
        outcome: "success",
        ok: true,
        source: "schedule",
        reason: "早班",
        message: Some(String::new()),
        error: None,
        kept_active: true,
    };
    let old_id = run_blocking(|| async {
        store
            .checkin_records()
            .append(250, "2026-03-03", &entry)
            .await
    })?;
    entry.reason = "补签（旧记录）";
    let makeup_id = run_blocking(|| async {
        store
            .checkin_records()
            .append(250, "2026-03-03", &entry)
            .await
    })?;
    assert!(makeup_id > old_id);
    core::record_row(
        &json!({"id": "active-account", "name": "Alice standard", "error": "failed fixture"}),
        "fixture-provider",
        "single",
        "手动补查",
    );
    assert_eq!(core::count_all(), 3);
    let date = beijing::today_key();
    let manual = core::query(
        &core::Query {
            kind: Some(" manual ".to_string()),
            ..core::Query::default()
        },
        10,
        0,
    );
    assert_eq!(manual["total"], 1);
    assert_eq!(manual["records"][0]["date"], date);
    assert_eq!(manual["records"][0]["accountId"], "active-account");
    assert_eq!(manual["records"][0]["outcome"], "failed");
    assert_eq!(manual["records"][0]["error"], "failed fixture");

    let ties = core::Query {
        provider: Some("fixture-provider".to_string()),
        start: Some(250),
        end: Some(250),
        ..core::Query::default()
    };
    let newest = core::query(&ties, 1, 0);
    let older = core::query(&ties, 1, 1);
    assert_eq!(newest["total"], 2);
    assert_eq!(older["total"], 2);
    assert_eq!(newest["records"][0]["rowId"], makeup_id);
    assert_eq!(older["records"][0]["rowId"], old_id);
    assert_eq!(older["records"][0]["accountName"], "Álice _%\0hidden");
    assert_eq!(older["records"][0]["message"], "");
    assert_eq!(older["records"][0]["error"], json!(null));
    assert_eq!(older["records"][0]["keptActive"], true);

    let selection = core::Query {
        kind: Some("makeup".to_string()),
        keyword: Some("liCE _%".to_string()),
        ..ties.clone()
    };
    assert_eq!(core::query(&selection, 10, 0)["total"], 1);
    assert_eq!(core::clear_where(&selection), Some(1));
    assert_eq!(core::query(&selection, 10, 0)["total"], 0);
    let absent = core::Query {
        keyword: Some("hidden".to_string()),
        ..ties
    };
    assert_eq!(core::query(&absent, 10, 0)["total"], 0);
    assert_eq!(core::clear_where(&core::Query::default()), None);
    assert_eq!(core::count_all(), 2);
    assert_eq!(core::clear_all(), Some(2));
    let next_id = run_blocking(|| async {
        store
            .checkin_records()
            .append(251, "2026-03-03", &entry)
            .await
    })?;
    assert!(next_id > makeup_id);
    assert_eq!(core::clear_all(), Some(1));
    Ok(())
}
