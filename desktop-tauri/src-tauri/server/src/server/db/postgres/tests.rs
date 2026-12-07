use serde_json::{json, Map, Value};

use super::{run_blocking, PostgresStore};
use crate::server::core::account_store::state::StoredAccount;

fn config(value: Value) -> Map<String, Value> {
    value.as_object().expect("config fixture is an object").clone()
}

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn config_replacement_preserves_reserved_state_and_is_atomic() {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    crate::test_support::isolated_with_env(
        concat!(module_path!(), "::config_replacement_preserves_reserved_state_and_is_atomic"),
        &[("AGENT2API_TEST_POSTGRES_URL", url.as_str())],
        || config_replacement_and_runtime(&url).expect("validate PostgreSQL configuration"),
    );
}

fn config_replacement_and_runtime(url: &str) -> Result<(), String> {
    use crate::server::config as gateway;

    let runtime = run_blocking(|| PostgresStore::connect(url))?;
    let unavailable = run_blocking(|| PostgresStore::connect(url))?;
    run_blocking(|| unavailable.pool.close());
    assert!(gateway::init_postgres(unavailable).is_err());
    run_blocking(|| async { verify_repository_config(url).await })?;

    std::fs::write(gateway::config_file(), r#"{"debugMode":true,"onlyInLegacyFile":1}"#)
        .expect("write legacy configuration in the isolated fixture directory");
    // Simulate a new PostgreSQL database which has no SQLite migration marker.
    run_blocking(|| async {
        sqlx::query("DELETE FROM agent2api.kv WHERE key = 'configMigrated'")
            .execute(&runtime.pool)
            .await
    }).expect("remove fixture's legacy migration marker");
    let boot = gateway::init_postgres(runtime.clone())?;
    assert!(!boot.debug_mode());
    assert!(!boot.raw().contains_key("onlyInLegacyFile"));
    assert!(gateway::set_debug_mode(true));
    assert!(gateway::debug_mode_enabled());
    let stored = run_blocking(|| async { runtime.config().load().await })?;
    assert_eq!(stored["debugMode"], json!(true));
    assert!(!stored.contains_key("onlyInLegacyFile"));

    run_blocking(|| async {
        let mut changed = stored;
        changed.insert("debugMode".to_owned(), json!(false));
        runtime.config().replace(&changed).await
    })?;
    assert!(!gateway::reload().debug_mode());
    run_blocking(|| runtime.pool.close());
    assert!(!gateway::reload().debug_mode());
    assert!(!gateway::try_reload_from_db());
    assert!(!gateway::set_debug_mode(true));
    assert!(!gateway::debug_mode_enabled());
    Ok(())
}

async fn verify_repository_config(url: &str) -> Result<(), String> {
    let (first, second) =
        tokio::try_join!(PostgresStore::connect(url), PostgresStore::connect(url))?;

    sqlx::query("INSERT INTO agent2api.kv (key, value) VALUES ($1, $2)")
        .bind("configMigrated")
        .bind("true")
        .execute(&first.pool)
        .await
        .expect("seed reserved configuration state in the fixture");

    let initial = config(json!({"debugMode": true, "obsoleteKey": [1, 2]}));
    first.config().replace(&initial).await?;
    let snapshot = second.config().read_snapshot().await?;
    assert_eq!(snapshot.raw, initial);
    assert!(snapshot.migrated);

    let replacement = config(json!({"debugMode": false, "newKey": {"enabled": true}}));
    second.config().replace(&replacement).await?;
    let snapshot = first.config().read_snapshot().await?;
    assert_eq!(snapshot.raw, replacement);
    assert!(snapshot.migrated);

    let invalid = config(json!({"debugMode": true, "configMigrated": false}));
    assert!(first.config().replace(&invalid).await.is_err());
    assert_eq!(second.config().load().await?, replacement);

    let reserved: String =
        sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = 'configMigrated'")
            .fetch_one(&first.pool)
            .await
            .expect("read reserved fixture state");
    assert_eq!(reserved, "true");
    Ok(())
}

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn account_updates_preserve_encryption_order_and_revision() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let store = super::run_blocking(|| PostgresStore::connect(&url))?;
    let accounts = store.accounts();
    let provider = "postgreSQL-test-provider";
    let original = json!({
        "id": "account-cas-first", "provider": provider, "name": "First", "enabled": true,
        "priority": 10, "addedAt": 1790000000000_i64, "accessToken": "fixture-secret",
        "unknown": {"keep": [1, 2, 3]}
    });
    let first = StoredAccount::from_value(original.clone()).unwrap();
    let initial_revision = accounts.insert(&first).await?.expect("first insert");
    assert_eq!(accounts.insert(&first).await?, None);
    let read = accounts.load("account-cas-first").await?.expect("read first account");
    assert_eq!(read.revision, initial_revision);
    assert_eq!(read.record.to_value(), original);

    let encoded: (String, bool) = sqlx::query_as(
        "SELECT data, enabled FROM agent2api.accounts WHERE id = 'account-cas-first'",
    )
    .fetch_one(&store.pool)
    .await
    .expect("read the stored row without decoding it");
    assert!(encoded.0.starts_with("enc1:"));
    assert!(!encoded.0.contains("fixture-secret"));
    assert!(encoded.1);

    let second = StoredAccount::from_value(json!({
        "id": "account-cas-second", "provider": provider, "priority": 11,
    }))
    .unwrap();
    assert!(accounts.insert(&second).await?.is_some());
    let mut modified = original;
    modified["name"] = json!("First edited");
    modified["enabled"] = json!(false);
    let changed = StoredAccount::from_value(modified.clone()).unwrap();

    let (left, right) = tokio::try_join!(
        accounts.update_if_current(&changed, initial_revision),
        accounts.update_if_current(&changed, initial_revision),
    )?;
    assert_ne!(left.is_some(), right.is_some(), "only one concurrent write should succeed");
    let revision = left.or(right).unwrap();
    let ordered = accounts.list_by_provider(provider).await?;
    assert_eq!(ordered.len(), 2);
    assert_eq!(ordered[0].record.to_value(), modified);
    assert_eq!(ordered[1].record.id(), second.id());

    assert!(!accounts.delete_if_current(first.id(), initial_revision).await?);
    assert!(accounts.delete_if_current(first.id(), revision).await?);
    assert!(accounts.insert(&first).await?.is_some());
    assert_eq!(accounts.update_if_current(&changed, revision).await?, None);
    let reordered = accounts.list_by_provider(provider).await?;
    assert_eq!(reordered[0].record.id(), second.id());
    assert_eq!(reordered[1].record.id(), first.id());

    // Keep the synchronous adapter's pool on the storage runtime. SQLx can
    // open additional sockets on the caller's runtime when a pool is reused.
    let runtime_store = super::run_blocking(|| PostgresStore::connect(&url))?;
    let (rows, _) = super::run_blocking(|| async { runtime_store.accounts().raw_snapshot().await })?;
    assert_eq!(rows.len(), 2);
    let gateway = crate::server::core::account_store::AccountStore::with_postgres(runtime_store);
    assert!(gateway.database().is_none());
    assert_eq!(gateway.file_string(), "PostgreSQL");
    let credentials = gateway.get_credentials_by_id(first.id()).expect("gateway credential read");
    assert!(credentials.access_token == "fixture-secret");
    let ids: Vec<_> = gateway
        .routing_snapshot()
        .public_accounts
        .iter()
        .filter_map(|account| account["id"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(ids, [second.id(), first.id()]);
    assert!(!gateway.route_account(first.id()).expect("gateway routing account").to_string().contains("fixture-secret"));
    assert_eq!(gateway.with_lock(|guard| gateway.load_locked(guard)).accounts.len(), 2);
    Ok(())
}
