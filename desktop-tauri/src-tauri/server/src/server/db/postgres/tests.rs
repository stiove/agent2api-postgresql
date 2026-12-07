use serde_json::{json, Map, Value};

use super::PostgresStore;
use crate::server::core::account_store::state::StoredAccount;

fn config(value: Value) -> Map<String, Value> {
    value.as_object().expect("config fixture is an object").clone()
}

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn config_replacement_preserves_reserved_state_and_is_atomic() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    let (first, second) =
        tokio::try_join!(PostgresStore::connect(&url), PostgresStore::connect(&url))?;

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
    let store = PostgresStore::connect(&url).await?;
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
    Ok(())
}
