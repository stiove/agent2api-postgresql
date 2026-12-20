use serde_json::{json, Map, Value};

use super::{run_blocking, PostgresStore};
use crate::server::core::account_store::state::StoredAccount;

fn config(value: Value) -> Map<String, Value> {
    value.as_object().expect("config fixture is an object").clone()
}

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
async fn branding_patch_persists_both_fields_during_concurrent_updates() -> Result<(), String> {
    use base64::Engine;
    use crate::server::core::branding;

    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL").expect("start the disposable fixture");
    let store = PostgresStore::connect(&url).await?;
    let mut png = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgba8(1, 1).write_to(&mut png, image::ImageFormat::Png)
        .expect("create synthetic PNG");
    let logo = format!("data:image/png;base64,{}", base64::engine::general_purpose::STANDARD.encode(png.into_inner()));
    let name_patch = branding::parse_patch(json!({"displayName": "PG fixture"}))?;
    let logo_patch = branding::parse_patch(json!({"logo": logo}))?;
    tokio::try_join!(
        branding::postgres::save(&store, name_patch),
        branding::postgres::save(&store, logo_patch),
    )?;
    let public = branding::postgres::load(&store).await?;
    assert_eq!(public["displayName"], "PG fixture");
    assert!(public["logoUrl"].is_string());
    let (bytes, etag) = branding::postgres::logo(&store).await?.expect("persisted logo");
    assert!(bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
    assert!(public["logoUrl"].as_str().unwrap().ends_with(etag.trim_matches('"')));
    Ok(())
}

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn model_caches_restore_and_keep_independent_catalog_entries() {
    use crate::server::core::{model_meta::snapshot, model_pricing, providers::catalog_cache};

    let name = "AGENT2API_TEST_POSTGRES_URL";
    let url = std::env::var(name).expect("start the disposable PostgreSQL fixture");
    crate::test_support::isolated_with_env(
        concat!(module_path!(), "::model_caches_restore_and_keep_independent_catalog_entries"),
        &[(name, &url)],
        || {
            let store = run_blocking(|| PostgresStore::connect(&url)).expect("connect to fixture");
            let now = crate::server::logging::now_ms();
            let fx = json!({"rate": 6.25, "updatedAt": now});
            run_blocking(|| async {
                store.set_reserved_value(model_pricing::fx::FX_CACHE_KV_KEY, &fx.to_string()).await
            }).expect("seed exchange rate");
            model_pricing::install_postgres(store.clone());
            assert_eq!(model_pricing::fx::current_rate_soon().rate, 6.25);

            snapshot::install_postgres(store.clone());
            snapshot::write_cache(r#"{"models":[]}"#);
            let saved = run_blocking(|| store.reserved_value(snapshot::KV_KEY)).expect("read metadata");
            assert_eq!(saved.as_deref(), Some(r#"{"models":[]}"#));

            catalog_cache::install_postgres(store);
            std::thread::scope(|scope| {
                scope.spawn(|| catalog_cache::save("fixture-a", &[json!({"id": "first-model"})], 42));
                scope.spawn(|| catalog_cache::save("fixture-b", &[json!({"id": "second-model"})], 43));
            });
            assert_eq!(catalog_cache::load("fixture-a").expect("first provider").fetched_at, 42);
            assert_eq!(catalog_cache::load("fixture-b").expect("second provider").fetched_at, 43);
            let retained = catalog_cache::save_migrated("fixture-a", catalog_cache::CachedCatalog {
                models: vec![json!({"id": "legacy-model"})],
                fetched_at: 1,
            }).expect("keep current cache");
            assert_eq!(retained.models[0]["id"], "first-model");
        },
    );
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
    run_blocking(|| async {
        runtime.config().write_key("externalSetting", &json!("keep")).await
    })?;
    assert!(gateway::set_debug_mode(true));
    assert!(gateway::debug_mode_enabled());
    let stored = run_blocking(|| async { runtime.config().load().await })?;
    assert_eq!(stored["debugMode"], json!(true));
    assert_eq!(stored["externalSetting"], json!("keep"));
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
    assert!(first.config().write_key("configMigrated", &json!(false)).await.is_err());
    assert_eq!(second.config().load().await?, replacement);

    let reserved: String =
        sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = 'configMigrated'")
            .fetch_one(&first.pool)
            .await
            .expect("read reserved fixture state");
    assert_eq!(reserved, "true");
    Ok(())
}

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn account_updates_preserve_encryption_order_and_revision() {
    let name = "AGENT2API_TEST_POSTGRES_URL";
    let url = std::env::var(name).expect("start the disposable PostgreSQL fixture");
    crate::test_support::isolated_with_env(
        concat!(module_path!(), "::account_updates_preserve_encryption_order_and_revision"),
        &[(name, &url)],
        || {
            // The account fixture reorders the entire queue. Credit and usage
            // tests seed their own accounts concurrently in the main fixture.
            let mut account_url = url::Url::parse(&url).expect("parse PostgreSQL fixture URL");
            account_url.set_path("/agent2api_account_fixture");
            crate::test_support::runtime()
                .block_on(check_account_updates(account_url.as_str()))
                .unwrap();
        },
    );
}

async fn check_account_updates(url: &str) -> Result<(), String> {
    let store = PostgresStore::connect(url).await?;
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
    let runtime_store = super::run_blocking(|| PostgresStore::connect(url))?;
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
    let collision = gateway.update_account(first.id(), &json!({"priority": second.priority()}))
        .expect_err("existing priority is reserved");
    assert_eq!(collision.status_code, 409);
    gateway.update_account(first.id(), &json!({"name": "Changed through gateway"}))
        .map_err(|error| error.to_string())?;
    let saved = accounts.load(first.id()).await?.expect("gateway edit persisted");
    assert_eq!(saved.record.name(), "Changed through gateway");
    assert_eq!(saved.record.to_value()["unknown"], json!({"keep": [1, 2, 3]}));
    gateway.remove_account(first.id()).map_err(|error| error.to_string())?;
    assert!(accounts.load(first.id()).await?.is_none());

    let epoch = "a".repeat(64);
    let born = "b".repeat(64);
    let marker = json!({"schema": 1, "dbEpoch": epoch, "born": born, "revision": 7});
    let imported = StoredAccount::from_value(json!({
        "id": "imported-monkeycode", "provider": "monkeycode", "priority": 50,
        "accessToken": "synthetic-old-token", "_hostCredentialVersion": marker,
    })).unwrap();
    let row = crate::server::core::account_store::sql::EncodedAccountRow::from_record(&imported)?;
    sqlx::query("INSERT INTO agent2api.kv (key,value) VALUES ('accountCredentialEpoch',$1)")
        .bind(&epoch)
        .execute(&store.pool)
        .await
        .map_err(|_| "seed fixture account epoch")?;
    // Import writes the exact encrypted row, including its last committed version.
    let imported_revision: i64 = sqlx::query_scalar(
        "INSERT INTO agent2api.accounts (id, provider, priority, data)
         VALUES ($1,$2,$3,$4) RETURNING revision",
    )
    .bind(row.id).bind(row.provider).bind(row.priority).bind(row.data)
    .fetch_one(&store.pool).await.map_err(|_| "seed fixture account")?;
    gateway.update_account(imported.id(), &json!({"name": "Preserve version"}))
        .map_err(|error| error.to_string())?;
    let current = accounts.load(imported.id()).await?.expect("imported account");
    assert_eq!(current.record.to_value()["_hostCredentialVersion"], marker);
    assert_ne!(current.revision, imported_revision);
    let mut replacement = current.record;
    replacement.set("accessToken", json!("synthetic-new-token"));
    replacement.set("_hostCredentialVersion", json!({"schema": 1, "revision": 999}));
    assert!(accounts.update_if_current(&replacement, current.revision).await?.is_some());
    let current = accounts.load(imported.id()).await?.expect("updated credential");
    let version = current.record.to_value()["_hostCredentialVersion"].clone();
    assert_eq!(version["revision"], 8);
    assert_eq!(version["born"], born);
    assert_eq!(version["dbEpoch"], epoch);

    let create_workbuddy = |uid| {
        gateway.add_account(
            &json!({"uid": uid, "accessToken": "synthetic-workbuddy-token"}),
            None,
            Some("workbuddy"),
        )
        .map_err(|error| error.to_string())
    };
    create_workbuddy("pg-queue-first")?;
    gateway.add_account(
        &json!({"uid": "pg-queue-intl", "accessToken": "synthetic-intl-token"}),
        None,
        Some("workbuddy-intl"),
    ).map_err(|error| error.to_string())?;
    create_workbuddy("pg-queue-second")?;
    let next = accounts.list_by_provider("workbuddy").await?;
    assert_eq!(next.len(), 2);
    assert_eq!(next[1].record.priority(), next[0].record.priority() + 1);
    let intl = accounts.load("user-pg-queue-intl").await?.expect("other provider remains in its group");
    assert!(intl.record.priority() > next[1].record.priority());

    create_workbuddy("pg-queue-first")?;
    let reordered = accounts.list_by_provider("workbuddy").await?;
    assert_eq!(reordered[0].record.id(), "user-pg-queue-second");
    assert_eq!(reordered[1].record.id(), "user-pg-queue-first");
    assert_eq!(reordered[1].record.priority(), next[0].record.priority());

    let wb_first = "user-pg-queue-first";
    let wb_second = "user-pg-queue-second";
    let revision_before = gateway.plugin_state_revision("workbuddy").expect("provider state revision");
    let stored = gateway.plugin_state_compare_exchange(
        "workbuddy", wb_first, "host.catalog.v1", 0, 1, json!({"fixture": true}),
    )?;
    assert_eq!(stored, json!({"updated": true, "revision": 1}));
    let stale = gateway.plugin_state_compare_exchange(
        "workbuddy", wb_first, "host.catalog.v1", 0, 1, json!({"fixture": false}),
    )?;
    assert_eq!(stale, json!({"updated": false, "revision": 1}));
    assert_eq!(gateway.plugin_state("workbuddy", wb_first, "host.catalog.v1")?["value"], json!({"fixture": true}));
    assert_ne!(gateway.plugin_state_revision("workbuddy"), Some(revision_before));
    let strict_key = "fixture.strict";
    assert_eq!(gateway.plugin_state_strict("workbuddy", wb_first, strict_key)?["present"], false);
    assert_eq!(
        gateway.plugin_state_compare_exchange_strict("workbuddy", wb_first, strict_key, 0, 1, json!({"value": 9}))?,
        json!({"updated": true, "revision": 1}),
    );
    assert_eq!(
        gateway.plugin_state_compare_exchange_strict("workbuddy", wb_first, strict_key, 0, 1, Value::Null)?,
        json!({"updated": false, "revision": 1}),
    );
    assert_eq!(gateway.plugin_state_strict("workbuddy", wb_first, strict_key)?["value"], json!({"value": 9}));
    assert!(gateway.plugin_state_strict("workbuddy-intl", wb_first, strict_key).is_err());
    let checkin_at = crate::server::logging::now_ms();
    assert!(gateway.mark_checkin(wb_first, checkin_at));
    assert!(gateway.mark_streak_days(wb_first, 4));
    assert!(gateway.set_needs_relogin(wb_first, Some("fixture expired")));
    assert!(gateway.needs_relogin(wb_first));
    assert!(gateway.set_needs_relogin(wb_first, None));
    assert!(gateway.mark_rate_limited(wb_first, "fixture-model", 429, None, None, "fixture").is_some());
    assert!(gateway.clear_rate_limit(wb_first, "fixture-model"));
    let observed = accounts.load(wb_first).await?.expect("persisted account updates").record;
    assert_eq!(observed.checkin_at(), checkin_at);
    assert_eq!(observed.get("streakDays"), Some(&json!(4)));
    assert!(!gateway.needs_relogin(wb_first));
    let wb_intl = "user-pg-queue-intl";
    let order = [wb_second, wb_first, wb_intl, imported.id(), second.id()].map(str::to_owned);
    let reordered = gateway.reorder_accounts(&order).map_err(|error| error.to_string())?;
    assert!(reordered["changed"].as_u64().unwrap() > 0);
    assert_eq!(gateway.reorder_accounts(&order).unwrap()["changed"], 0);
    for (priority, id) in order.iter().enumerate() {
        assert_eq!(accounts.load(id).await?.unwrap().record.priority(), priority as i64);
    }

    // The physically later WorkBuddy row fails after the first row has been
    // written. Both priority changes and their ciphertext updates roll back.
    let before = accounts.raw_by_provider("workbuddy").await?;
    sqlx::query(
        "ALTER TABLE agent2api.accounts ADD CONSTRAINT fixture_queue_write
         CHECK (id <> 'user-pg-queue-first' OR priority <> 0)",
    )
    .execute(&store.pool)
    .await
    .map_err(|_| "install fixture queue constraint")?;
    let mut swapped = order.clone();
    swapped.swap(0, 1);
    let failed = gateway.reorder_accounts(&swapped);
    sqlx::query("ALTER TABLE agent2api.accounts DROP CONSTRAINT fixture_queue_write")
        .execute(&store.pool)
        .await
        .map_err(|_| "remove fixture queue constraint")?;
    assert!(failed.is_err());
    assert_eq!(accounts.raw_by_provider("workbuddy").await?, before);

    let promoted = gateway.promote_to_front(imported.id()).map_err(|error| error.to_string())?;
    assert_eq!(promoted["changed"], true);
    assert_eq!(gateway.promote_to_front(imported.id()).unwrap()["changed"], false);
    assert_eq!(accounts.load(imported.id()).await?.unwrap().record.priority(), 0);
    let moved = gateway.move_account(imported.id(), "down").map_err(|error| error.to_string())?;
    assert_eq!(moved["swappedWith"]["id"], wb_second);
    assert_eq!(moved["newPriority"], 1);
    let maintained = accounts.load(imported.id()).await?.unwrap().record;
    assert_eq!(maintained.to_value()["_hostCredentialVersion"], version);
    assert_eq!(maintained.access_token(), "synthetic-new-token");
    let after = accounts.raw_by_provider("workbuddy").await?;
    assert_eq!(after.iter().map(|row| row.0).collect::<Vec<_>>(),
        before.iter().map(|row| row.0).collect::<Vec<_>>());

    let selected = [imported.id(), wb_second, "missing\0account"].map(str::to_owned);
    let invalid = gateway.batch_update(&selected, &json!({"maxConcurrent": 1000}));
    assert_eq!(invalid.unwrap_err().status_code, 400);

    // Failure on the second row rolls back the first row's encrypted update.
    let before_batch = accounts.load(imported.id()).await?.unwrap();
    sqlx::query(
        "ALTER TABLE agent2api.accounts ADD CONSTRAINT fixture_batch_update
         CHECK (id <> 'user-pg-queue-second' OR enabled)",
    )
    .execute(&store.pool)
    .await
    .map_err(|_| "install fixture batch update constraint")?;
    let disable = json!({"enabled": false});
    let failed = gateway.batch_update(&selected, &disable);
    sqlx::query("ALTER TABLE agent2api.accounts DROP CONSTRAINT fixture_batch_update")
        .execute(&store.pool)
        .await
        .map_err(|_| "remove fixture batch update constraint")?;
    assert_eq!(failed.unwrap_err().status_code, 500);
    let restored = accounts.load(imported.id()).await?.unwrap();
    assert_eq!(restored.revision, before_batch.revision);
    assert!(restored.record.enabled());

    let changed = gateway.batch_update(&selected, &disable).map_err(|error| error.to_string())?;
    assert_eq!(changed["ok"].as_array().unwrap().len(), 2);
    assert_eq!(changed["failed"][0]["id"], selected[2]);
    assert_eq!(changed["skipped"], json!([]));
    let current = accounts.load(imported.id()).await?.unwrap();
    assert!(!current.record.enabled());
    assert_eq!(current.record.to_value()["_hostCredentialVersion"], version);
    assert_eq!(current.record.access_token(), "synthetic-new-token");
    let no_op = gateway.batch_update(&selected[..2], &disable).map_err(|error| error.to_string())?;
    assert_eq!(no_op["ok"][0]["changes"], json!([]));
    assert_eq!(accounts.load(imported.id()).await?.unwrap().revision, current.revision);

    let stale = accounts.delete_batch(&[
        (wb_second, accounts.load(wb_second).await?.unwrap().revision),
        (imported.id(), before_batch.revision),
    ]).await;
    assert_eq!(stale.unwrap_err().status_code, 409);
    assert!(accounts.load(wb_second).await?.is_some());
    let deleted = gateway.batch_remove(&selected).map_err(|error| error.to_string())?;
    assert_eq!(deleted["removed"].as_array().unwrap().len(), 2);
    assert_eq!(deleted["failed"][0]["id"], selected[2]);
    assert!(accounts.load(wb_second).await?.is_none());
    assert!(accounts.load(imported.id()).await?.is_none());
    assert!(accounts.load(wb_intl).await?.is_some());

    let qoder_user = "synthetic-qoder-user";
    let legacy_id = "synthetic-qoder-legacy";
    let legacy = StoredAccount::from_value(json!({
        "id": legacy_id, "provider": "qoder", "mode": "global", "userId": qoder_user,
        "name": "User label", "priority": 500, "enabled": false, "addedAt": 123,
        "accessToken": "synthetic-legacy-token", "needsRelogin": true,
        "unknown": {"keep": [3, 4]},
    })).unwrap();
    assert!(accounts.insert(&legacy).await?.is_some());
    let legacy_position = accounts.raw_by_id(legacy_id).await?.unwrap().0;
    let explicit_proxy = json!({"source": "direct"});
    let public = json!({"name": "Plugin name", "uid": qoder_user});
    let login = |identity, provider, mode, token, proxy| gateway.plugin_upsert_account_with_source_and_proxy(
        identity, provider, "Re-login label",
        &json!({"userId": qoder_user, "mode": mode, "accessToken": token}),
        &public, false, "plugin", proxy,
    );
    let (account, proxy_saved) = login(
        "intl-login", "qoder-intl", "global", "synthetic-intl-token", Some(&explicit_proxy),
    )?;
    assert_eq!(account["id"], legacy_id);
    assert!(proxy_saved);
    let (domestic, _) = login("cn-login", "qoder", "cn", "synthetic-cn-token", None)?;
    assert_ne!(domestic["id"], legacy_id);
    let (updated, proxy_saved) = login(
        "intl-next-login", "qoder-intl", "global", "synthetic-intl-next-token", None,
    )?;
    assert_eq!(updated["id"], legacy_id);
    assert!(!proxy_saved);
    let saved = accounts.load(legacy_id).await?.unwrap().record.to_value();
    assert_eq!(saved["provider"], "qoder-intl");
    assert_eq!(saved["name"], "User label");
    assert_eq!(saved["enabled"], false);
    assert_eq!(saved["addedAt"], 123);
    assert_eq!(saved["proxy"], explicit_proxy);
    assert_eq!(saved["unknown"], json!({"keep": [3, 4]}));
    assert_eq!(saved["pluginSecret"]["accessToken"], "synthetic-intl-next-token");
    assert_eq!(saved["usageCredentialRevision"], 2);
    assert!(saved.get("needsRelogin").is_none());
    let (saved_position, ciphertext) = accounts.raw_by_id(legacy_id).await?.unwrap();
    assert_eq!(saved_position, legacy_position);
    assert!(ciphertext.starts_with("enc1:"));
    assert!(!ciphertext.contains("synthetic-intl-next-token"));
    assert_eq!(accounts.list_by_provider("qoder-intl").await?.len(), 1);
    assert_eq!(accounts.list_by_provider("qoder").await?.len(), 1);

    // Collision with another provider must leave the occupant intact.
    let conflict_id = domestic["id"].as_str().expect("new Qoder account ID");
    assert!(accounts.delete(conflict_id).await?);
    let occupant = StoredAccount::from_value(json!({
        "id": conflict_id, "provider": "synthetic-unrelated", "priority": 501,
    })).unwrap();
    assert!(accounts.insert(&occupant).await?.is_some());
    assert!(login("cn-login", "qoder", "cn", "synthetic-cn-other", None).is_err());
    assert_eq!(
        accounts.load(conflict_id).await?.unwrap().record.provider(),
        "synthetic-unrelated",
    );

    let custom_provider = "custom-fixture";
    let custom_id = "legacy-custom-fixture";
    let custom_key = "synthetic-custom-api-key";
    let legacy_custom = StoredAccount::from_value(json!({
        "id": custom_id, "provider": custom_provider, "priority": 600,
        "apiKey": custom_key, "name": "Existing custom account", "enabled": false,
        "unknown": {"keep": true},
    })).unwrap();
    assert!(accounts.insert(&legacy_custom).await?.is_some());
    let merged = gateway.add_custom_account(
        custom_provider,
        &json!({"apiKey": custom_key, "baseUrl": "https://fixture.invalid/v1/"}),
        None,
    ).map_err(|error| error.to_string())?;
    assert!(!merged.created);
    assert_eq!(merged.account["id"], custom_id);
    assert!(merged.account.get("apiKey").is_none());
    let stored = accounts.load(custom_id).await?.unwrap().record.to_value();
    assert_eq!(stored["priority"], 600);
    assert_eq!(stored["enabled"], false);
    assert_eq!(stored["unknown"]["keep"], true);
    assert_eq!(stored["baseUrl"], "https://fixture.invalid/v1");
    let cleared = gateway.clear_custom_base_url_overrides(custom_provider, "https://fixture.invalid/v1/")
        .map_err(|error| error.to_string())?;
    assert_eq!(cleared, ["Existing custom account"]);
    gateway.update_custom_base_url(custom_id, &json!("https://replacement.invalid"))
        .map_err(|error| error.to_string())?;
    gateway.update_custom_credentials(custom_id, &json!({"noAuth": true}))
        .map_err(|error| error.to_string())?;
    let stored = accounts.load(custom_id).await?.unwrap().record.to_value();
    assert_eq!(stored["baseUrl"], "https://replacement.invalid");
    assert_eq!(stored["noAuth"], true);
    assert_eq!(stored["apiKey"], "");
    let first = gateway.add_custom_account(custom_provider, &json!({"noAuth": true}), None)
        .map_err(|error| error.to_string())?;
    let second = gateway.add_custom_account(custom_provider, &json!({"noAuth": true}), None)
        .map_err(|error| error.to_string())?;
    assert!(first.created && second.created);
    assert_ne!(first.account["id"], second.account["id"]);
    assert_eq!(gateway.remove_custom_accounts(custom_provider).map_err(|error| error.to_string())?, 3);
    assert!(accounts.list_by_provider(custom_provider).await?.is_empty());

    let catpaw_id = "legacy-catpaw-balance-fixture";
    let zcode_id = "zcode-plan-claim-fixture";
    for (id, provider, priority) in [(catpaw_id, "catpaw", 700), (zcode_id, "zcode", 701)] {
        let record = StoredAccount::from_value(json!({
            "id": id, "provider": provider, "priority": priority,
            "enabled": true, "updatedAt": 1, "unknown": {"keep": true},
        })).unwrap();
        assert!(accounts.insert(&record).await?.is_some());
    }
    let token = "synthetic-catpaw-balance";
    assert_eq!(gateway.update_catpaw_balance_token(catpaw_id, &json!(format!("Bearer {token}")))
        .map_err(|error| error.to_string())?.len(), 1);
    let catpaw = accounts.load(catpaw_id).await?.unwrap();
    assert_eq!(catpaw.record.to_value()["balanceToken"], token);
    assert_eq!(catpaw.record.to_value()["unknown"]["keep"], true);
    assert!(catpaw.record.to_value().get("pluginSecret").is_none());
    assert!(gateway.update_catpaw_balance_token(catpaw_id, &json!(token))
        .map_err(|error| error.to_string())?.is_empty());
    assert_eq!(accounts.load(catpaw_id).await?.unwrap().revision, catpaw.revision);
    gateway.update_catpaw_balance_token(catpaw_id, &serde_json::Value::Null)
        .map_err(|error| error.to_string())?;
    assert!(accounts.load(catpaw_id).await?.unwrap().record.to_value().get("balanceToken").is_none());

    assert!(!gateway.update_zcode_plan(zcode_id, &json!("start-plan"))
        .map_err(|error| error.to_string())?.is_empty());
    let zcode = accounts.load(zcode_id).await?.unwrap();
    let at = crate::server::logging::now_ms();
    assert!(gateway.mark_zcode_claim(zcode_id, "fixture-plan", at));
    assert!(gateway.mark_zcode_claim(zcode_id, "fixture-plan", at - 1));
    let saved = accounts.load(zcode_id).await?.unwrap().record.to_value();
    assert_eq!(saved["zcodePlan"], "start-plan");
    assert_eq!(saved["claimAt"], at);
    assert_eq!(saved["claimPlans"]["fixture-plan"], at);
    assert_eq!(saved["updatedAt"], zcode.record.to_value()["updatedAt"]);
    assert_eq!(saved["unknown"]["keep"], true);
    check_account_catalog_changes(&store, url).await
}

async fn check_account_catalog_changes(store: &PostgresStore, url: &str) -> Result<(), String> {
    let writer = PostgresStore::connect(url).await?;
    let accounts = store.accounts();
    let provider = "fixture-account-catalog";
    let moved_provider = "fixture-account-catalog-moved";
    let changing = "fixture-catalog-changing";
    let unchanged = "fixture-catalog-unchanged";
    let original_data = r#"{"models":["first"]}"#;
    let replacement_data = r#"{"models":["second"]}"#;
    let mut orders = Vec::new();
    for id in [changing, unchanged] {
        let order: i64 = sqlx::query_scalar(
            "INSERT INTO agent2api.accounts (id, provider, priority, data)
             VALUES ($1, $2, 1, $3) RETURNING storage_order",
        )
        .bind(id)
        .bind(provider)
        .bind(original_data)
        .fetch_one(&writer.pool)
        .await
        .expect("insert fixture account");
        orders.push(order);
    }

    let original = accounts.catalog_changes(provider, None).await?;
    assert_eq!(
        original.rows,
        orders
            .iter()
            .map(|order| (*order, Some(original_data.to_owned())))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        accounts.provider_state_revision(provider).await?,
        original.revision
    );
    assert!(accounts
        .catalog_changes(provider, Some(&original.versions))
        .await?
        .rows
        .is_empty());

    sqlx::query("UPDATE agent2api.accounts SET data = $2 WHERE id = $1")
        .bind(changing)
        .bind(replacement_data)
        .execute(&writer.pool)
        .await
        .expect("update catalog through a separate client");
    let updated = accounts
        .catalog_changes(provider, Some(&original.versions))
        .await?;
    assert_eq!(updated.rows, [(orders[0], Some(replacement_data.to_owned()))]);
    assert_eq!(updated.versions[&orders[0]].0, original.versions[&orders[0]].0);
    assert_ne!(updated.revision, original.revision);

    sqlx::query("UPDATE agent2api.accounts SET provider = $2 WHERE id = $1")
        .bind(changing)
        .bind(moved_provider)
        .execute(&writer.pool)
        .await
        .expect("move fixture account to another provider");
    let removed = accounts
        .catalog_changes(provider, Some(&updated.versions))
        .await?;
    assert_eq!(removed.rows, [(orders[0], None)]);
    let moved = accounts.catalog_changes(moved_provider, None).await?;
    assert_eq!(moved.rows, [(orders[0], Some(replacement_data.to_owned()))]);

    sqlx::query("DELETE FROM agent2api.accounts WHERE id IN ($1, $2)")
        .bind(changing)
        .bind(unchanged)
        .execute(&writer.pool)
        .await
        .expect("delete fixture accounts");
    let deleted = accounts
        .catalog_changes(provider, Some(&removed.versions))
        .await?;
    assert_eq!(deleted.rows, [(orders[1], None)]);
    assert!(deleted.versions.is_empty());
    Ok(())
}
