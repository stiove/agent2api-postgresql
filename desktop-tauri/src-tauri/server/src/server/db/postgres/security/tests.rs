use super::*;
use crate::server::db::postgres::PostgresStore;

const TTL: i64 = 100_000;
const GRACE: i64 = 60;

fn pair(access: &str, refresh: &str) -> PanelTokenPair {
    PanelTokenPair::new(access, TTL, refresh, TTL)
}

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn admin_and_session_transitions_are_atomic() {
    let name = "AGENT2API_TEST_POSTGRES_URL";
    let url = std::env::var(name)
        .expect("start the disposable PostgreSQL fixture");
    crate::test_support::isolated_with_env(
        concat!(module_path!(), "::admin_and_session_transitions_are_atomic"),
        &[(name, &url)],
        || crate::test_support::runtime().block_on(check_panel_security(&url)).unwrap(),
    );
}

async fn check_panel_security(url: &str) -> Result<(), String> {
    let (first, second) =
        tokio::try_join!(PostgresStore::connect(url), PostgresStore::connect(url))?;
    let first = SecurityRepository::new(&first.pool);
    let second = SecurityRepository::new(&second.pool);
    let admin = PanelAdministrator {
        username: "fixture-admin".into(),
        hash: "fixture-admin-password-hash".into(),
    };
    let (setup_a, setup_b) = tokio::try_join!(
        first.setup_administrator(&admin),
        second.setup_administrator(&admin),
    )?;
    assert_ne!(setup_a, setup_b);
    let (secret_a, secret_b) =
        tokio::try_join!(first.challenge_secret(), second.challenge_secret())?;
    assert!(secret_a == secret_b);
    assert_eq!(secret_a.len(), 64);

    assert!(
        first
            .issue_session(&admin, "primary", &pair("access-0", "refresh-0"), 10)
            .await?
    );
    assert!(
        second
            .issue_session(&admin, "another", &pair("unrelated-a", "unrelated-r"), 10)
            .await?
    );
    // A rejected second pair must leave the refresh used for the attempt live.
    assert!(first
        .rotate_session(
            &["refresh-0"],
            &pair("unrelated-a", "collision-r"),
            19,
            GRACE,
        )
        .await
        .is_err());
    assert!(second.has_live_refresh(&["refresh-0"], 19).await?);
    let pair_a = pair("access-1", "refresh-1");
    let pair_b = pair("access-2", "refresh-2");
    let (first_result, second_result) = tokio::try_join!(
        first.rotate_session(&["refresh-0"], &pair_a, 20, GRACE),
        second.rotate_session(&["refresh-0"], &pair_b, 20, GRACE),
    )?;
    assert_eq!(first_result, RefreshOutcome::Issued);
    assert_eq!(second_result, RefreshOutcome::Issued);
    assert!(!first.has_live_refresh(&["refresh-0"], 21).await?);
    assert!(first.has_live_refresh(&["refresh-1"], 21).await?);
    assert!(second.has_live_refresh(&["refresh-2"], 21).await?);

    // A stale cookie listed before a live refresh cannot revoke its chain.
    assert_eq!(
        second
            .rotate_session(
                &["refresh-0", "refresh-1"],
                &pair("access-3", "refresh-3"),
                90,
                GRACE
            )
            .await?,
        RefreshOutcome::Issued
    );
    assert!(first.has_live_access(&["access-3"], 91).await?);
    assert_eq!(
        first
            .rotate_session(&["refresh-0"], &pair("unused-a", "unused-r"), 91, GRACE)
            .await?,
        RefreshOutcome::ReplayRevoked
    );
    assert!(
        !second
            .has_live_access(&["access-0", "access-1", "access-2", "access-3"], 92)
            .await?
    );
    assert!(
        !second
            .has_live_refresh(&["refresh-2", "refresh-3"], 92)
            .await?
    );
    assert!(second.has_live_access(&["unrelated-a"], 92).await?);

    assert!(
        first
            .issue_session(&admin, "spare", &pair("spare-a", "spare-r"), 92)
            .await?
    );
    let (changed_a, changed_b) = tokio::try_join!(
        first.replace_password(&admin, "new-admin-hash", &["unrelated-a"], 95),
        second.replace_password(&admin, "new-admin-hash", &["unrelated-a"], 95),
    )?;
    assert_ne!(changed_a, changed_b);
    assert!(second
        .administrator()
        .await?
        .is_some_and(|admin| admin.hash == "new-admin-hash"));
    assert!(
        !first
            .issue_session(&admin, "stale", &pair("stale-a", "stale-r"), 96)
            .await?
    );
    assert!(first.has_live_access(&["unrelated-a"], 96).await?);
    assert!(first.has_live_refresh(&["unrelated-r"], 96).await?);
    assert!(!first.has_live_refresh(&["spare-r"], 96).await?);

    let stored: Vec<String> = sqlx::query_scalar(
        "SELECT value FROM agent2api.kv WHERE key IN ('panelAccessSessions', 'panelTokens')",
    )
    .fetch_all(first.pool)
    .await
    .map_err(storage_error)?;
    assert_eq!(stored.len(), 2);
    assert!(!stored
        .iter()
        .any(|value| value.contains("unrelated-a") || value.contains("unrelated-r")));
    second
        .revoke_session(&["unrelated-a"], &["unrelated-r"], 97)
        .await?;
    assert!(!first.has_live_access(&["unrelated-a"], 98).await?);
    assert!(!first.has_live_refresh(&["unrelated-r"], 98).await?);

    let runtime = crate::server::db::postgres::run_blocking(|| PostgresStore::connect(url))?;
    let runtime_admin = PanelAdministrator {
        username: admin.username,
        hash: crate::server::access::hash_password("synthetic-password")?,
    };
    let previous = first.administrator().await?.expect("existing fixture administrator");
    assert!(first.replace_password(&previous, &runtime_admin.hash, &[], 100).await?);
    crate::server::access::attach_postgres(runtime.clone())?;
    assert!(crate::server::access::panel_auth_enabled());
    assert!(crate::server::access::login_session(&runtime_admin.username, "wrong-password")?.is_none());
    let issued = crate::server::access::login_session(&runtime_admin.username, "synthetic-password")?
        .expect("credential login with PostgreSQL");
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("x-panel-token", issued.access_token.parse().unwrap());
    headers.insert("x-panel-refresh", issued.refresh_token.parse().unwrap());
    assert!(crate::server::access::session_valid(&headers));
    assert!(first.has_live_access(&[&issued.access_token], crate::server::logging::now_ms()).await?);
    let refreshed = crate::server::access::rotate_panel_session(&headers)?
        .expect("refresh from PostgreSQL");
    headers.insert("x-panel-token", refreshed.access_token.parse().unwrap());
    headers.insert("x-panel-refresh", refreshed.refresh_token.parse().unwrap());
    assert!(crate::server::access::session_valid(&headers));
    crate::server::access::revoke_panel_session(&headers)?;
    assert!(!crate::server::access::session_valid(&headers));
    assert!(crate::server::access::rotate_panel_session(&headers)?.is_none());
    assert!(crate::server::access::postgres_challenge_secret().expect("PostgreSQL captcha backend")? == secret_a);

    runtime.pool.close().await;
    assert!(crate::server::access::panel_auth_enabled());
    assert!(!crate::server::access::session_valid(&headers));
    assert!(crate::server::access::login_session(&runtime_admin.username, "synthetic-password").is_err());
    Ok(())
}
