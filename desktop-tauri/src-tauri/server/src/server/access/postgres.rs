use super::{access_candidates, now_ms, random_hex, refresh_candidates, IssuedSession, PanelAdministrator};
use super::{ACCESS_TTL, REFRESH_TTL, ROTATION_GRACE_MS};
use crate::server::db::postgres::{run_blocking, PanelTokenPair, PostgresStore, RefreshOutcome};
use axum::http::HeaderMap;

pub(super) fn issue(store: &PostgresStore, expected: &PanelAdministrator) -> Result<Option<IssuedSession>, String> {
    let now = now_ms();
    let issued = IssuedSession::generate();
    let pair = token_pair(&issued, now);
    let chain = random_hex(16);
    let saved = run_blocking(|| async { store.security().issue_session(expected, &chain, &pair, now).await })?;
    Ok(saved.then_some(issued))
}

pub(super) fn rotate(store: &PostgresStore, headers: &HeaderMap) -> Result<Option<IssuedSession>, String> {
    let candidates = refresh_candidates(headers);
    if candidates.is_empty() {
        return Ok(None);
    }
    let candidates = candidates.iter().map(String::as_str).collect::<Vec<_>>();
    let now = now_ms();
    let issued = IssuedSession::generate();
    let pair = token_pair(&issued, now);
    let outcome = run_blocking(|| async {
        store.security().rotate_session(&candidates, &pair, now, ROTATION_GRACE_MS).await
    })?;
    Ok((outcome == RefreshOutcome::Issued).then_some(issued))
}

pub(super) fn revoke(store: &PostgresStore, headers: &HeaderMap) -> Result<(), String> {
    let access = access_candidates(headers);
    let refresh = refresh_candidates(headers);
    let access = access.iter().map(String::as_str).collect::<Vec<_>>();
    let refresh = refresh.iter().map(String::as_str).collect::<Vec<_>>();
    if access.is_empty() && refresh.is_empty() {
        return Ok(());
    }
    run_blocking(|| async { store.security().revoke_session(&access, &refresh, now_ms()).await })
}

fn token_pair(issued: &IssuedSession, now: i64) -> PanelTokenPair {
    PanelTokenPair::new(
        &issued.access_token,
        now + ACCESS_TTL.as_millis() as i64,
        &issued.refresh_token,
        now + REFRESH_TTL.as_millis() as i64,
    )
}
