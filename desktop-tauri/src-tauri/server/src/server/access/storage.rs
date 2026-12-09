//! Panel security records shared by SQLite and PostgreSQL. The SQLite adapter
//! keeps its existing best-effort session persistence and legacy KV layout.

use serde::{Deserialize, Serialize};

use crate::server::db::Db;

// Session and administrator keys are reserved by db::schema so replacing
// configuration cannot remove an active session or change its administrator.
pub(crate) const ADMIN_KEY: &str = "panelAdmin";
pub(crate) const ACCESS_KEY: &str = "panelAccessSessions";
pub(crate) const REFRESH_KEY: &str = "panelTokens";

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PanelAdministrator {
    pub hash: String,
    pub username: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct AccessRecord {
    /// SHA-256 digest of the client token.
    pub(crate) hash: String,
    pub(crate) session: String,
    /// Absolute Unix milliseconds, independent of the gateway process.
    pub(crate) expires_at: i64,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct RefreshRecord {
    /// SHA-256 digest of the client token.
    pub(crate) hash: String,
    pub(crate) session: String,
    pub(crate) expires_at: i64,
    pub(crate) rotated: bool,
    /// Older histories lack this time and remain outside the grace window.
    #[serde(default)]
    pub(crate) rotated_at: i64,
}

pub(super) struct SqliteSecurityStore(Db);

impl SqliteSecurityStore {
    pub(super) fn new(db: Db) -> Self {
        Self(db)
    }

    pub(super) fn administrator(&self) -> Option<PanelAdministrator> {
        self.get_json(ADMIN_KEY)
    }

    /// First registration wins, including when called by startup seeding.
    pub(super) fn setup_administrator(&self, admin: &PanelAdministrator) -> Result<bool, String> {
        let payload = serde_json::to_string(admin).map_err(|_| "写入管理员账号失败".to_owned())?;
        let changed = self.0.with_mut(|conn| {
            conn.execute(
                "INSERT INTO kv (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO NOTHING",
                rusqlite::params![ADMIN_KEY, payload],
            )
        })
        .and_then(Result::ok)
        .ok_or_else(|| "写入管理员账号失败".to_owned())?;
        Ok(changed > 0)
    }

    pub(super) fn replace_administrator(&self, admin: &PanelAdministrator) -> Result<(), String> {
        let payload = serde_json::to_string(admin).map_err(|_| "写入新密码失败".to_owned())?;
        match self.put(ADMIN_KEY, &payload) {
            Some(changed) if changed > 0 => Ok(()),
            _ => Err("写入新密码失败".to_owned()),
        }
    }

    pub(super) fn read_access(&self) -> Option<Vec<AccessRecord>> {
        self.get_json(ACCESS_KEY)
    }

    pub(super) fn write_access(&self, records: &[AccessRecord]) {
        self.put_session_records(ACCESS_KEY, records);
    }

    pub(super) fn read_refresh(&self) -> Option<Vec<RefreshRecord>> {
        self.get_json(REFRESH_KEY)
    }

    pub(super) fn write_refresh(&self, records: &[RefreshRecord]) {
        self.put_session_records(REFRESH_KEY, records);
    }

    fn get_json<T: serde::de::DeserializeOwned>(&self, key: &str) -> Option<T> {
        serde_json::from_str(&self.get(key)?).ok()
    }

    fn put_session_records(&self, key: &str, records: &[impl Serialize]) {
        let payload = serde_json::to_string(records).unwrap_or_else(|_| "[]".to_owned());
        let _ = self.put(key, &payload);
    }

    pub(super) fn get(&self, key: &str) -> Option<String> {
        self.0.with(|conn| {
            conn.query_row(
                "SELECT value FROM kv WHERE key = ?1",
                [key],
                |row| row.get(0),
            )
        })
        .and_then(Result::ok)
    }

    pub(super) fn put(&self, key: &str, value: &str) -> Option<usize> {
        self.0.with_mut(|conn| {
            conn.execute(
                "INSERT INTO kv (key, value) VALUES (?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                rusqlite::params![key, value],
            )
        })
        .and_then(Result::ok)
    }
}

#[cfg(test)]
mod tests {
    use axum::http::{header, HeaderMap, HeaderValue};

    use crate::server::db::test_temp::TempDb;
    use crate::test_support;

    use super::{ACCESS_KEY, REFRESH_KEY};
    use crate::server::access::{
        admin_username, attach_db, kv_get, revoke_session, session_valid, setup_admin, sha256_hex,
        IssuedSession, ACCESS_COOKIE,
    };

    #[test]
    fn panel_entry_points_persist_only_session_digests() {
        test_support::isolated(
            concat!(module_path!(), "::panel_entry_points_persist_only_session_digests"),
            || {
                let (db, _temp) = TempDb::open("panel-session-store");
                attach_db(Some(db));
                assert!(setup_admin("fixture", "fixture-hash").unwrap());
                assert!(!setup_admin("other", "other-hash").unwrap());
                assert_eq!(admin_username().as_deref(), Some("fixture"));

                let session = IssuedSession::new_session();
                let mut headers = HeaderMap::new();
                let pair = format!(
                    "{ACCESS_COOKIE}={}.{}",
                    session.access_token, session.refresh_token
                );
                headers.insert(header::COOKIE, HeaderValue::from_str(&pair).unwrap());
                assert!(session_valid(&headers));
                for (key, token) in [
                    (ACCESS_KEY, &session.access_token),
                    (REFRESH_KEY, &session.refresh_token),
                ] {
                    let payload = kv_get(key).expect("persisted session set");
                    assert!(payload.contains(&sha256_hex(token)));
                    assert!(!payload.contains(token.as_str()));
                }
                revoke_session(&headers);
                assert!(!session_valid(&headers));
                assert_eq!(kv_get(ACCESS_KEY).as_deref(), Some("[]"));
                assert_eq!(kv_get(REFRESH_KEY).as_deref(), Some("[]"));
            },
        );
    }
}
