//! Gateway configuration storage contract. SQLite's old-file fallback is a
//! runtime policy in the caller, not a property of the persisted snapshot.

use serde_json::{Map, Value};

use super::sql;
#[cfg(feature = "postgres-backend")]
use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::db::{schema, Db};

/// The old-file migration is complete when this reserved key is present.
pub(crate) const KEY_CONFIG_MIGRATED: &str = "configMigrated";

/// The configuration rows and migration marker from the same read.
#[derive(Default)]
pub(crate) struct ConfigSnapshot {
    pub(crate) raw: Map<String, Value>,
    pub(crate) migrated: bool,
}

impl ConfigSnapshot {
    #[cfg(feature = "postgres-backend")]
    pub(crate) fn from_rows(rows: impl IntoIterator<Item = (String, Option<String>)>) -> Self {
        let mut snapshot = Self::default();
        for (key, value) in rows {
            snapshot.add_row(key, value);
        }
        snapshot
    }

    pub(super) fn add_row(&mut self, key: String, value: Option<String>) {
        if key == KEY_CONFIG_MIGRATED {
            self.migrated = true;
        }
        if schema::is_reserved(&key) {
            return;
        }
        // A malformed legacy value only affects that setting.
        if let Some(parsed) = value.and_then(|text| serde_json::from_str(&text).ok()) {
            self.raw.insert(key, parsed);
        }
    }
}

/// Configuration storage selected during bootstrap.
pub(super) enum ConfigStore {
    Sqlite(Db),
    #[cfg(feature = "postgres-backend")]
    Postgres(PostgresStore),
}

impl ConfigStore {
    pub(super) fn uses_legacy_file(&self) -> bool {
        matches!(self, Self::Sqlite(_))
    }

    pub(super) fn read_snapshot(&self) -> Result<ConfigSnapshot, String> {
        match self {
            Self::Sqlite(db) => db
                .with(sql::read_snapshot_conn)
                .ok_or_else(|| "数据库不可用".to_string())?
                .map_err(|error| format!("读取配置快照失败: {error}")),
            #[cfg(feature = "postgres-backend")]
            Self::Postgres(store) => run_blocking(|| async { store.config().read_snapshot().await }),
        }
    }

    pub(super) fn replace(&self, raw: &Map<String, Value>) -> Result<Vec<String>, String> {
        match self {
            Self::Sqlite(db) => db
                .with(|conn| sql::write_conn(conn, raw))
                .ok_or_else(|| "数据库不可用".to_string())?,
            #[cfg(feature = "postgres-backend")]
            Self::Postgres(store) => run_blocking(|| async { store.config().replace(raw).await }),
        }
    }

    pub(super) fn write_key(&self, key: &str, value: &Value) -> Result<(), String> {
        match self {
            Self::Sqlite(db) => db
                .with(|conn| sql::upsert(conn, key, value))
                .ok_or_else(|| "数据库不可用".to_string())?,
            #[cfg(feature = "postgres-backend")]
            Self::Postgres(store) => {
                run_blocking(|| async { store.config().write_key(key, value).await })
            }
        }
    }

    pub(super) fn write_key_and_remove(
        &self,
        key: &str,
        value: &Value,
        remove_key: &str,
    ) -> Result<(), String> {
        match self {
            Self::Sqlite(db) => db
                .with(|conn| sql::write_key_and_remove_conn(conn, key, value, remove_key))
                .ok_or_else(|| "数据库不可用".to_string())?,
            #[cfg(feature = "postgres-backend")]
            Self::Postgres(store) => {
                run_blocking(|| async { store.config().write_key_and_remove(key, value, remove_key).await })
            }
        }
    }
}

pub(crate) fn encode_config_entry(key: &str, value: &Value) -> Result<String, String> {
    if schema::is_reserved(key) {
        return Err(format!("配置键与保留键同名，拒绝写入: {key}"));
    }
    serde_json::to_string(value).map_err(|error| format!("配置项 {key} 序列化失败: {error}"))
}

pub(crate) fn stale_config_keys(
    keys: impl IntoIterator<Item = String>,
    raw: &Map<String, Value>,
) -> Vec<String> {
    keys.into_iter()
        .filter(|key| {
            !schema::is_reserved(key)
                && !super::sql::PROTECTED_CONFIG_KEYS.contains(&key.as_str())
                && !raw.contains_key(key)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::{debug_mode_enabled, init, reload, set_debug_mode};
    use super::KEY_CONFIG_MIGRATED;
    use crate::server::db::test_temp::TempDb;
    use crate::test_support;

    #[test]
    fn gateway_config_boot_and_reload_use_the_sqlite_store() {
        test_support::isolated(
            concat!(module_path!(), "::gateway_config_boot_and_reload_use_the_sqlite_store"),
            || {
                let (db, _temp) = TempDb::open("config-store");
                db.with(|conn| {
                    conn.execute(
                        "INSERT INTO kv (key, value) VALUES (?1, 'true'), ('debugMode', 'true')",
                        [KEY_CONFIG_MIGRATED],
                    )
                })
                .unwrap()
                .unwrap();
                assert!(init(Some(db.clone())).debug_mode());

                assert!(set_debug_mode(false));
                assert!(!debug_mode_enabled());
                let (mode, marker): (String, String) = db
                    .with(|conn| {
                        conn.query_row(
                            "SELECT setting.value, marker.value
                             FROM kv AS setting, kv AS marker
                             WHERE setting.key = 'debugMode' AND marker.key = ?1",
                            [KEY_CONFIG_MIGRATED],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                    })
                    .unwrap()
                    .unwrap();
                assert_eq!(mode, "false");
                assert_eq!(marker, "true");

                db.with(|conn| {
                    conn.execute("UPDATE kv SET value = 'true' WHERE key = 'debugMode'", [])
                })
                .unwrap()
                .unwrap();
                assert!(reload().debug_mode());
            },
        );
    }
}
