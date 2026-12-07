use rusqlite::OptionalExtension;

#[cfg(feature = "postgres-backend")]
use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::db::Db;

#[derive(Clone, Default)]
pub(crate) enum CacheStorage {
    #[default]
    Disabled,
    Sqlite(Db),
    #[cfg(feature = "postgres-backend")]
    Postgres(PostgresStore),
}

impl From<Option<Db>> for CacheStorage {
    fn from(db: Option<Db>) -> Self {
        db.map(Self::Sqlite).unwrap_or_default()
    }
}

impl CacheStorage {
    // These are opportunistic caches. A database failure is a cache miss,
    // consistent with their existing fallback to built-in or fetched values.
    pub(crate) fn load(&self, key: &str) -> Option<String> {
        match self {
            Self::Disabled => None,
            Self::Sqlite(db) => db.with(|conn| {
                conn.query_row("SELECT value FROM kv WHERE key = ?1", [key], |row| row.get(0))
                    .optional()
                    .ok()
                    .flatten()
            })?,
            #[cfg(feature = "postgres-backend")]
            Self::Postgres(db) => run_blocking(|| async { db.reserved_value(key).await })
                .ok()
                .flatten(),
        }
    }

    pub(crate) fn save(&self, key: &str, text: &str) -> bool {
        match self {
            Self::Disabled => false,
            Self::Sqlite(db) => db
                .with(|conn| conn.execute(
                    "INSERT INTO kv (key, value) VALUES (?1, ?2)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    [key, text],
                ))
                .is_some_and(|result| result.is_ok()),
            #[cfg(feature = "postgres-backend")]
            Self::Postgres(db) => {
                run_blocking(|| async { db.set_reserved_value(key, text).await }).is_ok()
            }
        }
    }

    pub(crate) async fn save_async(&self, key: String, text: String) {
        if matches!(self, Self::Disabled) {
            return;
        }
        let storage = self.clone();
        let _ = crate::server::core::blocking::run(move || storage.save(&key, &text)).await;
    }
}
