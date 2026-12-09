use crate::server::{db::Db, ServerState};
#[cfg(feature = "postgres-backend")]
use crate::server::db::postgres::{run_blocking, PostgresStore};

pub(super) enum ExternalChanges {
    Disabled,
    Sqlite(Db, Option<i64>),
    #[cfg(feature = "postgres-backend")]
    Postgres(PostgresStore, Option<[i64; 4]>),
}

impl ExternalChanges {
    pub(super) fn new(state: &ServerState) -> Self {
        #[cfg(feature = "postgres-backend")]
        if let Some(db) = state.postgres() {
            let mut source = Self::Postgres(db.clone(), None);
            source.changed();
            return source;
        }
        let mut source = state.db().map_or(Self::Disabled, |db| Self::Sqlite(db.clone(), None));
        source.changed();
        source
    }

    pub(super) fn changed(&mut self) -> bool {
        match self {
            Self::Disabled => false,
            Self::Sqlite(db, previous) => {
                let version = db.with(|conn| {
                    conn.pragma_query_value(None, "data_version", |row| row.get::<_, i64>(0)).ok()
                }).flatten();
                version.is_some_and(|version| previous.replace(version).is_some_and(|old| old != version))
            }
            #[cfg(feature = "postgres-backend")]
            Self::Postgres(db, previous) => {
                let Ok(version) = run_blocking(|| async {
                    db.request_stats().external_panel_revision().await
                }) else {
                    return false;
                };
                let Some(old) = previous.replace(version) else { return false };
                if old == version {
                    return false;
                }
                crate::server::db::invalidate_query_caches();
                if old[1..=2] != version[1..=2] {
                    crate::server::core::usage_records::reload_facts();
                }
                true
            }
        }
    }
}
