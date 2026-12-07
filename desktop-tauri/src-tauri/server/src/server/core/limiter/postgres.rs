use std::sync::OnceLock;

use crate::server::db::postgres::PostgresStore;

static STORE: OnceLock<PostgresStore> = OnceLock::new();

pub(super) fn install(store: PostgresStore) -> Result<(), String> {
    STORE.set(store).map_err(|_| "PostgreSQL 限流存储已初始化".to_owned())
}

pub(super) fn store() -> Option<&'static PostgresStore> {
    STORE.get()
}
