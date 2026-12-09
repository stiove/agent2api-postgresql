use super::{read_rows, state::{AccountState, StoredAccount}, AccountStore};
#[cfg(feature = "postgres-backend")]
use crate::server::db::postgres::{run_blocking, PostgresStore};

impl AccountStore {
    pub(super) fn read_record(&self, id: &str) -> Option<StoredAccount> {
        #[cfg(feature = "postgres-backend")]
        if let Some(store) = self.postgres() {
            return postgres_record(store, id);
        }
        let db = self.database()?;
        let raw = {
            let _guard = self.guard();
            db.with(|conn| read_rows::by_id(conn, id)).and_then(Result::ok).flatten()?
        };
        match read_rows::decode(raw) {
            Ok((_, record)) => Some(record),
            Err(error) => {
                super::sql::warn_load_failure("按 id 读取账号", &format!("账号 {id} 读不出来：{}", error.describe()));
                None
            }
        }
    }

    pub(super) fn read_provider(&self, provider: &str) -> Vec<StoredAccount> {
        #[cfg(feature = "postgres-backend")]
        if let Some(store) = self.postgres() {
            return postgres_provider(store, provider);
        }
        let Some(db) = self.database() else { return Vec::new() };
        let rows = {
            let _guard = self.guard();
            db.with(|conn| read_rows::provider(conn, provider)).and_then(Result::ok).unwrap_or_default()
        };
        read_rows::decode_many(rows, &format!("读取 {provider} 的账号"))
            .into_iter().map(|(_, record)| record).collect()
    }

    pub(super) fn read_state(&self) -> AccountState {
        #[cfg(feature = "postgres-backend")]
        if let Some(store) = self.postgres() {
            return postgres_state(store);
        }
        let Some(db) = self.database() else { return AccountState::default() };
        let result = {
            let _guard = self.guard();
            db.with(|conn| {
                Ok::<_, rusqlite::Error>((read_rows::all(conn)?, super::sql::load_priority_scope(conn)?))
            }).and_then(Result::ok)
        };
        let Some((rows, priority_scope)) = result else { return AccountState::default() };
        let accounts = read_rows::decode_many(rows, "读取全部账号")
            .into_iter().map(|(_, record)| record).collect();
        AccountState { accounts, priority_scope }
    }
}

#[cfg(feature = "postgres-backend")]
fn raw_row((rowid, data): (i64, String)) -> read_rows::RawAccount {
    read_rows::RawAccount { rowid, data }
}

#[cfg(feature = "postgres-backend")]
pub(super) fn postgres_record(store: &PostgresStore, id: &str) -> Option<StoredAccount> {
    let record = run_blocking(|| async { store.accounts().raw_by_id(id).await })
        .ok()
        .flatten()?;
    read_rows::decode(raw_row(record)).ok().map(|(_, record)| record)
}

#[cfg(feature = "postgres-backend")]
pub(super) fn postgres_provider(store: &PostgresStore, provider: &str) -> Vec<StoredAccount> {
    let rows = run_blocking(|| async { store.accounts().raw_by_provider(provider).await })
        .unwrap_or_default();
    read_rows::decode_many(rows.into_iter().map(raw_row).collect(), "读取 PostgreSQL 提供商账号")
        .into_iter()
        .map(|(_, record)| record)
        .collect()
}

#[cfg(feature = "postgres-backend")]
pub(super) fn postgres_snapshot(store: &PostgresStore) -> Option<(Vec<(i64, StoredAccount)>, Option<String>)> {
    let (rows, scope) = run_blocking(|| async { store.accounts().raw_snapshot().await }).ok()?;
    Some((read_rows::decode_many(rows.into_iter().map(raw_row).collect(), "读取 PostgreSQL 账号"), scope))
}

#[cfg(feature = "postgres-backend")]
pub(super) fn postgres_state(store: &PostgresStore) -> AccountState {
    let Some((rows, priority_scope)) = postgres_snapshot(store) else {
        return AccountState::default();
    };
    AccountState {
        accounts: rows.into_iter().map(|(_, record)| record).collect(),
        priority_scope,
    }
}
