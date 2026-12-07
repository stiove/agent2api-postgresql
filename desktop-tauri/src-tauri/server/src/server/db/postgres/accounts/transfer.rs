use std::collections::{HashMap, HashSet};

use crate::server::core::account_store::sql::{prepare_postgres_import, warn_load_failure};
use crate::server::core::account_store::state::AccountState;
use crate::server::core::account_store::AccountStoreError;
use crate::server::core::panel_events::{self, Change};

use super::{
    decode_data, external_triggers, maintains_credential_version, storage_error, AccountRepository,
};

impl AccountRepository<'_> {
    pub(crate) async fn import_accounts<T>(
        &self,
        merge: impl FnOnce(&mut AccountState, &[i64]) -> T,
    ) -> Result<T, AccountStoreError> {
        let mut tx = self.begin_write().await.map_err(import_error)?;
        let rows: Vec<(String, String, i64, String)> = sqlx::query_as(
            "SELECT id, provider, priority, data FROM agent2api.accounts
             ORDER BY storage_order FOR UPDATE",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(sql_error)?;

        let mut state = AccountState::default();
        let mut originals = HashMap::with_capacity(rows.len());
        let mut unreadable = HashSet::new();
        let mut priorities = Vec::with_capacity(rows.len());
        for (id, provider, priority, data) in rows {
            priorities.push(priority);
            let record = match decode_data(&data) {
                Ok(record) if record.id() == id => record,
                Ok(_) => return Err(import_error("账号记录 ID 与数据库不一致")),
                Err(error) if maintains_credential_version(&provider) => {
                    return Err(import_error(error.describe()));
                }
                Err(_) => {
                    unreadable.insert(id);
                    continue;
                }
            };
            originals.insert(id, (data, provider));
            state.accounts.push(record);
        }

        // Merge over the same locked rows that will be written. Physical IDs and
        // priorities of unreadable rows still belong to those rows.
        let result = merge(&mut state, &priorities);
        let epoch: Option<String> = sqlx::query_scalar(
            "SELECT value FROM agent2api.kv WHERE key = 'accountCredentialEpoch' FOR SHARE",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        let triggers = external_triggers(&mut tx).await.map_err(import_error)?;
        let mut changed = false;
        for incoming in &state.accounts {
            if unreadable.contains(incoming.id()) {
                return Err(import_error("导入账号 ID 已被不可读的原记录占用"));
            }
            let original = originals
                .get(incoming.id())
                .map(|(data, provider)| (data.as_str(), provider.as_str()));
            let Some(row) = prepare_postgres_import(incoming, original, epoch.as_deref(), triggers)
                .map_err(import_error)?
            else {
                continue;
            };
            let statement = if original.is_some() {
                "UPDATE agent2api.accounts SET provider = $2, priority = $3, enabled = $4,
                        added_at = $5, data = $6, revision = nextval('agent2api.account_revision')
                 WHERE id = $1"
            } else {
                "INSERT INTO agent2api.accounts (id, provider, priority, enabled, added_at, data)
                 VALUES ($1, $2, $3, $4, $5, $6)"
            };
            let affected = sqlx::query(statement)
                .bind(row.id)
                .bind(row.provider)
                .bind(row.priority)
                .bind(row.enabled)
                .bind(row.added_at)
                .bind(row.data)
                .execute(&mut *tx)
                .await
                .map_err(sql_error)?
                .rows_affected();
            if affected != 1 {
                return Err(import_error("导入期间账号记录发生变化"));
            }
            changed = true;
        }
        tx.commit().await.map_err(sql_error)?;

        if !unreadable.is_empty() {
            warn_load_failure(
                "导入账号",
                &format!("{} 条原记录解密或解析失败，已保留", unreadable.len()),
            );
        }
        if changed {
            panel_events::notify(Change::Accounts);
            crate::server::core::cloud_sync::auto_sync::on_table_change("accounts");
        }
        Ok(result)
    }
}

fn import_error(message: impl Into<String>) -> AccountStoreError {
    AccountStoreError::new(message, 500)
}

fn sql_error(error: sqlx::Error) -> AccountStoreError {
    import_error(storage_error(error))
}
