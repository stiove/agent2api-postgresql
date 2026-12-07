use std::collections::{HashMap, HashSet};

use crate::server::core::account_store::AccountStoreError;
use crate::server::core::panel_events::{self, Change};

use super::{decode_row, storage_error, AccountRepository, StoredAccount, StoredAccountVersion};

impl AccountRepository<'_> {
    /// Read the selected accounts and their versions in one statement.
    pub(crate) async fn load_batch(
        &self,
        ids: &[String],
    ) -> Result<HashMap<String, StoredAccountVersion>, AccountStoreError> {
        // A PostgreSQL TEXT key cannot contain NUL, so those IDs are absent.
        let ids: Vec<String> = ids
            .iter()
            .filter(|id| !id.as_bytes().contains(&0))
            .cloned()
            .collect();
        let rows: Vec<(String, String, i64)> = sqlx::query_as(
            "SELECT id, data, revision FROM agent2api.accounts WHERE id = ANY($1)",
        )
        .bind(&ids[..])
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)
        .map_err(batch_error)?;
        Ok(rows
            .into_iter()
            .filter_map(|(id, data, revision)| {
                let stored = decode_row((data, revision)).ok()?;
                (stored.record.id() == id).then_some((id, stored))
            })
            .collect())
    }

    /// Recheck every edited row's version. A stale or failed write rolls back the batch.
    pub(crate) async fn update_batch(
        &self,
        records: &[(&StoredAccount, i64)],
    ) -> Result<(), AccountStoreError> {
        let mut tx = self.begin_write().await.map_err(batch_error)?;
        let mut new_revisions = HashMap::new();
        for &(record, revision) in records {
            let expected = new_revisions.get(record.id()).copied().unwrap_or(revision);
            let written = Self::update_in(&mut tx, record, expected)
                .await
                .map_err(batch_error)?
                .ok_or_else(batch_conflict)?;
            new_revisions.insert(record.id(), written);
        }
        tx.commit().await.map_err(storage_error).map_err(batch_error)?;
        notify_accounts_changed();
        Ok(())
    }

    pub(crate) async fn delete_batch(&self, records: &[(&str, i64)]) -> Result<(), AccountStoreError> {
        let mut tx = self.begin_write().await.map_err(batch_error)?;
        let mut deleted = HashSet::new();
        for &(id, revision) in records {
            if deleted.insert(id)
                && !Self::delete_in(&mut tx, id, Some(revision))
                    .await
                    .map_err(batch_error)?
            {
                return Err(batch_conflict());
            }
        }
        tx.commit().await.map_err(storage_error).map_err(batch_error)?;
        notify_accounts_changed();
        Ok(())
    }
}

fn batch_conflict() -> AccountStoreError {
    AccountStoreError::new("账号在批量操作期间发生变化，请刷新后重试", 409)
}

fn batch_error(message: String) -> AccountStoreError {
    AccountStoreError::new(message, 500)
}

fn notify_accounts_changed() {
    panel_events::notify(Change::Accounts);
    crate::server::core::cloud_sync::auto_sync::on_table_change("accounts");
}
