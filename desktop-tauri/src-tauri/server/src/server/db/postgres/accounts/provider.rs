use serde_json::Value;
use sqlx::PgConnection;

use crate::server::core::account_store::plugin_accounts::ProviderAccountUpsert;
use crate::server::core::account_store::priority::next_free_priority;
use crate::server::core::panel_events::{self, Change};
use crate::server::db::Durable;

use super::{decode_row, storage_error, AccountRepository, StoredAccount, StoredAccountVersion};

impl AccountRepository<'_> {
    /// Compare and update a provider's credential or ledger against the locked row.
    pub(crate) async fn edit_plugin_account(
        &self,
        id: &str,
        edit: impl FnOnce(&mut StoredAccount) -> Result<bool, String>,
    ) -> Result<bool, String> {
        let mut tx = self.begin_write().await?;
        let Some(mut account) = locked_account(&mut tx, id).await? else {
            return Err(format!("账号 {id} 不存在"));
        };
        let updated = edit(&mut account.record)?;
        if updated && Self::update_in(&mut tx, &account.record, account.revision).await?.is_none() {
            return Err("账号在保存期间发生变化".to_string());
        }
        tx.commit().await.map_err(storage_error)?;
        if updated {
            panel_events::notify(Change::Accounts);
            crate::server::core::cloud_sync::auto_sync::on_table_change("accounts");
        }
        Ok(updated)
    }

    pub(crate) async fn edit_strict_plugin_state(
        &self,
        id: &str,
        edit: impl FnOnce(Option<&mut StoredAccount>) -> Result<(Value, bool), String>,
    ) -> Durable<Value, String> {
        let transaction = async {
            let mut tx = self.begin_write().await?;
            // Acknowledged writes must reach WAL even if the session uses async commits.
            sqlx::query("SET LOCAL synchronous_commit = on")
                .execute(&mut *tx)
                .await
                .map_err(storage_error)?;
            let mut account = locked_account(&mut tx, id).await?;
            let (result, updated) = match edit(account.as_mut().map(|account| &mut account.record)) {
                Ok(result) => result,
                Err(error) => {
                    tx.rollback().await.map_err(storage_error)?;
                    return Ok(Durable::Rejected(error));
                }
            };
            if updated {
                let account = account.ok_or("账号在保存期间消失")?;
                let revision = Self::update_in(&mut tx, &account.record, account.revision)
                    .await?.ok_or("账号在保存期间发生变化")?;
                let saved = locked_account(&mut tx, id).await?.ok_or("账号保存后未能回读")?;
                if saved.revision != revision
                    || saved.record.get("provider") != account.record.get("provider")
                    || saved.record.get("pluginState") != account.record.get("pluginState")
                {
                    tx.rollback().await.map_err(storage_error)?;
                    return Ok(Durable::Unconfirmed);
                }
            }
            tx.commit().await.map_err(storage_error)?;
            if updated {
                panel_events::notify(Change::Accounts);
                crate::server::core::cloud_sync::auto_sync::on_table_change("accounts");
            }
            Ok::<_, String>(Durable::Committed(result))
        };
        transaction.await.unwrap_or(Durable::Unconfirmed)
    }

    /// Resolve the provider identity, preserve existing account fields, and
    /// verify the written payload under the same writer lock.
    pub(crate) async fn upsert_provider(
        &self,
        upsert: ProviderAccountUpsert<'_>,
    ) -> Result<(StoredAccount, bool), String> {
        let providers = upsert.matching_providers()?;
        let mut tx = self.begin_write().await?;
        let records: Vec<(String, String, i64)> = sqlx::query_as(
            "SELECT id, data, revision FROM agent2api.accounts
             WHERE provider = ANY($1) ORDER BY storage_order FOR UPDATE",
        )
        .bind(&providers)
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?;
        let records = records
            .into_iter()
            .map(|(id, data, revision)| decode_identified(&id, data, revision).map(|row| row.record))
            .collect::<Result<Vec<_>, String>>()?;
        let occupied = match upsert.identity_hint() {
            Some(id) => locked_account(&mut tx, id).await.map(|row| row.map(|row| row.record)),
            None => Ok(None),
        };
        let (id, existing) = upsert.select(records, occupied)?;
        let current = locked_account(&mut tx, &id).await?;
        if current.is_some() && existing.is_none() {
            return Err(upsert.collision_error().to_string());
        }
        if current.is_some() != existing.is_some()
            || current.as_ref().zip(existing.as_ref())
                .is_some_and(|(current, old)| current.record.provider() != old.provider())
        {
            return Err("账号身份或存在状态已变化，未覆盖原账号，请重新添加".to_string());
        }

        let priority = if let Some(current) = current.as_ref() {
            current.record.priority()
        } else {
            let used: Vec<i64> = sqlx::query_scalar("SELECT priority FROM agent2api.accounts")
                .fetch_all(&mut *tx)
                .await
                .map_err(storage_error)?;
            let priority = next_free_priority(&used);
            if used.contains(&priority) {
                return Err("账号优先级号段已满".to_string());
            }
            priority
        };
        let revision = current.as_ref().map(|row| row.revision);
        let record = upsert.record(&id, current.map(|row| row.record), priority);
        let persisted = match revision {
            Some(revision) => Self::update_in(&mut tx, &record, revision).await?.is_some(),
            None => Self::put_in(&mut tx, &record, None).await?,
        };
        if !persisted {
            return Err("账号在保存期间发生变化，请重新添加".to_string());
        }
        let saved = locked_account(&mut tx, &id)
            .await?
            .ok_or_else(|| "保存账号后未能回读，账号与代理均未提交".to_string())?
            .record;
        let proxy_saved = upsert.validate_readback(&record, &saved)?;
        tx.commit().await.map_err(storage_error)?;
        panel_events::notify(Change::Accounts);
        crate::server::core::cloud_sync::auto_sync::on_table_change("accounts");
        Ok((saved, proxy_saved))
    }
}

async fn locked_account(conn: &mut PgConnection, id: &str) -> Result<Option<StoredAccountVersion>, String> {
    if id.contains('\0') {
        return Ok(None);
    }
    let row: Option<(String, i64)> = sqlx::query_as(
        "SELECT data, revision FROM agent2api.accounts WHERE id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(conn)
    .await
    .map_err(storage_error)?;
    row.map(|(data, revision)| decode_identified(id, data, revision)).transpose()
}

fn decode_identified(id: &str, data: String, revision: i64) -> Result<StoredAccountVersion, String> {
    let row = decode_row((data, revision))?;
    if row.record.id() != id {
        return Err("账号记录 ID 与数据库不一致".to_string());
    }
    Ok(row)
}
