use crate::server::core::account_store::{
    desktop_launch::PostgresLaunchSource,
    sql::decode_data,
    state::StoredAccount,
};

use super::{storage_error, AccountRepository};

type SourceRow = (i64, i64, i64, String, Option<String>);
const WRITE_UNCONFIRMED: &str = "账号凭证写回结果未确认";
const READ_SOURCE: &str = "SELECT storage_order, added_at, revision, data,
        (SELECT value FROM agent2api.kv WHERE key = 'accountCredentialEpoch')
    FROM agent2api.accounts WHERE id = $1 AND provider = $2";

impl AccountRepository<'_> {
    pub(crate) async fn desktop_launch_account(
        &self,
        id: &str,
        provider: &str,
    ) -> Result<(PostgresLaunchSource, StoredAccount), String> {
        let row = sqlx::query_as(READ_SOURCE)
            .bind(id)
            .bind(provider)
            .fetch_optional(self.pool)
            .await
            .map_err(storage_error)?;
        let (source, _, record) = decode_source(id, provider, row)?;
        Ok((source, record))
    }

    pub(crate) async fn update_desktop_launch_account(
        &self,
        id: &str,
        provider: &str,
        source: &PostgresLaunchSource,
        update: impl FnOnce(&mut StoredAccount) -> Result<(), String>,
        current: impl Fn() -> Result<(), String>,
    ) -> Result<(), String> {
        current()?;
        let mut tx = self.begin_write().await.map_err(|_| "账号凭证写回不可用")?;
        sqlx::query("SET LOCAL synchronous_commit = on")
            .execute(&mut *tx)
            .await
            .map_err(|_| "账号凭证写回不可用")?;
        let row = sqlx::query_as(
            "SELECT storage_order, added_at, revision, data,
                    (SELECT value FROM agent2api.kv WHERE key = 'accountCredentialEpoch' FOR SHARE)
             FROM agent2api.accounts WHERE id = $1 AND provider = $2 FOR UPDATE",
        )
        .bind(id)
        .bind(provider)
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage_error)?;
        let (observed, revision, mut record) = decode_source(id, provider, row)?;
        if &observed != source {
            return Err("账号存储或记录在启动准备期间已变化，请重新发起操作".into());
        }
        current()?;
        update(&mut record)?;
        let saved_revision = Self::update_in(&mut tx, &record, revision)
            .await
            .map_err(|_| "账号凭证写回失败")?
            .ok_or("账号在启动准备期间已变化，请重新发起操作")?;
        let saved_row = sqlx::query_as(READ_SOURCE)
            .bind(id)
            .bind(provider)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| WRITE_UNCONFIRMED)?;
        let (saved_source, observed_revision, saved) =
            decode_source(id, provider, saved_row).map_err(|_| WRITE_UNCONFIRMED)?;
        const CHECKED_FIELDS: &[&str] = &[
            "pluginIdentity", "desktop", "pluginSecret", "pluginPublic",
            "accessToken", "refreshToken", "expiresAt",
        ];
        if &saved_source != source
            || observed_revision != saved_revision
            || CHECKED_FIELDS.iter().any(|key| saved.get(key) != record.get(key))
            || saved.proxy() != record.proxy()
        {
            tx.rollback().await.map_err(|_| WRITE_UNCONFIRMED)?;
            return Err("账号凭证写回校验失败".into());
        }
        current()?;
        tx.commit().await.map_err(|_| WRITE_UNCONFIRMED)?;
        crate::server::core::panel_events::notify(crate::server::core::panel_events::Change::Accounts);
        crate::server::core::cloud_sync::auto_sync::on_table_change("accounts");
        Ok(())
    }
}

fn decode_source(
    id: &str,
    provider: &str,
    row: Option<SourceRow>,
) -> Result<(PostgresLaunchSource, i64, StoredAccount), String> {
    let (storage_order, added_at, revision, data, credential_epoch) = row.ok_or("账号原始记录不可确认")?;
    let record = decode_data(&data).map_err(|_| "账号凭证不可读")?;
    if record.id() != id || record.provider() != provider {
        return Err("账号不属于当前提供商".into());
    }
    Ok((PostgresLaunchSource { storage_order, added_at, credential_epoch }, revision, record))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use serde_json::json;

    use super::*;
    use crate::server::db::postgres::PostgresStore;

    #[tokio::test]
    #[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
    async fn desktop_launch_writeback_fences_cancelled_and_stale_sources() -> Result<(), String> {
        const ID: &str = "postgres-launch-source-fixture";
        const PROVIDER: &str = "qoder-intl";
        let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
            .expect("start the disposable PostgreSQL fixture");
        let db = PostgresStore::connect(&url).await?;
        let accounts = db.accounts();
        let old_secret = json!({"accessToken": "fixture-old-token"});
        let new_secret = json!({"accessToken": "fixture-new-token"});
        let original = StoredAccount::from_value(json!({
            "id": ID,
            "provider": PROVIDER,
            "priority": 9983,
            "addedAt": 1790000000000_i64,
            "pluginSecret": old_secret,
        })).expect("valid synthetic account");
        assert!(accounts.insert(&original).await?.is_some());
        let (source, captured) = accounts.desktop_launch_account(ID, PROVIDER).await?;
        assert_eq!(captured.get("pluginSecret"), Some(&old_secret));

        let update = |record: &mut StoredAccount| {
            record.set("pluginSecret", new_secret.clone());
            Ok(())
        };
        let checks = Cell::new(0);
        let cancelled = accounts.update_desktop_launch_account(ID, PROVIDER, &source, update, || {
            checks.set(checks.get() + 1);
            if checks.get() == 3 {
                return Err("cancelled before commit".into());
            }
            Ok(())
        }).await;
        assert_eq!(cancelled.as_ref().map_err(String::as_str), Err("cancelled before commit"));
        let (_, unchanged) = accounts.desktop_launch_account(ID, PROVIDER).await?;
        assert_eq!(unchanged.get("pluginSecret"), Some(&old_secret));

        let stale_epoch = PostgresLaunchSource {
            credential_epoch: Some("fixture-stale-epoch".to_owned()),
            storage_order: source.storage_order,
            added_at: source.added_at,
        };
        assert!(accounts.update_desktop_launch_account(ID, PROVIDER, &stale_epoch, update, || Ok(())).await.is_err());
        accounts.update_desktop_launch_account(ID, PROVIDER, &source, update, || Ok(())).await?;
        let (confirmed, updated) = accounts.desktop_launch_account(ID, PROVIDER).await?;
        assert!(confirmed == source);
        assert_eq!(updated.get("pluginSecret"), Some(&new_secret));

        assert!(accounts.delete(ID).await?);
        assert!(accounts.insert(&original).await?.is_some());
        assert!(accounts.update_desktop_launch_account(ID, PROVIDER, &source, update, || Ok(())).await.is_err());
        let (_, recreated) = accounts.desktop_launch_account(ID, PROVIDER).await?;
        assert_eq!(recreated.get("pluginSecret"), Some(&old_secret));
        assert!(accounts.delete(ID).await?);
        Ok(())
    }
}
