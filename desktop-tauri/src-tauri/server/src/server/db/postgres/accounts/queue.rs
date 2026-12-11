use sqlx::PgConnection;

use crate::server::core::account_store::priority::{grouped_queue_order, QueueEntry};
use crate::server::core::account_store::state::AccountState;
use crate::server::core::account_store::AccountStoreError;
use crate::server::core::panel_events::{self, Change};

use super::{
    decode_data, external_triggers, maintains_credential_version, prepare_postgres_write,
    storage_error, AccountRepository, EncodedAccountRow, StoredAccount,
};

impl AccountRepository<'_> {
    pub(crate) async fn edit_routing<T>(
        &self,
        edit: impl FnOnce(&mut [StoredAccount]) -> Result<(T, Vec<(&'static str, String)>), String>,
    ) -> Result<T, String> {
        let mut tx = self.begin_write().await?;
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT id, provider, data FROM agent2api.accounts ORDER BY storage_order FOR UPDATE",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?;
        let mut accounts = Vec::with_capacity(rows.len());
        for (id, provider, data) in &rows {
            let record = decode_data(data).map_err(|error| error.describe().to_owned())?;
            if record.id() != id || record.provider() != *provider {
                return Err("账号记录与数据库不一致，路由配置未保存".into());
            }
            accounts.push(record);
        }
        let original_fields: Vec<_> = accounts.iter()
            .map(|record| (record.enabled(), record.priority())).collect();
        let (output, settings) = edit(&mut accounts)?;
        let changes: Vec<_> = accounts.iter().zip(&rows).zip(original_fields)
            .filter(|((record, _), old)| (record.enabled(), record.priority()) != *old)
            .collect();
        if !changes.is_empty() {
            let epoch: Option<String> = sqlx::query_scalar(
                "SELECT value FROM agent2api.kv WHERE key = 'accountCredentialEpoch' FOR SHARE",
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?;
            let triggers = external_triggers(&mut tx).await?;
            for ((record, (_, provider, data)), _) in &changes {
                write_existing(&mut tx, record, provider, data, epoch.as_deref(), triggers).await?;
            }
        }
        for (key, value) in settings {
            sqlx::query(
                "INSERT INTO agent2api.kv (key, value) VALUES ($1, $2)
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
            )
            .bind(key)
            .bind(value)
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        }
        tx.commit().await.map_err(storage_error)?;
        if !changes.is_empty() {
            panel_events::notify(Change::Accounts);
        }
        Ok(output)
    }

    /// Read, validate and persist one queue edit under the account writer lock.
    /// Existing accounts stay in their original physical storage order.
    pub(crate) async fn edit_queue<T>(
        &self,
        edit: impl FnOnce(&mut AccountState) -> Result<T, AccountStoreError>,
    ) -> Result<(AccountState, T, usize), AccountStoreError> {
        let mut tx = self.begin_write().await.map_err(queue_error)?;
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT id, provider, data FROM agent2api.accounts ORDER BY storage_order FOR UPDATE",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|error| queue_error(storage_error(error)))?;
        let mut state = AccountState::default();
        let mut originals = std::collections::HashMap::with_capacity(rows.len());
        for (id, provider, data) in rows {
            let record = match decode_data(&data) {
                Ok(record) if record.id() == id => record,
                Ok(_) => return Err(queue_error("账号记录 ID 与数据库不一致".to_string())),
                Err(_) if !maintains_credential_version(&provider) => continue,
                Err(error) => return Err(queue_error(error.describe().to_owned())),
            };
            originals.insert(
                id,
                (provider, data, record.priority(), record.get("updatedAt").cloned()),
            );
            state.accounts.push(record);
        }
        let result = edit(&mut state)?;
        let candidates = state.accounts.iter().filter_map(|record| {
            let original = originals.get(record.id())?;
            let changed = record.priority() != original.2
                || record.get("updatedAt") != original.3.as_ref();
            changed.then_some((record, &original.0, &original.1))
        }).collect::<Vec<_>>();
        let changed = candidates.len();
        if changed > 0 {
            let epoch: Option<String> = sqlx::query_scalar(
                "SELECT value FROM agent2api.kv WHERE key = 'accountCredentialEpoch' FOR SHARE",
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(|error| queue_error(storage_error(error)))?;
            let triggers = external_triggers(&mut tx).await.map_err(queue_error)?;
            for (record, provider, data) in candidates {
                write_existing(&mut tx, record, provider, data, epoch.as_deref(), triggers)
                    .await.map_err(queue_error)?;
            }
        }
        tx.commit().await.map_err(|error| queue_error(storage_error(error)))?;
        if changed > 0 {
            panel_events::notify(Change::Accounts);
            crate::server::core::cloud_sync::auto_sync::on_table_change("accounts");
        }
        Ok((state, result, changed))
    }

    pub(crate) async fn used_priorities(&self, exclude_id: &str) -> Result<Vec<i64>, String> {
        sqlx::query_scalar("SELECT priority FROM agent2api.accounts WHERE id <> $1")
            .bind(exclude_id)
            .fetch_all(self.pool)
            .await
            .map_err(storage_error)
    }

    /// New and replaced accounts are appended to physical order. For a new
    /// account, keep each provider's priorities contiguous under the same lock.
    pub(crate) async fn put(
        &self,
        record: &StoredAccount,
        expected_revision: Option<i64>,
    ) -> Result<bool, String> {
        let mut tx = self.begin_write().await?;
        let saved = Self::put_in(&mut tx, record, expected_revision).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(saved)
    }

    pub(super) async fn put_in(
        conn: &mut PgConnection,
        record: &StoredAccount,
        expected_revision: Option<i64>,
    ) -> Result<bool, String> {
        let original: Option<(i64, String, String)> = sqlx::query_as(
            "SELECT revision, data, provider FROM agent2api.accounts WHERE id = $1 FOR UPDATE",
        )
        .bind(record.id())
        .fetch_optional(&mut *conn)
        .await
        .map_err(storage_error)?;
        if original.as_ref().map(|(revision, _, _)| *revision) != expected_revision {
            return Ok(false);
        }
        let taken: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM agent2api.accounts WHERE priority = $1 AND id <> $2)",
        )
        .bind(record.priority())
        .bind(record.id())
        .fetch_one(&mut *conn)
        .await
        .map_err(storage_error)?;
        if taken {
            return Ok(false);
        }

        let epoch: Option<String> = sqlx::query_scalar(
            "SELECT value FROM agent2api.kv WHERE key = 'accountCredentialEpoch' FOR SHARE",
        )
        .fetch_optional(&mut *conn)
        .await
        .map_err(storage_error)?;
        let triggers = external_triggers(conn).await?;
        let original = original.as_ref().map(|(_, data, provider)| (data.as_str(), provider.as_str()));
        let prepared = prepare_postgres_write(record, original, epoch.clone(), triggers, true)?;
        let row = EncodedAccountRow::from_record(&prepared)?;

        let tail_provider: Option<String> = sqlx::query_scalar(
            "SELECT provider FROM agent2api.accounts WHERE id <> $1
             ORDER BY priority DESC, storage_order DESC LIMIT 1",
        )
        .bind(&row.id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(storage_error)?;
        let normalize = original.is_none() && tail_provider.is_some_and(|provider| provider != row.provider);
        if original.is_some() {
            sqlx::query("DELETE FROM agent2api.accounts WHERE id = $1")
                .bind(&row.id)
                .execute(&mut *conn)
                .await
                .map_err(storage_error)?;
        }
        sqlx::query(
            "INSERT INTO agent2api.accounts (id, provider, priority, enabled, added_at, data)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(row.id)
        .bind(row.provider)
        .bind(row.priority)
        .bind(row.enabled)
        .bind(row.added_at)
        .bind(row.data)
        .execute(&mut *conn)
        .await
        .map_err(storage_error)?;

        if normalize {
            normalize_queue(conn, epoch.as_deref(), triggers).await?;
        }
        Ok(true)
    }
}

async fn normalize_queue(
    conn: &mut PgConnection,
    epoch: Option<&str>,
    triggers: bool,
) -> Result<(), String> {
    let rows: Vec<(String, String, i64, i64, String)> = sqlx::query_as(
        "SELECT id, provider, priority, added_at, data FROM agent2api.accounts ORDER BY storage_order",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(storage_error)?;
    let entries = rows.iter().map(|(id, provider, priority, added_at, _)| QueueEntry {
        id,
        provider,
        priority: *priority,
        added_at: *added_at,
    }).collect::<Vec<_>>();
    let ordered = grouped_queue_order(&entries);
    let mut rows = rows.into_iter().map(|row| (row.0.clone(), row)).collect::<std::collections::HashMap<_, _>>();
    for (index, id) in ordered.into_iter().enumerate() {
        let (_, provider, priority, _, data) = rows.remove(&id).expect("queue entry was read above");
        let next = index as i64;
        if next == priority {
            continue;
        }
        let mut record = match decode_data(&data) {
            Ok(record) => record,
            Err(_) if !maintains_credential_version(&provider) => continue,
            Err(error) => return Err(error.describe().to_owned()),
        };
        record.set_priority(next);
        write_existing(conn, &record, &provider, &data, epoch, triggers).await?;
    }
    Ok(())
}

async fn write_existing(
    conn: &mut PgConnection,
    record: &StoredAccount,
    provider: &str,
    data: &str,
    epoch: Option<&str>,
    triggers: bool,
) -> Result<(), String> {
    let prepared = prepare_postgres_write(
        record,
        Some((data, provider)),
        epoch.map(str::to_owned),
        triggers,
        false,
    )?;
    let row = EncodedAccountRow::from_record(&prepared)?;
    let affected = sqlx::query(
        "UPDATE agent2api.accounts SET provider = $2, priority = $3, enabled = $4,
                added_at = $5, data = $6, revision = nextval('agent2api.account_revision')
         WHERE id = $1",
    )
    .bind(row.id)
    .bind(row.provider)
    .bind(row.priority)
    .bind(row.enabled)
    .bind(row.added_at)
    .bind(row.data)
    .execute(&mut *conn)
    .await
    .map_err(storage_error)?
    .rows_affected();
    if affected != 1 {
        return Err("排序期间账号记录发生变化".to_string());
    }
    Ok(())
}

fn queue_error(message: String) -> AccountStoreError {
    AccountStoreError::new(message, 500)
}
