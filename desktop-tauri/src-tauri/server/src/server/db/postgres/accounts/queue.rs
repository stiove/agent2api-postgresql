use sqlx::PgConnection;

use crate::server::core::account_store::priority::{grouped_queue_order, QueueEntry};

use super::{
    decode_data, external_triggers, maintains_credential_version, prepare_postgres_write,
    storage_error, AccountRepository, EncodedAccountRow, StoredAccount,
};

impl AccountRepository<'_> {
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
        let original: Option<(i64, String, String)> = sqlx::query_as(
            "SELECT revision, data, provider FROM agent2api.accounts WHERE id = $1 FOR UPDATE",
        )
        .bind(record.id())
        .fetch_optional(&mut *tx)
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
        .fetch_one(&mut *tx)
        .await
        .map_err(storage_error)?;
        if taken {
            return Ok(false);
        }

        let epoch: Option<String> = sqlx::query_scalar(
            "SELECT value FROM agent2api.kv WHERE key = 'accountCredentialEpoch' FOR SHARE",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage_error)?;
        let triggers = external_triggers(&mut tx).await?;
        let original = original.as_ref().map(|(_, data, provider)| (data.as_str(), provider.as_str()));
        let prepared = prepare_postgres_write(record, original, epoch.clone(), triggers, true)?;
        let row = EncodedAccountRow::from_record(&prepared)?;

        let tail_provider: Option<String> = sqlx::query_scalar(
            "SELECT provider FROM agent2api.accounts WHERE id <> $1
             ORDER BY priority DESC, storage_order DESC LIMIT 1",
        )
        .bind(&row.id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage_error)?;
        let normalize = original.is_none() && tail_provider.is_some_and(|provider| provider != row.provider);
        if original.is_some() {
            sqlx::query("DELETE FROM agent2api.accounts WHERE id = $1")
                .bind(&row.id)
                .execute(&mut *tx)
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
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;

        if normalize {
            normalize_queue(&mut tx, epoch.as_deref(), triggers).await?;
        }
        tx.commit().await.map_err(storage_error)?;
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
        let prepared = prepare_postgres_write(
            &record,
            Some((&data, &provider)),
            epoch.map(str::to_owned),
            triggers,
            false,
        )?;
        let row = EncodedAccountRow::from_record(&prepared)?;
        sqlx::query(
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
        .map_err(storage_error)?;
    }
    Ok(())
}
