use serde_json::Value;
use tokio::time::Instant;

use crate::server::config::error_policy::CooldownScope;
use crate::server::core::account_store::sql::stream_limits::{
    decode_source, merge, source, unavailable, validate_target, LimitUpdate, PatchedLimits,
    PostgresStamp, WriteBoundary, MAX_ROW,
};

use super::AccountRepository;

impl AccountRepository<'_> {
    pub(crate) async fn capture_workbuddy_stream_limit(
        &self,
        id: &str,
        model: &str,
    ) -> Result<PostgresStamp, String> {
        validate_target(id, model)?;
        let row: Option<SourceRow> = sqlx::query_as(
            "SELECT storage_order, revision, xmin::text, data,
                    (SELECT value FROM agent2api.kv WHERE key='accountCredentialEpoch')
             FROM agent2api.accounts
             WHERE id=$1 AND provider='workbuddy' AND octet_length(data)<=$2",
        )
        .bind(id)
        .bind(MAX_ROW as i64)
        .fetch_optional(self.pool)
        .await
        .map_err(|_| unavailable())?;
        let (storage_order, revision, xmin, data, credential_epoch) =
            row.ok_or_else(unavailable)?;
        let record = decode_source(id, &data)?;
        Ok(PostgresStamp {
            id: id.to_string(),
            model: model.to_string(),
            storage_order,
            revision,
            xmin,
            credential_epoch,
            source: source(&record),
        })
    }

    pub(crate) async fn apply_workbuddy_stream_limit(
        &self,
        stamp: PostgresStamp,
        update: &LimitUpdate<'_>,
        boundary: &WriteBoundary<'_>,
    ) -> Result<Value, String> {
        boundary.check()?;
        let timeout_ms = boundary.deadline.saturating_duration_since(Instant::now())
            .as_millis().clamp(1, 5_000);
        let lock_timeout = format!("{timeout_ms}ms");
        let mut tx = self.begin_write_with_lock_timeout(&lock_timeout)
            .await
            .map_err(|_| unavailable())?;
        boundary.check()?;
        let row: Option<SourceRow> = sqlx::query_as(
            "SELECT a.storage_order, a.revision, a.xmin::text, a.data,
                    (SELECT value FROM agent2api.kv WHERE key='accountCredentialEpoch' FOR SHARE)
             FROM agent2api.accounts a
             WHERE a.id=$1 AND a.provider='workbuddy' AND octet_length(a.data)<=$2
             FOR UPDATE OF a",
        )
        .bind(&stamp.id)
        .bind(MAX_ROW as i64)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| unavailable())?;
        let (storage_order, revision, xmin, data, credential_epoch) =
            row.ok_or_else(unavailable)?;
        if storage_order != stamp.storage_order || revision != stamp.revision
            || xmin != stamp.xmin || credential_epoch != stamp.credential_epoch
        {
            return Err(unavailable());
        }
        let record = decode_source(&stamp.id, &data)?;
        if source(&record) != stamp.source {
            return Err(unavailable());
        }
        let provider_state = if update.scope == CooldownScope::Provider {
            sqlx::query_scalar::<_, String>(
                "SELECT value FROM agent2api.kv WHERE key='routingProviderCooldowns' FOR UPDATE",
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| unavailable())?
        } else {
            None
        };
        let (patched, entry) = merge(record, &stamp.model, provider_state.as_deref(), update)?;
        boundary.check()?;
        let result = match patched {
            PatchedLimits::Account(data) => sqlx::query(
                "UPDATE agent2api.accounts
                 SET data=$1, revision=nextval('agent2api.account_revision')
                 WHERE id=$2 AND provider='workbuddy' AND storage_order=$3 AND revision=$4",
            )
            .bind(data)
            .bind(stamp.id)
            .bind(stamp.storage_order)
            .bind(stamp.revision)
            .execute(&mut *tx)
            .await,
            PatchedLimits::Provider(data) => {
                if let Some(previous) = provider_state {
                    sqlx::query(
                        "UPDATE agent2api.kv SET value=$1
                         WHERE key='routingProviderCooldowns' AND value=$2",
                    )
                    .bind(data)
                    .bind(previous)
                    .execute(&mut *tx)
                    .await
                } else {
                    sqlx::query(
                        "INSERT INTO agent2api.kv (key,value) VALUES ('routingProviderCooldowns',$1)
                         ON CONFLICT (key) DO NOTHING",
                    )
                    .bind(data)
                    .execute(&mut *tx)
                    .await
                }
            }
        }
        .map_err(|_| unavailable())?;
        if result.rows_affected() != 1 {
            return Err(unavailable());
        }
        boundary.check()?;
        tx.commit().await.map_err(|_| unavailable())?;
        Ok(entry)
    }
}

type SourceRow = (i64, i64, String, String, Option<String>);
