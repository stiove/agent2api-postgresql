use super::{begin_cleanup, begin_write, storage_error, PgConnection, RequestStatsRepository,
    RetentionBounds, CAPTURE_LOCK_ID, REQUEST_LOCK_ID};

impl RequestStatsRepository<'_> {
    pub(super) async fn maintain_history(&self, bounds: &RetentionBounds) -> bool {
        self.try_prune(bounds).await.unwrap_or_else(|error| {
            eprintln!("[Stats] 清理过期请求失败: {error}");
            false
        })
    }

    // Periodic maintenance is opportunistic. A queued exclusive lock would
    // block new shared writers even while an earlier upload is still running.
    async fn try_prune(&self, bounds: &RetentionBounds) -> Result<bool, String> {
        let mut tx = begin_write(self.pool).await?;
        for lock in [CAPTURE_LOCK_ID, REQUEST_LOCK_ID] {
            let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
                .bind(lock).fetch_one(&mut *tx).await.map_err(storage_error)?;
            if !acquired {
                tx.rollback().await.map_err(storage_error)?;
                return Ok(false);
            }
        }
        Self::prune_in(tx, bounds).await
    }

    pub(crate) async fn prune(&self, bounds: &RetentionBounds) -> Result<bool, String> {
        let tx = begin_cleanup(self.pool).await?;
        Self::prune_in(tx, bounds).await
    }

    async fn prune_in(
        mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
        bounds: &RetentionBounds,
    ) -> Result<bool, String> {
        let trimmed = prune_requests(&mut tx, bounds.requests_ms, bounds.request_count).await?;
        prune_daily(&mut tx, &bounds.daily_key).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(trimmed)
    }
}

/// The caller holds the lifecycle lock through detail, body and reference deletion.
pub(super) async fn prune_requests(
    conn: &mut PgConnection,
    cutoff: i64,
    max_count: i64,
) -> Result<bool, String> {
    let expired = sqlx::query(
        "WITH expired AS MATERIALIZED (
             SELECT row_id, id FROM agent2api.requests WHERE ts < $1
         ), removed_raw AS (
             DELETE FROM agent2api.request_raw WHERE id IN (
                 SELECT id FROM expired WHERE id <> ''::bytea
             )
         ), removed_refs AS (
             DELETE FROM agent2api.local_direct_refs WHERE request_id IN (
                 SELECT id FROM expired WHERE id <> ''::bytea
             )
         )
         DELETE FROM agent2api.requests WHERE row_id IN (SELECT row_id FROM expired)",
    )
    .bind(cutoff)
    .execute(&mut *conn)
    .await
    .map_err(storage_error)?
    .rows_affected();

    let excess = sqlx::query(
        "WITH excess AS MATERIALIZED (
             SELECT row_id, id FROM agent2api.requests
             ORDER BY ts DESC, row_id DESC OFFSET $1
         ), removed_raw AS (
             DELETE FROM agent2api.request_raw WHERE id IN (SELECT id FROM excess)
         ), removed_refs AS (
             DELETE FROM agent2api.local_direct_refs WHERE request_id IN (SELECT id FROM excess)
         )
         DELETE FROM agent2api.requests WHERE row_id IN (SELECT row_id FROM excess)",
    )
    .bind(max_count.max(0))
    .execute(conn)
    .await
    .map_err(storage_error)?
    .rows_affected();

    Ok(expired != 0 || excess != 0)
}

pub(super) async fn prune_daily(conn: &mut PgConnection, first_day: &str) -> Result<(), String> {
    sqlx::query("DELETE FROM agent2api.request_daily WHERE date < $1")
        .bind(first_day)
        .execute(conn)
        .await
        .map_err(storage_error)?;
    Ok(())
}
