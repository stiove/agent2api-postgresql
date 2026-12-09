use super::{begin_request_transaction, storage_error, PgConnection, RequestStatsRepository, RetentionBounds};

impl RequestStatsRepository<'_> {
    pub(crate) async fn prune(&self, bounds: &RetentionBounds) -> Result<(), String> {
        let mut tx = begin_request_transaction(self.pool).await?;
        prune_requests(&mut tx, bounds.requests_ms, bounds.request_count).await?;
        prune_daily(&mut tx, &bounds.daily_key).await?;
        tx.commit().await.map_err(storage_error)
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
