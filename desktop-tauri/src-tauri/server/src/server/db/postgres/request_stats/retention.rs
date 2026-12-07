use super::{storage_error, PgConnection};

/// The caller holds the lifecycle lock through request and body deletion.
/// Local-direct history keeps its rows until the reference tables are ported.
pub(super) async fn prune_requests(
    conn: &mut PgConnection,
    cutoff: i64,
    max_count: i64,
) -> Result<bool, String> {
    let expired = sqlx::query(
        "WITH expired AS MATERIALIZED (
             SELECT row_id, id FROM agent2api.requests WHERE ts < $1 AND origin <> $2
         ), removed_raw AS (
             DELETE FROM agent2api.request_raw WHERE id IN (
                 SELECT id FROM expired WHERE id <> ''::bytea
             )
         )
         DELETE FROM agent2api.requests WHERE row_id IN (SELECT row_id FROM expired)",
    )
    .bind(cutoff)
    .bind(b"local_direct".as_slice())
    .execute(&mut *conn)
    .await
    .map_err(storage_error)?
    .rows_affected();

    let excess = sqlx::query(
        "WITH excess AS MATERIALIZED (
             SELECT row_id, id FROM agent2api.requests WHERE origin <> $2
             ORDER BY ts DESC, row_id DESC OFFSET $1
         ), removed_raw AS (
             DELETE FROM agent2api.request_raw WHERE id IN (SELECT id FROM excess)
         )
         DELETE FROM agent2api.requests WHERE row_id IN (SELECT row_id FROM excess)",
    )
    .bind(max_count.max(0))
    .bind(b"local_direct".as_slice())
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
