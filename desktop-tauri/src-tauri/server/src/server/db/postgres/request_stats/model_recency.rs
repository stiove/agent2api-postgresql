use std::collections::HashMap;

use super::{begin_request_transaction, storage_error, PgConnection, RequestStatsRepository};

impl RequestStatsRepository<'_> {
    pub(crate) async fn model_recency(&self) -> Result<(HashMap<String, i64>, bool), String> {
        let mut tx = super::queries::begin_request_read(self.pool).await?;
        let rows: Vec<(Vec<u8>, i64)> = sqlx::query_as(
            "SELECT model, last_used_at FROM agent2api.model_usage_recency",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?;
        let values = rows
            .into_iter()
            .map(|(model, last_used)| Ok((text(model)?, last_used)))
            .collect::<Result<_, String>>()?;
        let pending = backfill_cursor(&mut tx).await? > 0;
        tx.commit().await.map_err(storage_error)?;
        Ok((values, pending))
    }

    pub(crate) async fn backfill_model_recency_batch(&self, batch_size: i64) -> Result<bool, String> {
        let mut tx = begin_request_transaction(self.pool).await?;
        let before = backfill_cursor(&mut tx).await?;
        if before <= 0 {
            tx.commit().await.map_err(storage_error)?;
            return Ok(false);
        }
        type Row = (i64, i64, Vec<u8>, Vec<u8>, bool);
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT row_id, ts, model, upstream_model,
             provider <> ''::bytea AND (NOT is_test OR client IN ('assistant'::bytea, 'assistant_images'::bytea))
             FROM agent2api.requests WHERE row_id <= $1 ORDER BY row_id DESC LIMIT $2",
        )
        .bind(before)
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?;
        let next = rows.last().map_or(0, |row| row.0.saturating_sub(1).max(0));
        let mut values = HashMap::new();
        for (_, at, model, upstream, used) in rows {
            if !used || at <= 0 {
                continue;
            }
            for name in [model, upstream] {
                let model = text(name)?.trim().to_ascii_lowercase();
                if !model.is_empty() {
                    let latest = values.entry(model).or_insert(at);
                    *latest = (*latest).max(at);
                }
            }
        }
        if !values.is_empty() {
            let (models, timestamps): (Vec<Vec<u8>>, Vec<i64>) = values
                .into_iter()
                .map(|(model, at)| (model.into_bytes(), at))
                .unzip();
            sqlx::query(
                "INSERT INTO agent2api.model_usage_recency AS recency (model, last_used_at)
                 SELECT DISTINCT ON (agent2api.model_recency_key(model)) model, last_used_at
                 FROM unnest($1::bytea[], $2::bigint[]) AS batch(model, last_used_at)
                 ORDER BY agent2api.model_recency_key(model), last_used_at DESC, model
                 ON CONFLICT (model_key) DO UPDATE SET last_used_at = EXCLUDED.last_used_at
                 WHERE EXCLUDED.last_used_at > recency.last_used_at",
            )
            .bind(models)
            .bind(timestamps)
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        }
        sqlx::query(
            "UPDATE agent2api.model_usage_recency_backfill SET before_row_id = $1 WHERE id = 1",
        )
        .bind(next)
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)?;
        Ok(next > 0)
    }
}

async fn backfill_cursor(conn: &mut PgConnection) -> Result<i64, String> {
    let cursor = sqlx::query_scalar(
        "SELECT before_row_id FROM agent2api.model_usage_recency_backfill WHERE id = 1",
    )
    .fetch_optional(conn)
    .await
    .map_err(storage_error)?;
    Ok(cursor.unwrap_or(0))
}

fn text(model: Vec<u8>) -> Result<String, String> {
    String::from_utf8(model).map_err(|_| "Invalid stored PostgreSQL recency model name".to_owned())
}

#[cfg(test)]
#[path = "model_recency_tests.rs"]
mod tests;
