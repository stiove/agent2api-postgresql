use std::collections::BTreeSet;

use chrono::NaiveDate;
use futures::TryStreamExt;
use serde_json::{json, Value};

use super::{
    begin_request_transaction, decode, encode, storage_error, write_daily, RequestStatsRepository,
};
use crate::server::core::model_pricing::ModelPricingSettings;
use crate::server::request_stats::{
    compute_day_reprice, request_date_bounds, request_day, DailyEntry, RequestEntry,
    MODEL_PRICING_BACKFILL_MARKER,
};

impl RequestStatsRepository<'_> {
    pub(crate) async fn reprice_retained(
        &self,
        settings: &ModelPricingSettings,
        only_if_unmarked: bool,
    ) -> Result<(bool, bool), String> {
        if only_if_unmarked {
            let marked: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM agent2api.kv WHERE key = $1)")
                    .bind(MODEL_PRICING_BACKFILL_MARKER)
                    .fetch_one(self.pool)
                    .await
                    .map_err(storage_error)?;
            if marked {
                return Ok((false, false));
            }
        }

        let mut days = BTreeSet::new();
        let mut timestamps = sqlx::query_scalar::<_, i64>(
            "SELECT DISTINCT ts FROM agent2api.requests WHERE status <> 0 AND NOT stats_cleared",
        )
        .fetch(self.pool);
        while let Some(ts) = timestamps.try_next().await.map_err(storage_error)? {
            days.insert(request_day(ts));
        }
        drop(timestamps);

        let mut changed = false;
        for day in days {
            changed |= self.reprice_day(day, settings).await?;
        }
        if only_if_unmarked {
            sqlx::query(
                "INSERT INTO agent2api.kv (key, value) VALUES ($1, 'true')
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
            )
            .bind(MODEL_PRICING_BACKFILL_MARKER)
            .execute(self.pool)
            .await
            .map_err(storage_error)?;
        }
        Ok((changed, only_if_unmarked))
    }

    async fn reprice_day(
        &self,
        day: NaiveDate,
        settings: &ModelPricingSettings,
    ) -> Result<bool, String> {
        let (start, end) = request_date_bounds(day, day)
            .ok_or_else(|| "Invalid request statistics date".to_owned())?;
        let key = day.format("%Y-%m-%d").to_string();
        // Share the live request writer lock so completion, retention and
        // repricing cannot change the detail/day relationship mid-rebuild.
        let mut tx = begin_request_transaction(self.pool).await?;
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT row_id, entry FROM agent2api.requests
             WHERE ts >= $1 AND ts < $2 AND status <> 0 AND NOT stats_cleared ORDER BY ts, row_id FOR UPDATE",
        )
        .bind(start)
        .bind(end)
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?;
        let items = rows
            .iter()
            .map(|(row_id, entry)| decode::<RequestEntry>(entry).map(|entry| (*row_id, entry)))
            .collect::<Result<Vec<_>, _>>()?;
        let stored: Option<String> = sqlx::query_scalar(
            "SELECT entry FROM agent2api.request_daily WHERE date = $1 FOR UPDATE",
        )
        .bind(&key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage_error)?;
        let aggregate_requests = stored
            .as_deref()
            .map(decode::<DailyEntry>)
            .transpose()?
            .map_or(0, |day| day.requests);
        let (updates, rebuilt) = compute_day_reprice(key, items, aggregate_requests, settings);
        let changed = !updates.is_empty() || rebuilt.is_some();
        // Both iterators retain query order. Skip unchanged rows without
        // retaining a second indexed copy of the affected entries.
        let mut rows = rows.into_iter();
        for (row_id, cost) in updates {
            let (_, raw_entry) = rows
                .find(|(id, _)| *id == row_id)
                .ok_or_else(|| "Missing request statistics row while repricing".to_owned())?;
            // Patch just the cost in the JSON text. JSONB cannot round-trip
            // the escaped zero bytes allowed in request diagnostics.
            let mut entry: Value = decode(&raw_entry)?;
            entry["costUsd"] = json!(cost);
            sqlx::query("UPDATE agent2api.requests SET entry = $1 WHERE row_id = $2")
                .bind(encode(&entry)?)
                .bind(row_id)
                .execute(&mut *tx)
                .await
                .map_err(storage_error)?;
        }
        if let Some(day) = rebuilt {
            write_daily(&mut tx, &day).await?;
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(changed)
    }
}

#[cfg(test)]
#[path = "pricing_tests.rs"]
mod tests;
