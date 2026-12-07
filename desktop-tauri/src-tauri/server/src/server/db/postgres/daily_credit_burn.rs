use sqlx::PgPool;

use crate::server::core::{
    credit_snapshots::TOTAL_WALLET,
    daily_credit_burn::{BalanceReading, DailySample},
};

#[cfg(test)]
#[path = "daily_credit_burn_tests.rs"]
mod tests;

pub(crate) struct DailyBalanceRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> DailyBalanceRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn persist(
        &self,
        account_id: &str,
        day: &str,
        timestamp: i64,
        reading: &BalanceReading,
    ) -> Result<(), String> {
        sqlx::query(
            "INSERT INTO agent2api.account_daily_balance_samples
             (account_id, day, ts, remaining, credit_used, unit)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (account_id, day, ts) DO UPDATE SET
                remaining = EXCLUDED.remaining, credit_used = EXCLUDED.credit_used, unit = EXCLUDED.unit",
        )
        .bind(account_id.as_bytes())
        .bind(day.as_bytes())
        .bind(timestamp)
        .bind(reading.remaining)
        .bind(reading.credit_used)
        .bind(reading.unit.as_bytes())
        .execute(self.pool)
        .await
        .map_err(storage_error)?;
        Ok(())
    }

    pub(crate) async fn load_day(
        &self,
        day: &str,
        cutoff: &str,
        bounds: Option<(i64, i64)>,
    ) -> Result<Vec<(String, DailySample)>, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("DELETE FROM agent2api.account_daily_balance_samples WHERE day < $1")
            .bind(cutoff.as_bytes())
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        let (start, end) = bounds.unwrap_or((0, 0));
        // Carry forward old wallet rows only for accounts with no sample that day.
        // Both branches read the same database snapshot.
        type SampleRow = (Vec<u8>, i64, f64, Option<f64>, Vec<u8>);
        let rows: Vec<SampleRow> = sqlx::query_as(
            "SELECT account_id, ts, remaining, credit_used, unit
             FROM agent2api.account_daily_balance_samples WHERE day = $1
             UNION ALL
             SELECT credit.account_id, credit.ts, credit.credit_remaining, credit.credit_used, $5
             FROM agent2api.account_credit_snapshots credit
             WHERE credit.wallet_type = $2 AND credit.ts >= $3 AND credit.ts < $4
                 AND NOT EXISTS (
                     SELECT 1 FROM agent2api.account_daily_balance_samples sample
                     WHERE sample.account_id = credit.account_id AND sample.day = $1
                 )
             ORDER BY account_id, ts",
        )
        .bind(day.as_bytes())
        .bind(TOTAL_WALLET.as_bytes())
        .bind(start)
        .bind(end)
        .bind("积分".as_bytes())
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?;
        let samples = rows
            .into_iter()
            .map(|(account_id, ts, remaining, credit_used, unit)| {
                Ok((
                    utf8(account_id)?,
                    DailySample { ts, remaining, credit_used, unit: utf8(unit)? },
                ))
            })
            .collect::<Result<Vec<_>, String>>()?;
        tx.commit().await.map_err(storage_error)?;
        Ok(samples)
    }

    pub(crate) async fn prune_orphans(&self) -> Result<u64, String> {
        sqlx::query(
            "DELETE FROM agent2api.account_daily_balance_samples sample
             WHERE NOT EXISTS (
                 SELECT 1 FROM agent2api.accounts account
                 WHERE convert_to(account.id, 'UTF8') = sample.account_id
             )",
        )
        .execute(self.pool)
        .await
        .map(|result| result.rows_affected())
        .map_err(storage_error)
    }
}

fn utf8(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes).map_err(|_| "今日余额样本数据格式无效".to_string())
}

fn storage_error(error: sqlx::Error) -> String {
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => format!("今日余额样本读写失败（SQLSTATE {code}）"),
        None => "今日余额样本读写失败".to_string(),
    }
}
