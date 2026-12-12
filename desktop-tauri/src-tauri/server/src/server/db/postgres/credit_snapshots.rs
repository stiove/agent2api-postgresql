use std::collections::{BTreeMap, HashSet};

use chrono::{Duration, NaiveDate};
use serde_json::Value;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};

use crate::server::core::{
    account_store::sql::decode_data,
    credit_snapshots::{
        build_report, daily_usage_for_series, date_key, day_bounds, day_of_local, day_start,
        parse_day, primary_snapshot, should_write_sample, AccountDays, CreditSnapshot, DaySeries,
        DayUsage, SeriesKind, BALANCE_WALLET, RETENTION_DAYS, ROLLUP_BATCH_DAYS, TOTAL_WALLET,
    },
};
use crate::server::request_stats::DailyEntry;

#[cfg(test)]
#[path = "credit_snapshots_tests.rs"]
mod tests;

pub(crate) struct CreditRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> CreditRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn record(
        &self,
        account_id: &str,
        snapshots: &[CreditSnapshot],
        now: i64,
    ) -> Result<bool, String> {
        let mut tx = self.write_transaction().await?;
        let account = account_id.as_bytes();
        let primary = primary_snapshot(snapshots);
        if let Some(wallet) = primary {
            let last = sqlx::query_as(
                "SELECT ts, credit_used, credit_remaining FROM agent2api.account_credit_snapshots
                 WHERE account_id = $1 AND wallet_type = $2 ORDER BY ts DESC LIMIT 1",
            )
            .bind(account)
            .bind(wallet.wallet_type.as_bytes())
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?;
            if !should_write_sample(last, wallet, now) {
                return Ok(false);
            }
        }
        for snapshot in snapshots {
            sqlx::query(
                "INSERT INTO agent2api.account_credit_snapshots
                 (account_id, wallet_type, ts, credit_used, credit_remaining, credit_total)
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (account_id, wallet_type, ts) DO UPDATE SET
                    credit_used = EXCLUDED.credit_used,
                    credit_remaining = EXCLUDED.credit_remaining,
                    credit_total = EXCLUDED.credit_total",
            )
            .bind(account)
            .bind(snapshot.wallet_type.as_bytes())
            .bind(now)
            .bind(snapshot.credit_used)
            .bind(snapshot.credit_remaining)
            .bind(snapshot.credit_total)
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        }
        if let Some(wallet) = primary {
            sqlx::query(
                "INSERT INTO agent2api.account_credit_seen (account_id, first_ts)
                 SELECT $1, MIN(ts) FROM agent2api.account_credit_snapshots
                 WHERE account_id = $1 AND wallet_type = $2
                 ON CONFLICT (account_id) DO UPDATE SET first_ts = EXCLUDED.first_ts
                 WHERE EXCLUDED.first_ts < agent2api.account_credit_seen.first_ts",
            )
            .bind(account)
            .bind(wallet.wallet_type.as_bytes())
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        }
        let today = day_of_local(now);
        prune_rolled(&mut tx, today - Duration::days(RETENTION_DAYS)).await?;
        sqlx::query("DELETE FROM agent2api.account_credit_daily_days WHERE day >= $1")
            .bind(date_key(today).into_bytes())
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)?;
        Ok(true)
    }

    pub(crate) async fn refresh_rollups(&self, now: i64) -> Result<(), String> {
        let mut tx = self.write_transaction().await?;
        refresh_rollups(&mut tx, now).await?;
        tx.commit().await.map_err(storage_error)
    }

    pub(crate) async fn report(
        &self,
        range: &str,
        now: i64,
        bounds: impl FnOnce(Option<NaiveDate>) -> Option<(NaiveDate, NaiveDate)>,
    ) -> Result<Option<Value>, String> {
        self.refresh_rollups(now).await?;
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        let first_raw = first_snapshot(&mut tx).await?;
        let earliest = if range == "all" {
            let first_day: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT day FROM agent2api.account_credit_daily ORDER BY day LIMIT 1",
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?;
            first_raw
                .map(day_of_local)
                .into_iter()
                .chain(first_day.as_deref().and_then(decode_day))
                .min()
        } else {
            None
        };
        let Some((start, end)) = bounds(earliest) else { return Ok(None) };
        let per_account = usage_by_day(&mut tx, start, end, day_of_local(now)).await?;
        let names = account_names(&mut tx, start, end, &per_account).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(Some(build_report(&per_account, &names, range, start, end, first_raw)))
    }

    async fn write_transaction(&self) -> Result<Transaction<'_, Postgres>, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        // Snapshot throttling, rollup markers and pruning must observe prior writes.
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(i64::from_be_bytes(*b"a2credit"))
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        Ok(tx)
    }
}

async fn first_snapshot(conn: &mut PgConnection) -> Result<Option<i64>, String> {
    sqlx::query_scalar("SELECT MIN(ts) FROM agent2api.account_credit_snapshots")
        .fetch_one(conn)
        .await
        .map_err(storage_error)
}

async fn prune_rolled(conn: &mut PgConnection, before: NaiveDate) -> Result<(), String> {
    let days: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT day FROM agent2api.account_credit_daily_days WHERE day < $1",
    )
    .bind(date_key(before).into_bytes())
    .fetch_all(&mut *conn)
    .await
    .map_err(storage_error)?;
    for (start, end) in days.iter().filter_map(|day| decode_day(day).and_then(day_bounds)) {
        sqlx::query(
            "DELETE FROM agent2api.account_credit_snapshots WHERE ts >= $1 AND ts < $2",
        )
        .bind(start)
        .bind(end)
        .execute(&mut *conn)
        .await
        .map_err(storage_error)?;
    }
    Ok(())
}

async fn refresh_rollups(conn: &mut PgConnection, now: i64) -> Result<(), String> {
    let Some(first) = first_snapshot(conn).await?.map(day_of_local) else { return Ok(()) };
    let registered: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM agent2api.account_credit_meta WHERE key = 'registry_backfilled'::bytea)",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(storage_error)?;
    if !registered {
        sqlx::query(
            "INSERT INTO agent2api.account_credit_seen (account_id, first_ts)
             SELECT account_id, MIN(ts) FROM agent2api.account_credit_snapshots
             WHERE wallet_type IN ($1, $2) GROUP BY account_id
             ON CONFLICT (account_id) DO NOTHING",
        )
        .bind(TOTAL_WALLET.as_bytes())
        .bind(BALANCE_WALLET.as_bytes())
        .execute(&mut *conn)
        .await
        .map_err(storage_error)?;
        sqlx::query(
            "INSERT INTO agent2api.account_credit_meta (key, value) VALUES ('registry_backfilled'::bytea, $1)",
        )
        .bind(now.to_string().into_bytes())
        .execute(&mut *conn)
        .await
        .map_err(storage_error)?;
    }
    let last: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT day FROM agent2api.account_credit_daily_days ORDER BY day DESC LIMIT 1",
    )
    .fetch_optional(&mut *conn)
    .await
    .map_err(storage_error)?;
    let today = day_of_local(now);
    let mut next = match last.as_deref().and_then(decode_day) {
        Some(day) => day.succ_opt(),
        None => Some(first),
    };
    for _ in 0..ROLLUP_BATCH_DAYS {
        let Some(day) = next.filter(|day| *day < today) else { break };
        let key = date_key(day).into_bytes();
        for (account, series) in day_series(conn, day).await? {
            let Some(usage) = daily_usage_for_series(&series, day_of_local).remove(&day) else { continue };
            sqlx::query(
                "INSERT INTO agent2api.account_credit_daily (account_id, day, credit_used, resets, samples)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (account_id, day) DO UPDATE SET
                    credit_used = EXCLUDED.credit_used, resets = EXCLUDED.resets, samples = EXCLUDED.samples",
            )
            .bind(account.into_bytes())
            .bind(&key)
            .bind(usage.credit_used)
            .bind(i64::from(usage.resets))
            .bind(series.points.len() as i64)
            .execute(&mut *conn)
            .await
            .map_err(storage_error)?;
        }
        sqlx::query(
            "INSERT INTO agent2api.account_credit_daily_days (day) VALUES ($1) ON CONFLICT DO NOTHING",
        )
        .bind(key)
        .execute(&mut *conn)
        .await
        .map_err(storage_error)?;
        next = day.succ_opt();
    }
    Ok(())
}

type AccountSeries = BTreeMap<String, DaySeries>;

async fn day_series(conn: &mut PgConnection, day: NaiveDate) -> Result<AccountSeries, String> {
    let Some((start, end)) = day_bounds(day) else { return Ok(BTreeMap::new()) };
    // Prefer a cumulative wallet for the whole account-day, just like SQLite.
    let rows: Vec<(Vec<u8>, bool, i64, f64)> = sqlx::query_as(
        "SELECT s.account_id, s.wallet_type = $1 AS cumulative, s.ts,
                CASE WHEN s.wallet_type = $1 THEN s.credit_used ELSE s.credit_remaining END
         FROM agent2api.account_credit_seen a JOIN agent2api.account_credit_snapshots s
           ON s.account_id = a.account_id
         WHERE a.first_ts < $3 AND s.wallet_type IN ($1, $4) AND s.ts >= $2 AND s.ts < $3
         ORDER BY s.account_id, cumulative DESC, s.ts",
    )
    .bind(TOTAL_WALLET.as_bytes())
    .bind(start)
    .bind(end)
    .bind(BALANCE_WALLET.as_bytes())
    .fetch_all(conn)
    .await
    .map_err(storage_error)?;
    let mut out: AccountSeries = BTreeMap::new();
    for (account, cumulative, timestamp, reading) in rows {
        let kind = if cumulative { SeriesKind::Used } else { SeriesKind::Remaining };
        let series = out.entry(utf8(account)?)
            .or_insert_with(|| DaySeries { kind, points: Vec::new() });
        if series.kind == kind {
            series.points.push((timestamp, reading));
        }
    }
    Ok(out)
}

async fn usage_by_day(
    conn: &mut PgConnection,
    start: NaiveDate,
    end: NaiveDate,
    today: NaiveDate,
) -> Result<BTreeMap<String, AccountDays>, String> {
    let mut out = BTreeMap::<String, AccountDays>::new();
    if let Some(last) = today.pred_opt().map(|last| last.min(end)).filter(|last| *last >= start) {
        let start_key = date_key(start).into_bytes();
        let last_key = date_key(last).into_bytes();
        let rolled: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT day FROM agent2api.account_credit_daily_days WHERE day BETWEEN $1 AND $2",
        )
        .bind(&start_key)
        .bind(&last_key)
        .fetch_all(&mut *conn)
        .await
        .map_err(storage_error)?;
        let rolled: HashSet<_> = rolled.iter().filter_map(|day| decode_day(day)).collect();
        let rows: Vec<(Vec<u8>, Vec<u8>, f64, i64, i64)> = sqlx::query_as(
            "SELECT account_id, day, credit_used, resets, samples
             FROM agent2api.account_credit_daily WHERE day BETWEEN $1 AND $2",
        )
        .bind(start_key)
        .bind(last_key)
        .fetch_all(&mut *conn)
        .await
        .map_err(storage_error)?;
        for (account, day, credit_used, resets, samples) in rows {
            let Some(day) = decode_day(&day) else { continue };
            out.entry(utf8(account)?).or_default().insert(
                day,
                DayUsage { credit_used, resets: resets as u32, partial: samples < 2 },
            );
        }
        let present = actual_days(conn, start, last).await?;
        for day in present.into_iter().filter(|day| !rolled.contains(day)) {
            for (account_id, series) in day_series(conn, day).await? {
                out.entry(account_id).or_default().extend(daily_usage_for_series(&series, day_of_local));
            }
        }
    }
    if start <= today && today <= end {
        for (account_id, series) in day_series(conn, today).await? {
            out.entry(account_id).or_default().extend(daily_usage_for_series(&series, day_of_local));
        }
    }
    Ok(out)
}

async fn actual_days(conn: &mut PgConnection, start: NaiveDate, last: NaiveDate) -> Result<Vec<NaiveDate>, String> {
    let Some(mut cursor) = day_start(start) else { return Ok(Vec::new()) };
    let Some(end) = last.succ_opt().and_then(day_start) else { return Ok(Vec::new()) };
    let mut out = Vec::new();
    while cursor < end {
        let timestamp: Option<i64> = sqlx::query_scalar(
            "SELECT ts FROM agent2api.account_credit_snapshots WHERE ts >= $1 AND ts < $2 ORDER BY ts LIMIT 1",
        )
        .bind(cursor)
        .bind(end)
        .fetch_optional(&mut *conn)
        .await
        .map_err(storage_error)?;
        let Some(timestamp) = timestamp else { break };
        let day = day_of_local(timestamp);
        out.push(day);
        let Some(next) = day.succ_opt().and_then(day_start).filter(|next| *next > cursor) else { break };
        cursor = next;
    }
    Ok(out)
}

async fn account_names(
    conn: &mut PgConnection,
    start: NaiveDate,
    end: NaiveDate,
    accounts: &BTreeMap<String, AccountDays>,
) -> Result<BTreeMap<String, String>, String> {
    let mut names = BTreeMap::new();
    if accounts.is_empty() {
        return Ok(names);
    }
    let entries: Vec<String> = sqlx::query_scalar(
        "SELECT entry FROM agent2api.request_daily WHERE date BETWEEN $1 AND $2 ORDER BY date",
    )
    .bind(date_key(start))
    .bind(date_key(end))
    .fetch_all(&mut *conn)
    .await
    .map_err(storage_error)?;
    for text in entries {
        let Ok(day) = serde_json::from_str::<DailyEntry>(&text) else { continue };
        for account in day.account_stats {
            if accounts.contains_key(&account.account_id) && !account.account_name.is_empty() {
                names.insert(account.account_id, account.account_name);
            }
        }
    }
    let missing: Vec<_> = accounts.keys()
        .filter(|id| !id.contains('\0') && !names.contains_key(*id))
        .cloned()
        .collect();
    if missing.is_empty() {
        return Ok(names);
    }
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT id, data FROM agent2api.accounts WHERE id = ANY($1)")
            .bind(missing)
            .fetch_all(conn)
            .await
            .map_err(storage_error)?;
    for (id, data) in rows {
        let Ok(record) = decode_data(&data) else { continue };
        let name = ["displayName", "name", "nickname", "email"]
            .into_iter()
            .filter_map(|key| record.get(key).and_then(Value::as_str))
            .find(|name| !name.is_empty());
        if let Some(name) = name {
            names.insert(id, name.to_string());
        }
    }
    Ok(names)
}

fn decode_day(bytes: &[u8]) -> Option<NaiveDate> {
    std::str::from_utf8(bytes).ok().and_then(parse_day)
}

fn utf8(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes).map_err(|_| "积分记录数据格式无效".to_string())
}

fn storage_error(error: sqlx::Error) -> String {
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => format!("积分记录读写失败（SQLSTATE {code}）"),
        None => "积分记录读写失败".to_string(),
    }
}
