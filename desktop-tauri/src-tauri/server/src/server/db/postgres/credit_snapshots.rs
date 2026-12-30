use std::collections::{BTreeMap, HashSet};

use chrono::{Duration, NaiveDate};
use futures::TryStreamExt;
use serde::Deserialize;
use serde_json::Value;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};

use crate::server::core::{
    account_store::{sql::decode_data, store_view::display_name_of_record},
    credit_expiry,
    credit_snapshots::{
        build_report_with_identities, daily_usage_for_series, date_key, day_bounds, day_of_local,
        day_start, parse_day, primary_snapshot, should_write_sample, AccountDays, AccountIdentity,
        CreditSnapshot, DaySeries, DayUsage, BALANCE_WALLET, RETENTION_DAYS, ROLLUP_BATCH_DAYS,
        TOTAL_WALLET,
    },
};
use crate::server::request_stats::{
    credit_names::{apply_daily_accounts, infer_missing_providers, merge_account_hint, needs_identity},
    AccountAccum, CreditAccountHint,
};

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
        usage: &Value,
        now: i64,
    ) -> Result<bool, String> {
        let mut tx = self.write_transaction().await?;
        let account = account_id.as_bytes();
        let mut expired = 0.0;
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
            let write = should_write_sample(last, wallet, now);
            if wallet.wallet_type == BALANCE_WALLET {
                expired = observe_balance(&mut tx, account_id, usage, now, last, wallet.credit_remaining, write).await?;
            }
            if !write {
                // An expiry event can precede the next non-throttled sample.
                tx.commit().await.map_err(storage_error)?;
                return Ok(false);
            }
        }
        for snapshot in snapshots {
            sqlx::query(
                "INSERT INTO agent2api.account_credit_snapshots
                 (account_id, wallet_type, ts, credit_used, credit_remaining, credit_total, credit_expired)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT (account_id, wallet_type, ts) DO UPDATE SET
                    credit_used = EXCLUDED.credit_used,
                    credit_remaining = EXCLUDED.credit_remaining,
                    credit_total = EXCLUDED.credit_total,
                    credit_expired = EXCLUDED.credit_expired",
            )
            .bind(account)
            .bind(snapshot.wallet_type.as_bytes())
            .bind(now)
            .bind(snapshot.credit_used)
            .bind(snapshot.credit_remaining)
            .bind(snapshot.credit_total)
            .bind(if snapshot.wallet_type == BALANCE_WALLET { expired } else { 0.0 })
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
        live_hints: Option<&[CreditAccountHint]>,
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
        let identities = account_identities(&mut tx, start, end, &per_account, live_hints).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(Some(build_report_with_identities(&per_account, &identities, range, start, end, first_raw)))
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

// Keep the per-account tracker in the existing credit metadata table. The
// credit writer lock protects state changes, sample insertion and report reset.
async fn observe_balance(
    conn: &mut PgConnection,
    account_id: &str,
    usage: &Value,
    now: i64,
    last: Option<(i64, f64, f64)>,
    remaining: f64,
    write: bool,
) -> Result<f64, String> {
    let key = format!("expiry_state_v1:{account_id}").into_bytes();
    let raw: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT value FROM agent2api.account_credit_meta WHERE key = $1",
    ).bind(&key).fetch_optional(&mut *conn).await.map_err(storage_error)?;
    let mut state: credit_expiry::ExpiryTrackState = raw.as_deref()
        .map(serde_json::from_slice).transpose()
        .map_err(|_| "积分过期跟踪状态格式错误".to_string())?.unwrap_or_default();
    let same_day = last.is_some_and(|(ts, _, _)| day_of_local(ts) == day_of_local(now));
    let expired = state.observe(account_id, Some(usage), now, last, remaining, same_day, write);
    if state.needs_storage() {
        let encoded = serde_json::to_vec(&state).map_err(|_| "积分过期跟踪状态编码失败".to_string())?;
        sqlx::query(
            "INSERT INTO agent2api.account_credit_meta (key, value) VALUES ($1, $2)
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        ).bind(key).bind(encoded).execute(conn).await.map_err(storage_error)?;
    } else if raw.is_some() {
        sqlx::query("DELETE FROM agent2api.account_credit_meta WHERE key = $1")
            .bind(key).execute(conn).await.map_err(storage_error)?;
    }
    Ok(expired)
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
    let today = day_of_local(now);
    // Upgrade older rollups once, under the same lock as new samples. Only
    // reclassify complete, reconciled series. Keep pruned/partial totals.
    repair_expiry_split(conn, first, today, now).await?;
    let last: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT day FROM agent2api.account_credit_daily_days ORDER BY day DESC LIMIT 1",
    )
    .fetch_optional(&mut *conn)
    .await
    .map_err(storage_error)?;
    let mut next = match last.as_deref().and_then(decode_day) {
        Some(day) => day.succ_opt(),
        None => Some(first),
    };
    for _ in 0..ROLLUP_BATCH_DAYS {
        let Some(day) = next.filter(|day| *day < today) else { break };
        let key = date_key(day).into_bytes();
        let active = credit_expiry::load_day_active_accounts_pg(conn, day)
            .await
            .map_err(storage_error)?;
        for (account, series) in day_series(conn, day).await? {
            let samples = series.len() as i64;
            let Some(usage) = daily_usage_for_series(&account, &series, &active, day_of_local)
                .remove(&day)
            else {
                continue;
            };
            sqlx::query(
                "INSERT INTO agent2api.account_credit_daily (account_id, day, credit_used, credit_expired, resets, samples)
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (account_id, day) DO UPDATE SET
                    credit_used = EXCLUDED.credit_used, credit_expired = EXCLUDED.credit_expired,
                    resets = EXCLUDED.resets, samples = EXCLUDED.samples",
            )
            .bind(account.into_bytes())
            .bind(&key)
            .bind(usage.credit_used)
            .bind(usage.credit_expired)
            .bind(i64::from(usage.resets))
            .bind(samples)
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

async fn repair_expiry_split(
    conn: &mut PgConnection,
    first: NaiveDate,
    today: NaiveDate,
    now: i64,
) -> Result<(), String> {
    let inserted = sqlx::query(
        "INSERT INTO agent2api.account_credit_meta (key, value)
         VALUES ('expiry_split_v1'::bytea, $1) ON CONFLICT DO NOTHING",
    )
    .bind(now.to_string().into_bytes())
    .execute(&mut *conn).await.map_err(storage_error)?;
    if inserted.rows_affected() == 0 {
        return Ok(());
    }
    let days: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT DISTINCT day FROM agent2api.account_credit_daily
         WHERE day >= $1 AND day < $2 AND credit_used > 0 AND credit_expired = 0",
    )
    .bind(date_key(first).into_bytes())
    .bind(date_key(today).into_bytes())
    .fetch_all(&mut *conn).await.map_err(storage_error)?;
    for key in days {
        let Some(day) = decode_day(&key) else { continue };
        // A missing daily request row can also mean the history was pruned.
        let has_history: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM agent2api.request_daily WHERE date = $1)",
        ).bind(date_key(day)).fetch_one(&mut *conn).await.map_err(storage_error)?;
        if !has_history {
            continue;
        }
        let active = credit_expiry::load_day_active_accounts_pg(conn, day).await.map_err(storage_error)?;
        for (id, series) in day_series(conn, day).await? {
            let Some(usage) = daily_usage_for_series(&id, &series, &active, day_of_local).remove(&day) else { continue };
            if usage.credit_expired <= 0.0 || usage.partial {
                continue;
            }
            sqlx::query(
                "UPDATE agent2api.account_credit_daily
                 SET credit_used = $3, credit_expired = $4
                 WHERE account_id = $1 AND day = $2 AND credit_expired = 0
                   AND samples = $5 AND abs(credit_used - $3 - $4) < 0.000001",
            )
            .bind(id.as_bytes()).bind(&key).bind(usage.credit_used).bind(usage.credit_expired)
            .bind(series.len() as i64)
            .execute(&mut *conn).await.map_err(storage_error)?;
        }
    }
    Ok(())
}

type AccountSeries = BTreeMap<String, DaySeries>;

async fn day_series(conn: &mut PgConnection, day: NaiveDate) -> Result<AccountSeries, String> {
    let Some((start, end)) = day_bounds(day) else { return Ok(BTreeMap::new()) };
    // Read once per day. The cumulative wallet wins for the whole account-day.
    type Point = (Vec<u8>, bool, i64, f64, f64, f64, f64);
    let mut rows = sqlx::query_as::<_, Point>(
        "SELECT account_id, wallet_type = $1 AS cumulative, ts, credit_used,
                credit_remaining, credit_total, credit_expired
         FROM agent2api.account_credit_snapshots
         WHERE wallet_type IN ($1, $2) AND ts >= $3 AND ts < $4
         ORDER BY account_id, cumulative DESC, ts",
    )
    .bind(TOTAL_WALLET.as_bytes()).bind(BALANCE_WALLET.as_bytes())
    .bind(start).bind(end).fetch(conn);
    let mut out = BTreeMap::new();
    while let Some((id, cumulative, ts, used, remaining, total, expired)) =
        rows.try_next().await.map_err(storage_error)?
    {
        let series = out.entry(utf8(id)?).or_insert_with(|| {
            if cumulative { DaySeries::Used(Vec::new()) } else { DaySeries::Remaining(Vec::new()) }
        });
        match series {
            DaySeries::Used(points) if cumulative => points.push((ts, used, remaining, total)),
            DaySeries::Remaining(points) => points.push((ts, remaining, expired)),
            DaySeries::Used(_) => {}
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
        let rows: Vec<(Vec<u8>, Vec<u8>, f64, f64, i64, i64)> = sqlx::query_as(
            "SELECT account_id, day, credit_used, credit_expired, resets, samples
             FROM agent2api.account_credit_daily WHERE day BETWEEN $1 AND $2",
        )
        .bind(start_key)
        .bind(last_key)
        .fetch_all(&mut *conn)
        .await
        .map_err(storage_error)?;
        for (account, day, credit_used, credit_expired, resets, samples) in rows {
            let Some(day) = decode_day(&day) else { continue };
            out.entry(utf8(account)?).or_default().insert(
                day,
                DayUsage {
                    credit_used,
                    credit_expired,
                    resets: resets as u32,
                    partial: samples < 2,
                },
            );
        }
        let present = actual_days(conn, start, last).await?;
        for day in present.into_iter().filter(|day| !rolled.contains(day)) {
            let active = credit_expiry::load_day_active_accounts_pg(conn, day)
                .await
                .map_err(storage_error)?;
            for (account_id, series) in day_series(conn, day).await? {
                out.entry(account_id.clone()).or_default().extend(daily_usage_for_series(
                    &account_id,
                    &series,
                    &active,
                    day_of_local,
                ));
            }
        }
    }
    if start <= today && today <= end {
        let active = credit_expiry::load_day_active_accounts_pg(conn, today)
            .await
            .map_err(storage_error)?;
        for (account_id, series) in day_series(conn, today).await? {
            out.entry(account_id.clone()).or_default().extend(daily_usage_for_series(
                &account_id,
                &series,
                &active,
                day_of_local,
            ));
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

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DailyAccounts {
    #[serde(default)]
    account_stats: Vec<AccountAccum>,
}

async fn account_identities(
    conn: &mut PgConnection,
    start: NaiveDate,
    end: NaiveDate,
    accounts: &BTreeMap<String, AccountDays>,
    live_hints: Option<&[CreditAccountHint]>,
) -> Result<BTreeMap<String, AccountIdentity>, String> {
    let mut identities = BTreeMap::new();
    if accounts.is_empty() {
        return Ok(identities);
    }
    let start_key = date_key(start);
    let end_key = date_key(end);
    {
        let mut entries = sqlx::query_scalar::<_, String>(
            "SELECT entry FROM agent2api.request_daily WHERE date BETWEEN $1 AND $2 ORDER BY date",
        )
        .bind(&start_key)
        .bind(&end_key)
        .fetch(&mut *conn);
        while let Some(text) = entries.try_next().await.map_err(storage_error)? {
            let Ok(day) = serde_json::from_str::<DailyAccounts>(&text) else { continue };
            let eligible = day.account_stats.into_iter().filter(|row| accounts.contains_key(&row.account_id));
            apply_daily_accounts(eligible, &mut identities, None);
        }
    }
    if let Some(hints) = live_hints {
        for hint in hints.iter().filter(|hint| accounts.contains_key(&hint.id)) {
            merge_account_hint(&mut identities, &hint.id, &hint.label, &hint.provider);
        }
    } else {
        let ids: Vec<&str> = accounts.keys().map(String::as_str).filter(|id| !id.contains('\0')).collect();
        let mut rows = sqlx::query_as::<_, (String, String, String)>(
            "SELECT id, provider, data FROM agent2api.accounts WHERE id = ANY($1)",
        )
        .bind(ids)
        .fetch(&mut *conn);
        while let Some((id, sql_provider, data)) = rows.try_next().await.map_err(storage_error)? {
            match decode_data(&data) {
                Ok(record) => merge_account_hint(
                    &mut identities, &id, &display_name_of_record(&record), &record.provider(),
                ),
                Err(_) => merge_account_hint(&mut identities, &id, "", &sql_provider),
            }
        }
    }
    let mut missing: HashSet<_> = accounts.keys()
        .filter(|id| needs_identity(id, identities.get(*id)))
        .cloned()
        .collect();
    if !missing.is_empty() {
        let mut entries = sqlx::query_scalar::<_, String>(
            "SELECT entry FROM agent2api.request_daily WHERE date < $1 OR date > $2 ORDER BY date DESC",
        )
        .bind(start_key)
        .bind(end_key)
        .fetch(&mut *conn);
        while let Some(text) = entries.try_next().await.map_err(storage_error)? {
            let Ok(day) = serde_json::from_str::<DailyAccounts>(&text) else { continue };
            apply_daily_accounts(day.account_stats, &mut identities, Some(&mut missing));
            if missing.is_empty() {
                break;
            }
        }
    }
    infer_missing_providers(&mut identities);
    Ok(identities)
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
