//! PostgreSQL repositories. This module is still being integrated and is not
//! selected by the gateway bootstrap.

use std::str::FromStr;
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;

mod accounts;
mod assistant;
mod checkin_records;
mod cloud_sync;
mod config;
mod credit_snapshots;
mod daily_credit_burn;
mod logs;
mod maintenance_history;
mod migrate;
pub(in crate::server::db) use migrate::initialize_restore;
mod request_ledgers;
mod request_stats;
mod security;
mod task_plugins;
mod tasks;
mod tool_images;
mod traffic;
mod usage_records;

#[cfg(test)]
mod tests;

pub use accounts::{AccountRepository, StoredAccountVersion};
pub(crate) use accounts::CatalogVersions;
pub use assistant::AssistantRepository;
pub use config::ConfigRepository;
pub use logs::{LogOrder, LogPage, LogRepository, LogRetention};
pub(crate) use request_ledgers::{KeyLedgerEvent, LedgerOutcome, LimiterReadWindow, RequestLedgerRepository};
pub(crate) use request_stats::encode_request_projection;
pub use request_stats::{RecordOutcome, RequestRecord, RequestStatsRepository};
pub use security::{PanelAdministrator, PanelTokenPair, RefreshOutcome, SecurityRepository};
pub(crate) use task_plugins::{JobClaim, RunCompletion, RunTrigger};
pub use tasks::{TaskClaim, TaskRepository};
pub use traffic::{DownstreamBody, TrafficCounts, TrafficRepository};
pub(crate) const SCHEMA_VERSION: i64 = migrate::SCHEMA_VERSION;

/// Run storage operations for synchronous callers on a runtime that remains
/// live during the call. Create pools used by these callers with this entry
/// point as well, so their sockets do not depend on the caller's runtime.
pub(crate) fn run_blocking<F>(operation: impl FnOnce() -> F + Send) -> F::Output
where
    F: std::future::Future,
    F::Output: Send,
{
    let runtime = crate::global_runtime();
    let current_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread);
    if current_thread {
        std::thread::scope(|scope| {
            scope
                .spawn(|| runtime.block_on(operation()))
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
        })
    } else {
        crate::server::core::blocking::in_place(|| runtime.block_on(operation()))
    }
}

/// A PostgreSQL connection pool with the application schema initialized.
#[derive(Clone)]
pub struct PostgresStore {
    pool: PgPool,
    capture_slots: std::sync::Arc<tokio::sync::Semaphore>,
}

impl PostgresStore {
    pub(super) fn backup_pool(&self) -> &PgPool {
        &self.pool
    }

    pub(crate) async fn stored_schema_version(&self) -> Result<Option<i64>, String> {
        sqlx::query_scalar("SELECT MAX(version) FROM agent2api.schema_migrations")
            .fetch_one(&self.pool)
            .await
            .map_err(|_| "Could not read PostgreSQL schema version".to_owned())
    }

    pub(crate) async fn storage_counts(&self) -> Result<[i64; 6], String> {
        let (accounts, logs, requests, days, downstream, upstream) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM agent2api.accounts),
                    (SELECT COUNT(*) FROM agent2api.logs),
                    (SELECT COUNT(*) FROM agent2api.requests WHERE NOT log_cleared),
                    (SELECT COUNT(*) FROM agent2api.request_daily),
                    (SELECT COUNT(*) FROM agent2api.request_raw),
                    (SELECT COUNT(*) FROM agent2api.debug_traffic)",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(|_| "Could not read PostgreSQL storage counters".to_owned())?;
        Ok([accounts, logs, requests, days, downstream, upstream])
    }

    pub(crate) async fn reserved_value(&self, key: &str) -> Result<Option<String>, String> {
        sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = $1")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|_| "Could not read PostgreSQL settings".to_owned())
    }

    pub(crate) async fn set_reserved_value(&self, key: &str, value: &str) -> Result<(), String> {
        if !super::schema::is_reserved(key) {
            return Err("Setting key is not reserved".to_owned());
        }
        sqlx::query(
            "INSERT INTO agent2api.kv (key, value) VALUES ($1, $2)
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        )
        .bind(key)
        .bind(value)
        .execute(&self.pool)
        .await
        .map_err(|_| "Could not save PostgreSQL settings".to_owned())?;
        Ok(())
    }

    /// Save a reserved setting if the row still has the value read by the caller.
    pub(crate) async fn compare_reserved_value(
        &self,
        key: &str,
        previous: Option<&str>,
        value: &str,
    ) -> Result<bool, String> {
        if !super::schema::is_reserved(key) {
            return Err("Setting key is not reserved".to_owned());
        }
        let result = match previous {
            Some(previous) => sqlx::query(
                "UPDATE agent2api.kv SET value = $2 WHERE key = $1 AND value = $3",
            )
            .bind(key)
            .bind(value)
            .bind(previous)
            .execute(&self.pool)
            .await,
            None => sqlx::query(
                "INSERT INTO agent2api.kv (key, value) VALUES ($1, $2)
                 ON CONFLICT (key) DO NOTHING",
            )
            .bind(key)
            .bind(value)
            .execute(&self.pool)
            .await,
        };
        result
            .map(|write| write.rows_affected() == 1)
            .map_err(|_| "Could not save PostgreSQL settings".to_owned())
    }

    pub(crate) async fn update_reserved_with<T>(
        &self,
        key: &str,
        update: impl FnOnce(&str) -> Result<String, String>,
        apply: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        if !super::schema::is_reserved(key) {
            return Err("Setting key is not reserved".to_owned());
        }
        let failure = |_| "配置事务无法访问 PostgreSQL".to_owned();
        let mut tx = self.pool.begin().await.map_err(failure)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await
            .map_err(failure)?;
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx)
            .await
            .map_err(failure)?;
        // Create a lockable row on the first write. An unsuccessful edit
        // rolls the placeholder back with the rest of the transaction.
        sqlx::query("INSERT INTO agent2api.kv (key, value) VALUES ($1, '{}') ON CONFLICT DO NOTHING")
            .bind(key)
            .execute(&mut *tx)
            .await
            .map_err(failure)?;
        let prior: String = sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = $1 FOR UPDATE")
            .bind(key)
            .fetch_one(&mut *tx)
            .await
            .map_err(failure)?;
        let next = update(&prior)?;
        sqlx::query("UPDATE agent2api.kv SET value = $2 WHERE key = $1")
            .bind(key)
            .bind(next)
            .execute(&mut *tx)
            .await
            .map_err(failure)?;
        let output = apply()?;
        tx.commit().await.map_err(|_| {
            "配置列表保存失败，如已写入客户端，请重新检测。原文件备份仍保留".to_owned()
        })?;
        Ok(output)
    }

    /// Connect and apply the application schema before handing out repositories.
    /// The public connection error omits the URL and driver details to protect credentials.
    pub async fn connect(database_url: &str) -> Result<Self, String> {
        let options = PgConnectOptions::from_str(database_url)
            .map_err(|_| "PostgreSQL connection URL is invalid".to_owned())?
            .application_name("agent2api");
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(5))
            .connect_with(options)
            .await
            .map_err(|_| "Could not connect to PostgreSQL".to_owned())?;

        migrate::apply(&pool).await?;
        // Leave pool capacity for request completion and quota accounting
        // even while clients are sending several large debug bodies.
        Ok(Self { pool, capture_slots: std::sync::Arc::new(tokio::sync::Semaphore::new(3)) })
    }

    pub fn config(&self) -> ConfigRepository<'_> {
        ConfigRepository::new(&self.pool)
    }

    pub(crate) fn credit_snapshots(&self) -> credit_snapshots::CreditRepository<'_> {
        credit_snapshots::CreditRepository::new(&self.pool)
    }

    pub(crate) fn daily_credit_burn(&self) -> daily_credit_burn::DailyBalanceRepository<'_> {
        daily_credit_burn::DailyBalanceRepository::new(&self.pool)
    }

    pub fn accounts(&self) -> AccountRepository<'_> {
        AccountRepository::new(&self.pool)
    }

    pub fn assistant(&self) -> AssistantRepository<'_> {
        AssistantRepository::new(&self.pool)
    }

    pub(crate) fn checkin_records(&self) -> checkin_records::CheckinRepository<'_> {
        checkin_records::CheckinRepository::new(&self.pool)
    }

    pub fn logs(&self) -> LogRepository<'_> {
        LogRepository::new(&self.pool)
    }

    pub(crate) fn maintenance_history(&self) -> maintenance_history::MaintenanceHistory<'_> {
        maintenance_history::MaintenanceHistory::new(&self.pool)
    }

    pub fn request_stats(&self) -> RequestStatsRepository<'_> {
        RequestStatsRepository::new(&self.pool)
    }

    pub(crate) fn request_ledgers(&self) -> RequestLedgerRepository<'_> {
        RequestLedgerRepository::new(&self.pool)
    }

    pub fn security(&self) -> SecurityRepository<'_> {
        SecurityRepository::new(&self.pool)
    }

    pub fn tasks(&self) -> TaskRepository<'_> {
        TaskRepository::new(&self.pool)
    }

    pub(crate) fn task_plugins(&self) -> task_plugins::TaskPluginsRepository<'_> {
        task_plugins::TaskPluginsRepository::new(&self.pool)
    }

    pub(crate) fn tool_images(&self) -> tool_images::ToolImagesRepository<'_> {
        tool_images::ToolImagesRepository::new(&self.pool)
    }

    pub fn traffic(&self) -> TrafficRepository<'_> {
        TrafficRepository::new(&self.pool, &self.capture_slots)
    }

    pub(crate) fn usage_records(&self) -> usage_records::UsageRepository<'_> {
        usage_records::UsageRepository::new(&self.pool)
    }
}
