//! PostgreSQL repositories. This module is still being integrated and is not
//! selected by the gateway bootstrap.

use std::str::FromStr;
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;

mod accounts;
mod assistant;
mod config;
mod logs;
mod migrate;
mod security;
mod tasks;

#[cfg(test)]
mod tests;

pub use accounts::{AccountRepository, StoredAccountVersion};
pub use assistant::AssistantRepository;
pub use config::ConfigRepository;
pub use logs::{LogOrder, LogPage, LogRepository, LogRetention};
pub use security::{PanelAdministrator, PanelTokenPair, RefreshOutcome, SecurityRepository};
pub use tasks::{TaskClaim, TaskRepository};

/// A PostgreSQL connection pool with the application schema initialized.
#[derive(Clone)]
pub struct PostgresStore {
    pool: PgPool,
}

impl PostgresStore {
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
        Ok(Self { pool })
    }

    pub fn config(&self) -> ConfigRepository<'_> {
        ConfigRepository::new(&self.pool)
    }

    pub fn accounts(&self) -> AccountRepository<'_> {
        AccountRepository::new(&self.pool)
    }

    pub fn assistant(&self) -> AssistantRepository<'_> {
        AssistantRepository::new(&self.pool)
    }

    pub fn logs(&self) -> LogRepository<'_> {
        LogRepository::new(&self.pool)
    }

    pub fn security(&self) -> SecurityRepository<'_> {
        SecurityRepository::new(&self.pool)
    }

    pub fn tasks(&self) -> TaskRepository<'_> {
        TaskRepository::new(&self.pool)
    }
}
