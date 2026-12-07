use sqlx::PgPool;

use crate::server::core::account_store::sql::{decode_data, EncodedAccountRow};
use crate::server::core::account_store::state::StoredAccount;

pub struct AccountRepository<'a> {
    pool: &'a PgPool,
}

/// The row version guards an update that was prepared outside a transaction.
/// A sequence value avoids reusing a version when an ID is deleted and recreated.
pub struct StoredAccountVersion {
    pub record: StoredAccount,
    pub revision: i64,
}

impl<'a> AccountRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn raw_by_id(&self, id: &str) -> Result<Option<(i64, String)>, String> {
        sqlx::query_as("SELECT storage_order, data FROM agent2api.accounts WHERE id = $1")
            .bind(id)
            .fetch_optional(self.pool)
            .await
            .map_err(storage_error)
    }

    pub(crate) async fn raw_by_provider(&self, provider: &str) -> Result<Vec<(i64, String)>, String> {
        sqlx::query_as(
            "SELECT storage_order, data FROM agent2api.accounts WHERE provider = $1 ORDER BY storage_order",
        )
        .bind(provider)
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)
    }

    pub(crate) async fn raw_snapshot(&self) -> Result<(Vec<(i64, String)>, Option<String>), String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        let rows = sqlx::query_as("SELECT storage_order, data FROM agent2api.accounts ORDER BY storage_order")
            .fetch_all(&mut *tx)
            .await
            .map_err(storage_error)?;
        let priority_scope = sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = 'priorityScope'")
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)?;
        Ok((rows, priority_scope))
    }

    pub async fn load(&self, id: &str) -> Result<Option<StoredAccountVersion>, String> {
        let row: Option<(String, i64)> =
            sqlx::query_as("SELECT data, revision FROM agent2api.accounts WHERE id = $1")
                .bind(id)
                .fetch_optional(self.pool)
                .await
                .map_err(storage_error)?;
        row.map(decode_row).transpose()
    }

    pub async fn list_by_provider(&self, provider: &str) -> Result<Vec<StoredAccountVersion>, String> {
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT data, revision FROM agent2api.accounts WHERE provider = $1 ORDER BY storage_order",
        )
        .bind(provider)
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)?;
        rows.into_iter().map(decode_row).collect()
    }

    /// Create an account only if the ID is unused. Queue allocation is handled
    /// by the account service before calling this repository.
    pub async fn insert(&self, record: &StoredAccount) -> Result<Option<i64>, String> {
        let row = EncodedAccountRow::from_record(record)?;
        sqlx::query_scalar(
            "INSERT INTO agent2api.accounts (id, provider, priority, enabled, added_at, data)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (id) DO NOTHING RETURNING revision",
        )
        .bind(row.id)
        .bind(row.provider)
        .bind(row.priority)
        .bind(row.enabled)
        .bind(row.added_at)
        .bind(row.data)
        .fetch_optional(self.pool)
        .await
        .map_err(storage_error)
    }

    /// Update the exact revision that was read without moving the account.
    pub async fn update_if_current(
        &self,
        record: &StoredAccount,
        expected_revision: i64,
    ) -> Result<Option<i64>, String> {
        let row = EncodedAccountRow::from_record(record)?;
        sqlx::query_scalar(
            "UPDATE agent2api.accounts SET provider = $2, priority = $3,
                enabled = $4, added_at = $5, data = $6,
                revision = nextval('agent2api.account_revision')
             WHERE id = $1 AND revision = $7 RETURNING revision",
        )
        .bind(row.id)
        .bind(row.provider)
        .bind(row.priority)
        .bind(row.enabled)
        .bind(row.added_at)
        .bind(row.data)
        .bind(expected_revision)
        .fetch_optional(self.pool)
        .await
        .map_err(storage_error)
    }

    pub async fn delete_if_current(&self, id: &str, expected_revision: i64) -> Result<bool, String> {
        let result = sqlx::query("DELETE FROM agent2api.accounts WHERE id = $1 AND revision = $2")
            .bind(id)
            .bind(expected_revision)
            .execute(self.pool)
            .await
            .map_err(storage_error)?;
        Ok(result.rows_affected() == 1)
    }
}

fn decode_row((data, revision): (String, i64)) -> Result<StoredAccountVersion, String> {
    let record = decode_data(&data).map_err(|error| error.describe().to_string())?;
    Ok(StoredAccountVersion { record, revision })
}

fn storage_error(error: sqlx::Error) -> String {
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => format!("PostgreSQL account operation failed (SQLSTATE {code})"),
        None => "Could not read or write PostgreSQL accounts".to_owned(),
    }
}
