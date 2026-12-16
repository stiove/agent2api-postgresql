use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};

use sqlx::{PgConnection, PgPool, Postgres, Transaction};

use crate::server::core::account_store::sql::{
    decode_data, maintains_credential_version, prepare_postgres_write, EncodedAccountRow,
};
use crate::server::core::account_store::state::StoredAccount;

mod batch;
mod desktop_launch;
mod provider;
mod queue;
mod stream_limits;
mod transfer;

pub struct AccountRepository<'a> {
    pool: &'a PgPool,
}

/// The row version guards an update that was prepared outside a transaction.
/// A sequence value avoids reusing a version when an ID is deleted and recreated.
pub struct StoredAccountVersion {
    pub record: StoredAccount,
    pub revision: i64,
}

pub(crate) type CatalogVersions = BTreeMap<i64, (i64, i64)>;

pub(crate) struct CatalogAccountChanges {
    pub(crate) revision: u64,
    pub(crate) versions: CatalogVersions,
    pub(crate) rows: Vec<(i64, Option<String>)>,
}

impl<'a> AccountRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn account_ids(&self) -> Result<std::collections::HashSet<String>, String> {
        let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM agent2api.accounts")
            .fetch_all(self.pool)
            .await
            .map_err(storage_error)?;
        Ok(ids.into_iter().collect())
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

    pub(crate) async fn ordered_rows_by_provider(
        &self,
        provider: &str,
    ) -> Result<Vec<(String, String)>, String> {
        sqlx::query_as(
            "SELECT id, data FROM agent2api.accounts WHERE provider = $1
             ORDER BY priority, added_at, id COLLATE \"C\"",
        )
        .bind(provider)
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)
    }

    pub(crate) async fn provider_state_revision(&self, provider: &str) -> Result<u64, String> {
        let versions = catalog_versions(self.pool, provider).await?;
        Ok(catalog_revision(&versions))
    }

    pub(crate) async fn catalog_changes(
        &self,
        provider: &str,
        previous: Option<&CatalogVersions>,
    ) -> Result<CatalogAccountChanges, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        let versions = catalog_versions(&mut *tx, provider).await?;
        let changed: Vec<i64> = versions.iter().filter_map(|(order, version)| {
            (previous.and_then(|versions| versions.get(order)) != Some(version)).then_some(*order)
        }).collect();
        let mut rows = Vec::new();
        if !changed.is_empty() {
            let entries: Vec<(i64, String)> = sqlx::query_as(
                "SELECT storage_order, data FROM agent2api.accounts
                 WHERE provider = $1 AND storage_order = ANY($2) ORDER BY storage_order",
            )
            .bind(provider)
            .bind(&changed)
            .fetch_all(&mut *tx)
            .await
            .map_err(storage_error)?;
            rows.extend(entries.into_iter().map(|(order, data)| (order, Some(data))));
        }
        if let Some(previous) = previous {
            rows.extend(previous.keys().filter(|order| !versions.contains_key(order)).map(|order| (*order, None)));
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(CatalogAccountChanges { revision: catalog_revision(&versions), versions, rows })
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

    pub(crate) async fn find_by_provider(
        &self,
        provider: &str,
        predicate: impl Fn(&StoredAccount) -> bool,
    ) -> Result<Option<StoredAccountVersion>, String> {
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT data, revision FROM agent2api.accounts
             WHERE provider = $1 ORDER BY storage_order",
        )
        .bind(provider)
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)?;
        for row in rows {
            let version = decode_row(row)?;
            if predicate(&version.record) {
                return Ok(Some(version));
            }
        }
        Ok(None)
    }

    pub(crate) async fn priority_holder(
        &self,
        priority: i64,
        exclude_id: &str,
    ) -> Result<Option<String>, String> {
        let existing: Option<(String, String)> = sqlx::query_as(
            "SELECT id, data FROM agent2api.accounts
             WHERE priority = $1 AND id <> $2 ORDER BY storage_order LIMIT 1",
        )
        .bind(priority)
        .bind(exclude_id)
        .fetch_optional(self.pool)
        .await
        .map_err(storage_error)?;
        Ok(existing.map(|(id, data)| decode_data(&data).map(|record| record.name()).unwrap_or(id)))
    }

    /// Create an account only if the ID is unused. Queue allocation is handled
    /// by the account service before calling this repository.
    pub async fn insert(&self, record: &StoredAccount) -> Result<Option<i64>, String> {
        let mut tx = self.begin_write().await?;
        let triggers = external_triggers(&mut tx).await?;
        let prepared = prepare_postgres_write(record, None, None, triggers, true)?;
        let row = EncodedAccountRow::from_record(&prepared)?;
        let revision = sqlx::query_scalar(
            "INSERT INTO agent2api.accounts (id, provider, priority, enabled, added_at, data)
             SELECT $1, $2, $3, $4, $5, $6
             WHERE NOT EXISTS (SELECT 1 FROM agent2api.accounts WHERE priority = $3)
             ON CONFLICT (id) DO NOTHING RETURNING revision",
        )
        .bind(row.id)
        .bind(row.provider)
        .bind(row.priority)
        .bind(row.enabled)
        .bind(row.added_at)
        .bind(row.data)
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)?;
        Ok(revision)
    }

    /// Update the exact revision that was read without moving the account.
    pub async fn update_if_current(
        &self,
        record: &StoredAccount,
        expected_revision: i64,
    ) -> Result<Option<i64>, String> {
        let mut tx = self.begin_write().await?;
        let revision = Self::update_in(&mut tx, record, expected_revision).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(revision)
    }

    async fn update_in(
        conn: &mut PgConnection,
        record: &StoredAccount,
        expected_revision: i64,
    ) -> Result<Option<i64>, String> {
        let original: Option<(String, String, i64)> = sqlx::query_as(
            "SELECT data, provider, priority FROM agent2api.accounts
             WHERE id = $1 AND revision = $2 FOR UPDATE",
        )
        .bind(record.id())
        .bind(expected_revision)
        .fetch_optional(&mut *conn)
        .await
        .map_err(storage_error)?;
        let Some((data, provider, priority)) = original else { return Ok(None) };
        let epoch: Option<String> = sqlx::query_scalar(
            "SELECT value FROM agent2api.kv WHERE key = 'accountCredentialEpoch' FOR SHARE",
        )
        .fetch_optional(&mut *conn)
        .await
        .map_err(storage_error)?;
        let triggers = external_triggers(conn).await?;
        let prepared = prepare_postgres_write(record, Some((&data, &provider)), epoch, triggers, false)?;
        let row = EncodedAccountRow::from_record(&prepared)?;
        sqlx::query_scalar(
            "UPDATE agent2api.accounts SET provider = $2, priority = $3,
                enabled = $4, added_at = $5, data = $6,
                revision = nextval('agent2api.account_revision')
             WHERE id = $1 AND revision = $7
               AND ($3 = $8 OR NOT EXISTS (
                   SELECT 1 FROM agent2api.accounts AS holder
                   WHERE holder.priority = $3 AND holder.id <> $1
               ))
             RETURNING revision",
        )
        .bind(row.id)
        .bind(row.provider)
        .bind(row.priority)
        .bind(row.enabled)
        .bind(row.added_at)
        .bind(row.data)
        .bind(expected_revision)
        .bind(priority)
        .fetch_optional(&mut *conn)
        .await
        .map_err(storage_error)
    }

    pub async fn delete_if_current(&self, id: &str, expected_revision: i64) -> Result<bool, String> {
        self.delete_inner(id, Some(expected_revision)).await
    }

    pub(crate) async fn delete(&self, id: &str) -> Result<bool, String> {
        self.delete_inner(id, None).await
    }

    async fn delete_inner(&self, id: &str, expected_revision: Option<i64>) -> Result<bool, String> {
        let mut tx = self.begin_write().await?;
        let removed = Self::delete_in(&mut tx, id, expected_revision).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(removed)
    }

    async fn delete_in(
        conn: &mut PgConnection,
        id: &str,
        expected_revision: Option<i64>,
    ) -> Result<bool, String> {
        let provider: Option<String> = sqlx::query_scalar(
            "SELECT provider FROM agent2api.accounts
             WHERE id = $1 AND ($2::bigint IS NULL OR revision = $2) FOR UPDATE",
        )
        .bind(id)
        .bind(expected_revision)
        .fetch_optional(&mut *conn)
        .await
        .map_err(storage_error)?;
        let Some(provider) = provider else { return Ok(false) };
        if maintains_credential_version(&provider) && external_triggers(conn).await? {
            return Err("账号凭据版本维护无法在外部触发器启用时执行".to_owned());
        }
        let result = sqlx::query("DELETE FROM agent2api.accounts WHERE id = $1")
            .bind(id)
            .execute(&mut *conn)
            .await
            .map_err(storage_error)?;
        Ok(result.rows_affected() == 1)
    }

    pub(crate) async fn begin_write(&self) -> Result<Transaction<'_, Postgres>, String> {
        self.begin_write_with_lock_timeout("5s").await
    }

    pub(crate) fn try_credential_connection(&self) -> Option<sqlx::pool::PoolConnection<Postgres>> {
        self.pool.try_acquire()
    }

    pub(crate) async fn acquire_credential_connection(
        &self,
    ) -> Result<sqlx::pool::PoolConnection<Postgres>, sqlx::Error> {
        self.pool.acquire().await
    }

    async fn begin_write_with_lock_timeout(
        &self,
        lock_timeout: &str,
    ) -> Result<Transaction<'_, Postgres>, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        sqlx::query("SELECT set_config('lock_timeout', $1, true)")
            .bind(lock_timeout)
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        // Keep the trigger catalog stable between inspection and the row write.
        sqlx::query("LOCK TABLE agent2api.kv, agent2api.accounts IN ROW EXCLUSIVE MODE")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        // Keep queue allocation and updates mutually exclusive between processes.
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(i64::from_be_bytes(*b"ag2accts"))
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        Ok(tx)
    }
}

async fn catalog_versions<'e>(
    conn: impl sqlx::PgExecutor<'e>,
    provider: &str,
) -> Result<CatalogVersions, String> {
    // Include xmin to recognize edits made by a separate SQL client that
    // doesn't advance the application's revision sequence.
    let rows: Vec<(i64, i64, i64)> = sqlx::query_as(
        "SELECT storage_order, revision, xmin::text::bigint
         FROM agent2api.accounts WHERE provider = $1",
    )
    .bind(provider)
    .fetch_all(conn)
    .await
    .map_err(storage_error)?;
    Ok(rows.into_iter().map(|(order, revision, xmin)| (order, (revision, xmin))).collect())
}

fn catalog_revision(versions: &CatalogVersions) -> u64 {
    let mut digest = DefaultHasher::new();
    versions.hash(&mut digest);
    digest.finish()
}

async fn external_triggers(conn: &mut PgConnection) -> Result<bool, String> {
    sqlx::query_scalar(
        "SELECT EXISTS (
            SELECT 1 FROM pg_catalog.pg_trigger
            WHERE tgrelid IN ('agent2api.accounts'::regclass, 'agent2api.kv'::regclass)
              AND NOT tgisinternal
        )",
    )
    .fetch_one(conn)
    .await
    .map_err(storage_error)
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
