use sqlx::{PgConnection, PgPool, Postgres, Transaction};

use crate::server::core::task_state::snapshot::{States, StoredStates, KV_KEY, RECOVERY_KEY};
use crate::server::core::task_state::{self, ManualBackoff, TaskState};
use crate::server::logging::now_ms;

// A fixed lock identifier for the shared background task snapshot.
const TASK_STATE_LOCK_ID: i64 = i64::from_be_bytes(*b"a2itasks");

pub struct TaskRepository<'a> {
    pool: &'a PgPool,
}

pub enum TaskClaim {
    Acquired { owner: String, state: TaskState },
    Deferred(TaskState),
}

impl<'a> TaskRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub async fn read_all(&self) -> Result<States, String> {
        let encoded = sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = $1")
            .bind(KV_KEY)
            .fetch_optional(self.pool)
            .await
            .map_err(storage_error)?;
        let stored = StoredStates::decode(encoded);
        if !stored.needs_write() {
            return Ok(stored.states);
        }

        let mut tx = self.transaction().await?;
        // The preliminary read may have seen an earlier revision. Read again
        // while holding the mutation lock before persisting any repairs.
        let stored = load(&mut tx).await?;
        if stored.needs_write() {
            save(&mut tx, &stored).await?;
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(stored.states)
    }

    pub async fn read(&self, key: &str) -> Result<TaskState, String> {
        Ok(self.read_all().await?.remove(key).unwrap_or_default())
    }

    pub(crate) async fn mutate_all(
        &self,
        mutate: impl FnOnce(&mut States) -> bool,
    ) -> Result<bool, String> {
        let mut tx = self.transaction().await?;
        let mut stored = load(&mut tx).await?;
        let changed = mutate(&mut stored.states);
        if changed || stored.needs_write() {
            save(&mut tx, &stored).await?;
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(changed)
    }

    /// Runs a synchronous state transition with exclusive access to the shared
    /// snapshot. The caller receives the new state only after commit succeeds.
    pub async fn update(
        &self,
        key: &str,
        mutate: impl FnOnce(&mut TaskState),
    ) -> Result<TaskState, String> {
        let mut tx = self.transaction().await?;
        let mut stored = load(&mut tx).await?;
        let result = stored.change(key, mutate);
        save(&mut tx, &stored).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(result)
    }

    /// Persist the attempt, schedule, and lease before handing out execution
    /// rights. Uses the same admission rules as the SQLite scheduler.
    pub async fn claim(
        &self,
        key: &str,
        interval_ms: i64,
        manual: bool,
        backoff: ManualBackoff,
        min_gap_ms: i64,
    ) -> Result<TaskClaim, String> {
        let mut claimed_owner = None;
        let state = self
            .update(key, |state| {
                let now = now_ms();
                let owner = task_state::new_owner(now);
                if state.claim_at(now, &owner, interval_ms, manual, backoff, min_gap_ms) {
                    claimed_owner = Some(owner);
                }
            })
            .await?;
        Ok(match claimed_owner {
            Some(owner) => TaskClaim::Acquired { owner, state },
            None => TaskClaim::Deferred(state),
        })
    }

    async fn transaction(&self) -> Result<Transaction<'_, Postgres>, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        // The snapshot must be read after the lock is granted, including when
        // the cluster default transaction isolation is REPEATABLE READ.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(TASK_STATE_LOCK_ID)
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        Ok(tx)
    }
}

async fn load(conn: &mut PgConnection) -> Result<StoredStates, String> {
    let encoded = sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = $1")
        .bind(KV_KEY)
        .fetch_optional(conn)
        .await
        .map_err(storage_error)?;
    Ok(StoredStates::decode(encoded))
}

async fn save(conn: &mut PgConnection, stored: &StoredStates) -> Result<(), String> {
    if let Some(recovery) = stored.recovery_record(now_ms())? {
        upsert(conn, RECOVERY_KEY, recovery).await?;
    }
    upsert(conn, KV_KEY, stored.encode()?).await
}

async fn upsert(conn: &mut PgConnection, key: &str, value: String) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO agent2api.kv (key, value) VALUES ($1, $2)
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(key)
    .bind(value)
    .execute(conn)
    .await
    .map_err(storage_error)?;
    Ok(())
}

fn storage_error(error: sqlx::Error) -> String {
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => format!("PostgreSQL task state operation failed (SQLSTATE {code})"),
        None => "Could not read or write PostgreSQL task state".to_owned(),
    }
}

#[cfg(test)]
mod tests;
