//! The panel's persisted security state uses the same KV encoding on both backends.
//! This repository accepts hashed credentials and persists only token digests.

use serde::Serialize;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};

use crate::server::access::sha256_hex as digest;
use crate::server::access::storage::{AccessRecord, RefreshRecord, ACCESS_KEY, ADMIN_KEY, REFRESH_KEY};
pub use crate::server::access::storage::PanelAdministrator;

const ALTCHA_KEY: &str = "panelAltchaSecret";
// A fixed lock identifier for the panel's multi-key state transitions.
const PANEL_LOCK_ID: i64 = i64::from_be_bytes(*b"a2ipanel");

pub struct SecurityRepository<'a> {
    pool: &'a PgPool,
}

pub struct PanelTokenPair {
    access_hash: String,
    access_expires_at: i64,
    refresh_hash: String,
    refresh_expires_at: i64,
}

impl PanelTokenPair {
    /// Hash new tokens before carrying them to the storage boundary. Times are
    /// absolute Unix milliseconds, as in the SQLite panel state.
    pub fn new(
        access: &str,
        access_expires_at: i64,
        refresh: &str,
        refresh_expires_at: i64,
    ) -> Self {
        Self {
            access_hash: digest(access),
            access_expires_at,
            refresh_hash: digest(refresh),
            refresh_expires_at,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefreshOutcome {
    Issued,
    Invalid,
    ReplayRevoked,
}

#[derive(Default)]
struct Sessions {
    access: Vec<AccessRecord>,
    refresh: Vec<RefreshRecord>,
}

impl<'a> SecurityRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub async fn administrator(&self) -> Result<Option<PanelAdministrator>, String> {
        let mut conn = self.pool.acquire().await.map_err(storage_error)?;
        read_json(&mut conn, ADMIN_KEY).await
    }

    /// First-writer-wins for registration and environment seeding.
    pub async fn setup_administrator(&self, admin: &PanelAdministrator) -> Result<bool, String> {
        let changed = sqlx::query(
            "INSERT INTO agent2api.kv (key, value) VALUES ($1, $2)
             ON CONFLICT (key) DO NOTHING",
        )
        .bind(ADMIN_KEY)
        .bind(encode(admin)?)
        .execute(self.pool)
        .await
        .map_err(storage_error)?
        .rows_affected();
        Ok(changed == 1)
    }

    /// Compare with the administrator that the caller authenticated. Changing
    /// the hash and revoking other chains commit together.
    pub async fn replace_password(
        &self,
        expected_admin: &PanelAdministrator,
        new_hash: &str,
        access_candidates: &[&str],
        now: i64,
    ) -> Result<bool, String> {
        let access_hashes = digests(access_candidates);
        let mut tx = self.transaction().await?;
        if read_json::<PanelAdministrator>(&mut tx, ADMIN_KEY)
            .await?
            .as_ref()
            != Some(expected_admin)
        {
            return Ok(false);
        }

        let mut sessions = Sessions::load(&mut tx, now).await?;
        let current_session = access_hashes.iter().find_map(|hash| {
            sessions
                .access
                .iter()
                .find(|record| record.hash == *hash)
                .map(|record| record.session.clone())
        });
        sessions
            .access
            .retain(|record| Some(&record.session) == current_session.as_ref());
        sessions
            .refresh
            .retain(|record| Some(&record.session) == current_session.as_ref());
        let replacement = PanelAdministrator {
            username: expected_admin.username.clone(),
            hash: new_hash.to_owned(),
        };
        write_value(&mut tx, ADMIN_KEY, encode(&replacement)?).await?;
        sessions.save(&mut tx).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(true)
    }

    pub async fn replace_username(
        &self,
        expected_admin: &PanelAdministrator,
        new_username: &str,
        access_candidates: &[&str],
        now: i64,
    ) -> Result<bool, String> {
        let access_hashes = digests(access_candidates);
        let mut tx = self.transaction().await?;
        if read_json::<PanelAdministrator>(&mut tx, ADMIN_KEY)
            .await?
            .as_ref()
            != Some(expected_admin)
        {
            return Ok(false);
        }

        let mut sessions = Sessions::load(&mut tx, now).await?;
        let current_session = access_hashes.iter().find_map(|hash| {
            sessions
                .access
                .iter()
                .find(|record| record.hash == *hash)
                .map(|record| record.session.clone())
        });
        sessions
            .access
            .retain(|record| Some(&record.session) == current_session.as_ref());
        sessions
            .refresh
            .retain(|record| Some(&record.session) == current_session.as_ref());
        let replacement = PanelAdministrator {
            username: new_username.to_owned(),
            hash: expected_admin.hash.clone(),
        };
        write_value(&mut tx, ADMIN_KEY, encode(&replacement)?).await?;
        sessions.save(&mut tx).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(true)
    }

    /// A login may issue a pair only if its verified administrator still
    /// matches. This prevents a concurrent password change reviving a session.
    pub async fn issue_session(
        &self,
        expected_admin: &PanelAdministrator,
        session: &str,
        pair: &PanelTokenPair,
        now: i64,
    ) -> Result<bool, String> {
        let mut tx = self.transaction().await?;
        if read_json::<PanelAdministrator>(&mut tx, ADMIN_KEY)
            .await?
            .as_ref()
            != Some(expected_admin)
        {
            return Ok(false);
        }
        let mut sessions = Sessions::load(&mut tx, now).await?;
        sessions.issue(session, pair, now)?;
        sessions.save(&mut tx).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(true)
    }

    pub async fn has_live_access(&self, candidates: &[&str], now: i64) -> Result<bool, String> {
        let hashes = digests(candidates);
        let mut conn = self.pool.acquire().await.map_err(storage_error)?;
        let access: Vec<AccessRecord> = read_json(&mut conn, ACCESS_KEY).await?.unwrap_or_default();
        Ok(access
            .iter()
            .any(|record| record.expires_at > now && hashes.contains(&record.hash)))
    }

    pub async fn has_live_refresh(&self, candidates: &[&str], now: i64) -> Result<bool, String> {
        let hashes = digests(candidates);
        let mut conn = self.pool.acquire().await.map_err(storage_error)?;
        let refresh: Vec<RefreshRecord> =
            read_json(&mut conn, REFRESH_KEY).await?.unwrap_or_default();
        Ok(refresh.iter().any(|record| {
            record.expires_at > now && !record.rotated && hashes.contains(&record.hash)
        }))
    }

    /// Use the first live candidate in preference to any rotated candidate.
    /// A replay inside the grace window with a live chain issues a new pair
    /// without revoking the token returned by the original rotation.
    pub async fn rotate_session(
        &self,
        refresh_candidates: &[&str],
        pair: &PanelTokenPair,
        now: i64,
        grace_ms: i64,
    ) -> Result<RefreshOutcome, String> {
        let hashes = digests(refresh_candidates);
        if hashes.is_empty() {
            return Ok(RefreshOutcome::Invalid);
        }
        let mut tx = self.transaction().await?;
        let mut sessions = Sessions::load(&mut tx, now).await?;
        let outcome = sessions.rotate(&hashes, pair, now, grace_ms)?;
        if outcome != RefreshOutcome::Invalid {
            sessions.save(&mut tx).await?;
        }
        tx.commit().await.map_err(storage_error)?;
        Ok(outcome)
    }

    pub async fn revoke_session(
        &self,
        access_candidates: &[&str],
        refresh_candidates: &[&str],
        now: i64,
    ) -> Result<(), String> {
        let access_hashes = digests(access_candidates);
        let refresh_hashes = digests(refresh_candidates);
        let mut tx = self.transaction().await?;
        let mut sessions = Sessions::load(&mut tx, now).await?;
        let chain = refresh_hashes.iter().find_map(|hash| {
            sessions
                .refresh
                .iter()
                .find(|record| record.hash == *hash)
                .map(|record| record.session.clone())
        });
        if let Some(chain) = chain {
            sessions.revoke_chain(&chain);
        }
        sessions
            .access
            .retain(|record| !access_hashes.contains(&record.hash));
        sessions.save(&mut tx).await?;
        tx.commit().await.map_err(storage_error)
    }

    /// Return the durable secret even when multiple first requests race.
    pub async fn challenge_secret(&self) -> Result<String, String> {
        let mut tx = self.transaction().await?;
        let secret = match read_value(&mut tx, ALTCHA_KEY).await? {
            Some(existing) => existing,
            None => {
                let generated = crate::server::access::random_hex(32);
                write_value(&mut tx, ALTCHA_KEY, &generated).await?;
                generated
            }
        };
        tx.commit().await.map_err(storage_error)?;
        Ok(secret)
    }

    async fn transaction(&self) -> Result<Transaction<'_, Postgres>, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        // Acquire the mutation lock before reading current session state, even
        // if the database default is REPEATABLE READ.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(PANEL_LOCK_ID)
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        Ok(tx)
    }
}

impl Sessions {
    async fn load(conn: &mut PgConnection, now: i64) -> Result<Self, String> {
        let mut sessions = Self {
            access: read_json(conn, ACCESS_KEY).await?.unwrap_or_default(),
            refresh: read_json(conn, REFRESH_KEY).await?.unwrap_or_default(),
        };
        sessions.access.retain(|record| record.expires_at > now);
        sessions.refresh.retain(|record| record.expires_at > now);
        Ok(sessions)
    }

    async fn save(&self, conn: &mut PgConnection) -> Result<(), String> {
        write_value(conn, ACCESS_KEY, encode(&self.access)?).await?;
        write_value(conn, REFRESH_KEY, encode(&self.refresh)?).await
    }

    fn issue(&mut self, session: &str, pair: &PanelTokenPair, now: i64) -> Result<(), String> {
        if pair.access_expires_at <= now
            || pair.refresh_expires_at <= now
            || pair.access_hash == pair.refresh_hash
            || self
                .access
                .iter()
                .any(|record| record.hash == pair.access_hash)
            || self
                .refresh
                .iter()
                .any(|record| record.hash == pair.refresh_hash)
        {
            return Err("Invalid or duplicate panel session token pair".to_owned());
        }
        self.access.push(AccessRecord {
            hash: pair.access_hash.clone(),
            session: session.to_owned(),
            expires_at: pair.access_expires_at,
        });
        self.refresh.push(RefreshRecord {
            hash: pair.refresh_hash.clone(),
            session: session.to_owned(),
            expires_at: pair.refresh_expires_at,
            rotated: false,
            rotated_at: 0,
        });
        Ok(())
    }

    fn rotate(
        &mut self,
        hashes: &[String],
        pair: &PanelTokenPair,
        now: i64,
        grace_ms: i64,
    ) -> Result<RefreshOutcome, String> {
        let live = hashes.iter().find_map(|hash| {
            self.refresh
                .iter()
                .position(|record| record.hash == *hash && !record.rotated)
        });
        if let Some(index) = live {
            let record = &mut self.refresh[index];
            record.rotated = true;
            record.rotated_at = now;
            let session = record.session.clone();
            self.issue(&session, pair, now)?;
            return Ok(RefreshOutcome::Issued);
        }

        let replay = hashes.iter().find_map(|hash| {
            self.refresh
                .iter()
                .find(|record| record.hash == *hash && record.rotated)
        });
        let Some(record) = replay else {
            return Ok(RefreshOutcome::Invalid);
        };
        let session = record.session.clone();
        if record.rotated_at > 0
            && now.saturating_sub(record.rotated_at) <= grace_ms
            && self
                .refresh
                .iter()
                .any(|item| item.session == session && !item.rotated)
        {
            self.issue(&session, pair, now)?;
            return Ok(RefreshOutcome::Issued);
        }
        self.revoke_chain(&session);
        Ok(RefreshOutcome::ReplayRevoked)
    }

    fn revoke_chain(&mut self, session: &str) {
        self.refresh.retain(|record| record.session != session);
        self.access.retain(|record| record.session != session);
    }
}

async fn read_value(conn: &mut PgConnection, key: &str) -> Result<Option<String>, String> {
    sqlx::query_scalar("SELECT value FROM agent2api.kv WHERE key = $1")
        .bind(key)
        .fetch_optional(conn)
        .await
        .map_err(storage_error)
}

async fn read_json<T: serde::de::DeserializeOwned>(
    conn: &mut PgConnection,
    key: &str,
) -> Result<Option<T>, String> {
    read_value(conn, key)
        .await?
        .map(|encoded| {
            serde_json::from_str(&encoded).map_err(|_| format!("Invalid stored panel state: {key}"))
        })
        .transpose()
}

async fn write_value(
    conn: &mut PgConnection,
    key: &str,
    value: impl AsRef<str>,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO agent2api.kv (key, value) VALUES ($1, $2)
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(key)
    .bind(value.as_ref())
    .execute(conn)
    .await
    .map_err(storage_error)?;
    Ok(())
}

fn encode(value: &impl Serialize) -> Result<String, String> {
    serde_json::to_string(value).map_err(|_| "Could not serialize panel security state".to_owned())
}

fn digests(candidates: &[&str]) -> Vec<String> {
    candidates
        .iter()
        .map(|candidate| digest(candidate))
        .collect()
}

fn storage_error(error: sqlx::Error) -> String {
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => format!("PostgreSQL panel security operation failed (SQLSTATE {code})"),
        None => "Could not read or write PostgreSQL panel security state".to_owned(),
    }
}

#[cfg(test)]
mod tests;
