use serde_json::{Map, Value};
use sqlx::PgPool;

use crate::server::config::storage::{encode_config_entry, stale_config_keys, ConfigSnapshot};

pub struct ConfigRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> ConfigRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub async fn load(&self) -> Result<Map<String, Value>, String> {
        self.read_snapshot().await.map(|snapshot| snapshot.raw)
    }

    /// Read both settings and the old-file migration marker from one query.
    pub(crate) async fn read_snapshot(&self) -> Result<ConfigSnapshot, String> {
        let rows: Vec<(String, Option<String>)> =
            sqlx::query_as("SELECT key, value FROM agent2api.kv")
                .fetch_all(self.pool)
                .await
                .map_err(config_error)?;
        Ok(ConfigSnapshot::from_rows(rows))
    }

    pub(crate) async fn write_key(&self, key: &str, value: &Value) -> Result<(), String> {
        let value = encode_config_entry(key, value)?;
        let mut tx = self.pool.begin().await.map_err(config_error)?;
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx)
            .await
            .map_err(config_error)?;
        sqlx::query(
            "INSERT INTO agent2api.kv (key, value) VALUES ($1, $2)
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        )
        .bind(key)
        .bind(value)
        .execute(&mut *tx)
        .await
        .map_err(config_error)?;
        tx.commit().await.map_err(config_error)
    }

    /// Replace only configuration rows. Reserved keys belong to other repositories.
    pub async fn replace(&self, raw: &Map<String, Value>) -> Result<Vec<String>, String> {
        let values = raw
            .iter()
            .map(|(key, value)| encode_config_entry(key, value).map(|encoded| (key, encoded)))
            .collect::<Result<Vec<_>, _>>()?;

        let mut tx = self.pool.begin().await.map_err(config_error)?;
        // Serialize snapshot replacement with other writers without blocking readers.
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx)
            .await
            .map_err(config_error)?;
        sqlx::query("LOCK TABLE agent2api.kv IN SHARE ROW EXCLUSIVE MODE")
            .execute(&mut *tx)
            .await
            .map_err(config_error)?;

        let keys: Vec<String> = sqlx::query_scalar("SELECT key FROM agent2api.kv")
            .fetch_all(&mut *tx)
            .await
            .map_err(config_error)?;
        let stale = stale_config_keys(keys, raw);
        if !stale.is_empty() {
            sqlx::query("DELETE FROM agent2api.kv WHERE key = ANY($1)")
                .bind(&stale)
                .execute(&mut *tx)
                .await
                .map_err(config_error)?;
        }
        for (key, value) in values {
            sqlx::query(
                "INSERT INTO agent2api.kv (key, value) VALUES ($1, $2)
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
            )
            .bind(key.as_str())
            .bind(value)
            .execute(&mut *tx)
            .await
            .map_err(config_error)?;
        }

        tx.commit().await.map_err(config_error)?;
        Ok(stale)
    }

    pub async fn write_key_and_remove(
        &self,
        key: &str,
        value: &Value,
        remove_key: &str,
    ) -> Result<(), String> {
        let encoded = encode_config_entry(key, value)?;
        let mut tx = self.pool.begin().await.map_err(config_error)?;
        sqlx::query(
            "INSERT INTO agent2api.kv (key, value) VALUES ($1, $2)
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        )
        .bind(key)
        .bind(encoded)
        .execute(&mut *tx)
        .await
        .map_err(config_error)?;
        if !remove_key.is_empty() && !crate::server::db::schema::is_reserved(remove_key) {
            sqlx::query("DELETE FROM agent2api.kv WHERE key = $1")
                .bind(remove_key)
                .execute(&mut *tx)
                .await
                .map_err(config_error)?;
        }
        tx.commit().await.map_err(config_error)
    }
}

fn config_error(error: sqlx::Error) -> String {
    // A database error may echo a value containing a secret.
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => format!("PostgreSQL configuration operation failed (SQLSTATE {code})"),
        None => "Could not read or write PostgreSQL configuration".to_owned(),
    }
}
