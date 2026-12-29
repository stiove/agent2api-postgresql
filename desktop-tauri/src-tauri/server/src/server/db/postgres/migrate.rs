use sqlx::{PgConnection, PgPool};

// A transaction-scoped advisory lock serializes Agent2API schema changes.
const MIGRATION_LOCK: i64 = i64::from_be_bytes(*b"A2API_DB");
const MIGRATIONS: &[&str] = &[
    include_str!("migrations/001_kv.sql"),
    include_str!("migrations/002_accounts.sql"),
    include_str!("migrations/003_logs.sql"),
    include_str!("migrations/004_assistant.sql"),
    include_str!("migrations/005_request_stats.sql"),
    include_str!("migrations/006_traffic.sql"),
    include_str!("migrations/007_request_ledgers.sql"),
    include_str!("migrations/008_checkin_records.sql"),
    include_str!("migrations/009_local_direct.sql"),
    include_str!("migrations/010_account_usage_records.sql"),
    include_str!("migrations/011_model_recency.sql"),
    include_str!("migrations/012_maintenance_history.sql"),
    include_str!("migrations/013_credit_snapshots.sql"),
    include_str!("migrations/014_daily_credit_burn.sql"),
    include_str!("migrations/015_task_plugins.sql"),
    include_str!("migrations/016_coding.sql"),
    include_str!("migrations/017_tool_images.sql"),
    include_str!("migrations/018_task_plugin_captcha.sql"),
    include_str!("migrations/019_request_visibility.sql"),
    include_str!("migrations/020_upstream_3_7_8.sql"),
];

pub(super) const SCHEMA_VERSION: i64 = MIGRATIONS.len() as i64;

pub(super) async fn apply(pool: &PgPool) -> Result<(), String> {
    let mut tx = pool.begin().await.map_err(migration_error)?;
    lock_schema(&mut tx).await?;
    apply_locked(&mut tx).await?;
    tx.commit().await.map_err(migration_error)
}

/// Initialize a dedicated cold-restore database inside the caller's
/// transaction. If any part of the restore fails, the new schema rolls back.
pub(in crate::server::db) async fn initialize_restore(conn: &mut PgConnection) -> Result<(), String> {
    lock_schema(conn).await?;
    sqlx::query("SET LOCAL search_path = pg_catalog")
        .execute(&mut *conn)
        .await
        .map_err(migration_error)?;
    let occupied: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pg_catalog.pg_namespace
             WHERE nspname NOT IN ('public', 'information_schema') AND left(nspname, 3) <> 'pg_'
         ) OR EXISTS (
             SELECT 1 FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public'
         ) OR EXISTS (
             SELECT 1 FROM pg_catalog.pg_proc p
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public'
         ) OR EXISTS (
             SELECT 1 FROM pg_catalog.pg_type t
             JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = 'public'
         ) OR EXISTS (
             SELECT 1 FROM pg_catalog.pg_extension WHERE extname <> 'plpgsql'
         ) OR NOT EXISTS (
             SELECT 1 FROM pg_catalog.pg_database
             WHERE datname = current_database() AND datdba = current_user::regrole
         )",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(migration_error)?;
    if occupied {
        return Err("恢复目标必须是未初始化的空 PostgreSQL 数据库".to_owned());
    }
    apply_locked(conn).await
}

async fn lock_schema(conn: &mut PgConnection) -> Result<(), String> {
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *conn)
        .await
        .map_err(migration_error)?;
    sqlx::query("SET LOCAL lock_timeout = '5s'")
        .execute(&mut *conn)
        .await
        .map_err(migration_error)?;
    sqlx::query("SELECT pg_catalog.pg_advisory_xact_lock($1)")
        .bind(MIGRATION_LOCK)
        .execute(&mut *conn)
        .await
        .map_err(migration_error)?;
    Ok(())
}

async fn apply_locked(conn: &mut PgConnection) -> Result<(), String> {
    sqlx::raw_sql(
        "CREATE SCHEMA IF NOT EXISTS agent2api;
         CREATE TABLE IF NOT EXISTS agent2api.schema_migrations (version BIGINT PRIMARY KEY);",
    )
    .execute(&mut *conn)
    .await
    .map_err(migration_error)?;

    let applied: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM agent2api.schema_migrations ORDER BY version")
            .fetch_all(&mut *conn)
            .await
            .map_err(migration_error)?;
    if applied.len() > MIGRATIONS.len() || applied.iter().copied().ne(1..=applied.len() as i64) {
        return Err("PostgreSQL migration history is not supported by this build".to_owned());
    }

    for (index, migration) in MIGRATIONS.iter().enumerate().skip(applied.len()) {
        sqlx::raw_sql(migration)
            .execute(&mut *conn)
            .await
            .map_err(migration_error)?;
        sqlx::query("INSERT INTO agent2api.schema_migrations (version) VALUES ($1)")
            .bind(index as i64 + 1)
            .execute(&mut *conn)
            .await
            .map_err(migration_error)?;
    }

    Ok(())
}

fn migration_error(error: sqlx::Error) -> String {
    match error.as_database_error().and_then(|error| error.code()) {
        Some(code) => format!("Could not apply the PostgreSQL schema (SQLSTATE {code})"),
        None => "Could not apply the PostgreSQL schema".to_owned(),
    }
}
