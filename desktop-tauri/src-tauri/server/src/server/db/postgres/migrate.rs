use sqlx::PgPool;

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
];

pub(super) const SCHEMA_VERSION: i64 = MIGRATIONS.len() as i64;

pub(super) async fn apply(pool: &PgPool) -> Result<(), String> {
    let mut tx = pool.begin().await.map_err(migration_error)?;
    sqlx::query("SET LOCAL lock_timeout = '5s'")
        .execute(&mut *tx)
        .await
        .map_err(migration_error)?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(MIGRATION_LOCK)
        .execute(&mut *tx)
        .await
        .map_err(migration_error)?;
    sqlx::raw_sql(
        "CREATE SCHEMA IF NOT EXISTS agent2api;
         CREATE TABLE IF NOT EXISTS agent2api.schema_migrations (version BIGINT PRIMARY KEY);",
    )
    .execute(&mut *tx)
    .await
    .map_err(migration_error)?;

    let applied: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM agent2api.schema_migrations ORDER BY version")
            .fetch_all(&mut *tx)
            .await
            .map_err(migration_error)?;
    if applied.len() > MIGRATIONS.len() || applied.iter().copied().ne(1..=applied.len() as i64) {
        return Err("PostgreSQL migration history is not supported by this build".to_owned());
    }

    for (index, migration) in MIGRATIONS.iter().enumerate().skip(applied.len()) {
        sqlx::raw_sql(migration)
            .execute(&mut *tx)
            .await
            .map_err(migration_error)?;
        sqlx::query("INSERT INTO agent2api.schema_migrations (version) VALUES ($1)")
            .bind(index as i64 + 1)
            .execute(&mut *tx)
            .await
            .map_err(migration_error)?;
    }

    tx.commit().await.map_err(migration_error)
}

fn migration_error(error: sqlx::Error) -> String {
    match error.as_database_error().and_then(|error| error.code()) {
        Some(code) => format!("Could not apply the PostgreSQL schema (SQLSTATE {code})"),
        None => "Could not apply the PostgreSQL schema".to_owned(),
    }
}
