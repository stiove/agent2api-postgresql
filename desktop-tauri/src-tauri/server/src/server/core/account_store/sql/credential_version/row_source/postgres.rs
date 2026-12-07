//! A PostgreSQL source uses the original store and durable account generation.

use std::time::Duration;

use serde_json::Value;
use sqlx::{pool::PoolConnection, PgConnection, Postgres};

use super::super::{bounded, check_id, row_egress, storage, Conflict, Error, StorageFailure};
use super::{version_for_epoch, Projection, RowProvider, RowStamp, StoredAccount};
use crate::server::db::{postgres::PostgresStore, TaskTransactionError};

const FINAL_TIMEOUT: Duration = Duration::from_millis(400);
const CHECKOUT_TIMEOUT: Duration = Duration::from_millis(400);
const CLOSE_TIMEOUT: Duration = Duration::from_millis(100);
const FINAL_LOCKS: &str = "BEGIN ISOLATION LEVEL READ COMMITTED;
    SET LOCAL statement_timeout = '300ms';
    SET LOCAL idle_in_transaction_session_timeout = 0;
    SELECT set_config('transaction_timeout', '0', true)
        WHERE current_setting('transaction_timeout', true) IS NOT NULL;
    LOCK TABLE agent2api.kv, agent2api.accounts IN ROW EXCLUSIVE MODE NOWAIT";
const STATE_ROW: &str = "SELECT CASE WHEN octet_length(data) <= $2 THEN data END,
        octet_length(data), CASE WHEN octet_length(provider) <= 128 THEN provider END,
        enabled, priority, added_at, storage_order
    FROM agent2api.accounts WHERE id = $1 FOR UPDATE NOWAIT";
const CAPTURE_ROW: &str = "SELECT CASE WHEN octet_length(data) <= $2 THEN data END,
        octet_length(data), CASE WHEN octet_length(provider) <= 128 THEN provider END,
        enabled, priority, added_at, storage_order
    FROM agent2api.accounts WHERE id = $1 FOR UPDATE";
const FINAL_ROW: &str = "SELECT CASE WHEN octet_length(data) <= $2 THEN data END,
        octet_length(data), CASE WHEN octet_length(provider) <= 128 THEN provider END,
        enabled, priority, added_at, storage_order
    FROM agent2api.accounts WHERE id = $1 FOR SHARE NOWAIT";
const CAPTURE_EPOCH: &str = "SELECT CASE WHEN octet_length(value) = 64 THEN value END
    FROM agent2api.kv WHERE key = 'accountCredentialEpoch' FOR SHARE";
const FINAL_EPOCH: &str = "SELECT CASE WHEN octet_length(value) = 64 THEN value END
    FROM agent2api.kv WHERE key = 'accountCredentialEpoch' FOR SHARE NOWAIT";

pub(in crate::server::core::account_store) struct Source {
    order: i64,
}

impl Source {
    pub(in crate::server::core::account_store::sql::credential_version) fn matches_order(&self, order: i64) -> bool {
        self.order == order
    }
}

pub(in crate::server::core::account_store) async fn prepare(
    store: &PostgresStore,
    key: &[u8; 32],
    provider: RowProvider,
    id: &str,
    account_maintenance: bool,
) -> Result<(RowStamp, Source), Error> {
    check_id(id)?;
    let accounts = store.accounts();
    let mut tx = tokio::time::timeout(FINAL_TIMEOUT, accounts.begin_write()).await
        .map_err(|_| Error::Storage(StorageFailure::Busy))?
        .map_err(|_| Error::Storage(StorageFailure::Begin))?;
    let result = tokio::time::timeout(FINAL_TIMEOUT, async {
        sqlx::query("SET LOCAL synchronous_commit = on")
            .execute(&mut *tx)
            .await
            .map_err(|error| sql_error(error, StorageFailure::Begin))?;
        no_external_triggers(&mut tx).await?;
        let (mut record, order) = load(&mut tx, CAPTURE_ROW, key, provider, id).await?;
        if !account_maintenance && !record.enabled() {
            return Err(Error::Conflict(Conflict::AuthorizationChanged));
        }
        let projection = Projection::read(&record, provider)?;
        let previous = storage::version(&record)?;
        let epoch = match read_epoch(&mut tx, CAPTURE_EPOCH).await? {
            Some(epoch) => epoch,
            None => establish_epoch(&mut tx).await?,
        };
        let (version, establish) = version_for_epoch(previous, epoch)?;
        if establish {
            storage::set_version(&mut record, &version);
            let data = storage::encode(&record, key)?;
            let result = sqlx::query(
                "UPDATE agent2api.accounts SET data = $3, revision = nextval('agent2api.account_revision')
                 WHERE id = $1 AND provider = $2",
            )
            .bind(id)
            .bind(provider.id())
            .bind(data)
            .execute(&mut *tx)
            .await
            .map_err(|error| sql_error(error, StorageFailure::Write))?;
            if result.rows_affected() != 1 {
                return Err(Error::Conflict(Conflict::MissingAccount));
            }
            let (observed, observed_order) = load(&mut tx, CAPTURE_ROW, key, provider, id).await?;
            if observed_order != order || observed.fields() != record.fields() {
                return Err(Error::Storage(StorageFailure::Write));
            }
        }
        let stamp = RowStamp { provider, id: id.to_string(), version, projection, account_maintenance };
        stamp.compare(&record, &stamp.version.epoch)?;
        Ok((stamp, Source { order }))
    }).await.unwrap_or(Err(Error::Storage(StorageFailure::Read)));

    match result {
        Ok(source) => {
            tokio::time::timeout(FINAL_TIMEOUT, tx.commit()).await
                .map_err(|_| Error::Storage(StorageFailure::CommitUnconfirmed))?
                .map_err(|_| Error::Storage(StorageFailure::CommitUnconfirmed))?;
            Ok(source)
        }
        Err(error) => {
            tokio::time::timeout(CLOSE_TIMEOUT, tx.rollback()).await
                .map_err(|_| Error::Storage(StorageFailure::RollbackUnconfirmed))?
                .map_err(|_| Error::Storage(StorageFailure::RollbackUnconfirmed))?;
            Err(error)
        }
    }
}

async fn establish_epoch(conn: &mut PgConnection) -> Result<String, Error> {
    let epoch = storage::random_id()?;
    let inserted = sqlx::query(
        "INSERT INTO agent2api.kv (key, value) VALUES ('accountCredentialEpoch', $1)",
    )
    .bind(&epoch)
    .execute(&mut *conn)
    .await
    .map_err(|error| sql_error(error, StorageFailure::Write))?;
    if inserted.rows_affected() != 1 || read_epoch(conn, CAPTURE_EPOCH).await?.as_deref() != Some(epoch.as_str()) {
        return Err(Error::Storage(StorageFailure::Write));
    }
    Ok(epoch)
}

async fn read_epoch(conn: &mut PgConnection, statement: &str) -> Result<Option<String>, Error> {
    let epoch: Option<Option<String>> = sqlx::query_scalar(statement)
        .fetch_optional(conn)
        .await
        .map_err(|error| sql_error(error, StorageFailure::Read))?;
    match epoch {
        None => Ok(None),
        Some(Some(epoch)) if storage::valid_id(&epoch) => Ok(Some(epoch)),
        _ => Err(Error::InvalidRecord),
    }
}

async fn load(
    conn: &mut PgConnection,
    statement: &str,
    key: &[u8; 32],
    provider: RowProvider,
    id: &str,
) -> Result<(StoredAccount, i64), Error> {
    type RawRow = (Option<String>, i32, Option<String>, bool, i64, i64, i64);
    let (data, bytes, column_provider, enabled, priority, added_at, order): RawRow =
        sqlx::query_as(statement)
            .bind(id)
            .bind(bounded::MAX_ROW_BYTES as i32)
            .fetch_optional(conn)
            .await
            .map_err(|error| sql_error(error, StorageFailure::Read))?
            .ok_or(Error::Conflict(Conflict::MissingAccount))?;
    if bytes <= 0 {
        return Err(Error::InvalidRecord);
    }
    let data = data.ok_or(Error::LimitExceeded)?;
    let column_provider = column_provider.ok_or(Error::LimitExceeded)?;
    if column_provider != provider.id() {
        return Err(Error::Conflict(Conflict::ProviderChanged));
    }
    let record = storage::decode_row(&data, key, id, provider.id(), enabled, priority, added_at)?;
    Ok((record, order))
}

async fn no_external_triggers(conn: &mut PgConnection) -> Result<(), Error> {
    let found: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger
         WHERE tgrelid IN ('agent2api.accounts'::regclass, 'agent2api.kv'::regclass) AND NOT tgisinternal)",
    )
    .fetch_one(conn)
    .await
    .map_err(|error| sql_error(error, StorageFailure::Read))?;
    if found {
        return Err(Error::InvalidRecord);
    }
    Ok(())
}

pub(in crate::server::core::account_store) enum FinalError {
    Transaction(TaskTransactionError),
    Read(Error),
}

#[derive(Clone, Copy)]
pub(in crate::server::core::account_store::sql::credential_version) enum Checkout {
    Immediate,
    Bounded,
}

async fn checkout(store: &PostgresStore, mode: Checkout) -> Result<PoolConnection<Postgres>, FinalError> {
    let accounts = store.accounts();
    match mode {
        Checkout::Immediate => accounts.try_credential_connection()
            .ok_or(FinalError::Transaction(TaskTransactionError::Busy)),
        Checkout::Bounded => tokio::time::timeout(CHECKOUT_TIMEOUT, accounts.acquire_credential_connection())
            .await
            .map_err(|_| FinalError::Transaction(TaskTransactionError::Busy))?
            .map_err(|error| match error {
                sqlx::Error::PoolTimedOut => FinalError::Transaction(TaskTransactionError::Busy),
                _ => FinalError::Transaction(TaskTransactionError::Unavailable),
            }),
    }
}

/// Owns the verified SQL transaction until the caller-thread action finishes.
/// Dropping an unclosed lease discards its socket instead of returning it to the pool.
pub(in crate::server::core::account_store) struct Lease {
    connection: Option<PoolConnection<Postgres>>,
}

impl Lease {
    pub(in crate::server::core::account_store::sql::credential_version) fn connection(&mut self) -> &mut PgConnection {
        self.connection.as_deref_mut().expect("lease has its open connection")
    }

    pub(in crate::server::core::account_store) async fn rollback(mut self) -> bool {
        if !matches!(tokio::time::timeout(
            CLOSE_TIMEOUT, sqlx::query("ROLLBACK").execute(self.connection()),
        ).await, Ok(Ok(_))) {
            return false;
        }
        self.connection.take();
        true
    }

    pub(in crate::server::core::account_store::sql::credential_version) async fn commit(
        &mut self, on_attempt: impl FnOnce(),
    ) -> bool {
        let deadline = tokio::time::Instant::now() + FINAL_TIMEOUT;
        // An aborted transaction can return a ROLLBACK command result for
        // COMMIT. Verify a normal statement first while we own the lease.
        if !matches!(tokio::time::timeout_at(
            deadline, sqlx::query("SELECT 1").execute(self.connection()),
        ).await, Ok(Ok(_))) {
            return false;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        on_attempt();
        if !matches!(tokio::time::timeout_at(
            deadline, sqlx::query("COMMIT").execute(self.connection()),
        ).await, Ok(Ok(_))) {
            return false;
        }
        self.connection.take();
        true
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.as_mut() {
            connection.close_on_drop();
        }
    }
}

async fn acquire_verified(
    store: &PostgresStore,
    source: &Source,
    stamp: &RowStamp,
    key: &[u8; 32],
    mode: Checkout,
) -> Result<(Lease, StoredAccount), FinalError> {
    let connection = checkout(store, mode).await?;
    let mut lease = Lease { connection: Some(connection) };
    let observed = tokio::time::timeout(FINAL_TIMEOUT, async {
        let conn = lease.connection();
        sqlx::raw_sql(FINAL_LOCKS).execute(&mut *conn).await.map_err(final_sql_error)?;
        no_external_triggers(conn).await.map_err(final_read_error)?;
        let epoch = read_epoch(conn, FINAL_EPOCH).await.map_err(final_read_error)?
            .ok_or(FinalError::Read(Error::Conflict(Conflict::DatabaseEpochChanged)))?;
        if epoch != stamp.version.epoch {
            return Err(FinalError::Read(Error::Conflict(Conflict::DatabaseEpochChanged)));
        }
        let (record, order) = load(conn, FINAL_ROW, key, stamp.provider, stamp.account())
            .await.map_err(final_read_error)?;
        if source.order != order {
            return Err(FinalError::Read(Error::Conflict(Conflict::HostSourceChanged)));
        }
        stamp.compare(&record, &epoch).map_err(FinalError::Read)?;
        Ok(record)
    }).await;
    match observed {
        Ok(Ok(record)) => Ok((lease, record)),
        Ok(Err(error)) => {
            if lease.rollback().await {
                Err(error)
            } else {
                Err(FinalError::Transaction(TaskTransactionError::Close))
            }
        }
        Err(_) => Err(FinalError::Transaction(TaskTransactionError::Close)),
    }
}

pub(in crate::server::core::account_store::sql::credential_version) async fn begin_state(
    store: &PostgresStore, mode: Checkout,
) -> Result<Lease, FinalError> {
    let connection = checkout(store, mode).await?;
    let mut lease = Lease { connection: Some(connection) };
    let ready = tokio::time::timeout(FINAL_TIMEOUT, async {
        let conn = lease.connection();
        sqlx::raw_sql(FINAL_LOCKS).execute(&mut *conn).await.map_err(final_sql_error)?;
        sqlx::query("SET LOCAL synchronous_commit = on")
            .execute(&mut *conn).await.map_err(final_sql_error)?;
        no_external_triggers(conn).await.map_err(final_read_error)
    }).await;
    match ready {
        Ok(Ok(())) => Ok(lease),
        Ok(Err(error)) => {
            if lease.rollback().await { Err(error) }
            else { Err(FinalError::Transaction(TaskTransactionError::Close)) }
        }
        Err(_) => Err(FinalError::Transaction(TaskTransactionError::Close)),
    }
}

pub(in crate::server::core::account_store::sql::credential_version) async fn state_raw(
    conn: &mut PgConnection, source: &Source, stamp: &RowStamp,
) -> Result<(String, String, bool, i64, i64), Error> {
    let epoch = read_epoch(conn, FINAL_EPOCH).await?
        .ok_or(Error::Conflict(Conflict::DatabaseEpochChanged))?;
    let (data, bytes, provider, enabled, priority, added_at, order):
        (Option<String>, i32, Option<String>, bool, i64, i64, i64) = sqlx::query_as(STATE_ROW)
            .bind(stamp.account())
            .bind(bounded::MAX_ROW_BYTES as i32)
            .fetch_optional(conn)
            .await
            .map_err(|error| sql_error(error, StorageFailure::Read))?
            .ok_or(Error::Conflict(Conflict::MissingAccount))?;
    if bytes <= 0 { return Err(Error::InvalidRecord); }
    let data = data.ok_or(Error::LimitExceeded)?;
    if provider.as_deref() != Some(stamp.provider.id()) {
        return Err(Error::Conflict(Conflict::ProviderChanged));
    }
    if !source.matches_order(order) {
        return Err(Error::Conflict(Conflict::HostSourceChanged));
    }
    Ok((data, epoch, enabled, priority, added_at))
}

pub(in crate::server::core::account_store::sql::credential_version) async fn state_write(
    conn: &mut PgConnection, source: &Source, stamp: &RowStamp, data: &str,
) -> Result<(), Error> {
    let result = sqlx::query(
        "UPDATE agent2api.accounts SET data = $3, revision = nextval('agent2api.account_revision')
         WHERE id = $1 AND provider = $2 AND storage_order = $4",
    )
    .bind(stamp.account())
    .bind(stamp.provider.id())
    .bind(data)
    .bind(source.order)
    .execute(conn)
    .await
    .map_err(|error| sql_error(error, StorageFailure::Write))?;
    if result.rows_affected() != 1 {
        return Err(Error::Conflict(Conflict::HostSourceChanged));
    }
    Ok(())
}

pub(in crate::server::core::account_store) async fn verify(
    store: &PostgresStore,
    source: &Source,
    stamp: &RowStamp,
    key: &[u8; 32],
) -> Result<Lease, FinalError> {
    acquire_verified(store, source, stamp, key, Checkout::Immediate).await.map(|(lease, _)| lease)
}

pub(in crate::server::core::account_store) async fn doubao_proxy(
    store: &PostgresStore,
    source: &Source,
    stamp: &RowStamp,
    key: &[u8; 32],
) -> Result<Value, Error> {
    if stamp.provider != RowProvider::DoubaoWork {
        return Err(Error::UnsupportedProvider);
    }
    let (lease, record) = acquire_verified(store, source, stamp, key, Checkout::Bounded).await.map_err(|error| match error {
        FinalError::Read(error) => error,
        FinalError::Transaction(TaskTransactionError::Busy) => Error::Storage(StorageFailure::Busy),
        FinalError::Transaction(TaskTransactionError::Close) => Error::Storage(StorageFailure::RollbackUnconfirmed),
        FinalError::Transaction(_) => Error::Storage(StorageFailure::Unavailable),
    })?;
    let result = row_egress::proxy_value(&record);
    if !lease.rollback().await {
        return Err(Error::Storage(StorageFailure::RollbackUnconfirmed));
    }
    result
}

fn final_sql_error(error: sqlx::Error) -> FinalError {
    match sql_error(error, StorageFailure::Begin) {
        Error::Storage(StorageFailure::Busy) => FinalError::Transaction(TaskTransactionError::Busy),
        _ => FinalError::Transaction(TaskTransactionError::Begin),
    }
}

fn final_read_error(error: Error) -> FinalError {
    match error {
        Error::Storage(StorageFailure::Busy) => FinalError::Transaction(TaskTransactionError::Busy),
        _ => FinalError::Read(error),
    }
}

fn sql_error(error: sqlx::Error, fallback: StorageFailure) -> Error {
    let code = error.as_database_error().and_then(|error| error.code());
    Error::Storage(match code.as_deref() {
        Some("55P03") => StorageFailure::Busy,
        _ => fallback,
    })
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use serde_json::json;
    use sqlx::Connection;

    use super::*;
    use crate::server::core::account_store::{
        credential_version::{RowFinalCallback, RowFinalError, RowFinalState},
        AccountStore,
    };
    use crate::server::core::crypto::{self, SecretScope};
    use crate::server::db::postgres::run_blocking;

    #[test]
    #[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
    fn postgres_row_source_rejects_busy_and_changed_origin_before_consumption() {
        let name = "AGENT2API_TEST_POSTGRES_URL";
        let url = std::env::var(name).expect("start the PostgreSQL fixture");
        crate::test_support::isolated_with_env(
            concat!(module_path!(), "::postgres_row_source_rejects_busy_and_changed_origin_before_consumption"),
            &[(name, &url)],
            || {
                let mut url = url::Url::parse(&url).expect("parse fixture URL");
                url.set_path("/agent2api_row_source_fixture");
                let pg = run_blocking(|| PostgresStore::connect(url.as_str())).expect("connect fixture");
                let id = "protected-account";
                let provider = RowProvider::MonkeyCode;
                let original = StoredAccount::from_value(json!({
                    "id": id, "provider": provider.id(), "priority": 100,
                    "pluginSecret": {"token":"synthetic-fixture-token"},
                })).unwrap();
                run_blocking(|| async { pg.accounts().insert(&original).await }).unwrap().unwrap();
                let _key = crypto::secret_key(SecretScope::Accounts).unwrap();
                let store = AccountStore::with_postgres(pg.clone());
                let source = store.prepare_row_source(provider, id).unwrap();
                assert_eq!(source.secret()["token"], "synthetic-fixture-token");
                let calls = Cell::new(0);
                let consume = || {
                    calls.set(calls.get() + 1);
                    calls.get()
                };
                assert!(matches!(source.try_final_check(consume).into_state(), RowFinalState::Entered {
                    result: RowFinalCallback::Returned(1), storage_closed: true,
                }));

                let lock = run_blocking(|| async {
                    let mut conn = PgConnection::connect(url.as_str()).await.unwrap();
                    sqlx::raw_sql("BEGIN; SELECT id FROM agent2api.accounts WHERE id = 'protected-account' FOR UPDATE")
                        .execute(&mut conn).await.unwrap();
                    conn
                });
                assert!(matches!(source.try_final_check(consume).into_state(),
                    RowFinalState::NotEntered(RowFinalError::Transaction(TaskTransactionError::Busy))));
                run_blocking(move || async move { lock.close().await }).unwrap();
                assert_eq!(calls.get(), 1);
                assert!(matches!(source.try_final_check(|| panic!("synthetic callback panic")).into_state(),
                    RowFinalState::Entered { result: RowFinalCallback::Unwound, storage_closed: true }));

                run_blocking(|| pg.advance_cloud_account_epoch()).unwrap();
                assert!(matches!(source.try_final_check(consume).into_state(),
                    RowFinalState::NotEntered(RowFinalError::Read(Error::Conflict(Conflict::DatabaseEpochChanged)))));
                assert_eq!(calls.get(), 1);
            },
        );
    }
}
