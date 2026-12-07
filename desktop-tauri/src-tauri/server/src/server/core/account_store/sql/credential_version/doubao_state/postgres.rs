//! Storage for the original RowSource's fixed daily/reward memory.

use std::time::Duration;

use serde_json::Value;

use super::super::postgres::{self as row, Checkout, FinalError, Lease, Source};
use super::{
    envelope::Envelope, prepare_write, read_loaded, record::{self, RawSlot}, verify_write,
    CommitAttempt, Error, Outcome, RetainedValues, RowProvider, RowStamp, Snapshot,
    StateError, StateFailure, StorageFailure, WriteKind,
};
use crate::server::db::{postgres::PostgresStore, TaskTransactionError};

const QUERY_TIMEOUT: Duration = Duration::from_millis(400);

pub(in crate::server::core::account_store) struct Original<'a> {
    store: &'a PostgresStore,
    source: &'a Source,
    stamp: &'a RowStamp,
    key: &'a [u8; 32],
}

impl<'a> Original<'a> {
    pub(in crate::server::core::account_store) fn new(
        store: &'a PostgresStore, source: &'a Source, stamp: &'a RowStamp, key: &'a [u8; 32],
    ) -> Self {
        Self { store, source, stamp, key }
    }

    pub(in crate::server::core::account_store) async fn read(
        &self, retained: &mut RetainedValues, attempt: &CommitAttempt,
    ) -> Outcome<()> {
        let mut lease = match self.begin(attempt, Checkout::Bounded).await {
            Ok(lease) => lease,
            Err(error) => return error,
        };
        let result = async {
            self.load(&mut lease, &mut retained.raw).await?;
            read_loaded(retained)
        }.await;
        finish(lease, result, attempt).await
    }

    pub(in crate::server::core::account_store) async fn write(
        &self, snapshot: &Snapshot, retained: &mut RetainedValues, attempt: &CommitAttempt, kind: WriteKind<'_>,
    ) -> Outcome<u64> {
        let mut lease = match self.begin(attempt, Checkout::Bounded).await {
            Ok(lease) => lease,
            Err(error) => return error,
        };
        let result = async {
            self.load(&mut lease, &mut retained.raw).await?;
            let revision = prepare_write(retained, snapshot, &kind)?;
            self.write_readback(&mut lease, &retained.raw.value, &mut retained.output, &mut retained.written).await?;
            verify_write(retained, revision, &kind)?;
            Ok(revision)
        }.await;
        finish(lease, result, attempt).await
    }

    pub(super) async fn begin<T>(&self, attempt: &CommitAttempt, mode: Checkout) -> Result<Lease, Outcome<T>> {
        if self.stamp.provider() != RowProvider::DoubaoWork {
            return Err(Outcome::NotEntered { error: StateError::State(StateFailure::WrongProvider), storage_closed: true });
        }
        match row::begin_state(self.store, mode).await {
            Ok(lease) => {
                attempt.mark_entered();
                Ok(lease)
            }
            Err(error) => {
                let (error, storage_closed) = match error {
                    FinalError::Read(error) => (StateError::Account(error), true),
                    FinalError::Transaction(TaskTransactionError::Busy) => (Error::Storage(StorageFailure::Busy).into(), true),
                    FinalError::Transaction(TaskTransactionError::Close) => (Error::Storage(StorageFailure::RollbackUnconfirmed).into(), false),
                    FinalError::Transaction(_) => (Error::Storage(StorageFailure::Begin).into(), true),
                };
                Err(Outcome::NotEntered { error, storage_closed })
            }
        }
    }

    pub(super) async fn load(&self, lease: &mut Lease, slot: &mut RawSlot) -> Result<(), StateError> {
        let (encoded, epoch, enabled, priority, added_at) = tokio::time::timeout(
            QUERY_TIMEOUT, row::state_raw(lease.connection(), self.source, self.stamp),
        ).await.map_err(|_| Error::Storage(StorageFailure::Read))??;
        record::decode_into(&encoded, self.key, self.stamp, slot)?;
        slot.verify_postgres(self.stamp, &epoch, enabled, priority, added_at)
    }

    pub(super) async fn write_readback(
        &self, lease: &mut Lease, raw: &Value, output: &mut Envelope, written: &mut RawSlot,
    ) -> Result<(), StateError> {
        record::encode_into(self.key, raw, output)?;
        tokio::time::timeout(
            QUERY_TIMEOUT, row::state_write(lease.connection(), self.source, self.stamp, &output.encoded),
        ).await.map_err(|_| Error::Storage(StorageFailure::Write))??;
        self.load(lease, written).await?;
        if &written.value != raw {
            return Err(Error::Storage(StorageFailure::Write).into());
        }
        Ok(())
    }
}

pub(super) async fn finish<T>(
    mut lease: Lease, result: Result<T, StateError>, attempt: &CommitAttempt,
) -> Outcome<T> {
    match result {
        Ok(value) => {
            if lease.commit(|| attempt.mark_attempted()).await {
                Outcome::Committed(value)
            } else if attempt.attempted() {
                Outcome::CommitUnknown { error: Error::Storage(StorageFailure::CommitUnconfirmed).into(),
                    storage_closed: lease.rollback().await }
            } else {
                Outcome::Rejected { error: Error::Storage(StorageFailure::Read).into(),
                    storage_closed: lease.rollback().await }
            }
        }
        Err(error) => Outcome::Rejected { error, storage_closed: lease.rollback().await },
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use serde_json::json;

    use super::*;
    use crate::server::core::account_store::{
        credential_version::doubao_state::{SaveOutcome, SnapshotOutcome, StateKind},
        state::StoredAccount,
        AccountStore,
    };
    use crate::server::core::crypto::{self, SecretScope};
    use crate::server::db::postgres::run_blocking;

    #[test]
    #[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
    fn postgres_doubao_memory_keeps_pending_and_rejects_stale_snapshots() {
        let name = "AGENT2API_TEST_POSTGRES_URL";
        let url = std::env::var(name).expect("start the PostgreSQL fixture");
        crate::test_support::isolated_with_env(
            concat!(module_path!(), "::postgres_doubao_memory_keeps_pending_and_rejects_stale_snapshots"),
            &[(name, &url)],
            || {
                let mut url = url::Url::parse(&url).unwrap();
                url.set_path("/agent2api_doubao_state_fixture");
                let pg = run_blocking(|| PostgresStore::connect(url.as_str())).unwrap();
                let id = "doubao-state-synthetic";
                let provider = RowProvider::DoubaoWork;
                let account = StoredAccount::from_value(json!({
                    "id": id, "provider": provider.id(), "priority": 100, "enabled": false,
                    "pluginSecret": {"fixtureToken":"synthetic-only"},
                })).unwrap();
                run_blocking(|| async { pg.accounts().insert(&account).await }).unwrap().unwrap();
                let _key = crypto::secret_key(SecretScope::Accounts).unwrap();
                let store = AccountStore::with_postgres(pg.clone());
                let source = || {
                    let source = store.prepare_maintenance_row_source(provider, id).unwrap();
                    wait_for_idle(&pg);
                    source
                };
                let SnapshotOutcome::Read(mut first) = source().read_doubao_state() else { panic!("daily read"); };
                let SnapshotOutcome::Read(stale) = source().read_doubao_state() else { panic!("second daily read"); };
                assert!(matches!(first.state().kind, StateKind::Empty));
                wait_for_idle(&pg);
                first.checkpoint_pending().unwrap();
                assert!(first.pending_today());
                let candidate = stale.unknown_candidate();
                wait_for_idle(&pg);
                assert!(matches!(stale.save_unknown(candidate), SaveOutcome::Rejected {
                    error: StateError::State(StateFailure::StateChanged), storage_closed: true,
                }));
                let candidate = first.unknown_candidate();
                wait_for_idle(&pg);
                assert!(matches!(first.clear_pending(candidate), SaveOutcome::Committed(_)));

                let rewards = source().read_doubao_rewards().unwrap();
                wait_for_idle(&pg);
                let pending = rewards.begin("group", "item", "task").unwrap();
                let calls = Cell::new(0);
                let reject = || { calls.set(calls.get() + 1); false };
                let accept = || { calls.set(calls.get() + 1); true };
                wait_for_idle(&pg);
                assert!(!pending.prepare(false).unwrap().run(reject).confirmed());
                wait_for_idle(&pg);
                assert!(pending.prepare(false).unwrap().run(accept).confirmed());
                let observed = source().read_doubao_rewards().unwrap();
                assert!(observed.has_pending("group", "item", "task"));
                assert!(observed.resume_pending("group", "item", "task").unwrap().prepare(false).is_err());
                wait_for_idle(&pg);
                assert!(pending.prepare(true).unwrap().run(accept).confirmed());
                assert_eq!(calls.get(), 3);
                let observed = source().read_doubao_rewards().unwrap();
                assert!(observed.has("group", "item", "task"));
                assert!(!observed.has_pending("group", "item", "task"));

                let SnapshotOutcome::Read(before_rotate) = source().read_doubao_state() else { panic!("daily reread"); };
                assert!(matches!(before_rotate.state().kind, StateKind::Empty));
                run_blocking(|| pg.advance_cloud_account_epoch()).unwrap();
                let candidate = before_rotate.unknown_candidate();
                wait_for_idle(&pg);
                assert!(matches!(before_rotate.save_unknown(candidate), SaveOutcome::Rejected {
                    error: StateError::Account(Error::Conflict(crate::server::core::account_store::credential_version::Conflict::DatabaseEpochChanged)),
                    storage_closed: true,
                }));
            },
        );
    }

    fn wait_for_idle(pg: &PostgresStore) {
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        loop {
            // Wait before entering the fixture's real try-only call so the
            // asynchronously returned SQLx socket can become idle.
            if run_blocking(|| async {
                let Some(mut connection) = pg.accounts().try_credential_connection() else { return false; };
                connection.return_to_pool().await;
                true
            }) {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "fixture pool stayed unavailable");
            std::thread::yield_now();
        }
    }
}
