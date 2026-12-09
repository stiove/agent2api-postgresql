use super::{
    lock_cache, reserve_under_lock, GatewayError, KeyUsageLease, KeyUsageLimit, KeyUsageSnapshot,
    PeriodBounds,
};
use crate::server::db::postgres::{run_blocking, PostgresStore};
use std::collections::HashMap;

fn unavailable() -> GatewayError {
    GatewayError::with_status(503, "API Key 用量数据库暂不可用")
        .with_code("key_usage_unavailable")
        .with_retry_after_seconds(1)
}

/// A quota-protected request requires an authoritative read. The generation
/// check prevents a concurrent completion or reset from publishing a stale
/// result in the interval between reading and reserving the lease.
pub(super) fn check_and_reserve(
    store: &PostgresStore,
    key_id: &str,
    key_name: &str,
    limit: &KeyUsageLimit,
    max_concurrent: Option<u32>,
) -> Result<KeyUsageLease, GatewayError> {
    for _ in 0..3 {
        let generation = lock_cache().generation;
        let now = crate::server::logging::now_ms();
        let bounds = PeriodBounds::for_now(now);
        let snapshot =
            run_blocking(|| async { store.request_ledgers().key_snapshot(key_id, bounds).await })
                .map_err(|_| unavailable())?;
        let mut state = lock_cache();
        if state.generation == generation {
            return reserve_under_lock(
                &mut state,
                key_id,
                key_name,
                max_concurrent,
                Some((&snapshot, limit, now)),
            );
        }
    }
    Err(unavailable())
}

pub(super) fn snapshots(
    store: &PostgresStore,
    bounds: PeriodBounds,
) -> Result<HashMap<String, KeyUsageSnapshot>, String> {
    run_blocking(|| async { store.request_ledgers().key_snapshots(bounds).await })
}

pub(super) fn clear(store: &PostgresStore, key_id: &str) -> Result<(), String> {
    run_blocking(|| async { store.request_ledgers().clear_key(key_id).await })
}
