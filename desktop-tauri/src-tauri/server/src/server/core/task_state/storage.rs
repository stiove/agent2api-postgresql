use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::snapshot::{States, StoredStates, KV_KEY, RECOVERY_KEY};
use super::TaskState;
use crate::server::db::Db;
use crate::server::logging;

struct CachedStates {
    file: PathBuf,
    data_version: i64,
    states: Arc<States>,
}

fn cache() -> &'static Mutex<Option<CachedStates>> {
    static CACHE: OnceLock<Mutex<Option<CachedStates>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(None))
}

fn query_data_version(conn: &Connection) -> i64 {
    conn.query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
        .unwrap_or(0)
}

fn update_cache(file: PathBuf, data_version: i64, states: Arc<States>) {
    if file.as_os_str().is_empty() || data_version <= 0 {
        return;
    }
    let mut guard = cache().lock().unwrap_or_else(|e| e.into_inner());
    *guard = Some(CachedStates {
        file,
        data_version,
        states,
    });
}

fn lookup_cache(file: &std::path::Path, data_version: i64) -> Option<Arc<States>> {
    if file.as_os_str().is_empty() || data_version <= 0 {
        return None;
    }
    let guard = cache().lock().unwrap_or_else(|e| e.into_inner());
    guard
        .as_ref()
        .filter(|entry| entry.file == file && entry.data_version == data_version)
        .map(|entry| Arc::clone(&entry.states))
}

fn read_states(conn: &Connection) -> Result<StoredStates, String> {
    let text: Option<String> = conn
        .query_row("SELECT value FROM kv WHERE key = ?1", [KV_KEY], |row| row.get(0))
        .optional()
        .map_err(|error| format!("读取任务状态失败: {error}"))?;
    Ok(StoredStates::decode(text))
}

fn write_states(conn: &Connection, stored: &StoredStates) -> Result<(), String> {
    let text = stored.encode()?;
    conn.execute(
        "INSERT INTO kv (key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![KV_KEY, text],
    )
    .map_err(|error| format!("保存任务状态失败: {error}"))?;
    Ok(())
}

fn preserve_damage(tx: &Transaction<'_>, stored: &StoredStates) -> Result<Option<String>, String> {
    let Some(snapshot) = stored.recovery_record(logging::now_ms())? else { return Ok(None) };
    tx.execute(
        "INSERT INTO kv (key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![RECOVERY_KEY, snapshot],
    )
    .map_err(|error| format!("备份损坏任务状态失败，未重置原数据: {error}"))?;
    Ok(Some(format!(
        "后台任务状态格式异常，已自动恢复，保留 {} 条有效任务；原文已备份至 kv.{RECOVERY_KEY}",
        stored.states.len(),
    )))
}

fn log_recovery(message: Option<String>) {
    if let Some(message) = message {
        logging::log_with_level("[Tasks]", &message, "warn");
    }
}

pub(super) fn read_all_shared(db: &Db) -> Result<Arc<States>, String> {
    let file = db.file().to_path_buf();
    enum ReadOutcome {
        Hit(Arc<States>),
        Clean(Arc<States>),
        NeedsWrite,
    }
    let outcome = db
        .with(|conn| {
            let version = query_data_version(conn);
            if let Some(hit) = lookup_cache(&file, version) {
                return Ok::<_, String>(ReadOutcome::Hit(hit));
            }
            let stored = read_states(conn)?;
            if !stored.needs_write() {
                let shared = Arc::new(stored.states);
                update_cache(file.clone(), version, Arc::clone(&shared));
                return Ok(ReadOutcome::Clean(shared));
            }
            Ok(ReadOutcome::NeedsWrite)
        })
        .ok_or_else(|| "任务状态数据库不可用".to_string())??;
    match outcome {
        ReadOutcome::Hit(shared) | ReadOutcome::Clean(shared) => return Ok(shared),
        ReadOutcome::NeedsWrite => {}
    }
    let (shared, recovered) = db
        .with_mut(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|error| format!("锁定任务状态失败: {error}"))?;
            // 读锁交还后其他实例可能已修复或更新，必须在写事务内重新读取。
            let stored = read_states(&tx)?;
            let recovered = preserve_damage(&tx, &stored)?;
            if stored.needs_write() {
                write_states(&tx, &stored)?;
            }
            tx.commit().map_err(|error| format!("提交任务状态失败: {error}"))?;
            let version = query_data_version(conn);
            let shared = Arc::new(stored.states);
            update_cache(file.clone(), version, Arc::clone(&shared));
            Ok::<_, String>((shared, recovered))
        })
        .ok_or_else(|| "任务状态数据库不可用".to_string())??;
    log_recovery(recovered);
    Ok(shared)
}

pub(super) fn change(
    db: &Db,
    key: &str,
    mutate: impl FnOnce(&mut TaskState),
) -> Result<TaskState, String> {
    let file = db.file().to_path_buf();
    let (result, recovered) = db
        .with_mut(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|error| format!("锁定任务状态失败: {error}"))?;
            let mut stored = read_states(&tx)?;
            let recovered = preserve_damage(&tx, &stored)?;
            let result = stored.change(key, mutate);
            write_states(&tx, &stored)?;
            tx.commit().map_err(|error| format!("提交任务状态失败: {error}"))?;
            let version = query_data_version(conn);
            update_cache(file.clone(), version, Arc::new(stored.states));
            Ok::<_, String>((result, recovered))
        })
        .ok_or_else(|| "任务状态数据库不可用".to_string())??;
    log_recovery(recovered);
    Ok(result)
}

pub(super) fn mutate_all(db: &Db, mutate: impl FnOnce(&mut States) -> bool) -> Result<bool, String> {
    let file = db.file().to_path_buf();
    let (changed, recovered) = db
        .with_mut(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|error| format!("锁定任务状态失败: {error}"))?;
            let mut stored = read_states(&tx)?;
            let recovered = preserve_damage(&tx, &stored)?;
            let changed = mutate(&mut stored.states);
            if stored.needs_write() || changed {
                write_states(&tx, &stored)?;
                tx.commit().map_err(|error| format!("提交任务状态失败: {error}"))?;
                let version = query_data_version(conn);
                update_cache(file.clone(), version, Arc::new(stored.states));
            }
            Ok::<_, String>((changed, recovered))
        })
        .ok_or_else(|| "任务状态数据库不可用".to_string())??;
    log_recovery(recovered);
    Ok(changed)
}
