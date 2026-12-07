use std::collections::HashMap;

use serde_json::{json, Value};

use super::TaskState;

pub(crate) const KV_KEY: &str = "backgroundTaskState";
pub(crate) const RECOVERY_KEY: &str = "backgroundTaskStateRecovery";

pub(crate) type States = HashMap<String, TaskState>;

#[derive(Default)]
pub(crate) struct StoredStates {
    pub(crate) states: States,
    damaged: Option<Damage>,
    migrated: bool,
}

struct Damage {
    raw: String,
    error: String,
}

impl StoredStates {
    pub(crate) fn decode(text: Option<String>) -> Self {
        let Some(text) = text else {
            return Self::default();
        };
        let mut stored = match serde_json::from_str::<States>(&text) {
            Ok(states) => Self {
                states,
                ..Self::default()
            },
            Err(error) => {
                let states = match serde_json::from_str::<serde_json::Map<String, Value>>(&text) {
                    Ok(entries) => entries
                        .into_iter()
                        .filter_map(|(key, value)| {
                            serde_json::from_value::<TaskState>(value)
                                .ok()
                                .map(|state| (key, state))
                        })
                        .collect(),
                    Err(_) => States::new(),
                };
                Self {
                    states,
                    damaged: Some(Damage {
                        raw: text,
                        error: error.to_string(),
                    }),
                    migrated: false,
                }
            }
        };
        for (key, state) in &mut stored.states {
            if source_managed(key) {
                stored.migrated |= state.use_source_backoff();
            }
            stored.migrated |= compact_operation_entry(key, state);
        }
        stored
    }

    pub(crate) fn needs_write(&self) -> bool {
        self.damaged.is_some() || self.migrated
    }

    pub(crate) fn encode(&self) -> Result<String, String> {
        serde_json::to_string(&self.states).map_err(|error| format!("编码任务状态失败: {error}"))
    }

    pub(crate) fn recovery_record(&self, now: i64) -> Result<Option<String>, String> {
        let Some(damage) = &self.damaged else {
            return Ok(None);
        };
        serde_json::to_string(&json!({
            "recoveredAt": now,
            "error": damage.error,
            "raw": damage.raw,
            "retainedTasks": self.states.len(),
        }))
        .map(Some)
        .map_err(|error| format!("编码损坏任务状态备份失败: {error}"))
    }

    pub(crate) fn change(&mut self, key: &str, mutate: impl FnOnce(&mut TaskState)) -> TaskState {
        let state = self.states.entry(key.to_string()).or_default();
        if source_managed(key) {
            state.use_source_backoff();
        }
        mutate(state);
        compact_operation_entry(key, state);
        state.clone()
    }
}

fn source_managed(key: &str) -> bool {
    [
        "updateCheck:",
        "pluginCatalog:",
        "pluginRequirement:",
        "pluginGithub:",
    ]
    .iter()
    .any(|prefix| key.starts_with(prefix))
}

/// 清理历史 `pluginOperation:*` 记录中残留的内联 `pack.icon` 与大字段。
fn compact_operation_entry(key: &str, state: &mut TaskState) -> bool {
    if !key.starts_with("pluginOperation:") {
        return false;
    }
    let Some(pack) = state
        .value
        .as_mut()
        .and_then(|v| v.get_mut("result"))
        .and_then(|v| v.get_mut("pack"))
        .and_then(Value::as_object_mut)
    else {
        return false;
    };
    let mut changed = false;
    for heavy in [
        "icon",
        "wasmOrigins",
        "wasmRequires",
        "description",
        "startup",
        "host",
        "ui",
    ] {
        changed |= pack.remove(heavy).is_some();
    }
    changed
}
