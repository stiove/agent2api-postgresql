use std::collections::BTreeMap;

use serde::de::DeserializeOwned;
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row};

use crate::server::core::task_plugins::{
    store::{decrypt_map, JobRecord, JobWrite},
    types::{TaskJobView, TaskPlugin},
};

mod runs;
pub(crate) use runs::{JobClaim, RunCompletion, RunTrigger};

#[cfg(test)]
#[path = "task_plugins_tests.rs"]
mod tests;

pub(crate) struct TaskPluginsRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> TaskPluginsRepository<'a> {
    pub(super) fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn list_plugins(&self) -> Result<Vec<TaskPlugin>, String> {
        sqlx::query("SELECT * FROM agent2api.task_plugins ORDER BY updated_at DESC, id ASC")
            .fetch_all(self.pool)
            .await
            .map_err(storage_error)?
            .into_iter()
            .map(decode_plugin)
            .collect()
    }

    pub(crate) async fn get_plugin(&self, id: &str) -> Result<Option<TaskPlugin>, String> {
        sqlx::query("SELECT * FROM agent2api.task_plugins WHERE id = $1")
            .bind(id.as_bytes())
            .fetch_optional(self.pool)
            .await
            .map_err(storage_error)?
            .map(decode_plugin)
            .transpose()
    }

    pub(crate) async fn upsert_plugin(
        &self,
        plugin: &TaskPlugin,
        preserve_permissions: bool,
    ) -> Result<TaskPlugin, String> {
        sqlx::query(
            "INSERT INTO agent2api.task_plugins AS p (
                id, name, description, version, source, signed, enabled, icon,
                default_cron, default_timezone, default_timeout, domains_json,
                declares_notify, notify_allowed, fields_json, actions_json,
                status_fields_json, script_body, created_at, updated_at, source_info_json,
                declares_captcha, captcha_allowed
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23)
             ON CONFLICT (id) DO UPDATE SET
                name=EXCLUDED.name, description=EXCLUDED.description, version=EXCLUDED.version,
                source=EXCLUDED.source, signed=EXCLUDED.signed,
                enabled=CASE WHEN $24 THEN p.enabled ELSE EXCLUDED.enabled END,
                icon=EXCLUDED.icon, default_cron=EXCLUDED.default_cron,
                default_timezone=EXCLUDED.default_timezone, default_timeout=EXCLUDED.default_timeout,
                domains_json=EXCLUDED.domains_json, declares_notify=EXCLUDED.declares_notify,
                notify_allowed=CASE WHEN $24 THEN p.notify_allowed ELSE EXCLUDED.notify_allowed END,
                declares_captcha=EXCLUDED.declares_captcha,
                captcha_allowed=CASE WHEN $24 THEN p.captcha_allowed ELSE EXCLUDED.captcha_allowed END,
                fields_json=EXCLUDED.fields_json, actions_json=EXCLUDED.actions_json,
                status_fields_json=EXCLUDED.status_fields_json, script_body=EXCLUDED.script_body,
                updated_at=EXCLUDED.updated_at, source_info_json=EXCLUDED.source_info_json
             RETURNING *",
        )
        .bind(plugin.id.as_bytes())
        .bind(plugin.name.as_bytes())
        .bind(plugin.description.as_bytes())
        .bind(plugin.version.as_bytes())
        .bind(plugin.source.as_bytes())
        .bind(i64::from(plugin.signed))
        .bind(i64::from(plugin.enabled))
        .bind(plugin.icon.as_bytes())
        .bind(plugin.default_cron.as_bytes())
        .bind(plugin.default_timezone.as_bytes())
        .bind(plugin.default_timeout)
        .bind(json_bytes(&plugin.domains)?)
        .bind(i64::from(plugin.declares_notify))
        .bind(i64::from(plugin.notify_allowed))
        .bind(json_bytes(&plugin.fields)?)
        .bind(json_bytes(&plugin.actions)?)
        .bind(json_bytes(&plugin.status_fields)?)
        .bind(plugin.script_body.as_bytes())
        .bind(plugin.created_at)
        .bind(plugin.updated_at)
        .bind(plugin.source_info.as_ref().map(json_bytes).transpose()?.unwrap_or_default())
        .bind(i64::from(plugin.declares_captcha))
        .bind(i64::from(plugin.captcha_allowed))
        .bind(preserve_permissions)
        .fetch_one(self.pool)
        .await
        .map_err(storage_error)
        .and_then(decode_plugin)
    }

    pub(crate) async fn patch_plugin(
        &self,
        id: &str,
        enabled: Option<bool>,
        notify_allowed: Option<bool>,
        captcha_allowed: Option<bool>,
        now: i64,
    ) -> Result<TaskPlugin, String> {
        sqlx::query(
            "UPDATE agent2api.task_plugins SET
                enabled=COALESCE($2, enabled), notify_allowed=COALESCE($3, notify_allowed),
                captcha_allowed=COALESCE($4, captcha_allowed), updated_at=$5
             WHERE id=$1 RETURNING *",
        )
        .bind(id.as_bytes())
        .bind(enabled.map(i64::from))
        .bind(notify_allowed.map(i64::from))
        .bind(captcha_allowed.map(i64::from))
        .bind(now)
        .fetch_optional(self.pool)
        .await
        .map_err(storage_error)?
        .ok_or_else(|| "定时任务插件不存在".to_string())
        .and_then(decode_plugin)
    }

    pub(crate) async fn delete_plugin(&self, id: &str) -> Result<bool, String> {
        sqlx::query("DELETE FROM agent2api.task_plugins WHERE id = $1")
            .bind(id.as_bytes())
            .execute(self.pool)
            .await
            .map(|result| result.rows_affected() != 0)
            .map_err(storage_error)
    }

    pub(crate) async fn list_jobs(&self) -> Result<Vec<TaskJobView>, String> {
        sqlx::query("SELECT * FROM agent2api.task_jobs ORDER BY created_at DESC, id DESC")
            .fetch_all(self.pool)
            .await
            .map_err(storage_error)?
            .into_iter()
            .map(|row| decode_job(row).map(|job| job.view))
            .collect()
    }

    pub(crate) async fn get_job(&self, id: &str) -> Result<Option<JobRecord>, String> {
        sqlx::query("SELECT * FROM agent2api.task_jobs WHERE id = $1")
            .bind(id.as_bytes())
            .fetch_optional(self.pool)
            .await
            .map_err(storage_error)?
            .map(decode_job)
            .transpose()
    }

    pub(crate) async fn write_job(&self, job: &JobWrite<'_>) -> Result<TaskJobView, String> {
        sqlx::query(
            "INSERT INTO agent2api.task_jobs (
                 id, plugin_id, name, cron_expression, timezone, timeout_seconds,
                 proxy_id, enabled, values_json, secrets_enc, storage_enc, status_summary_json,
                 next_run_at, created_at, updated_at
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
             ON CONFLICT (id) DO UPDATE SET
                 name=EXCLUDED.name, cron_expression=EXCLUDED.cron_expression,
                 timezone=EXCLUDED.timezone, timeout_seconds=EXCLUDED.timeout_seconds,
                 proxy_id=EXCLUDED.proxy_id, enabled=EXCLUDED.enabled,
                 values_json=EXCLUDED.values_json, secrets_enc=EXCLUDED.secrets_enc,
                 next_run_at=EXCLUDED.next_run_at, updated_at=EXCLUDED.updated_at
             RETURNING *",
        )
        .bind(job.id.as_bytes())
        .bind(job.plugin_id.as_bytes())
        .bind(job.name.as_bytes())
        .bind(job.cron_expression.as_bytes())
        .bind(job.timezone.as_bytes())
        .bind(job.timeout_seconds)
        .bind(job.proxy_id.as_bytes())
        .bind(i64::from(job.enabled))
        .bind(job.values_json.as_bytes())
        .bind(job.secrets_enc.as_bytes())
        .bind(job.storage_enc.as_bytes())
        .bind(job.status_summary_json.as_bytes())
        .bind(job.next_run_at)
        .bind(job.created_at)
        .bind(job.updated_at)
        .fetch_one(self.pool)
        .await
        .map_err(storage_error)
        .and_then(decode_job)
        .map(|job| job.view)
    }

    pub(crate) async fn patch_job(
        &self,
        id: &str,
        enabled: bool,
        proxy_id: &str,
        next_run: Option<i64>,
        now: i64,
    ) -> Result<TaskJobView, String> {
        sqlx::query(
            "UPDATE agent2api.task_jobs SET enabled=$2, proxy_id=$3, next_run_at=$4, updated_at=$5
             WHERE id=$1 RETURNING *",
        )
        .bind(id.as_bytes())
        .bind(i64::from(enabled))
        .bind(proxy_id.as_bytes())
        .bind(next_run)
        .bind(now)
        .fetch_optional(self.pool)
        .await
        .map_err(storage_error)?
        .ok_or_else(|| "定时任务不存在".to_string())
        .and_then(decode_job)
        .map(|job| job.view)
    }

    pub(crate) async fn delete_job(&self, id: &str) -> Result<bool, String> {
        sqlx::query("DELETE FROM agent2api.task_jobs WHERE id = $1")
            .bind(id.as_bytes())
            .execute(self.pool)
            .await
            .map(|result| result.rows_affected() != 0)
            .map_err(storage_error)
    }
}

fn decode_plugin(row: PgRow) -> Result<TaskPlugin, String> {
    Ok(TaskPlugin {
        id: text(&row, "id")?,
        name: text(&row, "name")?,
        description: text(&row, "description")?,
        version: text(&row, "version")?,
        source: text(&row, "source")?,
        source_info: serde_json::from_slice(&bytes(&row, "source_info_json")?).ok(),
        signed: integer(&row, "signed")? != 0,
        enabled: integer(&row, "enabled")? != 0,
        icon: text(&row, "icon")?,
        default_cron: text(&row, "default_cron")?,
        default_timezone: text(&row, "default_timezone")?,
        default_timeout: integer(&row, "default_timeout")?,
        domains: json_default(&row, "domains_json")?,
        declares_notify: integer(&row, "declares_notify")? != 0,
        notify_allowed: integer(&row, "notify_allowed")? != 0,
        declares_captcha: integer(&row, "declares_captcha")? != 0,
        captcha_allowed: integer(&row, "captcha_allowed")? != 0,
        fields: json_default(&row, "fields_json")?,
        actions: json_default(&row, "actions_json")?,
        status_fields: json_default(&row, "status_fields_json")?,
        script_body: text(&row, "script_body")?,
        created_at: integer(&row, "created_at")?,
        updated_at: integer(&row, "updated_at")?,
    })
}

fn decode_job(row: PgRow) -> Result<JobRecord, String> {
    let secrets_enc = text(&row, "secrets_enc")?;
    let saved_secrets = decrypt_map::<BTreeMap<String, String>>(&secrets_enc)
        .unwrap_or_default()
        .into_iter()
        .filter(|(_, value)| !value.is_empty())
        .map(|(key, _)| (key, true))
        .collect();
    Ok(JobRecord {
        view: TaskJobView {
            id: text(&row, "id")?,
            plugin_id: text(&row, "plugin_id")?,
            name: text(&row, "name")?,
            cron_expression: text(&row, "cron_expression")?,
            timezone: text(&row, "timezone")?,
            timeout_seconds: integer(&row, "timeout_seconds")?,
            proxy_id: text(&row, "proxy_id")?,
            enabled: integer(&row, "enabled")? != 0,
            values: json_default(&row, "values_json")?,
            saved_secrets,
            status_summary: json_default(&row, "status_summary_json")?,
            next_run_at: row.try_get("next_run_at").map_err(storage_error)?,
            last_run_at: row.try_get("last_run_at").map_err(storage_error)?,
            last_status: optional_text(&row, "last_status")?,
            last_duration_ms: row.try_get("last_duration_ms").map_err(storage_error)?,
            last_error: optional_text(&row, "last_error")?,
            created_at: integer(&row, "created_at")?,
            updated_at: integer(&row, "updated_at")?,
        },
        secrets_enc,
        storage_enc: text(&row, "storage_enc")?,
    })
}

fn bytes(row: &PgRow, column: &str) -> Result<Vec<u8>, String> {
    row.try_get(column).map_err(storage_error)
}

fn text(row: &PgRow, column: &str) -> Result<String, String> {
    utf8(bytes(row, column)?)
}

fn optional_text(row: &PgRow, column: &str) -> Result<Option<String>, String> {
    row.try_get::<Option<Vec<u8>>, _>(column)
        .map_err(storage_error)?
        .map(utf8)
        .transpose()
}

fn integer(row: &PgRow, column: &str) -> Result<i64, String> {
    row.try_get(column).map_err(storage_error)
}

fn utf8(value: Vec<u8>) -> Result<String, String> {
    String::from_utf8(value).map_err(|_| "定时任务数据格式无效".to_string())
}

fn json_default<T: DeserializeOwned + Default>(row: &PgRow, column: &str) -> Result<T, String> {
    Ok(serde_json::from_slice(&bytes(row, column)?).unwrap_or_default())
}

fn json_bytes(value: &impl serde::Serialize) -> Result<Vec<u8>, String> {
    serde_json::to_vec(value).map_err(|_| "无法序列化定时任务数据".to_string())
}

fn storage_error(error: sqlx::Error) -> String {
    let code = error.as_database_error().and_then(|error| error.code());
    match code {
        Some(code) => format!("定时任务读写失败（SQLSTATE {code}）"),
        None => "定时任务读写失败".to_string(),
    }
}
