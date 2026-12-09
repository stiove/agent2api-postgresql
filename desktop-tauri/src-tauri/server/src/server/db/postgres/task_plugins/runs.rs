use std::collections::BTreeMap;

use sqlx::{PgConnection, Postgres, Row, Transaction};

use super::{
    decode_job, decode_plugin, integer, json_bytes, json_default, optional_text, storage_error,
    text, TaskPluginsRepository,
};
use crate::server::core::task_plugins::{
    cron_schedule::next_run_ms,
    store::{JobRecord, MAX_RUNS_PER_JOB},
    types::{TaskJobRun, TaskJobView, TaskPlugin},
};

pub(crate) enum RunTrigger<'a> {
    Manual,
    Schedule { due: i64, skip_busy: bool },
    Action(&'a str),
}

pub(crate) struct JobClaim {
    pub job: JobRecord,
    pub plugin: TaskPlugin,
    pub run_id: i64,
}

pub(crate) struct RunCompletion<'a> {
    pub job_id: &'a str,
    pub run_id: i64,
    pub status: &'a str,
    pub now: i64,
    pub duration_ms: i64,
    pub output: &'a str,
    pub error: Option<&'a str>,
    pub status_patch: Option<&'a BTreeMap<String, String>>,
    pub storage_enc: Option<&'a str>,
}

impl TaskPluginsRepository<'_> {
    pub(crate) async fn claim_job(
        &self,
        id: &str,
        trigger: RunTrigger<'_>,
        now: i64,
    ) -> Result<Option<JobClaim>, String> {
        let mut tx = self.write_transaction().await?;
        let job = lock_job(&mut tx, id).await?;
        let scheduled = matches!(&trigger, RunTrigger::Schedule { .. });
        let Some(job_row) = job else {
            return if scheduled { Ok(None) } else { Err("定时任务不存在".to_string()) };
        };
        let enabled = integer(&job_row, "enabled")?;
        let job = decode_job(job_row)?;
        let row = sqlx::query("SELECT * FROM agent2api.task_plugins WHERE id = $1 FOR SHARE")
            .bind(job.view.plugin_id.as_bytes())
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage_error)?;
        let Some(row) = row else {
            return if scheduled { Ok(None) } else { Err("所属定时任务插件不存在或已卸载".to_string()) };
        };
        let plugin_enabled = integer(&row, "enabled")?;
        let plugin = decode_plugin(row)?;
        let (kind, label) = match trigger {
            RunTrigger::Manual => ("manual", "手动".to_string()),
            RunTrigger::Schedule { due, skip_busy } => {
                if enabled != 1 || plugin_enabled != 1 || job.view.next_run_at != Some(due) || due > now {
                    return Ok(None);
                }
                let next = next_run_ms(&job.view.cron_expression, &job.view.timezone, now).ok();
                advance_schedule(&mut tx, id.as_bytes(), next).await?;
                if skip_busy {
                    tx.commit().await.map_err(storage_error)?;
                    return Ok(None);
                }
                ("schedule", "定时".to_string())
            }
            RunTrigger::Action(action_id) => {
                let action = plugin.actions.iter().find(|action| action.id == action_id)
                    .ok_or_else(|| format!("插件未声明动作：{action_id}"))?;
                ("action", format!("按钮 · {}", action.label))
            }
        };
        if !plugin.enabled {
            return Err("所属定时任务插件已停用，请先启用插件".to_string());
        }
        let running: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM agent2api.task_job_runs WHERE job_id=$1 AND status='running'::bytea)",
        )
        .bind(id.as_bytes())
        .fetch_one(&mut *tx)
        .await
        .map_err(storage_error)?;
        if running {
            if scheduled {
                tx.commit().await.map_err(storage_error)?;
                return Ok(None);
            }
            return Err("该定时任务正在执行中，请稍候或先停止".to_string());
        }
        let run_id = start_run(&mut tx, id, kind, &label, now).await?;
        tx.commit().await.map_err(storage_error)?;
        Ok(Some(JobClaim { job, plugin, run_id }))
    }

    pub(crate) async fn finish_run(&self, result: &RunCompletion<'_>) -> Result<(), String> {
        let mut tx = self.write_transaction().await?;
        let Some(job) = lock_job(&mut tx, result.job_id).await? else { return Ok(()) };
        let trigger_type: Vec<u8> = match sqlx::query_scalar(
            "UPDATE agent2api.task_job_runs
             SET status=$1, finished_at=$2, duration_ms=$3, output=$4, error=$5
             WHERE id=$6 AND job_id=$7 AND status='running'::bytea
             RETURNING trigger_type",
        )
        .bind(result.status.as_bytes())
        .bind(result.now)
        .bind(result.duration_ms)
        .bind(result.output.as_bytes())
        .bind(result.error.map(str::as_bytes))
        .bind(result.run_id)
        .bind(result.job_id.as_bytes())
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage_error)? {
            Some(trigger) => trigger,
            None => return Ok(()),
        };

        let summary = result.status_patch.map(|patch| {
            let mut summary: BTreeMap<String, String> = json_default(&job, "status_summary_json")?;
            summary.extend(patch.iter().map(|(key, value)| (key.clone(), value.clone())));
            json_bytes(&summary)
        }).transpose()?;
        let is_action = trigger_type.as_slice() == b"action";
        if !is_action || summary.is_some() || result.storage_enc.is_some() {
            sqlx::query(
                "UPDATE agent2api.task_jobs SET
                    last_status=CASE WHEN $2 THEN last_status ELSE $3 END,
                    last_duration_ms=CASE WHEN $2 THEN last_duration_ms ELSE $4 END,
                    last_error=CASE WHEN $2 THEN last_error ELSE $5 END,
                    status_summary_json=COALESCE($6, status_summary_json),
                    storage_enc=COALESCE($7, storage_enc),
                    updated_at=$8 WHERE id=$1",
            )
            .bind(result.job_id.as_bytes())
            .bind(is_action)
            .bind(result.status.as_bytes())
            .bind(result.duration_ms)
            .bind(result.error.map(str::as_bytes))
            .bind(summary)
            .bind(result.storage_enc.map(str::as_bytes))
            .bind(result.now)
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        }
        sqlx::query(
            "DELETE FROM agent2api.task_job_runs WHERE job_id=$1 AND status<>'running'::bytea
             AND id IN (SELECT id FROM agent2api.task_job_runs WHERE job_id=$1
               ORDER BY id DESC OFFSET $2)",
        )
        .bind(result.job_id.as_bytes())
        .bind(MAX_RUNS_PER_JOB)
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)
    }

    pub(crate) async fn clear_runs(&self, job_id: &str) -> Result<(), String> {
        let mut tx = self.write_transaction().await?;
        if lock_job(&mut tx, job_id).await?.is_none() {
            return Err("定时任务不存在".to_string());
        }
        sqlx::query("DELETE FROM agent2api.task_job_runs WHERE job_id=$1 AND status<>'running'::bytea")
            .bind(job_id.as_bytes())
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        tx.commit().await.map_err(storage_error)
    }

    pub(crate) async fn list_runs(&self, id: &str, limit: i64) -> Result<Vec<TaskJobRun>, String> {
        sqlx::query(
            "SELECT id, job_id, trigger_type, trigger_label, status, started_at,
                    finished_at, duration_ms, COALESCE(output, ''::bytea) AS output, error
             FROM agent2api.task_job_runs WHERE job_id=$1 ORDER BY id DESC LIMIT $2",
        )
        .bind(id.as_bytes())
        .bind(limit.clamp(1, 100))
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)?
        .into_iter()
        .map(|row| {
            Ok(TaskJobRun {
                id: integer(&row, "id")?,
                job_id: text(&row, "job_id")?,
                trigger_type: text(&row, "trigger_type")?,
                trigger_label: text(&row, "trigger_label")?,
                status: text(&row, "status")?,
                started_at: integer(&row, "started_at")?,
                finished_at: row.try_get("finished_at").map_err(storage_error)?,
                duration_ms: row.try_get("duration_ms").map_err(storage_error)?,
                output: text(&row, "output")?,
                error: optional_text(&row, "error")?,
            })
        })
        .collect()
    }

    pub(crate) async fn list_due_jobs(&self, now: i64) -> Result<Vec<TaskJobView>, String> {
        sqlx::query(
            "SELECT j.* FROM agent2api.task_jobs j
             JOIN agent2api.task_plugins p ON p.id = j.plugin_id
             WHERE j.enabled=1 AND p.enabled=1 AND j.next_run_at<=$1
             ORDER BY j.next_run_at ASC, j.id ASC LIMIT 20",
        )
        .bind(now)
        .fetch_all(self.pool)
        .await
        .map_err(storage_error)?
        .into_iter()
        .map(|row| decode_job(row).map(|job| job.view))
        .collect()
    }

    pub(crate) async fn recover(&self, now: i64) -> Result<(), String> {
        let mut tx = self.write_transaction().await?;
        let jobs = sqlx::query(
            "SELECT id, enabled, cron_expression, timezone FROM agent2api.task_jobs ORDER BY id FOR UPDATE",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(storage_error)?;
        let interrupted = "服务重启，执行已中断".as_bytes();
        sqlx::query(
            "UPDATE agent2api.task_job_runs SET status='failed'::bytea, finished_at=$1,
                    error=COALESCE(error, $2) WHERE status='running'::bytea",
        )
        .bind(now)
        .bind(interrupted)
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
        sqlx::query(
            "UPDATE agent2api.task_jobs SET last_status='failed'::bytea,
                    last_error=COALESCE(last_error, $1) WHERE last_status='running'::bytea",
        )
        .bind(interrupted)
        .execute(&mut *tx)
        .await
        .map_err(storage_error)?;
        for job in jobs {
            if integer(&job, "enabled")? == 0 {
                continue;
            }
            let cron = text(&job, "cron_expression")?;
            let timezone = text(&job, "timezone")?;
            if let Ok(next) = next_run_ms(&cron, &timezone, now) {
                let id: Vec<u8> = job.try_get("id").map_err(storage_error)?;
                advance_schedule(&mut tx, &id, Some(next)).await?;
            }
        }
        tx.commit().await.map_err(storage_error)
    }

    async fn write_transaction(&self) -> Result<Transaction<'_, Postgres>, String> {
        let mut tx = self.pool.begin().await.map_err(storage_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        sqlx::query("SET LOCAL lock_timeout = '5s'")
            .execute(&mut *tx)
            .await
            .map_err(storage_error)?;
        Ok(tx)
    }
}

async fn lock_job(
    conn: &mut PgConnection,
    id: &str,
) -> Result<Option<sqlx::postgres::PgRow>, String> {
    sqlx::query("SELECT * FROM agent2api.task_jobs WHERE id = $1 FOR UPDATE")
        .bind(id.as_bytes())
        .fetch_optional(conn)
        .await
        .map_err(storage_error)
}

async fn advance_schedule(
    conn: &mut PgConnection,
    id: &[u8],
    next_run: Option<i64>,
) -> Result<(), String> {
    sqlx::query("UPDATE agent2api.task_jobs SET next_run_at = $2 WHERE id = $1")
        .bind(id)
        .bind(next_run)
        .execute(conn)
        .await
        .map_err(storage_error)?;
    Ok(())
}

async fn start_run(
    conn: &mut PgConnection,
    id: &str,
    kind: &str,
    label: &str,
    now: i64,
) -> Result<i64, String> {
    let run_id = sqlx::query_scalar(
        "INSERT INTO agent2api.task_job_runs (job_id, trigger_type, trigger_label, status, started_at)
         VALUES ($1, $2, $3, 'running'::bytea, $4) RETURNING id",
    )
    .bind(id.as_bytes())
    .bind(kind.as_bytes())
    .bind(label.as_bytes())
    .bind(now)
    .fetch_one(&mut *conn)
    .await
    .map_err(storage_error)?;
    if kind != "action" {
        sqlx::query(
            "UPDATE agent2api.task_jobs SET last_run_at=$2, last_status='running'::bytea,
                    last_duration_ms=NULL, last_error=NULL WHERE id=$1",
        )
        .bind(id.as_bytes())
        .bind(now)
        .execute(conn)
        .await
        .map_err(storage_error)?;
    }
    Ok(run_id)
}
