use super::*;
use crate::server::core::task_plugins::store;
use crate::server::db::postgres::{run_blocking, PostgresStore};
use crate::server::logging;
use serde_json::json;

#[test]
#[ignore = "requires the disposable PostgreSQL fixture in tests/postgres"]
fn postgres_task_jobs_claim_finish_and_recover() -> Result<(), String> {
    let url = std::env::var("AGENT2API_TEST_POSTGRES_URL")
        .expect("start the disposable PostgreSQL fixture");
    crate::test_support::isolated_with_env(
        concat!(module_path!(), "::postgres_task_jobs_claim_finish_and_recover"),
        &[("AGENT2API_TEST_POSTGRES_URL", url.as_str())],
        || fixture(&url).expect("task plugin fixture"),
    );
    Ok(())
}

fn fixture(url: &str) -> Result<(), String> {
    let pg = run_blocking(|| PostgresStore::connect(url))?;
    store::install_postgres(pg.clone())?;
    let mut plugin: TaskPlugin = serde_json::from_value(json!({
        "id": "fixture-task-plugin", "name": "Fixture", "declaresNotify": true, "declaresCaptcha": true,
        "fields": [{"key": "pass", "label": "Pass", "type": "password"}],
        "actions": [{"id": "check", "label": "Check past state"}]
    })).map_err(|error| error.to_string())?;
    plugin = store::upsert_plugin(plugin, false)?;
    assert!(plugin.declares_captcha && plugin.captcha_allowed);
    store::patch_plugin(&plugin.id, None, Some(false), Some(false))?;
    let updated = store::upsert_plugin(plugin.clone(), true)?;
    assert!(!updated.notify_allowed && !updated.captcha_allowed);

    let job = store::save_job(store::JobUpsertInput {
        id: None,
        plugin_id: plugin.id.clone(),
        name: "Fixture\0job".to_string(),
        cron_expression: "* * * * *".to_string(),
        timezone: "UTC".to_string(),
        timeout_seconds: 10,
        proxy_id: String::new(),
        enabled: true,
        values: BTreeMap::from([("pass".to_string(), json!("fixture-secret"))]),
        clear_secrets: Vec::new(),
    })?;
    let initial = store::get_job_record(&job.id)?.unwrap();
    assert_eq!(job.name, "Fixture\0job");
    assert!(!initial.secrets_enc.contains("fixture-secret"));
    assert_eq!(store::decrypt_job_secrets(&initial)?["pass"], "fixture-secret");
    assert!(store::duplicate_job(&job.id)?.saved_secrets.is_empty());

    let now = logging::now_ms();
    let due = now.saturating_sub(60_000);
    run_blocking(|| async {
        sqlx::query("UPDATE agent2api.task_jobs SET next_run_at=$2 WHERE id=$1")
            .bind(job.id.as_bytes())
            .bind(due)
            .execute(&pg.pool)
            .await
            .map_err(storage_error)?;
        Ok::<_, String>(())
    })?;
    assert_eq!(store::list_due_jobs(now)?[0].id, job.id);
    let trigger = || RunTrigger::Schedule { due, skip_busy: false };
    let (left, right) = run_blocking(|| async {
        let repo = pg.task_plugins();
        tokio::try_join!(repo.claim_job(&job.id, trigger(), now), repo.claim_job(&job.id, trigger(), now))
    })?;
    assert_ne!(left.is_some(), right.is_some());
    let run = left.or(right).unwrap();
    assert!(store::get_job_record(&job.id)?.unwrap().view.next_run_at.unwrap() > now);
    store::clear_runs(&job.id)?;
    assert_eq!(store::list_runs(&job.id, 10)?.len(), 1);
    assert!(store::claim_job(&job.id, RunTrigger::Manual, now).is_err());
    store::mark_run_finished(
        &job.id, run.run_id, "schedule", true, 17, "fixture\0output", None,
        Some(&BTreeMap::from([("a".to_string(), "complete".to_string())])),
        Some(&BTreeMap::from([("cursor".to_string(), "fixture-state".to_string())])),
    )?;
    let finished = store::get_job_record(&job.id)?.unwrap();
    assert_eq!(finished.view.last_status.as_deref(), Some("success"));
    assert_eq!(finished.view.last_duration_ms, Some(17));
    assert_eq!(store::decrypt_job_storage(&finished)?["cursor"], "fixture-state");

    let action = store::claim_job(&job.id, RunTrigger::Action("check"), now)?.unwrap();
    store::mark_run_finished(
        &job.id, action.run_id, "action", false, 7, "", Some("fixture failed"),
        Some(&BTreeMap::from([("b".to_string(), "checked".to_string())])), None,
    )?;
    let after_action = store::get_job_record(&job.id)?.unwrap();
    assert_eq!(after_action.view.last_status.as_deref(), Some("success"));
    assert_eq!(after_action.view.status_summary.len(), 2);
    assert_eq!(store::list_runs(&job.id, 10)?[1].output, "fixture\0output");

    let interrupted = store::claim_job(&job.id, RunTrigger::Manual, now)?.unwrap();
    store::recover_on_startup()?;
    let latest_run = store::list_runs(&job.id, 1)?.remove(0);
    assert_eq!(latest_run.id, interrupted.run_id);
    assert_eq!(latest_run.status, "failed");
    assert_eq!(store::get_job_record(&job.id)?.unwrap().view.last_status.as_deref(), Some("failed"));
    store::delete_plugin(&plugin.id)?;
    assert!(store::get_job_record(&job.id)?.is_some());
    store::delete_job(&job.id)?;
    assert!(store::list_runs(&job.id, 10)?.is_empty());
    Ok(())
}
