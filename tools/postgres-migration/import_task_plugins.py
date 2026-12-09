"""Stage the SQLite v45 task plugins, jobs, and job runs for PostgreSQL v15."""

import sqlite3
from dataclasses import dataclass, replace
from typing import Generator

from import_accounts_kv_and_logs import ImportExtension
from import_credit_snapshots import stage_reviewed_table
from import_kv import ImportFailure, next_autoincrement_row_id, validate_shape


PLUGIN_COLUMNS = [
    ("id", "TEXT", 0, 1, 0),
    ("name", "TEXT", 1, 0, 0),
    ("description", "TEXT", 1, 0, 0),
    ("version", "TEXT", 1, 0, 0),
    ("source", "TEXT", 1, 0, 0),
    ("signed", "INTEGER", 1, 0, 0),
    ("enabled", "INTEGER", 1, 0, 0),
    ("icon", "TEXT", 1, 0, 0),
    ("default_cron", "TEXT", 1, 0, 0),
    ("default_timezone", "TEXT", 1, 0, 0),
    ("default_timeout", "INTEGER", 1, 0, 0),
    ("domains_json", "TEXT", 1, 0, 0),
    ("declares_notify", "INTEGER", 1, 0, 0),
    ("notify_allowed", "INTEGER", 1, 0, 0),
    ("fields_json", "TEXT", 1, 0, 0),
    ("actions_json", "TEXT", 1, 0, 0),
    ("status_fields_json", "TEXT", 1, 0, 0),
    ("script_body", "TEXT", 1, 0, 0),
    ("created_at", "INTEGER", 1, 0, 0),
    ("updated_at", "INTEGER", 1, 0, 0),
    ("source_info_json", "TEXT", 1, 0, 0),
]
JOB_COLUMNS = [
    ("id", "TEXT", 0, 1, 0),
    ("plugin_id", "TEXT", 1, 0, 0),
    ("name", "TEXT", 1, 0, 0),
    ("cron_expression", "TEXT", 1, 0, 0),
    ("timezone", "TEXT", 1, 0, 0),
    ("timeout_seconds", "INTEGER", 1, 0, 0),
    ("proxy_id", "TEXT", 1, 0, 0),
    ("enabled", "INTEGER", 1, 0, 0),
    ("values_json", "TEXT", 1, 0, 0),
    ("secrets_enc", "TEXT", 1, 0, 0),
    ("storage_enc", "TEXT", 1, 0, 0),
    ("status_summary_json", "TEXT", 1, 0, 0),
    ("next_run_at", "INTEGER", 0, 0, 0),
    ("last_run_at", "INTEGER", 0, 0, 0),
    ("last_status", "TEXT", 0, 0, 0),
    ("last_duration_ms", "INTEGER", 0, 0, 0),
    ("last_error", "TEXT", 0, 0, 0),
    ("created_at", "INTEGER", 1, 0, 0),
    ("updated_at", "INTEGER", 1, 0, 0),
]
RUN_COLUMNS = [
    ("id", "INTEGER", 0, 1, 0),
    ("job_id", "TEXT", 1, 0, 0),
    ("trigger_type", "TEXT", 1, 0, 0),
    ("trigger_label", "TEXT", 1, 0, 0),
    ("status", "TEXT", 1, 0, 0),
    ("started_at", "INTEGER", 1, 0, 0),
    ("finished_at", "INTEGER", 0, 0, 0),
    ("duration_ms", "INTEGER", 0, 0, 0),
    ("output", "TEXT", 0, 0, 0),
    ("error", "TEXT", 0, 0, 0),
]
TABLES = (
    ("task_plugins", PLUGIN_COLUMNS, "A2K28"),
    ("task_jobs", JOB_COLUMNS, "A2K29"),
    ("task_job_runs", RUN_COLUMNS, "A2K30"),
)


@dataclass
class TaskPluginCounts:
    task_plugins: int = 0
    task_jobs: int = 0
    task_job_runs: int = 0

    def receipt(self) -> tuple[int, ...]:
        return (self.task_plugins, self.task_jobs, self.task_job_runs)


def task_plugin_chunks(
    db: sqlite3.Connection, counts: TaskPluginCounts, check_source: bool,
) -> Generator[bytes, None, ImportExtension]:
    validate_shape(db, "task_jobs", JOB_COLUMNS)
    validate_shape(db, "task_job_runs", RUN_COLUMNS)
    if db.execute(
        """SELECT 1 FROM main.task_job_runs AS run
           WHERE NOT EXISTS (SELECT 1 FROM main.task_jobs AS job WHERE job.id = run.job_id)
           LIMIT 1""",
    ).fetchone():
        raise ImportFailure("The source includes a task run without its job.")
    next_id = next_autoincrement_row_id(db, "task_job_runs", "id")

    extensions = []
    for table, columns, error_code in TABLES:
        count, extension = yield from stage_reviewed_table(db, table, columns, error_code, check_source)
        setattr(counts, table, count)
        extensions.append(extension)
    runs = extensions[-1]
    extensions[-1] = replace(runs, insert=runs.insert + f"""\
        identity_sequence := pg_get_serial_sequence('agent2api.task_job_runs', 'id')::regclass;
        IF identity_sequence IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = 'A2K01', MESSAGE = 'Task job run identity is missing';
        END IF;
        EXECUTE format('ALTER SEQUENCE %s RESTART WITH %s', identity_sequence, {next_id});
""")
    return ImportExtension(
        tables=tuple(table for table, _, _ in TABLES),
        insert="".join(extension.insert for extension in extensions),
        verify="".join(extension.verify for extension in extensions),
    )
