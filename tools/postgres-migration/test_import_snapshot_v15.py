import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v14 import import_into_postgres as import_v14
from import_snapshot_v15 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import fixture_extractor
from test_import_snapshot_v11 import fixture_frames
from test_import_snapshot_v14 import COUNTS as V14_COUNTS
from test_import_snapshot_v14 import MIGRATIONS as V14_MIGRATIONS
from test_import_snapshot_v14 import TABLES as V14_TABLES
from test_import_snapshot_v14 import create_v14_snapshot


MIGRATIONS = (*V14_MIGRATIONS, "015_task_plugins.sql")
TABLES = (*V14_TABLES, "task_plugins", "task_jobs", "task_job_runs")
COUNTS = dict(V14_COUNTS, task_plugins={"task_plugins": 1, "task_jobs": 2, "task_job_runs": 2})
SCHEMA_DIR = (
    Path(__file__).resolve().parents[2]
    / "desktop-tauri/src-tauri/server/src/server/db"
)
PLUGIN, JOB = "plugin\0一", "job\0二"
SOURCE_INFO = '{"source":"fixture"}\0'
SECRETS, STORAGE = "enc1:synthetic_secret", "enc1:synthetic_storage"
SUMMARY, OUTPUT = "结果\0", "成功\0"


def create_v15_snapshot(snapshot):
    create_v14_snapshot(snapshot)
    with closing(sqlite3.connect(snapshot)) as db, db:
        db.execute("PRAGMA foreign_keys = ON")
        db.executescript((SCHEMA_DIR / "schema_task_plugins.sql").read_text(encoding="utf-8"))
        db.executescript((SCHEMA_DIR / "schema_task_plugins_source.sql").read_text(encoding="utf-8"))
        db.execute(
            """INSERT INTO task_plugins (
                   id, name, source_info_json, signed, enabled, declares_notify, notify_allowed, created_at, updated_at
               ) VALUES (?, 'Fixture', ?, -1, 5, 7, -2, -10, 20)""",
            (PLUGIN, SOURCE_INFO),
        )
        db.executemany(
            """INSERT INTO task_jobs (
                   id, plugin_id, name, cron_expression, enabled, next_run_at, last_status, last_error,
                   secrets_enc, storage_enc, status_summary_json, created_at, updated_at
               ) VALUES (?, ?, 'Fixture', '0 0 * * *', ?, ?, ?, ?, ?, ?, ?, 20, 30)""",
            [
                (JOB, PLUGIN, 2, 50, "success", "", SECRETS, STORAGE, SUMMARY),
                ("orphan-job", "removed-plugin", 1, None, None, None, "", "", "{}"),
            ],
        )
        db.executemany(
            """INSERT INTO task_job_runs (
                   id, job_id, trigger_type, trigger_label, status, started_at, finished_at, duration_ms, output, error
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            [
                (3, JOB, "schedule", "", "running", 50, None, None, None, None),
                (8, "orphan-job", "retry", "retry\0", "success", 70, 80, 10, OUTPUT, ""),
                (111, JOB, "manual", "", "failed", 81, 83, 2, "", "failed"),
            ],
        )
        db.execute("DELETE FROM task_job_runs WHERE id = 111")


class V15SourceTests(unittest.TestCase):
    def test_source_check_counts_all_twenty_eight_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v15_snapshot(snapshot)
            counts = SnapshotCounts()
            extractor = fixture_extractor(directory, fixture_frames())
            self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
            self.assertEqual(len(counts.receipt()), 28)
            self.assertEqual(counts.task_plugins.receipt(), (1, 2, 2))

    def test_source_rejects_a_run_with_no_job(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v15_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute("UPDATE task_job_runs SET job_id = 'private-fixture' WHERE id = 3")
            extractor = fixture_extractor(directory, fixture_frames())
            with self.assertRaisesRegex(ImportFailure, "task run without its job") as error:
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))
            self.assertNotIn("private-fixture", str(error.exception))

    def test_rejects_exhausted_run_identity_after_latest_row_was_pruned(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v15_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute("UPDATE sqlite_sequence SET seq = 9223372036854775807 WHERE name = 'task_job_runs'")
            extractor = fixture_extractor(directory, fixture_frames())
            with self.assertRaisesRegex(ImportFailure, "task_job_runs identity is exhausted"):
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))


class V15PostgresTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema(*MIGRATIONS)

    def setUp(self):
        tables = ", ".join(f"agent2api.{name}" for name in TABLES)
        self.sql(f"TRUNCATE {tables} RESTART IDENTITY")
        self.sql("INSERT INTO agent2api.model_usage_recency_backfill VALUES (1, 0)")
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "synthetic.sqlite"
        create_v15_snapshot(self.snapshot)
        self.extractor = fixture_extractor(directory.name, fixture_frames())

    def apply_fixture(self):
        return import_into_postgres(self.snapshot, self.extractor, self.psql, os.environ.copy())

    def assert_empty_with_seed(self):
        empty_tables = [table for table in TABLES if table != "model_usage_recency_backfill"]
        counts = ", ".join(f"(SELECT count(*) FROM agent2api.{name})" for name in empty_tables)
        self.assertEqual(self.sql(f"SELECT {counts}"), ["|".join(["0"] * len(empty_tables))])
        self.assertEqual(
            self.sql("SELECT id, before_row_id FROM agent2api.model_usage_recency_backfill"), ["1|0"],
        )
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.task_job_runs_id_seq"), ["1|f"])

    def test_import_preserves_pending_runs_ciphertext_and_pruned_identity(self):
        report = {"scope": "postgres_schema_v15", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        self.assertEqual(self.sql(
            "SELECT encode(id,'hex'), encode(source_info_json,'hex'), signed, enabled, declares_notify, notify_allowed "
            "FROM agent2api.task_plugins",
        ), [f"{PLUGIN.encode().hex()}|{SOURCE_INFO.encode().hex()}|-1|5|7|-2"])
        self.assertEqual(self.sql(
            "SELECT encode(plugin_id,'hex'), enabled, next_run_at, last_status IS NULL, last_error IS NULL, "
            "encode(secrets_enc,'hex'), encode(storage_enc,'hex'), encode(status_summary_json,'hex') "
            "FROM agent2api.task_jobs ORDER BY id",
        ), [
            f"{PLUGIN.encode().hex()}|2|50|f|f|{SECRETS.encode().hex()}|{STORAGE.encode().hex()}|{SUMMARY.encode().hex()}",
            "72656d6f7665642d706c7567696e|1||t|t|||7b7d",
        ])
        self.assertEqual(self.sql(
            "SELECT id, convert_from(status,'UTF8'), started_at, finished_at, duration_ms, "
            "encode(output,'hex'), output IS NULL, error IS NULL FROM agent2api.task_job_runs ORDER BY id",
        ), ["3|running|50||||t|t", f"8|success|70|80|10|{OUTPUT.encode().hex()}|f|f"])
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.task_job_runs_id_seq"), ["112|f"])
        self.sql("DELETE FROM agent2api.task_plugins")
        self.assertEqual(self.sql("SELECT count(*) FROM agent2api.task_jobs"), ["2"])
        self.sql("DELETE FROM agent2api.task_jobs WHERE id = 'orphan-job'::bytea")
        self.assertEqual(self.sql("SELECT id FROM agent2api.task_job_runs"), ["3"])

    def test_verification_failure_rolls_back_all_twenty_eight_tables(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_task_run() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.status := 'failed'::bytea; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_task_run BEFORE INSERT ON agent2api.task_job_runs
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_task_run();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_task_run() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "task job runs differ"):
            self.apply_fixture()
        self.assert_empty_with_seed()

    def test_v14_still_demands_a_v14_schema(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v14 schema"):
            import_v14(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty_with_seed()
