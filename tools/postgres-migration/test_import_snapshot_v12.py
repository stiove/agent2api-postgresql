import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v11 import import_into_postgres as import_v11
from import_snapshot_v12 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import fixture_extractor
from test_import_snapshot_v11 import COUNTS as V11_COUNTS
from test_import_snapshot_v11 import MIGRATIONS as V11_MIGRATIONS
from test_import_snapshot_v11 import TABLES as V11_TABLES
from test_import_snapshot_v11 import create_v11_snapshot, fixture_frames


MIGRATIONS = (*V11_MIGRATIONS, "012_maintenance_history.sql")
TABLES = (*V11_TABLES, "maintenance_runs", "maintenance_items")
COUNTS = dict(V11_COUNTS, maintenance={"maintenance_runs": 2, "maintenance_items": 3})
SOURCE_DDL = (
    Path(__file__).resolve().parents[2]
    / "desktop-tauri/src-tauri/server/src/server/db/schema_maintenance.sql"
)
RUN_1 = "run\0历史"
RETRY_OF = "removed\0run"
TASK = "旧\0任务"
DATA = '{"result":"fixture"}\0'


def create_v12_snapshot(snapshot):
    create_v11_snapshot(snapshot)
    with closing(sqlite3.connect(snapshot)) as db, db:
        db.executescript(SOURCE_DDL.read_text(encoding="utf-8"))
        db.execute("PRAGMA foreign_keys = ON")
        db.executemany(
            "INSERT INTO maintenance_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (RUN_1, TASK, "timer", RETRY_OF, -5, 40, None, None, "running", 1, -1, 2, 4, "", "日志\0"),
                ("running-2", TASK, "manual", None, 50, 70, 81, 31, "finished", 0, 0, 0, 0, None, None),
            ],
        )
        db.executemany(
            "INSERT INTO maintenance_items VALUES (?, ?, ?, ?, ?, ?, ?)",
            [
                (RUN_1, -4, "fixture", "", None, "refreshed", DATA),
                (RUN_1, 7, "another", "account\0id", "", "failed", "{}"),
                ("running-2", -4, "", None, "名字", "skipped", "{}"),
            ],
        )


class V12SourceTests(unittest.TestCase):
    def test_source_check_counts_all_nineteen_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v12_snapshot(snapshot)
            counts = SnapshotCounts()
            extractor = fixture_extractor(directory, fixture_frames())
            self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
            self.assertEqual(counts.receipt(), (1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 2, 2, 1, 3, 3, 1, 2, 3))

    def test_source_rejects_an_item_with_no_run(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v12_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute(
                    "INSERT INTO maintenance_items VALUES ('private-fixture', 0, '', NULL, NULL, 'failed', '{}')",
                )
            extractor = fixture_extractor(directory, fixture_frames())
            with self.assertRaisesRegex(ImportFailure, "maintenance item without its run") as error:
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))
            self.assertNotIn("private-fixture", str(error.exception))


class V12PostgresTests(PostgresFixture):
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
        create_v12_snapshot(self.snapshot)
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
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.requests_row_id_seq"), ["1|f"])

    def test_import_preserves_runs_items_and_original_nullability(self):
        report = {"scope": "postgres_schema_v12", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        self.assertEqual(self.sql(
            "SELECT encode(id,'hex'), encode(task_id,'hex'), encode(retry_of,'hex'), started_at, heartbeat_at, "
            "finished_at, duration_ms, refreshed, skipped, failed, total, error IS NULL, metadata IS NULL "
            "FROM agent2api.maintenance_runs ORDER BY id",
        ), [
            f"{RUN_1.encode().hex()}|{TASK.encode().hex()}|{RETRY_OF.encode().hex()}|-5|40|||1|-1|2|4|f|f",
            f"72756e6e696e672d32|{TASK.encode().hex()}||50|70|81|31|0|0|0|0|t|t",
        ])
        self.assertEqual(self.sql(
            "SELECT position, account_id IS NULL, account_name IS NULL, encode(data,'hex') "
            "FROM agent2api.maintenance_items ORDER BY run_id, position",
        ), [f"-4|f|t|{DATA.encode().hex()}", "7|f|f|7b7d", "-4|t|f|7b7d"])
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))
        self.sql("UPDATE agent2api.maintenance_items SET data = ''::bytea WHERE position = 7")
        with self.assertRaisesRegex(ImportFailure, "maintenance items differ"):
            self.apply_fixture()
        self.assertEqual(
            self.sql("SELECT octet_length(data) FROM agent2api.maintenance_items WHERE position = 7"), ["0"],
        )

    def test_verification_failure_rolls_back_all_nineteen_tables(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_maintenance_item() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.position := NEW.position + 1; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_maintenance_item BEFORE INSERT ON agent2api.maintenance_items
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_maintenance_item();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_maintenance_item() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "maintenance items differ"):
            self.apply_fixture()
        self.assert_empty_with_seed()

    def test_v11_still_demands_a_v11_schema(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v11 schema"):
            import_v11(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty_with_seed()
