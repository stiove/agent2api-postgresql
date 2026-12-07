import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v15 import import_into_postgres as import_v15
from import_snapshot_v16 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import fixture_extractor
from test_import_snapshot_v11 import fixture_frames
from test_import_snapshot_v15 import COUNTS as V15_COUNTS
from test_import_snapshot_v15 import MIGRATIONS as V15_MIGRATIONS
from test_import_snapshot_v15 import TABLES as V15_TABLES
from test_import_snapshot_v15 import SCHEMA_DIR, create_v15_snapshot


MIGRATIONS = (*V15_MIGRATIONS, "016_coding.sql")
TABLES = (*V15_TABLES, "coding_submissions", "coding_thread_settings")
COUNTS = dict(V15_COUNTS, coding_submissions=3, coding_thread_settings=2)
SCOPE, THREAD, LOCAL = "scope\0一", "thread\0二", "local\0三"
HASH, SANDBOX = "哈希\0", "workspace\0"


def create_v16_snapshot(snapshot):
    create_v15_snapshot(snapshot)
    with closing(sqlite3.connect(snapshot)) as db, db:
        db.executescript((SCHEMA_DIR / "schema_coding.sql").read_text(encoding="utf-8"))
        db.executemany(
            "INSERT INTO coding_submissions VALUES (?, ?, ?, ?, ?, ?, ?)",
            [
                (SCOPE, THREAD, LOCAL, HASH, "pending", None, -4),
                (SCOPE, THREAD, "other", "", "", "", 12),
                ("other-scope", THREAD, LOCAL, "legacy", "finished", "turn\0", 19),
            ],
        )
        db.executemany(
            "INSERT INTO coding_thread_settings VALUES (?, ?, ?)",
            [(SCOPE, THREAD, SANDBOX), (SCOPE, "settings-only", "")],
        )


class V16SourceTests(unittest.TestCase):
    def test_source_check_counts_all_thirty_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v16_snapshot(snapshot)
            counts = SnapshotCounts()
            extractor = fixture_extractor(directory, fixture_frames())
            self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
            self.assertEqual(len(counts.receipt()), 30)
            self.assertEqual(counts.receipt()[-2:], (3, 2))

    def test_rejects_invalid_submission_storage(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v16_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute("UPDATE coding_submissions SET content_hash = ?", (b"private-fixture",))
            extractor = fixture_extractor(directory, fixture_frames())
            with self.assertRaisesRegex(ImportFailure, "invalid content_hash storage") as error:
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))
            self.assertNotIn("private-fixture", str(error.exception))


class V16PostgresTests(PostgresFixture):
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
        create_v16_snapshot(self.snapshot)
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

    def test_import_preserves_scoped_keys_legacy_bytes_and_nullable_turn(self):
        report = {"scope": "postgres_schema_v16", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        scope, thread, local = (value.encode().hex() for value in (SCOPE, THREAD, LOCAL))
        self.assertEqual(self.sql(
            "SELECT encode(scope,'hex'), encode(thread_id,'hex'), encode(local_id,'hex'), "
            "encode(content_hash,'hex'), turn_id IS NULL, encode(turn_id,'hex'), updated_at "
            "FROM agent2api.coding_submissions ORDER BY updated_at",
        ), [
            f"{scope}|{thread}|{local}|{HASH.encode().hex()}|t||-4",
            f"{scope}|{thread}|6f74686572||f||12",
            f"6f746865722d73636f7065|{thread}|{local}|6c6567616379|f|7475726e00|19",
        ])
        self.assertEqual(self.sql(
            "SELECT encode(scope,'hex'), encode(thread_id,'hex'), encode(sandbox,'hex') "
            "FROM agent2api.coding_thread_settings ORDER BY thread_id",
        ), [f"{scope}|73657474696e67732d6f6e6c79|", f"{scope}|{thread}|{SANDBOX.encode().hex()}"])
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))
        self.sql("UPDATE agent2api.coding_submissions SET turn_id = ''::bytea WHERE updated_at = -4")
        with self.assertRaisesRegex(ImportFailure, "coding submissions differ"):
            self.apply_fixture()

    def test_verification_failure_rolls_back_all_thirty_tables(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_thread() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.sandbox := ''::bytea; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_thread BEFORE INSERT ON agent2api.coding_thread_settings
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_thread();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_thread() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "coding thread settings differ"):
            self.apply_fixture()
        self.assert_empty_with_seed()

    def test_v15_still_demands_a_v15_schema(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v15 schema"):
            import_v15(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty_with_seed()
