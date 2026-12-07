import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v7 import import_into_postgres as import_v7
from import_snapshot_v8 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import FRAMES, fixture_extractor
from test_import_snapshot_v7 import COUNTS as V7_COUNTS
from test_import_snapshot_v7 import MIGRATIONS as V7_MIGRATIONS
from test_import_snapshot_v7 import TABLES as V7_TABLES
from test_import_snapshot_v7 import create_v7_snapshot


MIGRATIONS = (*V7_MIGRATIONS, "008_checkin_records.sql")
TABLES = (*V7_TABLES, "checkin_records")
COUNTS = dict(V7_COUNTS, checkin={"records": 2})


def create_v8_snapshot(snapshot):
    create_v7_snapshot(snapshot)
    with closing(sqlite3.connect(snapshot)) as db, db:
        db.executescript(
            """
            CREATE TABLE checkin_records (
                row_id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                date TEXT NOT NULL DEFAULT '',
                source TEXT NOT NULL DEFAULT '',
                reason TEXT NOT NULL DEFAULT '',
                account_id TEXT NOT NULL DEFAULT '',
                account_name TEXT NOT NULL DEFAULT '',
                provider TEXT NOT NULL DEFAULT '',
                outcome TEXT NOT NULL DEFAULT '',
                ok INTEGER NOT NULL DEFAULT 0,
                message TEXT,
                error TEXT,
                kept_active INTEGER NOT NULL DEFAULT 0
            );
            INSERT INTO checkin_records (row_id, ts) VALUES (107, 0);
            DELETE FROM checkin_records WHERE row_id = 107;
            """
        )
        db.executemany(
            "INSERT INTO checkin_records VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (-8, -5, "2000-01-02", "scheduler", "scheduled", "removed\0id", "账户", "p", "ok", -1, "", None, 7),
                (15, -5, "2000-01-02", "manual", "", "removed\0id", "账户", "p", "fail", 0, None, "\0雪", 0),
            ],
        )


class V8SourceTests(unittest.TestCase):
    def test_check_source_reads_all_twelve_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v8_snapshot(snapshot)
            counts = SnapshotCounts()
            extractor = fixture_extractor(directory, FRAMES)
            self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
            self.assertEqual(counts.receipt(), (1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 2))


class V8PostgresTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema(*MIGRATIONS)

    def setUp(self):
        tables = ", ".join(f"agent2api.{name}" for name in TABLES)
        self.sql(f"TRUNCATE {tables} RESTART IDENTITY")
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "synthetic.sqlite"
        create_v8_snapshot(self.snapshot)
        self.extractor = fixture_extractor(directory.name, FRAMES)

    def apply_fixture(self):
        return import_into_postgres(self.snapshot, self.extractor, self.psql, os.environ.copy())

    def assert_empty(self):
        counts = ", ".join(f"(SELECT count(*) FROM agent2api.{name})" for name in TABLES)
        self.assertEqual(self.sql(f"SELECT {counts}"), ["|".join(["0"] * len(TABLES))])

    def test_import_preserves_checkin_history_bytes_flags_and_identity(self):
        report = {"scope": "postgres_schema_v8", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        self.assertEqual(
            self.sql(
                "SELECT row_id, ts, encode(account_id,'hex'), ok, kept_active, "
                "message IS NULL, encode(message,'hex'), error IS NULL, encode(error,'hex') "
                "FROM agent2api.checkin_records ORDER BY ts DESC, row_id DESC"
            ),
            ["15|-5|72656d6f766564006964|f|f|t||f|00e99baa", "-8|-5|72656d6f766564006964|t|t|f||t|"],
        )
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))
        self.assertEqual(self.sql(
            "SELECT last_value,is_called FROM agent2api.checkin_records_row_id_seq",
        ), ["108|f"])
        self.sql("UPDATE agent2api.checkin_records SET message = '' WHERE row_id = 15")
        with self.assertRaisesRegex(ImportFailure, "check-in records differ"):
            self.apply_fixture()
        self.assertEqual(self.sql("SELECT octet_length(message) FROM agent2api.checkin_records WHERE row_id = 15"), ["0"])

    def test_checkin_verification_failure_rolls_back_all_tables(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_checkin() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.message := 'changed'; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_checkin BEFORE INSERT ON agent2api.checkin_records
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_checkin();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_checkin() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "check-in records differ"):
            self.apply_fixture()
        self.assert_empty()
        for sequence in ("logs_id_seq", "api_key_usage_events_row_id_seq", "checkin_records_row_id_seq"):
            with self.subTest(sequence=sequence):
                self.assertEqual(self.sql(f"SELECT last_value,is_called FROM agent2api.{sequence}"), ["1|f"])

    def test_v7_entry_point_requires_a_v7_target(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v7 schema"):
            import_v7(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty()
