import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v9 import import_into_postgres as import_v9
from import_snapshot_v10 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import FRAMES, fixture_extractor
from test_import_snapshot_v9 import COUNTS as V9_COUNTS
from test_import_snapshot_v9 import MIGRATIONS as V9_MIGRATIONS
from test_import_snapshot_v9 import TABLES as V9_TABLES
from test_import_snapshot_v9 import create_v9_snapshot


MIGRATIONS = (*V9_MIGRATIONS, "010_account_usage_records.sql")
TABLES = (*V9_TABLES, "account_usage_records")
COUNTS = dict(V9_COUNTS, account_usage={"records": 3})
ORPHAN = "removed\0账号"
REQUEST = "request\0key"
USAGE = ' {"remaining": 1}\0 '
DIAGNOSTICS = "\0raw diagnostic"


def create_v10_snapshot(snapshot):
    create_v9_snapshot(snapshot)
    with closing(sqlite3.connect(snapshot)) as db, db:
        db.executescript(
            """
            CREATE TABLE account_usage_records (
                account_id TEXT PRIMARY KEY, usage TEXT, error TEXT, code TEXT, remaining REAL,
                unlimited INTEGER NOT NULL DEFAULT 0 CHECK (unlimited IN (0, 1)),
                last_success_at INTEGER NOT NULL DEFAULT 0,
                last_attempt_at INTEGER NOT NULL DEFAULT 0,
                updated_at INTEGER NOT NULL DEFAULT 0,
                query_config TEXT NOT NULL DEFAULT '',
                query_request_id TEXT NOT NULL DEFAULT '',
                diagnostics TEXT
            );
            """
        )
        db.executemany(
            "INSERT INTO account_usage_records VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (ORPHAN, USAGE, "", None, 5e-324, 0, -4, 20, 29, "profile\0", REQUEST, DIAGNOSTICS),
                ("legacy", None, None, "marker", None, 1, 0, 0, 0, "", "", None),
                ("unbounded", "{}", None, "", float("inf"), 0, 7, 7, 7, "", "", ""),
            ],
        )
        # The v45 loader treats every stored nonzero integer as true.
        db.execute("PRAGMA ignore_check_constraints = ON")
        db.execute("UPDATE account_usage_records SET unlimited = -7 WHERE account_id = 'legacy'")
        db.execute("PRAGMA ignore_check_constraints = OFF")


class V10SourceTests(unittest.TestCase):
    def test_source_check_counts_all_fifteen_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v10_snapshot(snapshot)
            extractor = fixture_extractor(directory, FRAMES)
            counts = SnapshotCounts()
            self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
            self.assertEqual(counts.receipt(), (1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 2, 2, 1, 3))

    def test_rejects_malformed_balance_with_redacted_diagnostic(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v10_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute("UPDATE account_usage_records SET remaining = 'private-fixture'")
            extractor = fixture_extractor(directory, FRAMES)
            with self.assertRaisesRegex(ImportFailure, "invalid balance storage") as error:
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))
            self.assertNotIn("private-fixture", str(error.exception))


class V10PostgresTests(PostgresFixture):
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
        create_v10_snapshot(self.snapshot)
        self.extractor = fixture_extractor(directory.name, FRAMES)

    def apply_fixture(self):
        return import_into_postgres(self.snapshot, self.extractor, self.psql, os.environ.copy())

    def assert_empty(self):
        counts = ", ".join(f"(SELECT count(*) FROM agent2api.{name})" for name in TABLES)
        self.assertEqual(self.sql(f"SELECT {counts}"), ["|".join(["0"] * len(TABLES))])

    def test_imports_raw_nullable_records_orphan_accounts_and_binary_balances(self):
        report = {"scope": "postgres_schema_v10", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        self.assertEqual(self.sql(
            "SELECT encode(account_id,'hex'), encode(usage,'hex'), error IS NULL, code IS NULL, "
            "encode(float8send(remaining),'hex'), unlimited, last_success_at, last_attempt_at, updated_at, "
            "encode(query_request_id,'hex'), encode(diagnostics,'hex') "
            "FROM agent2api.account_usage_records ORDER BY account_id"
        ), [
            "6c6567616379||t|f||t|0|0|0||",
            f"{ORPHAN.encode().hex()}|{USAGE.encode().hex()}|f|t|0000000000000001|f|-4|20|29|"
            f"{REQUEST.encode().hex()}|{DIAGNOSTICS.encode().hex()}",
            "756e626f756e646564|7b7d|t|f|7ff0000000000000|f|7|7|7||",
        ])
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))
        self.sql("UPDATE agent2api.account_usage_records SET remaining = 0 WHERE updated_at = 29")
        with self.assertRaisesRegex(ImportFailure, "account usage records differ"):
            self.apply_fixture()
        self.assertEqual(self.sql(
            "SELECT encode(float8send(remaining),'hex') FROM agent2api.account_usage_records WHERE updated_at = 29",
        ), ["0000000000000000"])

    def test_account_usage_verification_failure_rolls_back_all_fifteen_tables(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_usage() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.diagnostics := 'changed'; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_usage BEFORE INSERT ON agent2api.account_usage_records
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_usage();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_usage() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "account usage records differ"):
            self.apply_fixture()
        self.assert_empty()
        for sequence in ("logs_id_seq", "requests_row_id_seq", "checkin_records_row_id_seq"):
            with self.subTest(sequence=sequence):
                self.assertEqual(self.sql(f"SELECT last_value,is_called FROM agent2api.{sequence}"), ["1|f"])

    def test_v9_entry_point_requires_a_v9_target(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v9 schema"):
            import_v9(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty()
