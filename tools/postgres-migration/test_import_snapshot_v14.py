import os
import re
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v13 import import_into_postgres as import_v13
from import_snapshot_v14 import BALANCE_TABLE, SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import fixture_extractor
from test_import_snapshot_v11 import fixture_frames
from test_import_snapshot_v13 import COUNTS as V13_COUNTS
from test_import_snapshot_v13 import MIGRATIONS as V13_MIGRATIONS
from test_import_snapshot_v13 import TABLES as V13_TABLES
from test_import_snapshot_v13 import create_v13_snapshot


MIGRATIONS = (*V13_MIGRATIONS, "014_daily_credit_burn.sql")
TABLES = (*V13_TABLES, BALANCE_TABLE)
COUNTS = dict(V13_COUNTS, daily_balance_samples=2)
SOURCE = (
    Path(__file__).resolve().parents[2]
    / "desktop-tauri/src-tauri/server/src/server/core/daily_credit_burn.rs"
)
ACCOUNT = "historic\0账号"
DAY = "archived\0day"
UNIT = "点\0"


def create_v14_snapshot(snapshot, with_samples=True):
    create_v13_snapshot(snapshot)
    if not with_samples:
        return
    ddl = re.search(r'const CREATE_TABLE_SQL: &str = "([^"]+)";', SOURCE.read_text(encoding="utf-8"))[1]
    with closing(sqlite3.connect(snapshot)) as db, db:
        db.executescript(ddl)
        db.executemany(
            "INSERT INTO account_daily_balance_samples VALUES (?, ?, ?, ?, ?, ?)",
            [(ACCOUNT, DAY, -9, 5e-324, None, UNIT), (ACCOUNT, DAY, 17, float("inf"), float("-inf"), "")],
        )


class V14SourceTests(unittest.TestCase):
    def test_source_check_preserves_lazy_table_absence(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v14_snapshot(snapshot, with_samples=False)
            counts = SnapshotCounts()
            extractor = fixture_extractor(directory, fixture_frames())
            self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
            self.assertEqual(len(counts.receipt()), 25)
            self.assertEqual(counts.daily_balance_samples, 0)

    def test_rejects_invalid_storage_in_a_present_table(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v14_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute("UPDATE account_daily_balance_samples SET credit_used = 'private-fixture'")
            extractor = fixture_extractor(directory, fixture_frames())
            with self.assertRaisesRegex(ImportFailure, "invalid credit_used storage") as error:
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))
            self.assertNotIn("private-fixture", str(error.exception))


class V14PostgresTests(PostgresFixture):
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
        create_v14_snapshot(self.snapshot)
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

    def test_import_preserves_null_and_exact_binary_samples(self):
        report = {"scope": "postgres_schema_v14", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        account, day, unit = (value.encode().hex() for value in (ACCOUNT, DAY, UNIT))
        self.assertEqual(self.sql(
            "SELECT encode(account_id,'hex'), encode(day,'hex'), ts, encode(float8send(remaining),'hex'), "
            "credit_used IS NULL, encode(float8send(credit_used),'hex'), encode(unit,'hex') "
            "FROM agent2api.account_daily_balance_samples ORDER BY ts",
        ), [f"{account}|{day}|-9|0000000000000001|t||{unit}",
            f"{account}|{day}|17|7ff0000000000000|f|fff0000000000000|"])
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))
        self.sql("UPDATE agent2api.account_daily_balance_samples SET credit_used = 0 WHERE ts = -9")
        with self.assertRaisesRegex(ImportFailure, "daily balance samples differ"):
            self.apply_fixture()

    def test_absent_samples_leave_a_verified_empty_target(self):
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.execute("DROP TABLE account_daily_balance_samples")
        self.assertEqual(self.apply_fixture()["rows"]["daily_balance_samples"], 0)
        self.assertEqual(self.apply_fixture()["status"], "already_identical")

    def test_verification_failure_rolls_back_all_twenty_five_tables(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_balance_sample() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.unit := ''::bytea; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_balance_sample BEFORE INSERT ON agent2api.account_daily_balance_samples
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_balance_sample();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_balance_sample() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "daily balance samples differ"):
            self.apply_fixture()
        self.assert_empty_with_seed()

    def test_v13_still_demands_a_v13_schema(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v13 schema"):
            import_v13(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty_with_seed()
