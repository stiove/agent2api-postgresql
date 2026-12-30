import os
import re
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_credit_snapshots import TABLES as CREDIT_TABLES
from import_kv import ImportFailure
from import_snapshot_v12 import import_into_postgres as import_v12
from import_snapshot_v13 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import fixture_extractor
from test_import_snapshot_v11 import fixture_frames
from test_import_snapshot_v12 import COUNTS as V12_COUNTS
from test_import_snapshot_v12 import MIGRATIONS as V12_MIGRATIONS
from test_import_snapshot_v12 import TABLES as V12_TABLES
from test_import_snapshot_v12 import create_v12_snapshot


MIGRATIONS = (*V12_MIGRATIONS, "013_credit_snapshots.sql")
TABLES = (*V12_TABLES, *(table for table, _, _ in CREDIT_TABLES))
COUNTS = dict(V12_COUNTS, credit_snapshots={table: 1 for table, _, _ in CREDIT_TABLES})
SOURCE = (
    Path(__file__).resolve().parents[2]
    / "desktop-tauri/src-tauri/server/src/server/core/credit_snapshots.rs"
)
ACCOUNT = "historical\0账号"
WALLET = "合计"
DAY = "archived\0day"
KEY, VALUE = "marker\0", "保存\0"


def create_v13_snapshot(snapshot, omitted_table=None):
    create_v12_snapshot(snapshot)
    source = SOURCE.read_text(encoding="utf-8")
    ddl = re.search(r'const CREATE_TABLE_SQL: &str = "([^"]+)";', source)[1]
    with closing(sqlite3.connect(snapshot)) as db, db:
        db.executescript(ddl)
        # The historical v45 source predates the expiry split.
        db.execute("ALTER TABLE account_credit_snapshots DROP COLUMN credit_expired")
        db.execute("ALTER TABLE account_credit_daily DROP COLUMN credit_expired")
        db.execute(
            "INSERT INTO account_credit_snapshots VALUES (?, ?, ?, ?, ?, ?)",
            (ACCOUNT, WALLET, -10, 5e-324, float("-inf"), float("inf")),
        )
        db.execute("INSERT INTO account_credit_seen VALUES (?, -20)", (ACCOUNT,))
        db.execute("INSERT INTO account_credit_daily VALUES (?, ?, -1.25, -3, 7)", (ACCOUNT, DAY))
        db.execute("INSERT INTO account_credit_daily_days VALUES (?)", (DAY,))
        db.execute("INSERT INTO account_credit_meta VALUES (?, ?)", (KEY, VALUE))
        if omitted_table is not None:
            db.execute(f"DROP TABLE {omitted_table}")


class V13SourceTests(unittest.TestCase):
    def test_each_credit_table_can_be_missing_independently(self):
        for index, (table, _, _) in enumerate(CREDIT_TABLES):
            with self.subTest(table=table), tempfile.TemporaryDirectory() as directory:
                snapshot = Path(directory) / "synthetic.sqlite"
                create_v13_snapshot(snapshot, omitted_table=table)
                counts = SnapshotCounts()
                extractor = fixture_extractor(directory, fixture_frames())
                self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
                expected = [1] * len(CREDIT_TABLES)
                expected[index] = 0
                self.assertEqual(counts.credit_snapshots.receipt(), tuple(expected))

    def test_rejects_invalid_storage_for_a_present_table(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v13_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute("UPDATE account_credit_daily SET credit_used = 'private-fixture'")
            extractor = fixture_extractor(directory, fixture_frames())
            with self.assertRaisesRegex(ImportFailure, "invalid credit_used storage") as error:
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))
            self.assertNotIn("private-fixture", str(error.exception))


class V13PostgresTests(PostgresFixture):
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
        create_v13_snapshot(self.snapshot)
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

    def test_import_preserves_historical_credit_and_binary_float_values(self):
        report = {"scope": "postgres_schema_v13", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        account = ACCOUNT.encode().hex()
        day = DAY.encode().hex()
        self.assertEqual(self.sql(
            "SELECT encode(account_id,'hex'), encode(wallet_type,'hex'), ts, "
            "encode(float8send(credit_used),'hex'), encode(float8send(credit_remaining),'hex'), "
            "encode(float8send(credit_total),'hex') FROM agent2api.account_credit_snapshots",
        ), [f"{account}|{WALLET.encode().hex()}|-10|0000000000000001|fff0000000000000|7ff0000000000000"])
        self.assertEqual(self.sql(
            "SELECT encode(account_id,'hex'), first_ts FROM agent2api.account_credit_seen",
        ), [f"{account}|-20"])
        self.assertEqual(self.sql(
            "SELECT encode(account_id,'hex'), encode(day,'hex'), credit_used, resets, samples "
            "FROM agent2api.account_credit_daily",
        ), [f"{account}|{day}|-1.25|-3|7"])
        self.assertEqual(self.sql("SELECT encode(day,'hex') FROM agent2api.account_credit_daily_days"), [day])
        self.assertEqual(self.sql("SELECT encode(key,'hex'), encode(value,'hex') FROM agent2api.account_credit_meta"),
                         [f"{KEY.encode().hex()}|{VALUE.encode().hex()}"])
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))

    def test_absent_credit_table_leaves_an_empty_target_table(self):
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.execute("DROP TABLE account_credit_snapshots")
        expected = dict(COUNTS["credit_snapshots"], account_credit_snapshots=0)
        self.assertEqual(self.apply_fixture()["rows"]["credit_snapshots"], expected)
        self.assertEqual(self.apply_fixture()["status"], "already_identical")

    def test_verification_failure_rolls_back_all_twenty_four_tables(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_credit_meta() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.value := ''::bytea; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_credit_meta BEFORE INSERT ON agent2api.account_credit_meta
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_credit_meta();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_credit_meta() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "credit snapshot metadata differs"):
            self.apply_fixture()
        self.assert_empty_with_seed()

    def test_v12_still_demands_a_v12_schema(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v12 schema"):
            import_v12(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty_with_seed()
