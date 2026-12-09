import os
import tempfile
import unittest
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v6 import import_into_postgres as import_v6
from import_snapshot_v7 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_request_ledgers_snapshot import add_ledger_tables, seed_ledgers
from test_import_snapshot_v6 import FRAMES, create_combined_snapshot, fixture_extractor


MIGRATIONS = (
    "001_kv.sql", "002_accounts.sql", "003_logs.sql", "004_assistant.sql",
    "005_request_stats.sql", "006_traffic.sql", "007_request_ledgers.sql",
)
TABLES = (
    "kv", "accounts", "logs", "assistant_sessions", "assistant_images",
    "requests", "request_daily", "debug_traffic", "request_raw",
    "api_key_usage_events", "account_limiter_events",
)
COUNTS = {
    "kv": 1, "accounts": 1, "logs": 1, "assistant_sessions": 1, "assistant_images": 1,
    "stats": {"requests": 2, "request_daily": 1}, "traffic": {"debug_traffic": 1, "request_raw": 1},
    "ledgers": {"api_key_usage_events": 1, "account_limiter_events": 1},
}


def create_v7_snapshot(snapshot):
    create_combined_snapshot(snapshot)
    add_ledger_tables(snapshot)
    seed_ledgers(snapshot)


class V7SourceTests(unittest.TestCase):
    def test_check_source_reads_all_eleven_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v7_snapshot(snapshot)
            counts = SnapshotCounts()
            extractor = fixture_extractor(directory, FRAMES)
            self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
            self.assertEqual(counts.receipt(), (1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1))


class V7PostgresTests(PostgresFixture):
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
        create_v7_snapshot(self.snapshot)
        self.extractor = fixture_extractor(directory.name, FRAMES)

    def apply_fixture(self):
        return import_into_postgres(self.snapshot, self.extractor, self.psql, os.environ.copy())

    def assert_empty(self):
        counts = ", ".join(f"(SELECT count(*) FROM agent2api.{name})" for name in TABLES)
        self.assertEqual(self.sql(f"SELECT {counts}"), ["|".join(["0"] * len(TABLES))])

    def test_imports_and_replays_all_eleven_tables_and_detects_target_drift(self):
        report = {"scope": "postgres_schema_v7", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))
        self.sql("UPDATE agent2api.api_key_usage_events SET tokens = 42")
        with self.assertRaisesRegex(ImportFailure, "API key usage events differ"):
            self.apply_fixture()
        self.assertEqual(self.sql("SELECT tokens FROM agent2api.api_key_usage_events"), ["42"])

    def test_ledger_verification_failure_rolls_back_all_tables_and_identity_restarts(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_ledger() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.requests := 8; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_ledger BEFORE INSERT ON agent2api.account_limiter_events
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_ledger();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_ledger() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "account limiter events differ"):
            self.apply_fixture()
        self.assert_empty()
        for sequence in (
            "accounts_storage_order_seq", "logs_id_seq", "requests_row_id_seq", "debug_traffic_row_id_seq",
            "request_raw_row_id_seq", "api_key_usage_events_row_id_seq", "account_limiter_events_row_id_seq",
        ):
            with self.subTest(sequence=sequence):
                self.assertEqual(self.sql(f"SELECT last_value,is_called FROM agent2api.{sequence}"), ["1|f"])

    def test_v6_entry_point_requires_a_v6_target(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v6 schema"):
            import_v6(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty()
