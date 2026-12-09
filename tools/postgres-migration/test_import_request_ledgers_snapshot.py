import hashlib
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_accounts_kv_and_logs import RowCounts, core_chunks, finalize, stream_transaction, verify_receipt
from import_kv import ImportFailure, read_v45_snapshot
from import_request_ledgers_snapshot import LedgerCounts, ledger_chunks
from postgres_fixture import PostgresFixture
from test_import_accounts_and_kv import make_snapshot
from test_import_accounts_kv_and_logs import add_logs


def create_snapshot(path):
    make_snapshot(path, [])
    add_logs(path, [])
    add_ledger_tables(path)


def add_ledger_tables(path):
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(
            """
            CREATE TABLE api_key_usage_events (
                row_id INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL UNIQUE, key_id TEXT NOT NULL, ts INTEGER NOT NULL,
                tokens INTEGER NOT NULL DEFAULT 0, requests INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE account_limiter_events (
                row_id INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL UNIQUE, account_id TEXT NOT NULL, model TEXT NOT NULL DEFAULT '',
                channel TEXT NOT NULL DEFAULT '', ts INTEGER NOT NULL,
                tokens INTEGER NOT NULL DEFAULT 0, requests INTEGER NOT NULL DEFAULT 1
            );
            """
        )


def seed_ledgers(path):
    with closing(sqlite3.connect(path)) as db, db:
        db.executemany(
            "INSERT INTO api_key_usage_events VALUES (?, ?, ?, ?, ?, ?)",
            [(-2, "request\0雪", "Key\0", -5, 11, 2), (7, "expired", "Key", 2, 1, 1)],
        )
        db.execute("DELETE FROM api_key_usage_events WHERE row_id = 7")
        db.executemany(
            "INSERT INTO account_limiter_events VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (4, "request\0雪", "account\n", "Model\0", "", -5, -3, 0),
                (19, "expired", "account\n", "Model", "upstream", 5, 12, 1),
            ],
        )
        db.execute("DELETE FROM account_limiter_events WHERE row_id = 19")


class LedgerSourceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "ledger-snapshot.sqlite"
        create_snapshot(self.snapshot)

    def check_source(self):
        counts = LedgerCounts()
        with read_v45_snapshot(self.snapshot) as db:
            chunks = ledger_chunks(db, counts, check_source=True)
            with self.assertRaises(StopIteration) as completed:
                next(chunks)
        return counts, completed.exception.value

    def test_empty_tables_start_both_identities_at_one(self):
        counts, extension = self.check_source()
        self.assertEqual(counts, LedgerCounts())
        self.assertEqual(extension.tables, ("api_key_usage_events", "account_limiter_events"))
        self.assertEqual(extension.insert.count("identity_sequence, 1);"), 2)

    def test_rejects_malformed_and_duplicate_sequence_metadata(self):
        for sequences in (("private-fixture",), (-1,), (1, 2)):
            with self.subTest(sequences=sequences):
                with closing(sqlite3.connect(self.snapshot)) as db, db:
                    db.execute("DELETE FROM sqlite_sequence WHERE name = 'api_key_usage_events'")
                    db.executemany(
                        "INSERT INTO sqlite_sequence VALUES ('api_key_usage_events', ?)",
                        ((sequence,) for sequence in sequences),
                    )
                with self.assertRaisesRegex(ImportFailure, "invalid SQLite sequence high-water mark") as error:
                    self.check_source()
                self.assertNotIn("private-fixture", str(error.exception))

    def test_rejects_exhausted_ledger_after_the_highest_row_was_deleted(self):
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.execute(
                "INSERT INTO sqlite_sequence VALUES ('account_limiter_events', 9223372036854775807)"
            )
        with self.assertRaisesRegex(ImportFailure, "account_limiter_events identity is exhausted"):
            self.check_source()

    def test_rejects_wrong_field_storage_without_exposing_data(self):
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.execute(
                "INSERT INTO account_limiter_events (id, account_id, ts, tokens) VALUES (?, 'fixture', 0, ?)",
                ("private-identity", "private-tokens"),
            )
        with self.assertRaisesRegex(ImportFailure, "invalid text or integer storage") as error:
            self.check_source()
        self.assertNotIn("private-", str(error.exception))


class LedgerPostgresTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema(
            "001_kv.sql", "002_accounts.sql", "003_logs.sql", "004_assistant.sql",
            "005_request_stats.sql", "006_traffic.sql", "007_request_ledgers.sql",
        )

    def setUp(self):
        self.sql(
            "TRUNCATE agent2api.kv, agent2api.accounts, agent2api.logs, "
            "agent2api.api_key_usage_events, agent2api.account_limiter_events RESTART IDENTITY"
        )
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "ledger-snapshot.sqlite"
        create_snapshot(self.snapshot)
        seed_ledgers(self.snapshot)

    def apply_fixture(self):
        rows = RowCounts()
        ledgers = LedgerCounts()

        def chunks():
            with read_v45_snapshot(self.snapshot) as db:
                next_log = yield from core_chunks(db, rows, False, 7)
                extension = yield from ledger_chunks(db, ledgers, False)
            yield finalize(next_log, extension)

        output = stream_transaction(chunks(), self.psql, os.environ.copy(), 7)
        return verify_receipt(output, (
            rows.kv, rows.accounts, rows.logs, ledgers.api_key_usage_events, ledgers.account_limiter_events,
        ))

    def sequence_state(self, table):
        return self.sql(f"SELECT last_value, is_called FROM agent2api.{table}_row_id_seq")

    def test_preserves_signed_values_bytea_and_deleted_sequence_high_water(self):
        digest = hashlib.sha256(self.snapshot.read_bytes()).digest()
        self.assertEqual(self.apply_fixture(), "imported")
        self.assertEqual(self.sql(
            "SELECT row_id, encode(id,'hex'), encode(key_id,'hex'), ts, tokens, requests "
            "FROM agent2api.api_key_usage_events"
        ), ["-2|7265717565737400e99baa|4b657900|-5|11|2"])
        self.assertEqual(self.sql(
            "SELECT row_id, encode(id,'hex'), encode(account_id,'hex'), "
            "encode(model,'hex'), encode(channel,'hex'), ts, tokens, requests "
            "FROM agent2api.account_limiter_events"
        ), ["4|7265717565737400e99baa|6163636f756e740a|4d6f64656c00||-5|-3|0"])
        self.assertEqual(self.apply_fixture(), "already_identical")
        self.assertEqual(self.sequence_state("api_key_usage_events"), ["8|f"])
        self.assertEqual(self.sequence_state("account_limiter_events"), ["20|f"])
        self.assertEqual(self.sql(
            "INSERT INTO agent2api.api_key_usage_events (id, key_id, ts) "
            "VALUES ('next', 'fixture', 0) RETURNING row_id"
        ), ["8"])
        self.assertEqual(self.sql(
            "INSERT INTO agent2api.account_limiter_events (id, account_id, ts) "
            "VALUES ('next', 'fixture', 0) RETURNING row_id"
        ), ["20"])
        self.assertEqual(hashlib.sha256(self.snapshot.read_bytes()).digest(), digest)

    def test_verification_failure_rolls_back_both_ledgers_and_sequences(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_ledger() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.channel := 'changed'; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_ledger BEFORE INSERT ON agent2api.account_limiter_events
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_ledger();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_ledger() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "account limiter events differ"):
            self.apply_fixture()
        self.assertEqual(self.sql(
            "SELECT (SELECT count(*) FROM agent2api.kv), "
            "(SELECT count(*) FROM agent2api.api_key_usage_events), "
            "(SELECT count(*) FROM agent2api.account_limiter_events)"
        ), ["0|0|0"])
        self.assertEqual(self.sequence_state("api_key_usage_events"), ["1|f"])
        self.assertEqual(self.sequence_state("account_limiter_events"), ["1|f"])
