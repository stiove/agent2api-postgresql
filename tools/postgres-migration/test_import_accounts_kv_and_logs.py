import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_accounts_kv_and_logs import RowCounts, import_into_postgres, script_chunks
from import_kv import ImportFailure
from postgres_fixture import PostgresFixture
from test_import_accounts_and_kv import FIXTURE_ENVELOPE, make_snapshot


def add_logs(path, rows, counter="17"):
    with closing(sqlite3.connect(path)) as db, db:
        db.execute(
            """
            CREATE TABLE logs (
                id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, level TEXT NOT NULL,
                category TEXT NOT NULL, message TEXT NOT NULL, data TEXT,
                routine INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        db.executemany("INSERT INTO logs VALUES (?, ?, ?, ?, ?, ?, ?)", rows)
        if counter is None:
            db.execute("DELETE FROM kv WHERE key = 'logsNextId'")
        else:
            db.execute("UPDATE kv SET value = ? WHERE key = 'logsNextId'", (counter,))


class LogSourceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "logs-snapshot.sqlite"
        make_snapshot(self.snapshot, [])

    def test_invalid_watermark_is_rejected_without_echoing_the_value(self):
        add_logs(self.snapshot, [], counter="TEST-SUPPRESSED-WATERMARK")
        with self.assertRaisesRegex(ImportFailure, "not an unsigned decimal integer") as error:
            list(script_chunks(self.snapshot, RowCounts(), check_source=True))
        self.assertNotIn("TEST-SUPPRESSED", str(error.exception))

    def test_greatest_id_cannot_exhaust_target(self):
        add_logs(self.snapshot, [(2**63 - 1, 0, "info", "fixture", "fixture", None, 0)])
        with self.assertRaisesRegex(ImportFailure, "exceeds PostgreSQL BIGINT"):
            list(script_chunks(self.snapshot, RowCounts(), check_source=True))


class AccountsKvAndLogsPostgresTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema("001_kv.sql", "002_accounts.sql", "003_logs.sql")

    def setUp(self):
        self.sql("TRUNCATE agent2api.kv, agent2api.accounts, agent2api.logs RESTART IDENTITY")
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "logs-snapshot.sqlite"
        make_snapshot(self.snapshot, [(35, "fixture", "fixture", 1, 1, 0, FIXTURE_ENVELOPE)])

    def apply_snapshot(self):
        return import_into_postgres(self.snapshot, self.psql, os.environ.copy())

    def counts(self):
        return self.sql(
            "SELECT (SELECT count(*) FROM agent2api.kv), "
            "(SELECT count(*) FROM agent2api.accounts), (SELECT count(*) FROM agent2api.logs)"
        )

    def test_transfers_all_domains_and_preserves_binary_message_nullable_data_and_routine(self):
        message = "雪\0\r\n\t\\. end"
        data = '{"true":false,"routine":true}'
        add_logs(self.snapshot, [
            (20, 91, "info", "fixture", message, data, 1),
            (-4, 37, "debug", "fixture", "", None, 0),
        ], counter="0002")
        before = self.snapshot.read_bytes()
        self.assertEqual(self.apply_snapshot(), {
            "scope": "accounts_kv_and_logs", "status": "imported",
            "kv_rows": 1, "account_rows": 1, "log_rows": 2,
        })
        self.assertEqual(self.snapshot.read_bytes(), before)
        self.assertEqual(self.counts(), ["1|1|2"])
        self.assertEqual(
            self.sql(
                "SELECT id, ts, level, category, encode(message, 'hex'), "
                "coalesce(data, '<null>'), routine FROM agent2api.logs ORDER BY id"
            ),
            ["-4|37|debug|fixture||<null>|f", f"20|91|info|fixture|{message.encode().hex()}|{data}|t"],
        )
        self.assertEqual(self.sql("SELECT value FROM agent2api.kv WHERE key='logsNextId'"), ["0002"])
        self.assertEqual(self.apply_snapshot()["status"], "already_identical")
        self.assertEqual(
            self.sql(
                "INSERT INTO agent2api.logs (ts, level, category, message)"
                " VALUES (0, 'info', 'fixture', 'new') RETURNING id"
            ),
            ["21"],
        )

    def test_pruned_logs_keep_the_saved_watermark_and_replays_leave_it_alone(self):
        add_logs(self.snapshot, [], counter="  +00501  ")
        self.assertEqual(self.apply_snapshot()["log_rows"], 0)
        self.assertEqual(self.sql("SELECT nextval('agent2api.logs_id_seq')"), ["501"])
        self.assertEqual(self.apply_snapshot()["status"], "already_identical")
        self.assertEqual(self.sql("SELECT nextval('agent2api.logs_id_seq')"), ["502"])

    def test_late_source_validation_failure_does_not_commit_partial_copy(self):
        add_logs(self.snapshot, [
            (1, 0, "info", "fixture", "valid", None, 0),
            (2, 0, "info", "fixture", "TEST-SUPPRESSED-LOG", None, 3),
        ])
        with self.assertRaisesRegex(ImportFailure, "invalid routine flag") as error:
            self.apply_snapshot()
        self.assertNotIn("TEST-SUPPRESSED", str(error.exception))
        self.assertEqual(self.counts(), ["0|0|0"])

    def test_log_verification_failure_rolls_back_rows_and_transactional_identities(self):
        add_logs(self.snapshot, [(80, 90, "info", "fixture", "fixture", None, 0)])
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_log() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.routine := true; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutation BEFORE INSERT ON agent2api.logs
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_log()
            """
        )
        try:
            with self.assertRaisesRegex(ImportFailure, "logs differ from the source"):
                self.apply_snapshot()
            self.assertEqual(self.counts(), ["0|0|0"])
            self.assertEqual(self.sql("SELECT last_value, is_called FROM agent2api.accounts_storage_order_seq"), ["1|f"])
            self.assertEqual(self.sql("SELECT last_value, is_called FROM agent2api.logs_id_seq"), ["1|f"])
        finally:
            self.sql("DROP TRIGGER fixture_mutation ON agent2api.logs")
            self.sql("DROP FUNCTION agent2api.fixture_mutate_log()")


if __name__ == "__main__":
    unittest.main()
