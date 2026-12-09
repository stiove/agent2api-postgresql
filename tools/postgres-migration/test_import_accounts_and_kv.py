import base64
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_accounts_and_kv import extract_snapshot, import_into_postgres
from import_kv import ImportFailure
from postgres_fixture import PostgresFixture


# Synthetic envelope-shaped bytes. These prove opaque transport, not decryption.
FIXTURE_ENVELOPE = "enc1:" + base64.b64encode(bytes(range(35))).decode("ascii")


def make_snapshot(path, rows):
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(
            """
            PRAGMA user_version = 45;
            CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO kv VALUES ('logsNextId', '17');
            CREATE TABLE accounts (
              id TEXT PRIMARY KEY,
              provider TEXT NOT NULL,
              priority INTEGER NOT NULL,
              enabled INTEGER NOT NULL DEFAULT 1,
              added_at INTEGER NOT NULL DEFAULT 0,
              data TEXT NOT NULL
            );
            """
        )
        db.executemany(
            "INSERT INTO accounts (rowid, id, provider, priority, enabled, added_at, data) VALUES (?, ?, ?, ?, ?, ?, ?)",
            rows,
        )


class AccountSourceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "snapshot.sqlite"

    def test_rejects_invalid_projection_even_if_sqlite_accepts_it(self):
        make_snapshot(self.snapshot, [(3, "test", "fixture", "TEST-SUPPRESSED", 1, 0, FIXTURE_ENVELOPE)])
        with self.assertRaisesRegex(ImportFailure, "invalid integer projections") as error:
            extract_snapshot(self.snapshot)
        self.assertNotIn("TEST-SUPPRESSED", str(error.exception))

    def test_refuses_legacy_plaintext_before_connecting(self):
        make_snapshot(self.snapshot, [(3, "test", "fixture", 0, 1, 0, '{"secret":"TEST-SUPPRESSED"}')])
        with self.assertRaisesRegex(ImportFailure, "not a valid enc1 envelope") as error:
            extract_snapshot(self.snapshot)
        self.assertNotIn("TEST-SUPPRESSED", str(error.exception))

    def test_refuses_exhausted_order_identity_before_connecting(self):
        make_snapshot(self.snapshot, [(2**63 - 1, "test", "fixture", 0, 1, 0, FIXTURE_ENVELOPE)])
        with self.assertRaisesRegex(ImportFailure, "order identity range"):
            extract_snapshot(self.snapshot)


class AccountsAndKvPostgresTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema("001_kv.sql", "002_accounts.sql")

    def setUp(self):
        self.sql("TRUNCATE agent2api.kv, agent2api.accounts RESTART IDENTITY")
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "snapshot.sqlite"

    def test_preserves_ciphertext_projection_and_order_then_appends(self):
        rows = [
            (40, "first-by-id", "fixture β", 1, 1, 123, FIXTURE_ENVELOPE),
            (-2, "last-by-id", "fixture β", 2, 0, 321, FIXTURE_ENVELOPE + "\n"),
        ]
        make_snapshot(self.snapshot, rows)
        snapshot = extract_snapshot(self.snapshot)
        self.assertEqual(
            import_into_postgres(snapshot, self.psql, os.environ.copy()),
            {
                "scope": "accounts_and_kv", "status": "imported",
                "verified_account_rows": 2, "verified_kv_rows": 1,
            },
        )
        self.assertEqual(self.sql("SELECT key, value FROM agent2api.kv"), ["logsNextId|17"])
        self.assertEqual(
            self.sql(
                "SELECT storage_order, id, provider, priority, enabled::int, added_at, "
                "encode(convert_to(data, 'UTF8'), 'hex') FROM agent2api.accounts ORDER BY storage_order"
            ),
            [
                "|".join(map(str, (*row[:-1], row[-1].encode().hex())))
                for row in sorted(rows)
            ],
        )
        previous = self.sql("SELECT revision FROM agent2api.accounts ORDER BY storage_order")
        self.assertEqual(import_into_postgres(snapshot, self.psql, os.environ.copy())["status"], "already_identical")
        self.assertEqual(self.sql("SELECT revision FROM agent2api.accounts ORDER BY storage_order"), previous)
        self.assertEqual(
            self.sql(
                "INSERT INTO agent2api.accounts (id, provider, priority, data) "
                "VALUES ('appended', 'fixture', 0, 'fixture-only') RETURNING storage_order"
            ),
            ["41"],
        )

    def test_does_not_complete_a_partial_target(self):
        make_snapshot(self.snapshot, [(3, "test", "fixture", 0, 1, 0, FIXTURE_ENVELOPE)])
        self.sql("INSERT INTO agent2api.kv VALUES ('logsNextId', '17')")
        with self.assertRaisesRegex(ImportFailure, "accounts differ from the source"):
            import_into_postgres(extract_snapshot(self.snapshot), self.psql, os.environ.copy())
        self.assertEqual(self.sql("SELECT count(*) FROM agent2api.accounts"), ["0"])
        self.assertEqual(self.sql("SELECT key, value FROM agent2api.kv"), ["logsNextId|17"])

    def test_account_write_failure_rolls_back_kv_and_accounts(self):
        make_snapshot(self.snapshot, [(3, "TEST-SUPPRESSED-ACCOUNT", "fixture", 0, 1, 0, FIXTURE_ENVELOPE)])
        self.sql("ALTER TABLE agent2api.accounts ADD CONSTRAINT fixture_reject CHECK (priority > 0)")
        try:
            with self.assertRaises(ImportFailure) as error:
                import_into_postgres(extract_snapshot(self.snapshot), self.psql, os.environ.copy())
            self.assertNotIn("TEST-SUPPRESSED-ACCOUNT", str(error.exception))
            self.assertEqual(
                self.sql("SELECT (SELECT count(*) FROM agent2api.kv), (SELECT count(*) FROM agent2api.accounts)"),
                ["0|0"],
            )
        finally:
            self.sql("ALTER TABLE agent2api.accounts DROP CONSTRAINT fixture_reject")


if __name__ == "__main__":
    unittest.main()
