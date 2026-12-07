import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import ImportFailure, extract_kv, import_into_postgres
from postgres_fixture import PostgresFixture


def add_snapshot_rows(path, rows, version=45):
    with closing(sqlite3.connect(path)) as db, db:
        db.execute(f"PRAGMA user_version = {version}")
        db.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        db.executemany("INSERT INTO kv (key, value) VALUES (?, ?)", rows)


class SourceExtractionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "fixture.sqlite"

    def test_keeps_reserved_keys_and_copy_escapes(self):
        add_snapshot_rows(self.snapshot, [("logsNextId", "17"), ("z\\.\t雪", "\\N\nquoted \r"), ("", "")])
        before = self.snapshot.read_bytes()
        extracted = extract_kv(self.snapshot)
        self.assertEqual(extracted.rows, 3)
        self.assertEqual(extracted.copy_data, "\t\nlogsNextId\t17\nz\\\\.\\t雪\t\\\\N\\nquoted \\r\n".encode())
        self.assertEqual(self.snapshot.read_bytes(), before)

    def test_rejects_incompatible_schema_without_disclosing_rows(self):
        add_snapshot_rows(self.snapshot, [("TEST-SUPPRESSED", "TEST-SUPPRESSED")], version=44)
        with self.assertRaisesRegex(ImportFailure, "SQLite schema version 45"):
            extract_kv(self.snapshot)
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.execute("PRAGMA user_version = 45")
            db.execute("ALTER TABLE kv ADD COLUMN extra TEXT")
        with self.assertRaisesRegex(ImportFailure, "not the reviewed v45 shape"):
            extract_kv(self.snapshot)

    def test_rejects_values_postgres_cannot_store_as_text(self):
        add_snapshot_rows(self.snapshot, [("test-key", "TEST-SUPPRESSED\0value")])
        with self.assertRaises(ImportFailure) as raised:
            extract_kv(self.snapshot)
        self.assertNotIn("TEST-SUPPRESSED", str(raised.exception))
        self.assertIn("NUL-bearing", str(raised.exception))


class PostgresImportTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema("001_kv.sql")

    def setUp(self):
        self.sql("TRUNCATE agent2api.kv")
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "fixture.sqlite"

    def test_exact_import_and_idempotent_replay(self):
        rows = [
            ("logsNextId", "19"),
            ("backgroundTaskState", '{"pending":[]}'),
            ("雪\r\\.\n\t", 'line\nnext\rline\tbackslash \\N and "quote" 雪'),
            ("", ""),
        ]
        add_snapshot_rows(self.snapshot, rows)
        source = extract_kv(self.snapshot)
        self.assertEqual(
            import_into_postgres(source, self.psql, os.environ.copy()),
            {"scope": "kv_only", "status": "imported", "verified_rows": len(rows)},
        )
        self.assertEqual(
            import_into_postgres(source, self.psql, os.environ.copy())["status"],
            "already_identical",
        )
        encoded = self.sql(
            "SELECT encode(convert_to(key, 'UTF8'), 'hex'), encode(convert_to(value, 'UTF8'), 'hex') "
            "FROM agent2api.kv"
        )
        self.assertCountEqual(
            encoded, [key.encode().hex() + "|" + value.encode().hex() for key, value in rows],
        )

    def test_conflicting_target_is_unchanged(self):
        add_snapshot_rows(self.snapshot, [("shared", "source-value"), ("new", "TEST-SUPPRESSED")])
        self.sql("INSERT INTO agent2api.kv (key, value) VALUES ('shared', 'target-value')")
        with self.assertRaisesRegex(ImportFailure, "transaction was rolled back"):
            import_into_postgres(extract_kv(self.snapshot), self.psql, os.environ.copy())
        self.assertEqual(self.sql("SELECT key, value FROM agent2api.kv"), ["shared|target-value"])

    def test_insert_failure_rolls_back_and_omits_row_data(self):
        add_snapshot_rows(self.snapshot, [("ok", "keep"), ("reject", "TEST-SUPPRESSED")])
        self.sql("ALTER TABLE agent2api.kv ADD CONSTRAINT fixture_reject CHECK (key <> 'reject')")
        try:
            with self.assertRaises(ImportFailure) as raised:
                import_into_postgres(extract_kv(self.snapshot), self.psql, os.environ.copy())
            self.assertNotIn("TEST-SUPPRESSED", str(raised.exception))
            self.assertEqual(self.sql("SELECT count(*) FROM agent2api.kv"), ["0"])
        finally:
            self.sql("ALTER TABLE agent2api.kv DROP CONSTRAINT fixture_reject")


if __name__ == "__main__":
    unittest.main()
