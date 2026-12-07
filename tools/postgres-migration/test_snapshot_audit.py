import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path


SCRIPT = Path(__file__).with_name("snapshot_audit.py")


class SnapshotAuditTests(unittest.TestCase):
    def setUp(self):
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.snapshot = Path(temp_dir.name) / "synthetic fixture.db"
        with closing(sqlite3.connect(self.snapshot)) as db:
            db.executescript(
                """
                PRAGMA user_version = 45;
                CREATE TABLE kv (
                    key TEXT PRIMARY KEY, value TEXT NOT NULL DEFAULT 'TEST-SUPPRESSED-DEFAULT'
                );
                INSERT INTO kv (key, value) VALUES ('TEST-SUPPRESSED-KEY', 'TEST-SUPPRESSED-VALUE');
                CREATE TABLE accounts (id TEXT PRIMARY KEY, data TEXT NOT NULL);
                INSERT INTO accounts (rowid, id, data)
                VALUES (44, 'TEST-SUPPRESSED-ACCOUNT', 'TEST-SUPPRESSED-CREDENTIAL');
                CREATE TABLE requests (row_id INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT);
                INSERT INTO requests (row_id, id) VALUES (12, 'repeated-id'), (80, 'repeated-id');
                DELETE FROM requests WHERE row_id = 80;
                CREATE TABLE logs (id INTEGER PRIMARY KEY DESC, message TEXT);
                CREATE TABLE model_usage_recency (model TEXT PRIMARY KEY COLLATE NOCASE) WITHOUT ROWID;
                CREATE TABLE task_jobs (id TEXT PRIMARY KEY);
                CREATE TABLE task_job_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT REFERENCES task_jobs(id) ON DELETE CASCADE
                );
                CREATE TABLE unexpected_extension (value TEXT);
                """
            )

    def run_cli(self, *flags):
        return subprocess.run(
            [sys.executable, str(SCRIPT), str(self.snapshot), *flags],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_reports_only_metadata_and_distinguishes_rowid_modes(self):
        original = self.snapshot.read_bytes()
        run = self.run_cli("--count-rows")
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(self.snapshot.read_bytes(), original)
        self.assertNotIn("TEST-SUPPRESSED", run.stdout)
        self.assertNotIn("repeated-id", run.stdout)
        report = json.loads(run.stdout)
        tabs = {table["name"]: table for table in report["tables"]}
        self.assertEqual(tabs["accounts"]["import_rowid_policy"], "preserve_order")
        self.assertEqual(tabs["requests"]["rowid_storage"], "primary_key_alias")
        self.assertEqual(tabs["requests"]["sqlite_sequence_high_water"], 80)
        self.assertEqual(tabs["requests"]["row_count"], 1)
        self.assertEqual(tabs["model_usage_recency"]["rowid_storage"], "without_rowid")
        self.assertEqual(tabs["task_job_runs"]["foreign_keys"][0]["on_delete"], "CASCADE")
        self.assertIn("Unexpected rowid storage for logs.", report["findings"])

    def test_strict_rejects_unreviewed_schema(self):
        run = self.run_cli("--strict")
        self.assertEqual(run.returncode, 2)
        report = json.loads(run.stdout)
        self.assertIn("Unclassified table: unexpected_extension", report["findings"])
        self.assertIn("Missing required table: request_daily", report["findings"])
        self.assertNotIn("Missing required table: account_credit_snapshots", report["findings"])

    def test_structural_fingerprint_ignores_row_count_option(self):
        first = json.loads(self.run_cli().stdout)
        second = json.loads(self.run_cli("--count-rows").stdout)
        self.assertEqual(first["reviewed_structure_sha256"], second["reviewed_structure_sha256"])
        self.assertNotIn("row_count", first["tables"][0])

    def test_refuses_sidecars_before_opening_snapshot(self):
        self.snapshot.with_name(self.snapshot.name + "-wal").touch()
        run = self.run_cli()
        self.assertEqual(run.returncode, 1)
        self.assertEqual(run.stdout, "")
        self.assertIn("standalone, consistent backup", run.stderr)

    def test_detects_missing_autoincrement_and_suppresses_bad_sequence_value(self):
        with closing(sqlite3.connect(self.snapshot)) as db:
            db.executescript(
                """
                CREATE TABLE checkin_records (row_id INTEGER PRIMARY KEY);
                UPDATE sqlite_sequence SET seq = 'TEST-SUPPRESSED-BAD-SEQUENCE' WHERE name = 'requests';
                """
            )
        run = self.run_cli("--strict")
        self.assertEqual(run.returncode, 2)
        self.assertNotIn("TEST-SUPPRESSED", run.stdout)
        findings = json.loads(run.stdout)["findings"]
        self.assertIn("Unexpected AUTOINCREMENT semantics for checkin_records.", findings)
        self.assertIn("Invalid sequence high-water mark for requests.", findings)


if __name__ == "__main__":
    unittest.main()
