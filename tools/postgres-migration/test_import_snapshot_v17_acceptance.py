"""Verify the v17 import and restore with the real offline statistics extractor."""

import hashlib
import os
import tempfile
import unittest
from pathlib import Path

from import_kv import PSQL_OPTIONS
from import_snapshot_v17 import import_into_postgres
from postgres_fixture import PostgresFixture
from snapshot_audit import TABLE_POLICIES
from test_import_snapshot_v6_acceptance import (
    EXTRACTOR_BIN, EXTRACTOR_VOLUME, SEQUENCES, real_extractor, restore_fresh_db, run_archive_command,
)
from test_import_snapshot_v11 import ENABLED_TRIGGER_STATES, TRIGGER_STATES
from test_import_snapshot_v17 import COUNTS, MIGRATIONS, create_v17_snapshot


@unittest.skipUnless(
    os.environ.get(EXTRACTOR_BIN) or os.environ.get(EXTRACTOR_VOLUME),
    "Set an explicit native binary path or Docker target volume for the real extractor",
)
class V17RestoreTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema(*MIGRATIONS)

    def test_real_v45_snapshot_restores_every_reviewed_table_and_ten_sequences(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        snapshot = Path(directory.name) / "v17-synthetic.sqlite"
        create_v17_snapshot(snapshot)
        snapshot_digest = hashlib.sha256(snapshot.read_bytes()).digest()
        extractor = real_extractor(snapshot)

        report = {"scope": "postgres_schema_v17", "status": "imported", "rows": COUNTS}
        self.assertEqual(import_into_postgres(snapshot, extractor, self.psql, os.environ.copy()), report)
        restored_psql = restore_fresh_db(self, "agent2api_v17_restore_fixture")
        restored = import_into_postgres(snapshot, extractor, restored_psql, os.environ.copy())
        self.assertEqual(restored, dict(report, status="already_identical"))

        table_query = "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'agent2api' ORDER BY tablename"
        tables = run_archive_command(restored_psql + PSQL_OPTIONS + ["-c", table_query])
        self.assertEqual(tables.decode().splitlines(), sorted((*TABLE_POLICIES, "schema_migrations")))
        sequences = dict(
            SEQUENCES, api_key_usage_events_row_id_seq="8|f", account_limiter_events_row_id_seq="20|f",
            checkin_records_row_id_seq="108|f", task_job_runs_id_seq="112|f",
        )
        for sequence, expected in sequences.items():
            with self.subTest(sequence=sequence):
                query = f"SELECT last_value, is_called FROM agent2api.{sequence}"
                self.assertEqual(self.sql(query), [expected])
                result = run_archive_command(restored_psql + PSQL_OPTIONS + ["-c", query])
                self.assertEqual(result.decode().strip(), expected)
        result = run_archive_command(restored_psql + PSQL_OPTIONS + ["-c", TRIGGER_STATES])
        self.assertEqual(result.decode().splitlines(), ENABLED_TRIGGER_STATES)
        self.assertEqual(hashlib.sha256(snapshot.read_bytes()).digest(), snapshot_digest)
