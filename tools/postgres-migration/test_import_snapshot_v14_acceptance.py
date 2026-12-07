"""Verify the v14 import and restore with the real offline statistics extractor."""

import hashlib
import os
import tempfile
import unittest
from pathlib import Path

from import_kv import PSQL_OPTIONS
from import_snapshot_v14 import import_into_postgres
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6_acceptance import (
    EXTRACTOR_BIN, EXTRACTOR_VOLUME, SEQUENCES, real_extractor, restore_fresh_db, run_archive_command,
)
from test_import_snapshot_v11 import ENABLED_TRIGGER_STATES, TRIGGER_STATES
from test_import_snapshot_v14 import COUNTS, MIGRATIONS, create_v14_snapshot


@unittest.skipUnless(
    os.environ.get(EXTRACTOR_BIN) or os.environ.get(EXTRACTOR_VOLUME),
    "Set an explicit native binary path or Docker target volume for the real extractor",
)
class V14RestoreTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema(*MIGRATIONS)

    def test_real_v45_snapshot_restores_twenty_five_tables_and_nine_sequences(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        snapshot = Path(directory.name) / "v14-synthetic.sqlite"
        create_v14_snapshot(snapshot)
        snapshot_digest = hashlib.sha256(snapshot.read_bytes()).digest()
        extractor = real_extractor(snapshot)

        report = {"scope": "postgres_schema_v14", "status": "imported", "rows": COUNTS}
        self.assertEqual(import_into_postgres(snapshot, extractor, self.psql, os.environ.copy()), report)
        restored_psql = restore_fresh_db(self, "agent2api_v14_restore_fixture")
        restored = import_into_postgres(snapshot, extractor, restored_psql, os.environ.copy())
        self.assertEqual(restored, dict(report, status="already_identical"))

        sequences = dict(
            SEQUENCES, api_key_usage_events_row_id_seq="8|f", account_limiter_events_row_id_seq="20|f",
            checkin_records_row_id_seq="108|f",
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
