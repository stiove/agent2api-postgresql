import os
import tempfile
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v20 import import_into_postgres
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import fixture_extractor
from test_import_snapshot_v11 import fixture_frames
from test_import_snapshot_v17 import COUNTS, MIGRATIONS, create_v17_snapshot


class V20PostgresTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema(*MIGRATIONS, "018_task_plugin_captcha.sql", "019_request_visibility.sql",
                              "020_upstream_3_7_8.sql")

    def test_import_defaults_retry_and_reject_changed_pg_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v17_snapshot(snapshot)
            extractor = fixture_extractor(directory, fixture_frames())

            def apply():
                return import_into_postgres(snapshot, extractor, self.psql, os.environ.copy())

            self.assertEqual(apply(), {"scope": "postgres_schema_v20", "status": "imported", "rows": COUNTS})
            self.assertEqual(apply()["status"], "already_identical")
            self.sql("UPDATE agent2api.requests SET stats_cleared = true")
            with self.assertRaisesRegex(ImportFailure, "PostgreSQL-specific fields differ"):
                apply()
            self.assertEqual(self.sql("SELECT bool_and(stats_cleared) FROM agent2api.requests"), ["t"])
