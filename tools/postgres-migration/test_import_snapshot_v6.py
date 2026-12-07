import json
import os
import sqlite3
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from import_kv import ImportFailure
from import_snapshot_v6 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_accounts_and_kv import FIXTURE_ENVELOPE
from test_import_assistant_snapshot import add_assistant
from test_import_traffic_snapshot import create_snapshot


REQUEST_ID = "repeat\0雪"
ENTRY = json.dumps({"id": REQUEST_ID, "ts": -5, "model": "a", "totalTokens": 0})
DAY = json.dumps({"date": "2000-01-02", "requests": 900, "successful": 800, "tokens": 7000})
PROJECTION = {
    "entry": ENTRY, "id": list(REQUEST_ID.encode()), "ts": -5, "model": [97], "upstream_model": [],
    "provider": [98], "status": 0, "has_error": False, "is_test": True, "origin": [103], "client": [],
    "api_key_source": [], "api_key_id": [], "is_stream": None, "had_retry": True,
    "had_sensitive": False, "had_privacy": True,
}
RECEIPT = ["complete", 2, 1, 42]
FRAMES = [
    ["agent2api-stats-v45", 1],
    ["request", -2, PROJECTION],
    ["request", 7, dict(PROJECTION, is_stream=False)],
    ["daily", "2000-01-02", DAY],
    RECEIPT,
]


def fixture_extractor(directory, frames, after=""):
    script = Path(directory) / "extractor.py"
    script.write_text(
        "import os, sys\n"
        "from pathlib import Path\n"
        "assert sys.argv[1] == '--offline-stats-v45'\n"
        "assert 'PGPASSWORD' not in os.environ and 'AGENT2API_PROXY_HOME' not in os.environ\n"
        f"sys.stdout.buffer.write({b''.join((json.dumps(frame) + chr(10)).encode() for frame in frames)!r})\n"
        + after,
        encoding="utf-8",
    )
    return [sys.executable, "-I", str(script)]


def create_combined_snapshot(path):
    create_snapshot(path)
    add_assistant(path, [("session", "", "[]", None, None, 1, 2, 0)], [
        ("image", "session", "image/fixture", b"\0\xff", 3),
    ])
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("INSERT INTO request_raw (rowid, id, ts) VALUES (13, 'body', -5)")
        db.execute("INSERT INTO debug_traffic (rowid, id, ts) VALUES (9, 'debug', -5)")
        db.execute(
            "INSERT INTO accounts (id, provider, priority, data) VALUES ('fixture', 'fixture', 1, ?)",
            (FIXTURE_ENVELOPE,),
        )
        db.execute("INSERT INTO logs (id, ts, level, category, message) VALUES (1, 2, 'info', 'test', 'test')")


class V6SourceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        self.snapshot = self.dir / "private-placeholder.sqlite"
        create_combined_snapshot(self.snapshot)

    def check(self, extractor):
        counts = SnapshotCounts()
        self.assertEqual(list(script_chunks(self.snapshot, extractor, counts, True)), [])
        return counts.receipt()

    def test_checks_all_tables_with_private_extractor_environment(self):
        extractor = fixture_extractor(self.dir, FRAMES)
        with patch.dict(os.environ, {"PGPASSWORD": "synthetic", "AGENT2API_PROXY_HOME": "synthetic"}):
            self.assertEqual(self.check(extractor), (1, 1, 1, 1, 1, 2, 1, 1, 1))

    def test_missing_binary_and_malformed_protocol_are_redacted(self):
        with self.assertRaisesRegex(ImportFailure, "Could not launch") as error:
            self.check([str(self.dir / "private-placeholder-exe")])
        self.assertNotIn("private-placeholder", str(error.exception))
        corrupted = ["request", 0, dict(PROJECTION, id="private-placeholder")]
        with self.assertRaisesRegex(ImportFailure, "invalid or incomplete stream") as error:
            self.check(fixture_extractor(self.dir, [FRAMES[0], corrupted]))
        self.assertNotIn("private-placeholder", str(error.exception))

    def test_complete_frame_cannot_hide_extractor_failure(self):
        with self.assertRaisesRegex(ImportFailure, "could not verify the SQLite snapshot") as error:
            self.check(fixture_extractor(self.dir, FRAMES, 'sys.exit("private-placeholder")\n'))
        self.assertNotIn("private-placeholder", str(error.exception))


class V6PostgresTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema(
            "001_kv.sql", "002_accounts.sql", "003_logs.sql", "004_assistant.sql",
            "005_request_stats.sql", "006_traffic.sql",
        )

    def setUp(self):
        self.sql(
            "TRUNCATE agent2api.kv, agent2api.accounts, agent2api.logs,"
            " agent2api.assistant_sessions, agent2api.assistant_images, agent2api.requests,"
            " agent2api.request_daily, agent2api.debug_traffic, agent2api.request_raw RESTART IDENTITY"
        )
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        self.snapshot = self.dir / "synthetic.sqlite"
        create_combined_snapshot(self.snapshot)

    def apply_fixture(self, extractor):
        return import_into_postgres(self.snapshot, extractor, self.psql, os.environ.copy())

    def assert_untouched(self):
        self.assertEqual(
            self.sql(
                "SELECT (SELECT count(*) FROM agent2api.kv), "
                "(SELECT count(*) FROM agent2api.requests), (SELECT count(*) FROM agent2api.request_raw), "
                "(SELECT count(*) FROM agent2api.assistant_images), "
                "(SELECT last_value FROM agent2api.requests_row_id_seq), "
                "(SELECT last_value FROM agent2api.debug_traffic_row_id_seq)"
            ),
            ["0|0|0|0|1|1"],
        )

    def test_imports_nine_tables_with_exact_typed_rows_and_replay(self):
        extractor = fixture_extractor(self.dir, FRAMES)
        self.assertEqual(self.apply_fixture(extractor), {
            "scope": "postgres_schema_v6", "status": "imported",
            "rows": {
                "kv": 1, "accounts": 1, "logs": 1, "assistant_sessions": 1, "assistant_images": 1,
                "stats": {"requests": 2, "request_daily": 1},
                "traffic": {"debug_traffic": 1, "request_raw": 1},
            },
        })
        self.assertEqual(self.sql(
            "SELECT row_id, encode(id,'hex'), ts, is_stream, had_retry, had_privacy, "
            "encode(convert_to(entry,'UTF8'),'hex') FROM agent2api.requests ORDER BY row_id"
        ), [
            f"-2|{REQUEST_ID.encode().hex()}|-5||t|t|{ENTRY.encode().hex()}",
            f"7|{REQUEST_ID.encode().hex()}|-5|f|t|t|{ENTRY.encode().hex()}",
        ])
        self.assertEqual(self.sql("SELECT entry FROM agent2api.request_daily"), [DAY])
        self.assertEqual(self.apply_fixture(extractor)["status"], "already_identical")
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.requests_row_id_seq"), ["42|f"])
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.debug_traffic_row_id_seq"), ["10|f"])
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.request_raw_row_id_seq"), ["14|f"])

    def test_mutated_projection_rolls_back_all_domains(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_projection() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.status := 302; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_projection BEFORE INSERT ON agent2api.requests
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_projection();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_projection() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "request details differ"):
            self.apply_fixture(fixture_extractor(self.dir, FRAMES))
        self.assert_untouched()

    def test_snapshot_change_after_successful_extractor_prevents_commit(self):
        extractor = fixture_extractor(
            self.dir, FRAMES, 'Path(sys.argv[2] + "-journal").write_bytes(b"fixture change")\n',
        )
        with self.assertRaisesRegex(ImportFailure, "sidecars found"):
            self.apply_fixture(extractor)
        self.assert_untouched()
