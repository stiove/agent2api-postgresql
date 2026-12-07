import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v8 import import_into_postgres as import_v8
from import_snapshot_v9 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import FRAMES, fixture_extractor
from test_import_snapshot_v8 import COUNTS as V8_COUNTS
from test_import_snapshot_v8 import MIGRATIONS as V8_MIGRATIONS
from test_import_snapshot_v8 import TABLES as V8_TABLES
from test_import_snapshot_v8 import create_v8_snapshot


MIGRATIONS = (*V8_MIGRATIONS, "009_local_direct.sql")
TABLES = (*V8_TABLES, "local_direct_refs", "local_direct_files")
COUNTS = dict(V8_COUNTS, local_direct={"local_direct_refs": 2, "local_direct_files": 1})
REQUEST = "duplicate\0雪"
ORPHAN = "retained-reference"
SOURCE_KEY = "Synthetic\0source"
TRANSCRIPT_PATH = "C:\\synthetic\\会话\0.jsonl"


SOURCE_DDL = (
    Path(__file__).resolve().parents[2]
    / "desktop-tauri/src-tauri/server/src/server/db/schema_local_direct.sql"
)


def create_v9_snapshot(snapshot):
    create_v8_snapshot(snapshot)
    schema = SOURCE_DDL.read_text(encoding="utf-8")
    # The original DDL is followed by the two v45 columns. Its requests ALTER
    # belongs to the separate, existing request-statistics fixture.
    start = schema.index("CREATE TABLE IF NOT EXISTS local_direct_refs")
    with closing(sqlite3.connect(snapshot)) as db, db:
        db.executescript(schema[start:])
        db.executescript(
            """
            ALTER TABLE local_direct_refs ADD COLUMN device_id TEXT NOT NULL DEFAULT '';
            ALTER TABLE local_direct_refs ADD COLUMN device_name TEXT NOT NULL DEFAULT '';
            """
        )
        db.executemany(
            "INSERT INTO local_direct_refs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    REQUEST, "agent-a", "db", SOURCE_KEY, "conversation\0a", "会话", "file:///tmp/Synthetic",
                    "C:\\synthetic\\local.db", TRANSCRIPT_PATH, 19, "response", -5, 77, "device\0a", "设备",
                ),
                (ORPHAN, "agent-b", "", "other", "", "", "", "", "", -1, "", -5, 0, "", ""),
            ],
        )
        db.execute(
            "INSERT INTO local_direct_files VALUES (?, 'agent-a', -14, 73, -1, 90)",
            (TRANSCRIPT_PATH,),
        )


class V9SourceTests(unittest.TestCase):
    def test_source_check_counts_all_fourteen_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v9_snapshot(snapshot)
            extractor = fixture_extractor(directory, FRAMES)
            counts = SnapshotCounts()
            self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
            self.assertEqual(counts.receipt(), (1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 2, 2, 1))

    def test_invalid_primary_key_storage_fails_without_echoing_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v9_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute("INSERT INTO local_direct_files (file_path, agent_id) VALUES (NULL, 'private-fixture')")
            extractor = fixture_extractor(directory, FRAMES)
            with self.assertRaisesRegex(ImportFailure, "invalid file_path storage") as error:
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))
            self.assertNotIn("private-fixture", str(error.exception))


class V9PostgresTests(PostgresFixture):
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
        create_v9_snapshot(self.snapshot)
        self.extractor = fixture_extractor(directory.name, FRAMES)

    def apply_fixture(self):
        return import_into_postgres(self.snapshot, self.extractor, self.psql, os.environ.copy())

    def assert_empty(self):
        counts = ", ".join(f"(SELECT count(*) FROM agent2api.{name})" for name in TABLES)
        self.assertEqual(self.sql(f"SELECT {counts}"), ["|".join(["0"] * len(TABLES))])

    def test_import_preserves_exact_references_and_checkpoints_and_replays(self):
        report = {"scope": "postgres_schema_v9", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        self.assertEqual(
            self.sql(
                "SELECT encode(request_id,'hex'), encode(source_key,'hex'), encode(transcript_path,'hex'), "
                "step_index, ts, created_at FROM agent2api.local_direct_refs ORDER BY request_id"
            ),
            [
                f"{REQUEST.encode().hex()}|{SOURCE_KEY.encode().hex()}|{TRANSCRIPT_PATH.encode().hex()}|19|-5|77",
                f"{ORPHAN.encode().hex()}|6f74686572||-1|-5|0",
            ],
        )
        self.assertEqual(
            self.sql("SELECT encode(file_path,'hex'), mtime_ms, size_bytes, last_step_idx, updated_at "
                     "FROM agent2api.local_direct_files"),
            [f"{TRANSCRIPT_PATH.encode().hex()}|-14|73|-1|90"],
        )
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))
        self.sql("UPDATE agent2api.local_direct_refs SET device_name = 'changed'")
        with self.assertRaisesRegex(ImportFailure, "local-direct references differ"):
            self.apply_fixture()
        self.assertEqual(self.sql("SELECT count(*) FROM agent2api.local_direct_refs WHERE device_name = 'changed'"), ["2"])

    def test_checkpoint_verification_failure_rolls_back_all_fourteen_tables(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_checkpoint() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.last_step_idx := 7; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_checkpoint BEFORE INSERT ON agent2api.local_direct_files
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_checkpoint();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_checkpoint() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "local-direct file checkpoints differ"):
            self.apply_fixture()
        self.assert_empty()
        for sequence in ("logs_id_seq", "requests_row_id_seq", "checkin_records_row_id_seq"):
            with self.subTest(sequence=sequence):
                self.assertEqual(self.sql(f"SELECT last_value,is_called FROM agent2api.{sequence}"), ["1|f"])

    def test_v8_entry_point_requires_a_v8_target(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v8 schema"):
            import_v8(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty()
