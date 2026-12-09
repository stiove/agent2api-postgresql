import hashlib
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v16 import import_into_postgres as import_v16
from import_snapshot_v17 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from snapshot_audit import TABLE_POLICIES
from test_import_snapshot_v6 import fixture_extractor
from test_import_snapshot_v11 import fixture_frames
from test_import_snapshot_v15 import SCHEMA_DIR
from test_import_snapshot_v16 import COUNTS as V16_COUNTS
from test_import_snapshot_v16 import MIGRATIONS as V16_MIGRATIONS
from test_import_snapshot_v16 import TABLES as V16_TABLES
from test_import_snapshot_v16 import create_v16_snapshot


MIGRATIONS = (*V16_MIGRATIONS, "017_tool_images.sql")
TABLES = (*V16_TABLES, "tool_image_jobs", "tool_image_files")
COUNTS = dict(V16_COUNTS, tool_image_jobs=2, tool_image_files=2)
JOB, FILE, OWNER, REQUEST = "job\0一", "file\0二", "owner\0三", "request\0四"
RESULT, MIME = '{"status":"finished"}\0', "image/fixture\0"
PAYLOAD = bytes(range(256)) * 513


def create_v17_snapshot(snapshot):
    create_v16_snapshot(snapshot)
    with closing(sqlite3.connect(snapshot)) as db, db:
        db.execute("PRAGMA foreign_keys = ON")
        db.executescript((SCHEMA_DIR / "schema_tool_images.sql").read_text(encoding="utf-8"))
        db.executemany(
            """INSERT INTO tool_image_jobs (
                   id, owner, request_id, request_hash, operation, provider, model, account_id, state,
                   created_at, updated_at, deadline_at, expires_at, reserved_bytes, result, error
               ) VALUES (?, ?, ?, 'hash', 'generate', 'fixture', 'image-model', ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            [
                (JOB, OWNER, REQUEST, "removed-account", "finished", -20, 0, 120, 140, 10, RESULT, None),
                ("recent-job", "another-owner", REQUEST, "", "running", 300, 301, 400, 600, 80, None, ""),
            ],
        )
        db.executemany(
            "INSERT INTO tool_image_files VALUES (?, ?, ?, ?, ?, ?)",
            [(FILE, JOB, MIME, 4096, 2160, PAYLOAD), ("empty", "recent-job", "", 0, 0, b"")],
        )


class V17SourceTests(unittest.TestCase):
    def test_source_check_covers_every_reviewed_v45_table(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v17_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db:
                tables = {
                    name for (name,) in db.execute("SELECT name FROM main.sqlite_schema WHERE type = 'table'")
                    if not name.startswith("sqlite_")
                }
                self.assertEqual(tables, TABLE_POLICIES.keys())
            self.assertEqual(set(TABLES), TABLE_POLICIES.keys())
            counts = SnapshotCounts()
            extractor = fixture_extractor(directory, fixture_frames())
            self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
            self.assertEqual(len(counts.receipt()), len(TABLE_POLICIES))
            self.assertEqual(counts.receipt()[-2:], (2, 2))

    def test_source_rejects_file_with_no_job(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v17_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute("UPDATE tool_image_files SET job_id = 'private-fixture'")
            extractor = fixture_extractor(directory, fixture_frames())
            with self.assertRaisesRegex(ImportFailure, "image file without its job") as error:
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))
            self.assertNotIn("private-fixture", str(error.exception))

    def test_source_rejects_an_unreviewed_view_without_its_name(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v17_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute("CREATE VIEW private_fixture AS SELECT 1")
            extractor = fixture_extractor(directory, fixture_frames())
            with self.assertRaisesRegex(ImportFailure, "unreviewed table or view") as error:
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))
            self.assertNotIn("private_fixture", str(error.exception))


class V17PostgresTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema(*MIGRATIONS)

    def setUp(self):
        tables = ", ".join(f"agent2api.{name}" for name in TABLES)
        self.sql(f"TRUNCATE {tables} RESTART IDENTITY")
        self.sql("INSERT INTO agent2api.model_usage_recency_backfill VALUES (1, 0)")
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "synthetic.sqlite"
        create_v17_snapshot(self.snapshot)
        self.extractor = fixture_extractor(directory.name, fixture_frames())

    def apply_fixture(self):
        return import_into_postgres(self.snapshot, self.extractor, self.psql, os.environ.copy())

    def assert_empty_with_seed(self):
        empty_tables = [table for table in TABLES if table != "model_usage_recency_backfill"]
        counts = ", ".join(f"(SELECT count(*) FROM agent2api.{name})" for name in empty_tables)
        self.assertEqual(self.sql(f"SELECT {counts}"), ["|".join(["0"] * len(empty_tables))])
        self.assertEqual(
            self.sql("SELECT id, before_row_id FROM agent2api.model_usage_recency_backfill"), ["1|0"],
        )
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.task_job_runs_id_seq"), ["1|f"])

    def test_import_keeps_expired_jobs_reservations_and_exact_files(self):
        report = {"scope": "postgres_schema_v17", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        self.assertEqual(self.sql(
            "SELECT encode(id,'hex'), encode(owner,'hex'), encode(request_id,'hex'), "
            "created_at, updated_at, deadline_at, expires_at, reserved_bytes, "
            "result IS NULL, encode(result,'hex'), error IS NULL "
            "FROM agent2api.tool_image_jobs ORDER BY created_at",
        ), [
            f"{JOB.encode().hex()}|{OWNER.encode().hex()}|{REQUEST.encode().hex()}|-20|0|120|140|10|f|{RESULT.encode().hex()}|t",
            f"726563656e742d6a6f62|616e6f746865722d6f776e6572|{REQUEST.encode().hex()}|300|301|400|600|80|t||f",
        ])
        self.assertEqual(self.sql(
            "SELECT encode(id,'hex'), encode(job_id,'hex'), encode(mime,'hex'), width,height,octet_length(bytes), "
            "encode(sha256(bytes),'hex') FROM agent2api.tool_image_files ORDER BY octet_length(bytes)",
        ), [
            "656d707479|726563656e742d6a6f62||0|0|0|" + hashlib.sha256(b"").hexdigest(),
            f"{FILE.encode().hex()}|{JOB.encode().hex()}|{MIME.encode().hex()}|4096|2160|{len(PAYLOAD)}|"
            + hashlib.sha256(PAYLOAD).hexdigest(),
        ])
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))
        self.sql("DELETE FROM agent2api.tool_image_jobs WHERE expires_at < 500")
        self.assertEqual(self.sql("SELECT encode(id,'hex') FROM agent2api.tool_image_files"), ["656d707479"])
        with self.assertRaisesRegex(ImportFailure, "tool image jobs differ"):
            self.apply_fixture()

    def test_file_verification_failure_rolls_back_all_thirty_two_tables(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_image_file() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.bytes := ''::bytea; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_image_file BEFORE INSERT ON agent2api.tool_image_files
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_image_file();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_image_file() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "tool image files differ"):
            self.apply_fixture()
        self.assert_empty_with_seed()

    def test_v16_still_demands_a_v16_schema(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v16 schema"):
            import_v16(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty_with_seed()
