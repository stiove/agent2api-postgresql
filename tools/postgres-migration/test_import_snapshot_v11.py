import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import ImportFailure
from import_snapshot_v10 import import_into_postgres as import_v10
from import_snapshot_v11 import SnapshotCounts, import_into_postgres, script_chunks
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import FRAMES, fixture_extractor
from test_import_snapshot_v6_acceptance import seed_requests
from test_import_snapshot_v10 import COUNTS as V10_COUNTS
from test_import_snapshot_v10 import MIGRATIONS as V10_MIGRATIONS
from test_import_snapshot_v10 import TABLES as V10_TABLES
from test_import_snapshot_v10 import create_v10_snapshot


MIGRATIONS = (*V10_MIGRATIONS, "011_model_recency.sql")
TABLES = (*V10_TABLES, "model_usage_recency", "model_usage_recency_backfill")
COUNTS = dict(V10_COUNTS, recency={"models": 3, "cursors": 1})
SOURCE_DDL = (
    Path(__file__).resolve().parents[2]
    / "desktop-tauri/src-tauri/server/src/server/db/schema_model_recency.sql"
)
RECENT_MODEL = "trigger-eligible"
EXPECTED_RECENCY = (("Model\0雪", -4), ("Other", 63), ("only-archived", 512))
TRIGGER_STATES = (
    "SELECT tgname, tgenabled FROM pg_catalog.pg_trigger "
    "WHERE tgrelid = 'agent2api.requests'::regclass "
    "AND tgname IN ('requests_model_recency_insert', 'requests_model_recency_update') ORDER BY tgname"
)
ENABLED_TRIGGER_STATES = ["requests_model_recency_insert|O", "requests_model_recency_update|O"]


def create_v11_snapshot(snapshot):
    create_v10_snapshot(snapshot)
    seed_requests(snapshot)
    with closing(sqlite3.connect(snapshot)) as db, db:
        # A request predates the SQLite recency migration and still awaits
        # backfill. The import must preserve this interval of source history.
        db.execute(
            "UPDATE requests SET model = ?, ts = 250, provider = 'fixture' WHERE row_id = 7",
            (RECENT_MODEL,),
        )
        db.executescript(SOURCE_DDL.read_text(encoding="utf-8"))
        db.executemany("INSERT INTO model_usage_recency VALUES (?, ?)", EXPECTED_RECENCY)


def fixture_frames():
    frames = list(FRAMES)
    _, row_id, projection = frames[2]
    entry = dict(json.loads(projection["entry"]), model=RECENT_MODEL, ts=250)
    frames[2] = [
        "request", row_id,
        dict(projection, model=list(RECENT_MODEL.encode()), ts=250, is_test=False, entry=json.dumps(entry)),
    ]
    return frames


class V11SourceTests(unittest.TestCase):
    def test_source_check_counts_all_seventeen_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v11_snapshot(snapshot)
            counts = SnapshotCounts()
            extractor = fixture_extractor(directory, fixture_frames())
            self.assertEqual(list(script_chunks(snapshot, extractor, counts, True)), [])
            self.assertEqual(counts.receipt(), (1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 2, 2, 1, 3, 3, 1))

    def test_rejects_corrupt_cursor_without_showing_payload(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "synthetic.sqlite"
            create_v11_snapshot(snapshot)
            with closing(sqlite3.connect(snapshot)) as db, db:
                db.execute("UPDATE model_usage_recency_backfill SET before_row_id = 'private-fixture'")
            extractor = fixture_extractor(directory, fixture_frames())
            with self.assertRaisesRegex(ImportFailure, "invalid ID or row ID storage") as error:
                list(script_chunks(snapshot, extractor, SnapshotCounts(), True))
            self.assertNotIn("private-fixture", str(error.exception))


class V11PostgresTests(PostgresFixture):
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
        create_v11_snapshot(self.snapshot)
        self.extractor = fixture_extractor(directory.name, fixture_frames())

    def apply_fixture(self):
        return import_into_postgres(self.snapshot, self.extractor, self.psql, os.environ.copy())

    def assert_empty_with_seed(self):
        counts = ", ".join(f"(SELECT count(*) FROM agent2api.{name})" for name in TABLES[:-1])
        self.assertEqual(self.sql(f"SELECT {counts}"), ["|".join(["0"] * (len(TABLES) - 1))])
        self.assertEqual(
            self.sql("SELECT id, before_row_id FROM agent2api.model_usage_recency_backfill"), ["1|0"],
        )
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.requests_row_id_seq"), ["1|f"])

    def test_keeps_source_recency_and_cursor_then_resumes_live_triggers(self):
        report = {"scope": "postgres_schema_v11", "status": "imported", "rows": COUNTS}
        self.assertEqual(self.apply_fixture(), report)
        self.assertEqual(self.sql(
            "SELECT encode(model, 'hex'), last_used_at FROM agent2api.model_usage_recency ORDER BY model",
        ), [f"{model.encode().hex()}|{at}" for model, at in EXPECTED_RECENCY])
        self.assertEqual(
            self.sql("SELECT id, before_row_id FROM agent2api.model_usage_recency_backfill"), ["1|7"],
        )
        self.assertEqual(self.apply_fixture(), dict(report, status="already_identical"))
        self.assertEqual(self.sql(TRIGGER_STATES), ENABLED_TRIGGER_STATES)
        self.sql("UPDATE agent2api.requests SET ts = 300 WHERE row_id = 7")
        self.assertEqual(self.sql(
            "SELECT last_used_at FROM agent2api.model_usage_recency WHERE model = 'trigger-eligible'::bytea",
        ), ["300"])

    def test_verification_failure_restores_bootstrap_cursor_and_trigger_states(self):
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_recency() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.last_used_at := NEW.last_used_at + 1; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_recency BEFORE INSERT ON agent2api.model_usage_recency
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_recency();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_recency() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "model recency differs"):
            self.apply_fixture()
        self.assert_empty_with_seed()
        self.assertEqual(self.sql(TRIGGER_STATES), ENABLED_TRIGGER_STATES)

    def test_fails_without_changing_a_previously_disabled_trigger(self):
        target = "agent2api.requests"
        trigger = "requests_model_recency_insert"
        self.sql(f"ALTER TABLE {target} DISABLE TRIGGER {trigger}")
        self.addCleanup(self.sql, f"ALTER TABLE {target} ENABLE TRIGGER {trigger}")
        with self.assertRaisesRegex(ImportFailure, "model recency triggers are missing or disabled"):
            self.apply_fixture()
        self.assert_empty_with_seed()
        self.assertEqual(self.sql(TRIGGER_STATES), ["requests_model_recency_insert|D", ENABLED_TRIGGER_STATES[1]])

    def test_v10_still_demands_a_v10_schema(self):
        with self.assertRaisesRegex(ImportFailure, "target must use the initialized v10 schema"):
            import_v10(self.snapshot, self.extractor, self.psql, os.environ.copy())
        self.assert_empty_with_seed()
