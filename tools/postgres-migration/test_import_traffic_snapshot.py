import hashlib
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_accounts_kv_and_logs import RowCounts, core_chunks, finalize, stream_transaction, verify_receipt
from import_kv import ImportFailure, read_v45_snapshot
from import_traffic_snapshot import TrafficCounts, traffic_chunks
from postgres_fixture import PostgresFixture
from test_import_accounts_and_kv import make_snapshot
from test_import_accounts_kv_and_logs import add_logs


def create_snapshot(path):
    make_snapshot(path, [])
    add_logs(path, [])
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(
            """
            CREATE TABLE debug_traffic (
                id TEXT PRIMARY KEY, ts INTEGER NOT NULL, url TEXT NOT NULL DEFAULT '',
                provider TEXT NOT NULL DEFAULT '', request_headers TEXT NOT NULL DEFAULT '{}',
                request_body TEXT NOT NULL DEFAULT '', status INTEGER, response_headers TEXT,
                response_body TEXT, truncated INTEGER NOT NULL DEFAULT 0,
                size INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE request_raw (
                id TEXT PRIMARY KEY, ts INTEGER NOT NULL, request_body TEXT NOT NULL DEFAULT '',
                response_body TEXT NOT NULL DEFAULT '', size INTEGER NOT NULL DEFAULT 0
            );
            ALTER TABLE request_raw ADD COLUMN truncated INTEGER NOT NULL DEFAULT 0;
            """
        )


class TrafficSourceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "traffic-snapshot.sqlite"
        create_snapshot(self.snapshot)

    def check_source(self):
        counts = TrafficCounts()
        with read_v45_snapshot(self.snapshot) as db:
            self.assertEqual(list(traffic_chunks(db, counts, check_source=True)), [])
        return counts

    def test_empty_snapshot(self):
        self.assertEqual(self.check_source(), TrafficCounts())

    def test_invalid_storage_type_has_redacted_diagnostic(self):
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.execute(
                "INSERT INTO request_raw (id, ts, request_body) VALUES (?, 1, ?)",
                ("private-fixture", b"SECRET_PLACEHOLDER"),
            )
        with self.assertRaisesRegex(ImportFailure, "invalid request_body storage type") as error:
            self.check_source()
        self.assertNotIn("SECRET_PLACEHOLDER", str(error.exception))
        self.assertNotIn("private-fixture", str(error.exception))

    def test_identity_exhaustion(self):
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.execute(
                "INSERT INTO request_raw (rowid, id, ts) VALUES (9223372036854775807, 'fixture', 0)"
            )
        with self.assertRaisesRegex(ImportFailure, "request_raw identity is exhausted"):
            self.check_source()

    def test_source_traffic_has_no_persisted_sequence(self):
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.executescript(
                """
                CREATE TABLE another_table (id INTEGER PRIMARY KEY AUTOINCREMENT);
                INSERT INTO sqlite_sequence (name, seq) VALUES ('debug_traffic', 23);
                """
            )
        with self.assertRaisesRegex(ImportFailure, "debug_traffic has an unexpected SQLite sequence"):
            self.check_source()


class TrafficPostgresTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema(
            "001_kv.sql", "002_accounts.sql", "003_logs.sql", "004_assistant.sql",
            "005_request_stats.sql", "006_traffic.sql",
        )

    def setUp(self):
        self.sql(
            "TRUNCATE agent2api.kv, agent2api.accounts, agent2api.logs, "
            "agent2api.debug_traffic, agent2api.request_raw RESTART IDENTITY"
        )
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "traffic-snapshot.sqlite"
        create_snapshot(self.snapshot)

    def apply_fixture(self):
        rows = RowCounts()
        traffic = TrafficCounts()

        def chunks():
            with read_v45_snapshot(self.snapshot) as db:
                next_log = yield from core_chunks(db, rows, False, 6)
                extension = yield from traffic_chunks(db, traffic, False)
            yield finalize(next_log, extension)

        output = stream_transaction(chunks(), self.psql, os.environ.copy(), 6)
        return verify_receipt(output, (rows.kv, rows.accounts, rows.logs, traffic.debug_traffic, traffic.request_raw))

    def test_stages_exact_bytes_nulls_orphans_tie_order_and_identity(self):
        identity = "record\0雪"
        body = "".join(chr(number) for number in range(256)) * 300
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.executemany(
                """INSERT INTO debug_traffic
                       (rowid, id, ts, url, provider, request_headers, request_body, status,
                        response_headers, response_body, truncated, size)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                [
                    (-2, identity, -5, "url\0", "雪", ' { "a" : 1 } ', "\0", 70000, None, "", -3, -77),
                    (7, "fixture2", -5, "", "", "", "{}", None, "", None, 0, 12),
                ],
            )
            db.execute(
                "INSERT INTO request_raw (rowid, id, ts, request_body, response_body, size, truncated) "
                "VALUES (43, 'orphaned-fixture', -5, ?, '', 999, 4)",
                (body,),
            )
        self.assertEqual(self.apply_fixture(), "imported")
        self.assertEqual(
            self.sql(
                "SELECT row_id, encode(id,'hex'), ts, encode(url,'hex'), encode(provider,'hex'), "
                "encode(request_headers,'hex'), encode(request_body,'hex'), coalesce(status::text,'null'), "
                "response_headers IS NULL, response_body IS NULL, truncated, size "
                "FROM agent2api.debug_traffic ORDER BY ts DESC, row_id DESC"
            ),
            [
                "7|6669787475726532|-5||||7b7d|null|f|t|f|12",
                f"-2|{identity.encode().hex()}|-5|75726c00|e99baa|207b20226122203a2031207d20|00|70000|t|f|t|-77",
            ],
        )
        digest = hashlib.md5(body.encode(), usedforsecurity=False).hexdigest()
        self.assertEqual(
            self.sql(
                "SELECT row_id, encode(id,'escape'), md5(request_body), octet_length(response_body), size, truncated "
                "FROM agent2api.request_raw"
            ),
            [f"43|orphaned-fixture|{digest}|0|999|t"],
        )
        self.assertEqual(self.apply_fixture(), "already_identical")
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.debug_traffic_row_id_seq"), ["8|f"])
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.request_raw_row_id_seq"), ["44|f"])
        self.assertEqual(
            self.sql("INSERT INTO agent2api.request_raw (id, ts) VALUES ('next', 1) RETURNING row_id"),
            ["44"],
        )
        with self.assertRaisesRegex(ImportFailure, "downstream request bodies differ"):
            self.apply_fixture()
        self.assertEqual(self.sql("SELECT count(*) FROM agent2api.request_raw"), ["2"])
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.request_raw_row_id_seq"), ["44|t"])

    def test_parity_failure_rolls_back_rows_and_sequence_restarts(self):
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.execute("INSERT INTO debug_traffic (rowid, id, ts) VALUES (10, 'fixture', 1)")
            db.execute("INSERT INTO request_raw (rowid, id, ts) VALUES (99, 'fixture', 1)")
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_traffic() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.size := 55; RETURN NEW; END $$;
            CREATE TRIGGER fixture_mutate_traffic BEFORE INSERT ON agent2api.request_raw
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_traffic();
            """
        )
        self.addCleanup(self.sql, "DROP FUNCTION agent2api.fixture_mutate_traffic() CASCADE")
        with self.assertRaisesRegex(ImportFailure, "downstream request bodies differ"):
            self.apply_fixture()
        self.assertEqual(
            self.sql(
                "SELECT (SELECT count(*) FROM agent2api.kv), "
                "(SELECT count(*) FROM agent2api.debug_traffic), (SELECT count(*) FROM agent2api.request_raw)"
            ),
            ["0|0|0"],
        )
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.debug_traffic_row_id_seq"), ["1|f"])
        self.assertEqual(self.sql("SELECT last_value,is_called FROM agent2api.request_raw_row_id_seq"), ["1|f"])
