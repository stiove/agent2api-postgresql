import hashlib
import json
import os
import sqlite3
import subprocess
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_assistant_snapshot import AssistantCounts, import_into_postgres, script_chunks
from import_kv import ImportFailure, PSQL_OPTIONS
from postgres_fixture import PostgresFixture
from test_import_accounts_and_kv import FIXTURE_ENVELOPE, make_snapshot
from test_import_accounts_kv_and_logs import add_logs


def add_assistant(path, sessions, images):
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(
            """
            CREATE TABLE assistant_sessions (
                id TEXT PRIMARY KEY, title TEXT NOT NULL DEFAULT '', messages TEXT NOT NULL DEFAULT '[]',
                model TEXT, reasoning TEXT, created_at INTEGER NOT NULL DEFAULT 0,
                updated_at INTEGER NOT NULL DEFAULT 0, title_generated INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE assistant_images (
                id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES assistant_sessions(id) ON DELETE CASCADE,
                mime TEXT NOT NULL, bytes BLOB NOT NULL, created_at INTEGER NOT NULL
            );
            """
        )
        db.executemany("INSERT INTO assistant_sessions VALUES (?, ?, ?, ?, ?, ?, ?, ?)", sessions)
        db.executemany("INSERT INTO assistant_images VALUES (?, ?, ?, ?, ?)", images)


class AssistantSourceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "assistant-snapshot.sqlite"
        make_snapshot(self.snapshot, [])
        add_logs(self.snapshot, [])

    def test_orphan_image_is_rejected_before_connecting(self):
        add_assistant(self.snapshot, [], [("opaque-id", "TEST-SUPPRESSED-SESSION", "image/png", b"data", 0)])
        with self.assertRaisesRegex(ImportFailure, "image with no matching session") as error:
            list(script_chunks(self.snapshot, AssistantCounts(), check_source=True))
        self.assertNotIn("TEST-SUPPRESSED", str(error.exception))

    def test_null_containing_raw_messages_cannot_enter_postgresql_text(self):
        add_assistant(self.snapshot, [("session", "title", "TEST-SUPPRESSED\0", None, None, 0, 0, 0)], [])
        with self.assertRaisesRegex(ImportFailure, "invalid text fields") as error:
            list(script_chunks(self.snapshot, AssistantCounts(), check_source=True))
        self.assertNotIn("TEST-SUPPRESSED", str(error.exception))


class AssistantPostgresTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema("001_kv.sql", "002_accounts.sql", "003_logs.sql", "004_assistant.sql")

    def setUp(self):
        self.sql(
            "TRUNCATE agent2api.kv, agent2api.accounts, agent2api.logs, "
            "agent2api.assistant_sessions, agent2api.assistant_images RESTART IDENTITY"
        )
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot = Path(directory.name) / "assistant-snapshot.sqlite"
        make_snapshot(self.snapshot, [(35, "fixture", "fixture", 1, 1, 0, FIXTURE_ENVELOPE)])
        add_logs(self.snapshot, [(41, 0, "info", "fixture", "fixture event", None, 0)], counter="200")

    def apply_snapshot(self):
        return import_into_postgres(self.snapshot, self.psql, os.environ.copy())

    def test_preserves_session_bytes_raw_json_nullability_and_attachment(self):
        session = "assistant\0雪"
        title = "\0title\n"
        messages = " [ " + json.dumps({"value": "雪\0"}, ensure_ascii=False) + " ] \n"
        mime = "image/fixture\0"
        attachment = bytes(range(256)) * 300
        add_assistant(
            self.snapshot,
            [(session, title, messages, None, "", -4, 9, 1)],
            [("attachment", session, mime, attachment, 21)],
        )
        self.assertEqual(
            self.apply_snapshot(),
            {
                "scope": "accounts_kv_logs_and_assistant", "status": "imported",
                "kv_rows": 1, "account_rows": 1, "log_rows": 1,
                "assistant_session_rows": 1, "assistant_image_rows": 1,
            },
        )
        common = self.sql(
            "SELECT encode(id,'hex'), encode(title,'hex'), encode(convert_to(messages,'UTF8'),'hex'), "
            "model IS NULL, encode(reasoning,'hex'), created_at, updated_at, title_generated "
            "FROM agent2api.assistant_sessions"
        )
        self.assertEqual(
            common, [f"{session.encode().hex()}|{title.encode().hex()}|{messages.encode().hex()}|t||-4|9|t"],
        )
        self.assertEqual(
            self.sql(
                "SELECT id, encode(session_id,'hex'), encode(mime,'hex'), "
                "md5(bytes), octet_length(bytes), created_at FROM agent2api.assistant_images"
            ),
            [f"attachment|{session.encode().hex()}|{mime.encode().hex()}|"
             f"{hashlib.md5(attachment, usedforsecurity=False).hexdigest()}|{len(attachment)}|21"],
        )
        self.assertEqual(self.apply_snapshot()["status"], "already_identical")
        self.sql("DELETE FROM agent2api.assistant_sessions")
        self.assertEqual(self.sql("SELECT count(*) FROM agent2api.assistant_images"), ["0"])

    def test_altered_attachment_rolls_back_all_rows_and_identities(self):
        add_assistant(
            self.snapshot,
            [("session", "", "[]", "", None, 0, 0, 0)],
            [("image", "session", "image/png", b"original attachment", 1)],
        )
        self.sql(
            """
            CREATE FUNCTION agent2api.fixture_mutate_image() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN NEW.bytes := 'changed'; RETURN NEW; END $$;
            CREATE TRIGGER fixture_image_mutation BEFORE INSERT ON agent2api.assistant_images
            FOR EACH ROW EXECUTE FUNCTION agent2api.fixture_mutate_image()
            """
        )
        try:
            with self.assertRaisesRegex(ImportFailure, "assistant images differ from the source"):
                self.apply_snapshot()
            counts = self.sql(
                "SELECT (SELECT count(*) FROM agent2api.kv), (SELECT count(*) FROM agent2api.accounts), "
                "(SELECT count(*) FROM agent2api.logs), (SELECT count(*) FROM agent2api.assistant_sessions), "
                "(SELECT count(*) FROM agent2api.assistant_images)"
            )
            self.assertEqual(counts, ["0|0|0|0|0"])
            self.assertEqual(self.sql("SELECT last_value, is_called FROM agent2api.logs_id_seq"), ["1|f"])
        finally:
            self.sql("DROP TRIGGER fixture_image_mutation ON agent2api.assistant_images")
            self.sql("DROP FUNCTION agent2api.fixture_mutate_image()")

    def test_dump_restores_verified_rows_and_identity_watermarks(self):
        add_assistant(
            self.snapshot,
            [("restore-session", "Fixture", "[]", None, None, 0, 0, 0)],
            [("restore-image", "restore-session", "image/png", bytes(range(256)), 1)],
        )
        self.assertEqual(self.apply_snapshot()["status"], "imported")
        secondary = "agent2api_assistant_restore_fixture"
        admin = ["docker", "exec", self.container]
        subprocess.run(
            admin + ["createdb", "-U", "postgres", "--owner=agent2api_fixture", secondary],
            check=True, capture_output=True, timeout=25,
        )
        self.addCleanup(
            subprocess.run,
            admin + ["dropdb", "-U", "postgres", secondary],
            check=True, capture_output=True, timeout=25,
        )
        connection = ["-h", "127.0.0.1", "-U", "agent2api_fixture"]
        client = self.psql[:self.psql.index("psql")]
        archive = subprocess.run(
            client + ["pg_dump", *connection, "-Fc", "-n", "agent2api", "agent2api_fixture"],
            check=True, capture_output=True, timeout=25,
        ).stdout
        subprocess.run(
            client + ["pg_restore", *connection, "-d", secondary, "--single-transaction", "--no-owner"],
            input=archive, check=True, capture_output=True, timeout=25,
        )
        restored_psql = [*self.psql[:-1], secondary]
        restored = import_into_postgres(self.snapshot, restored_psql, os.environ.copy())
        self.assertEqual(restored["status"], "already_identical")
        sequences = ["logs_id_seq", "accounts_storage_order_seq", "account_revision"]
        for sequence in sequences:
            with self.subTest(sequence=sequence):
                query = f"SELECT last_value, is_called FROM agent2api.{sequence}"
                restored_state = subprocess.run(
                    restored_psql + PSQL_OPTIONS + ["-c", query],
                    check=True, capture_output=True, timeout=25,
                ).stdout.decode("utf-8").splitlines()
                self.assertEqual(restored_state, self.sql(query))


if __name__ == "__main__":
    unittest.main()
