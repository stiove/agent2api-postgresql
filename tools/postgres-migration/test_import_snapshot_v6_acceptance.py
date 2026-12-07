"""Verify the real v45 extractor, PostgreSQL v6 import, and archive restore."""

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from import_kv import PSQL_OPTIONS
from import_snapshot_v6 import import_into_postgres
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6 import create_combined_snapshot


EXTRACTOR_BIN = "AGENT2API_TEST_OFFLINE_STATS_BIN"
EXTRACTOR_VOLUME = "AGENT2API_TEST_OFFLINE_STATS_DOCKER_VOLUME"
REQUEST_ID = "duplicate\0雪"
REQUEST_MODEL = "example\0模型"
SEQUENCES = {
    "account_revision": "1|t",
    "accounts_storage_order_seq": "22|f",
    "logs_id_seq": "17|f",
    "requests_row_id_seq": "42|f",
    "debug_traffic_row_id_seq": "10|f",
    "request_raw_row_id_seq": "14|f",
}


def seed_requests(path):
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(
            """
            CREATE TABLE requests (
                row_id INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL DEFAULT '', ts INTEGER NOT NULL, model TEXT NOT NULL,
                account_id TEXT NOT NULL DEFAULT '', account_name TEXT NOT NULL DEFAULT '',
                status INTEGER NOT NULL DEFAULT 0, duration_ms INTEGER NOT NULL DEFAULT 0,
                first_response_ms INTEGER, attempts INTEGER NOT NULL DEFAULT 1, error TEXT,
                prompt_tokens INTEGER NOT NULL DEFAULT 0, completion_tokens INTEGER NOT NULL DEFAULT 0,
                total_tokens INTEGER NOT NULL DEFAULT 0, cache_read_tokens INTEGER NOT NULL DEFAULT 0,
                provider TEXT NOT NULL DEFAULT '', client_model TEXT NOT NULL DEFAULT '',
                upstream_model TEXT NOT NULL DEFAULT '', attempt_details TEXT NOT NULL DEFAULT '[]',
                sensitive_hits TEXT NOT NULL DEFAULT '[]', client_reasoning TEXT NOT NULL DEFAULT '',
                upstream_reasoning TEXT NOT NULL DEFAULT '', phase TEXT NOT NULL DEFAULT '',
                phase_started_at INTEGER, is_test INTEGER NOT NULL DEFAULT 0, route TEXT,
                client TEXT NOT NULL DEFAULT '', api_key_id TEXT NOT NULL DEFAULT '',
                api_key_name TEXT NOT NULL DEFAULT '', api_key_source TEXT NOT NULL DEFAULT '',
                credit REAL, client_evidence TEXT NOT NULL DEFAULT '{}',
                cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
                cache_creation_1h_tokens INTEGER NOT NULL DEFAULT 0, cost_usd REAL,
                privacy_hits TEXT NOT NULL DEFAULT '[]', origin TEXT NOT NULL DEFAULT 'gateway',
                client_protocol TEXT NOT NULL DEFAULT '', upstream_protocol TEXT NOT NULL DEFAULT '',
                is_stream INTEGER, reasoning_tokens INTEGER NOT NULL DEFAULT 0,
                decode_tokens INTEGER, decode_ms INTEGER, decode_status TEXT NOT NULL DEFAULT ''
            );
            CREATE TABLE request_daily (
                date TEXT PRIMARY KEY, requests INTEGER NOT NULL DEFAULT 0,
                successful INTEGER NOT NULL DEFAULT 0, tokens INTEGER NOT NULL DEFAULT 0,
                cache_hit_tokens INTEGER NOT NULL DEFAULT 0, cache_input_tokens INTEGER NOT NULL DEFAULT 0,
                model_tokens TEXT NOT NULL DEFAULT '[]', provider_stats TEXT NOT NULL DEFAULT '[]',
                account_stats TEXT NOT NULL DEFAULT '[]', client_stats TEXT NOT NULL DEFAULT '[]',
                api_key_stats TEXT NOT NULL DEFAULT '[]', source_stats_version INTEGER NOT NULL DEFAULT 0,
                cost_usd REAL NOT NULL DEFAULT 0.0, unpriced_requests INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        db.execute(
            """INSERT INTO requests (
                   row_id, id, ts, model, status, duration_ms, first_response_ms,
                   attempts, provider, route, is_test, total_tokens, credit, privacy_hits
               ) VALUES (-2, ?, -5, ?, 200, 30, 2, 2, 'fixture', ?, -1, 13, 0.25, '[3]')""",
            (REQUEST_ID, REQUEST_MODEL, r'{"trace":"one\u0000two"}'),
        )
        db.execute(
            """INSERT INTO requests (row_id, id, ts, model, status, is_stream, error, route)
               VALUES (7, ?, -5, 'fallback', 429, 0, '', 'invalid')""",
            (REQUEST_ID,),
        )
        db.executescript(
            """
            INSERT INTO requests (row_id, ts, model) VALUES (41, 0, 'expired');
            DELETE FROM requests WHERE row_id = 41;
            INSERT INTO request_daily (
                date, requests, successful, tokens, cache_hit_tokens, cache_input_tokens,
                model_tokens, source_stats_version, cost_usd, unpriced_requests
            ) VALUES ('2000-01-02', 900, 800, 7000, 10, 40,
                      '[{"model":"history","tokens":6000}]', 3, 12.75, 40);
            UPDATE accounts SET rowid = 21 WHERE id = 'fixture';
            """
        )


def real_extractor(snapshot):
    if binary := os.environ.get(EXTRACTOR_BIN):
        return [str(Path(binary).resolve(strict=True))]
    volume = os.environ[EXTRACTOR_VOLUME]
    return [
        shutil.which("docker"), "run", "--rm", "--pull", "never", "--network", "none",
        "--mount", f"type=volume,source={volume},target=/target,readonly",
        "--mount", f"type=bind,source={snapshot.resolve()},target=/source.db,readonly",
        "rust:1-bookworm", "sh", "-c",
        'exec /target/debug/agent2api-server "$1" /source.db', "offline-extractor",
    ]


@unittest.skipUnless(
    os.environ.get(EXTRACTOR_BIN) or os.environ.get(EXTRACTOR_VOLUME),
    "Set an explicit native binary path or Docker target volume for the real extractor",
)
class RealExtractorRestoreTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema(
            "001_kv.sql", "002_accounts.sql", "003_logs.sql", "004_assistant.sql",
            "005_request_stats.sql", "006_traffic.sql",
        )

    def test_real_v45_snapshot_restores_all_nine_tables_and_six_sequences(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        snapshot = Path(directory.name) / "synthetic-request-stats.sqlite"
        create_combined_snapshot(snapshot)
        seed_requests(snapshot)
        snapshot_digest = hashlib.sha256(snapshot.read_bytes()).digest()
        extractor = real_extractor(snapshot)

        imported = import_into_postgres(snapshot, extractor, self.psql, os.environ.copy())
        self.assertEqual(imported["status"], "imported")
        self.assertEqual(imported["rows"], {
            "kv": 1, "accounts": 1, "logs": 1, "assistant_sessions": 1, "assistant_images": 1,
            "stats": {"requests": 2, "request_daily": 1}, "traffic": {"debug_traffic": 1, "request_raw": 1},
        })
        self.assertEqual(self.sql(
            "SELECT row_id, encode(id,'hex'), encode(model,'hex'), status, has_error, is_test, is_stream, had_retry "
            "FROM agent2api.requests ORDER BY row_id"
        ), [
            f"-2|{REQUEST_ID.encode().hex()}|{REQUEST_MODEL.encode().hex()}|200|f|t|t|t",
            f"7|{REQUEST_ID.encode().hex()}|66616c6c6261636b|429|t|f|f|f",
        ])
        first, second = map(json.loads, self.sql("SELECT entry FROM agent2api.requests ORDER BY row_id"))
        self.assertEqual(first["route"], {"trace": "one\0two"})
        self.assertEqual(first["totalTokens"], 13)
        self.assertEqual(first["credit"], 0.25)
        self.assertIsNone(second["route"])
        self.assertEqual(second["error"], "")
        day = json.loads(self.sql("SELECT entry FROM agent2api.request_daily")[0])
        self.assertEqual(
            (day["date"], day["requests"], day["successful"], day["tokens"], day["sourceStatsVersion"],
             day["costUsd"], day["unpricedRequests"]),
            ("2000-01-02", 900, 800, 7000, 3, 12.75, 40),
        )
        self.assertEqual(day["modelTokens"][0]["tokens"], 6000)

        restored_psql = self.restore_fresh_db()
        restored = import_into_postgres(snapshot, extractor, restored_psql, os.environ.copy())
        self.assertEqual(restored, dict(imported, status="already_identical"))
        for sequence, expected in SEQUENCES.items():
            with self.subTest(sequence=sequence):
                query = f"SELECT last_value, is_called FROM agent2api.{sequence}"
                self.assertEqual(self.sql(query), [expected])
                self.assertEqual(self.run_client(restored_psql + PSQL_OPTIONS + ["-c", query]).strip().decode(), expected)
        self.assertEqual(hashlib.sha256(snapshot.read_bytes()).digest(), snapshot_digest)

    def run_client(self, command, data=None):
        result = subprocess.run(command, input=data, capture_output=True, timeout=25)
        self.assertEqual(result.returncode, 0, "Synthetic PostgreSQL archive command failed")
        return result.stdout

    def restore_fresh_db(self):
        database = "agent2api_v6_restore_fixture"
        admin = ["docker", "exec", self.container]
        self.run_client(admin + ["createdb", "-U", "postgres", "--owner=agent2api_fixture", database])
        self.addCleanup(self.run_client, admin + ["dropdb", "-U", "postgres", database])
        client = self.psql[:self.psql.index("psql")]
        connection = ["-h", "127.0.0.1", "-U", "agent2api_fixture"]
        archive = self.run_client(
            client + ["pg_dump", *connection, "-Fc", "-n", "agent2api", "agent2api_fixture"]
        )
        self.run_client(
            client + ["pg_restore", *connection, "-d", database, "--single-transaction", "--no-owner"],
            archive,
        )
        return [*self.psql[:-1], database]
