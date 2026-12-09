"""Access only a PostgreSQL container created by the repository test harness."""

import os
import re
import subprocess
import unittest
from pathlib import Path

from import_kv import PSQL_OPTIONS


MIGRATIONS = (
    Path(__file__).resolve().parents[2]
    / "desktop-tauri/src-tauri/server/src/server/db/postgres/migrations"
)


@unittest.skipUnless(os.environ.get("AGENT2API_TEST_POSTGRES_CONTAINER"), "Run with the disposable PostgreSQL harness")
class PostgresFixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        container = os.environ["AGENT2API_TEST_POSTGRES_CONTAINER"]
        if not re.fullmatch(r"[a-f0-9]{64}", container):
            raise RuntimeError("Invalid disposable PostgreSQL fixture ID")
        inspected = subprocess.run(
            [
                "docker", "inspect", "--format",
                '{{index .Config.Labels "com.docker.compose.project"}}', container,
            ],
            check=True, capture_output=True, text=True, timeout=20,
        )
        if not re.fullmatch(r"agent2api-pg-test-[a-f0-9]{12}", inspected.stdout.strip()):
            raise RuntimeError("Repository harness must create the PostgreSQL fixture")
        cls.container = container
        cls.psql = [
            "docker", "exec", "-i", "-e", "PGPASSWORD=fixture-app-only", "-e", "PGCLIENTENCODING=UTF8",
            container, "psql", "-h", "127.0.0.1", "-U", "agent2api_fixture", "-d", "agent2api_fixture",
        ]
        if cls.sql("SELECT current_database(), current_user") != ["agent2api_fixture|agent2api_fixture"]:
            raise RuntimeError("Synthetic PostgreSQL database or role mismatch")

    @classmethod
    def initialize_schema(cls, *migration_files):
        cls.sql("CREATE SCHEMA agent2api")
        cls.addClassCleanup(cls.sql, "DROP SCHEMA agent2api CASCADE")
        cls.sql("CREATE TABLE agent2api.schema_migrations (version bigint PRIMARY KEY)")
        for version, migration in enumerate(migration_files, 1):
            cls.sql((MIGRATIONS / migration).read_text(encoding="utf-8"))
            cls.sql(f"INSERT INTO agent2api.schema_migrations (version) VALUES ({version})")

    @classmethod
    def sql(cls, statement):
        result = subprocess.run(
            cls.psql + PSQL_OPTIONS + ["-c", statement], capture_output=True, timeout=25,
        )
        if result.returncode:
            raise RuntimeError("Synthetic PostgreSQL fixture SQL failed")
        return result.stdout.decode("utf-8").splitlines()
