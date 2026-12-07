"""Run a smoke check and an optional test command against a disposable PostgreSQL."""

import argparse
import os
from pathlib import Path
import socket
import subprocess
import sys
import uuid


FIXTURE_DIR = Path(__file__).resolve().parent
DATABASE = "agent2api_fixture"
APP_PASSWORD = "fixture-app-only"
TEST_URL_ENV = "AGENT2API_TEST_POSTGRES_URL"
CONTAINER_ENV = "AGENT2API_TEST_POSTGRES_CONTAINER"
CONTAINER_URL_ENV = "AGENT2API_TEST_POSTGRES_CONTAINER_URL"


def compose_command(container_only):
    project = f"agent2api-pg-test-{uuid.uuid4().hex[:12]}"
    compose = [
        "docker", "compose", "--project-name", project,
        "--project-directory", str(FIXTURE_DIR),
        "--file", str(FIXTURE_DIR / "compose.yaml"),
    ]
    if not container_only:
        compose += ["--file", str(FIXTURE_DIR / "compose.host.yaml")]
    return compose


def psql(compose, password, sql):
    return subprocess.run(
        compose + [
            "exec", "-T", "-e", f"PGPASSWORD={password}", "postgres",
            "psql", "-X", "-h", "127.0.0.1", "-U", DATABASE, "-d", DATABASE,
            "-v", "ON_ERROR_STOP=1", "-Atq", "-c", sql,
        ],
        cwd=FIXTURE_DIR, capture_output=True, text=True, timeout=20,
    )


def smoke(compose):
    query = "SELECT current_database(), current_user, rolsuper FROM pg_roles WHERE rolname = current_user"
    identity = psql(compose, APP_PASSWORD, query)
    if identity.returncode != 0 or identity.stdout.strip() != f"{DATABASE}|{DATABASE}|f":
        raise RuntimeError(f"Fixture app identity check failed: {identity.stderr.strip()}")
    bad_login = psql(compose, "invalid-fixture-password", query)
    if bad_login.returncode == 0:
        raise RuntimeError("PostgreSQL accepted an invalid password over TCP")
    transaction = psql(compose, APP_PASSWORD, """
        BEGIN;
        CREATE TEMP TABLE smoke_fixture (value text NOT NULL);
        INSERT INTO smoke_fixture VALUES ('transaction-ok');
        SELECT value FROM smoke_fixture;
        ROLLBACK;
        SELECT to_regclass('pg_temp.smoke_fixture') IS NULL;
    """)
    if transaction.returncode != 0 or transaction.stdout.splitlines() != ["transaction-ok", "t"]:
        raise RuntimeError(f"Fixture transaction check failed: {transaction.stderr.strip()}")
    print("PostgreSQL fixture passed TCP authentication, role and transaction checks.", flush=True)


def database_url(address):
    return f"postgresql://{DATABASE}:{APP_PASSWORD}@{address}/{DATABASE}"


def run(command, container_only):
    compose = compose_command(container_only)
    status = 1
    try:
        subprocess.run(
            compose + ["up", "-d", "--wait", "--wait-timeout", "60"],
            cwd=FIXTURE_DIR, check=True, timeout=180,
        )
        binding = None
        if not container_only:
            binding = subprocess.check_output(
                compose + ["port", "postgres", "5432"], cwd=FIXTURE_DIR, text=True, timeout=15,
            ).strip()
            host, _, port = binding.rpartition(":")
            if host != "127.0.0.1" or not port.isdecimal():
                raise RuntimeError(f"Unexpected PostgreSQL port binding: {binding!r}")
            socket.create_connection((host, int(port)), timeout=10).close()
        smoke(compose)
        if command:
            test_env = os.environ.copy()
            container_id = subprocess.check_output(
                compose + ["ps", "-q", "postgres"], cwd=FIXTURE_DIR, text=True, timeout=15,
            ).strip()
            if len(container_id) != 64 or not all(char in "0123456789abcdef" for char in container_id):
                raise RuntimeError("Could not identify the PostgreSQL fixture container")
            test_env[CONTAINER_ENV] = container_id
            test_env[CONTAINER_URL_ENV] = database_url("127.0.0.1:5432")
            test_env.pop(TEST_URL_ENV, None)
            if binding:
                test_env[TEST_URL_ENV] = database_url(binding)
            status = subprocess.run(command, env=test_env).returncode
        else:
            status = 0
    finally:
        cleanup = subprocess.run(
            compose + ["down", "--volumes"], cwd=FIXTURE_DIR, timeout=60,
        )
        if cleanup.returncode != 0:
            print(f"Could not clean up disposable Compose project {compose[3]}", file=sys.stderr)
            status = status or cleanup.returncode
    return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--container-only", action="store_true", help="start PostgreSQL without publishing a host port")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="optional test command, after --")
    args = parser.parse_args()
    command = args.command
    if command[:1] == ["--"]:
        command = command[1:]
    try:
        return run(command, args.container_only)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"PostgreSQL fixture failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
