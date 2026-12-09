"""Download an encrypted PostgreSQL panel backup and restore it with the Docker CLI."""

import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import uuid

from gateway_postgres_smoke import (
    APP_PASSWORD, BINARY_MOUNT, CACHED_BINARY, GATEWAY_BINARY, ROLE, SQLITE_ARTIFACTS,
    UPSTREAM_KEY, docker, fixture_account, postgres_client, postgres_value,
    registered_gateway, require_check, start_postgres, track_container,
)


TARGET = "archive_restore_fixture"
RESTORE_HOME = "/tmp/archive-restore-fixture"
LOG_ID = 90000
NEXT_LOG_ID = 91000
KEY_FILES = (
    "account.key", "update-token.key", "cloud-sync.key", "coding-sessions.key",
    "panel-captcha.key", "task-plugins.key",
)


def target_value(container, statement):
    return docker(
        "exec", "-e", f"PGPASSWORD={APP_PASSWORD}", container, "psql", "-X", "-w", "-Atq",
        "-h", "127.0.0.1", "-U", ROLE, "-d", TARGET, "-v", "ON_ERROR_STOP=1", "-c", statement,
    ).strip()


def download_archive(gateway, headers, password, directory):
    target = f"{gateway.home}/fixture.a2ab"
    receipt = docker(
        "exec", gateway.container, "curl", "--silent", "--show-error", "--fail", "--noproxy", "*",
        "--max-time", "30", "--output", target, "--write-out", "%{http_code} %{content_type}",
        "--header", "Content-Type: application/json", "--header", f"x-panel-token: {headers['x-panel-token']}",
        "--data-binary", json.dumps({"password": password, "includeLogs": True}),
        f"http://127.0.0.1:{gateway.port}/api/backup/download", timeout=40,
    )
    require_check(receipt == "200 application/octet-stream", "Panel backup download returned an unexpected response")
    archive = directory / "fixture.a2ab"
    docker("cp", f"{gateway.container}:{target}", str(archive))
    require_check(archive.stat().st_size > 0, "Panel backup download was empty")
    for name in KEY_FILES:
        exists = subprocess.run(
            ["docker", "exec", gateway.container, "test", "-f", f"{gateway.home}/{name}"],
            capture_output=True, timeout=15,
        )
        if exists.returncode == 0:
            docker("cp", f"{gateway.container}:{gateway.home}/{name}", str(directory / name))
        elif exists.returncode != 1:
            raise RuntimeError("Could not check for an effective fixture key file")
    require_check((directory / "account.key").stat().st_size == 32, "Fixture account key was missing")


def run_restore(cleanup, image, postgres, binary_volume, target_url, directory, password, secrets_to_check):
    password_file = directory / "password.txt"
    password_file.write_text(password + "\n", encoding="utf-8")
    binary = CACHED_BINARY if binary_volume else GATEWAY_BINARY
    volume = ["--mount", f"type=volume,source={binary_volume},target={BINARY_MOUNT},readonly"] if binary_volume else []
    container = docker(
        "create", "--pull", "never", "--name", f"agent2api-pg-restore-{uuid.uuid4().hex[:12]}",
        "--network", f"container:{postgres}", *volume, "--entrypoint", binary,
        "--env", "AGENT2API_DB_BACKEND=postgresql", "--env", f"AGENT2API_DATABASE_URL={target_url}",
        "--env", f"AGENT2API_PROXY_HOME={RESTORE_HOME}", image, "--restore-postgres-archive",
        f"{RESTORE_HOME}/fixture.a2ab", f"{RESTORE_HOME}/{password_file.name}",
    ).strip()
    track_container(cleanup, container)
    info = json.loads(docker("inspect", container))[0]
    host = info["HostConfig"]
    require_check(host["NetworkMode"] == f"container:{postgres}" and not host["PortBindings"],
                  "Restore CLI is outside the fixture network")
    require_check(all(mount["Type"] == "volume" and
                      not RESTORE_HOME.startswith(mount["Destination"].rstrip("/") + "/") and
                      RESTORE_HOME != mount["Destination"] for mount in info["Mounts"]),
                  "Restore CLI data directory overlaps a mount")
    docker("cp", str(directory), f"{container}:{RESTORE_HOME}")
    docker("start", container)
    status = docker("wait", container, timeout=90).strip()
    output = subprocess.run(
        ["docker", "logs", container], capture_output=True, encoding="utf-8", timeout=15,
    )
    require_check(output.returncode == 0, "Could not retrieve restore command output")
    require_check(all(secret not in (output.stdout + output.stderr) for secret in (*secrets_to_check, password)),
                  "Restore command exposed a fixture credential in its output")
    paths = [line.partition(" ")[2] for line in docker("diff", container).splitlines()]
    require_check(not any(path.rpartition("/")[2] in SQLITE_ARTIFACTS for path in paths),
                  "Restore command created a SQLite database or sidecar")
    return status, output.stdout, output.stderr


def smoke(image, postgres_image, binary_volume):
    with ExitStack() as cleanup:
        postgres = start_postgres(cleanup, postgres_image, uuid.uuid4().hex[:12])
        postgres_client(postgres, "postgres", f"CREATE DATABASE {TARGET} OWNER {ROLE}")
        gateway = registered_gateway(cleanup, image, postgres, binary_volume=binary_volume)
        gateway.wait()
        headers = gateway.login()
        gateway.verify_storage(headers)
        account, _provider = fixture_account(gateway, headers)
        require_check(account.isascii() and all(ch.isalnum() or ch in "-_" for ch in account),
                      "Unexpected synthetic account ID")
        language = "zh-CN" if gateway.require("/api/config", headers=headers)["locale"] != "zh-CN" else "en-US"
        gateway.require("/api/config", method="POST", headers=headers, body={"locale": language})
        postgres_value(postgres, f"""
            INSERT INTO agent2api.logs (id, ts, level, category, message)
                VALUES ({LOG_ID}, 1, 'info', 'restore-cli-fixture', decode('617200ff', 'hex'));
            ALTER SEQUENCE agent2api.logs_id_seq RESTART WITH {NEXT_LOG_ID};
            INSERT INTO agent2api.kv (key, value) VALUES ('accountCredentialEpoch', 'archive-fixture-epoch')
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
        """)
        account_hash_sql = f"SELECT md5(data) FROM agent2api.accounts WHERE id = '{account}' AND data LIKE 'enc1:%'"
        original_account = postgres_value(postgres, account_hash_sql)
        require_check(len(original_account) == 32, "Synthetic account was not encrypted in the source")
        target_url = gateway.url.rsplit("/", 1)[0] + "/" + TARGET
        password = secrets.token_urlsafe(24)
        secrets_to_check = (gateway.url, target_url, APP_PASSWORD, password, gateway.password,
                            headers["x-panel-token"], UPSTREAM_KEY)
        with tempfile.TemporaryDirectory(prefix="agent2api-archive-fixture-") as temp:
            directory = Path(temp)
            download_archive(gateway, headers, password, directory)
            docker("stop", "--timeout", "10", gateway.container)

            status, stdout, stderr = run_restore(cleanup, image, postgres, binary_volume, target_url,
                                                  directory, secrets.token_urlsafe(24), secrets_to_check)
            require_check(status == "1" and not stdout and stderr.strip(), "Wrong backup password did not fail cleanly")
            require_check(target_value(postgres, "SELECT to_regnamespace('agent2api') IS NULL") == "t",
                          "Rejected restore initialized the destination database")

            status, stdout, stderr = run_restore(cleanup, image, postgres, binary_volume, target_url,
                                                  directory, password, secrets_to_check)
            require_check(status == "0" and not stderr, "Valid cold restore failed")
            require_check(json.loads(stdout) == {"schemaVersion": 17, "tables": 32}, "Cold restore receipt differs")

            require_check(target_value(postgres, account_hash_sql) == original_account,
                          "Cold restore changed the encrypted account data")
            require_check(target_value(postgres, "SELECT value FROM agent2api.kv WHERE key = 'locale'") == json.dumps(language),
                          "Cold restore changed the panel locale")
            require_check(target_value(postgres, f"SELECT encode(message, 'hex') FROM agent2api.logs WHERE id = {LOG_ID}") == "617200ff",
                          "Cold restore changed binary log data")
            require_check(target_value(postgres, f"""
                SELECT nextval('agent2api.logs_id_seq') >= {NEXT_LOG_ID}
                    AND NOT EXISTS(SELECT 1 FROM agent2api.kv WHERE key IN ('panelTokens','panelAccessSessions'))
                    AND EXISTS(SELECT 1 FROM agent2api.kv WHERE key = 'accountCredentialEpoch'
                               AND value <> 'archive-fixture-epoch')
            """) == "t", "Cold restore did not advance the sequence, revoke sessions and rotate the epoch")

            status, stdout, stderr = run_restore(cleanup, image, postgres, binary_volume, target_url,
                                                  directory, password, secrets_to_check)
            require_check(status == "1" and not stdout and stderr.strip(), "Restore into the occupied database did not fail cleanly")
            require_check(target_value(postgres, account_hash_sql) == original_account,
                          "Rejected repeat restore changed the destination account")
    print("PostgreSQL panel download and Docker cold restore passed, including wrong password and occupied-target rejection.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", help="local PostgreSQL-enabled Agent2API image or a runtime image with --binary-volume")
    parser.add_argument("--postgres-image", default="postgres:18-alpine", help="local PostgreSQL fixture image")
    parser.add_argument("--binary-volume", help="local Docker volume containing debug/agent2api-server")
    args = parser.parse_args()
    try:
        smoke(args.image, args.postgres_image, args.binary_volume)
    except subprocess.SubprocessError:
        print("PostgreSQL panel archive smoke failed while running a fixture command.", file=sys.stderr)
        return 1
    except (KeyError, OSError, RuntimeError, ValueError) as error:
        print(f"PostgreSQL panel archive smoke failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
