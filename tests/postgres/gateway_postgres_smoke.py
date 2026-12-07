"""Exercise a local PostgreSQL-enabled gateway image on a disposable fixture."""

import argparse
from contextlib import ExitStack
import json
import re
import secrets
import subprocess
import sys
import time
import uuid

from gateway_sqlite_smoke import Gateway


ROLE = "agent2api_fixture"
DATABASE = "agent2api_fixture"
APP_PASSWORD = "fixture-app-only"
BINARY_MOUNT = "/artifacts"
CACHED_BINARY = f"{BINARY_MOUNT}/debug/agent2api-server"
GATEWAY_BINARY = "/usr/local/bin/agent2api-server"
OPEN_CALL = re.compile(r"^(?:\s*\d+\s+|\[pid\s+\d+\]\s+)?(?:openat2?|open|creat)\(")
QUOTED_PATH = re.compile(r'"((?:[^"\\]|\\.)*)"')
SQLITE_ARTIFACTS = {
    "agent2api.db", "agent2api.db-wal", "agent2api.db-shm", "agent2api.db-journal",
}


def docker(*args, timeout=30):
    result = subprocess.run(
        ["docker", *args], capture_output=True, encoding="utf-8", timeout=timeout,
    )
    if result.returncode:
        raise RuntimeError(f"Docker {args[0]} failed with exit code {result.returncode}")
    return result.stdout


def track_container(cleanup, container):
    def remove(_type, original, _traceback):
        try:
            docker("stop", "--timeout", "10", container)
            docker("rm", "--volumes", container)
        except (RuntimeError, subprocess.SubprocessError) as error:
            if original is None:
                raise
            original.add_note(f"Disposable container cleanup also failed: {error}")

    cleanup.push(remove)


def postgres_client(container, user, statement, *, password=None):
    options = ["-e", f"PGPASSWORD={password}"] if password is not None else []
    connection = ["-h", "127.0.0.1"] if password is not None else []
    return docker(
        "exec", *options, container, "psql", "-X", "-w", "-Atq", *connection,
        "-U", user, "-d", DATABASE, "-v", "ON_ERROR_STOP=1", "-c", statement,
    ).strip()


def start_postgres(cleanup, image, suffix):
    name = f"agent2api-pg-smoke-db-{suffix}"
    container = docker(
        "create", "--pull", "never", "--name", name, "--network", "none",
        "--env", f"POSTGRES_DB={DATABASE}",
        "--env", f"POSTGRES_PASSWORD={secrets.token_hex(24)}",
        "--env", "POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256", image,
    ).strip()
    track_container(cleanup, container)
    info = json.loads(docker("inspect", container))[0]["HostConfig"]
    if info["NetworkMode"] != "none" or info["PortBindings"]:
        raise RuntimeError("PostgreSQL fixture network is not isolated")
    docker("start", container)

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            docker("exec", container, "pg_isready", "-h", "127.0.0.1", "-U", "postgres", "-d", DATABASE)
            break
        except RuntimeError:
            time.sleep(0.4)
    else:
        raise RuntimeError("PostgreSQL fixture did not become ready")
    postgres_client(container, "postgres", f"CREATE ROLE {ROLE} LOGIN PASSWORD '{APP_PASSWORD}'")
    postgres_client(container, "postgres", f"ALTER DATABASE {DATABASE} OWNER TO {ROLE}")
    identity = postgres_client(
        container, ROLE, "SELECT current_database(), current_user, rolsuper FROM pg_roles WHERE rolname = current_user",
        password=APP_PASSWORD,
    )
    if identity != f"{DATABASE}|{ROLE}|f":
        raise RuntimeError("PostgreSQL fixture database or application role mismatch")
    return container


class PostgresGateway(Gateway):
    def __init__(self, image, postgres, *, fail_login=False, binary_volume=None, trace_opens=False):
        super().__init__(image)
        suffix = uuid.uuid4().hex[:12]
        self.name = f"agent2api-pg-smoke-{suffix}"
        self.home = f"/tmp/{self.name}"
        self.postgres = postgres
        self.binary_volume = binary_volume
        self.trace_opens = trace_opens
        self.trace_probe = f"/tmp/{self.name}.trace-probe"
        self.container = None
        self.port = 13066 if fail_login else 13065
        password = "fixture-wrong-password" if fail_login else APP_PASSWORD
        self.url = f"postgresql://{ROLE}:{password}@127.0.0.1/{DATABASE}"

    def create(self):
        binary_options = []
        command = []
        binary = GATEWAY_BINARY
        if self.binary_volume:
            binary_options = [
                "--mount", f"type=volume,source={self.binary_volume},target={BINARY_MOUNT},readonly",
            ]
            binary = CACHED_BINARY
        if self.trace_opens:
            binary_options += ["--entrypoint", "/usr/bin/strace"]
            # The shell opens a trace probe, then replaces itself with the
            # gateway so Docker retains the gateway's normal signal handling.
            command = [
                "-D", "-f", "-q", "-s", "4096", "-o", "/dev/stderr",
                "-e", "trace=open,openat,openat2,creat", "/bin/sh", "-c",
                ': > "$1" && exec "$2"', "gateway-trace", self.trace_probe, binary,
            ]
        elif self.binary_volume:
            binary_options += ["--entrypoint", binary]
        self.container = docker(
            "create", "--pull", "never", "--name", self.name,
            "--network", f"container:{self.postgres}",
            *binary_options,
            "--env", "AGENT2API_DB_BACKEND=postgresql",
            "--env", f"AGENT2API_DATABASE_URL={self.url}",
            "--env", f"AGENT2API_PROXY_HOME={self.home}",
            "--env", f"AGENT2API_PROXY_PORT={self.port}",
            "--env", "AGENT2API_HOST=127.0.0.1",
            "--env", "AGENT2API_PANEL_PORT=",
            "--env", "AGENT2API_ALLOW_NO_KEY=0",
            "--env", "AGENT2API_SELF_UPDATE=0",
            "--env", "AGENT2API_CAPTCHA_ENABLED=0",
            "--env", f"AGENT2API_ADMIN_USER={self.username}",
            "--env", f"AGENT2API_ADMIN_PASSWORD={self.password}",
            "--env", "AGENT2API_ADMIN_PASSWORD_HASH=",
            self.image, *command,
        ).strip()

    def verify_isolation(self):
        info = json.loads(docker("inspect", self.container))[0]
        host = info["HostConfig"]
        if host["NetworkMode"] != f"container:{self.postgres}" or host["PortBindings"]:
            raise RuntimeError("Gateway must use only the isolated PostgreSQL network namespace")
        artifact_mounts = []
        for mount in info["Mounts"]:
            destination = mount["Destination"].rstrip("/")
            if mount["Type"] != "volume" or self.home == destination or self.home.startswith(destination + "/"):
                raise RuntimeError("Gateway has a shared filesystem or overlaps its fixture directory")
            if destination == BINARY_MOUNT:
                artifact_mounts.append(mount)
        if self.binary_volume:
            if len(artifact_mounts) != 1 or artifact_mounts[0]["Name"] != self.binary_volume or artifact_mounts[0]["RW"]:
                raise RuntimeError("The requested cached binary volume must be mounted read-only")
        elif artifact_mounts:
            raise RuntimeError("A cached binary mount requires explicit opt-in")

    def assert_no_sqlite(self):
        # Docker's writable layer includes the isolated data directory and can
        # be inspected even after a gateway process exits during startup.
        changes = docker("diff", self.container).splitlines()
        for change in changes:
            _, _, path = change.partition(" ")
            if path.rpartition("/")[2] in SQLITE_ARTIFACTS:
                raise RuntimeError("Gateway created a SQLite database or sidecar in PostgreSQL mode")

    def verify_open_trace(self, starts, *, logs=None):
        if not self.trace_opens:
            return
        paths = []
        for line in (logs if logs is not None else gateway_logs(self)).splitlines():
            if OPEN_CALL.match(line):
                paths.extend(QUOTED_PATH.findall(line))
        if paths.count(self.trace_probe) != starts:
            raise RuntimeError("Missing filesystem-open trace for one or more gateway starts")
        if any(path.rpartition("/")[2] in SQLITE_ARTIFACTS for path in paths):
            raise RuntimeError("Gateway attempted to open a SQLite database or sidecar in PostgreSQL mode")

    def request(self, path, *, method="GET", body=None, headers=None):
        # HTTP JSON is UTF-8 even when the host's preferred encoding differs.
        args = [
            "exec", self.container, "curl", "--silent", "--show-error",
            "--noproxy", "*", "--max-time", "5", "--write-out", "\n%{http_code}",
            "--request", method,
        ]
        if body is not None:
            args += ["--header", "Content-Type: application/json", "--data-binary", json.dumps(body)]
        for key, value in (headers or {}).items():
            args += ["--header", f"{key}: {value}"]
        response = docker(*args, f"http://127.0.0.1:{self.port}{path}", timeout=12)
        content, _, status = response.rpartition("\n")
        return int(status), json.loads(content)

    def verify_storage(self, headers):
        status = self.require("/api/storage", headers=headers)
        database = status["database"]
        if status.get("configDir") != self.home:
            raise RuntimeError("Gateway is using a different data directory")
        if database.get("backend") != "postgresql" or database.get("available") is not True:
            raise RuntimeError("Gateway did not report its live PostgreSQL database")
        if self.url in json.dumps(status):
            raise RuntimeError("Storage status exposed the database connection URL")
        if self.require("/api/debug", headers=headers).get("debugMode") is not False:
            raise RuntimeError("Debug mode changed in the PostgreSQL fixture")
        self.assert_no_sqlite()


def registered_gateway(cleanup, image, postgres, *, fail_login=False, binary_volume=None, trace_opens=False):
    gateway = PostgresGateway(
        image, postgres, fail_login=fail_login, binary_volume=binary_volume, trace_opens=trace_opens,
    )
    gateway.create()
    track_container(cleanup, gateway.container)
    gateway.verify_isolation()
    docker("start", gateway.container)
    return gateway


def gateway_logs(gateway):
    result = subprocess.run(
        ["docker", "logs", gateway.container], capture_output=True, encoding="utf-8", timeout=20,
    )
    if result.returncode != 0:
        raise RuntimeError("Could not read the disposable gateway logs")
    return result.stdout + result.stderr


def smoke(gateway_image, postgres_image, binary_volume=None, *, trace_opens=False):
    if binary_volume:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", binary_volume):
            raise RuntimeError("Expected the name of a local build-cache volume")
        docker("volume", "inspect", binary_volume)
    with ExitStack() as cleanup:
        postgres = start_postgres(cleanup, postgres_image, uuid.uuid4().hex[:12])
        gateway = registered_gateway(
            cleanup, gateway_image, postgres, binary_volume=binary_volume, trace_opens=trace_opens,
        )
        gateway.wait()
        status, _ = gateway.request("/api/config")
        if status != 401:
            raise RuntimeError(f"Unauthenticated config request returned HTTP {status}")
        headers = gateway.login()
        gateway.verify_storage(headers)
        if "records" not in gateway.require("/api/maintenance", headers=headers):
            raise RuntimeError("Gateway did not return maintenance history")
        original = gateway.require("/api/config", headers=headers)["locale"]
        locale = "en-US" if original == "zh-CN" else "zh-CN"
        gateway.require("/api/config", method="POST", body={"locale": locale}, headers=headers)
        stored = postgres_client(
            postgres, ROLE, "SELECT value FROM agent2api.kv WHERE key = 'locale'", password=APP_PASSWORD,
        )
        if json.loads(stored) != locale:
            raise RuntimeError("Configuration update did not persist to PostgreSQL")
        gateway.verify_open_trace(1)

        docker("restart", "--time", "10", gateway.container)
        gateway.wait()
        if gateway.require("/api/config", headers=headers)["locale"] != locale:
            raise RuntimeError("Configuration change did not survive gateway restart")
        gateway.verify_storage(headers)
        gateway.require("/api/maintenance", headers=headers)
        gateway.verify_open_trace(2)

        failed = registered_gateway(
            cleanup, gateway_image, postgres, fail_login=True,
            binary_volume=binary_volume, trace_opens=trace_opens,
        )
        if int(docker("wait", failed.container, timeout=35)) == 0:
            raise RuntimeError("Gateway startup succeeded with invalid PostgreSQL credentials")
        logs = gateway_logs(failed)
        if "Could not connect to PostgreSQL" not in logs or "fixture-wrong-password" in logs:
            raise RuntimeError("Gateway did not report a sanitized PostgreSQL connection failure")
        failed.assert_no_sqlite()
        failed.verify_open_trace(1, logs=logs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", help="local PostgreSQL-enabled Agent2API Docker image tag or ID")
    parser.add_argument("--postgres-image", default="postgres:18-alpine", help="local fixture image")
    parser.add_argument(
        "--binary-volume",
        help="use debug/agent2api-server from this local build-cache volume, mounted read-only",
    )
    parser.add_argument(
        "--trace-opens", action="store_true",
        help="trace filesystem opens in the disposable gateway with /usr/bin/strace from the image",
    )
    args = parser.parse_args()
    try:
        smoke(args.image, args.postgres_image, args.binary_volume, trace_opens=args.trace_opens)
    except (KeyError, OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        print(f"PostgreSQL gateway smoke failed: {error}", file=sys.stderr)
        for note in getattr(error, "__notes__", ()):
            print(note, file=sys.stderr)
        return 1
    print("PostgreSQL gateway passed startup, panel, restart, and failure isolation checks.")
    if args.trace_opens:
        print("Filesystem-open traces recorded no SQLite database or sidecar attempts.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
