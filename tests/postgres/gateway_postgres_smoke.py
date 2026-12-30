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
from urllib.parse import urlencode

from gateway_sqlite_smoke import Gateway


ROLE = "agent2api_fixture"
DATABASE = "agent2api_fixture"
APP_PASSWORD = "fixture-app-only"
MODEL = "fixture-local-model"
UPSTREAM_KEY = "fixture-upstream-only"
UPSTREAM_PORT = 18080
ASSISTANT_SESSION = "fixture-assistant-session"
ASSISTANT_FORK = "fixture-assistant-fork"
BINARY_MOUNT = "/artifacts"
CACHED_BINARY = f"{BINARY_MOUNT}/debug/agent2api-server"
GATEWAY_BINARY = "/usr/local/bin/agent2api-server"
OPEN_CALL = re.compile(r"^(?:\s*\d+\s+|\[pid\s+\d+\]\s+)?(?:openat2?|open|creat)\(")
QUOTED_PATH = re.compile(r'"((?:[^"\\]|\\.)*)"')
SQLITE_ARTIFACTS = {
    "agent2api.db", "agent2api.db-wal", "agent2api.db-shm", "agent2api.db-journal",
}

MOCK_UPSTREAM = r"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sys

port, model, expected_key = sys.argv[1:]

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_arguments):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        request = json.loads(self.rfile.read(length))
        if self.path != "/v1/chat/completions" or request.get("model") != model:
            self.send_error(404)
            return
        if self.headers.get("Authorization") != "Bearer " + expected_key:
            self.send_error(401)
            return
        response = {
            "id": "chatcmpl-fixture", "object": "chat.completion", "created": 1710000000,
            "model": model, "choices": [{
                "index": 0, "finish_reason": "stop",
                "message": {"role": "assistant", "content": "fixture reply"},
            }],
            "usage": {"prompt_tokens": 3, "completion_tokens": 5, "total_tokens": 8},
        }
        if request.get("stream"):
            envelope = {
                "id": response["id"], "object": "chat.completion.chunk",
                "created": response["created"], "model": model,
            }
            chunks = [
                dict(envelope, choices=[{
                    "index": 0, "finish_reason": None,
                    "delta": {"role": "assistant", "content": "fixture reply"},
                }]),
                dict(envelope, choices=[{"index": 0, "finish_reason": "stop", "delta": {}}]),
                dict(envelope, choices=[], usage=response["usage"]),
            ]
            payload = ("".join("data: " + json.dumps(chunk) + "\n\n" for chunk in chunks)
                       + "data: [DONE]\n\n").encode()
            content_type = "text/event-stream"
        else:
            payload = json.dumps(response).encode()
            content_type = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("X-Request-Id", "fixture-upstream-request")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

ThreadingHTTPServer(("127.0.0.1", int(port)), Handler).serve_forever()
"""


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


def start_upstream(cleanup, postgres, image):
    container = docker(
        "create", "--pull", "never", "--name", f"agent2api-pg-smoke-upstream-{uuid.uuid4().hex[:12]}",
        "--network", f"container:{postgres}", "--entrypoint", "python", image,
        "-B", "-c", MOCK_UPSTREAM, str(UPSTREAM_PORT), MODEL, UPSTREAM_KEY,
    ).strip()
    track_container(cleanup, container)
    info = json.loads(docker("inspect", container))[0]
    host = info["HostConfig"]
    if host["NetworkMode"] != f"container:{postgres}" or host["PortBindings"] or info["Mounts"]:
        raise RuntimeError("Mock upstream is outside the disposable namespace or has filesystem mounts")
    docker("start", container)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            docker(
                "exec", container, "python", "-c",
                "import socket, sys; socket.create_connection(('127.0.0.1', int(sys.argv[1])), 1).close()",
                str(UPSTREAM_PORT),
            )
            return
        except RuntimeError:
            time.sleep(0.25)
    raise RuntimeError("Mock upstream did not start")


def initialize_schema(cleanup, image, postgres, binary_volume):
    binary = CACHED_BINARY if binary_volume else GATEWAY_BINARY
    volume = ["--mount", f"type=volume,source={binary_volume},target={BINARY_MOUNT},readonly"] if binary_volume else []
    container = docker(
        "create", "--pull", "never", "--network", f"container:{postgres}",
        *volume, "--entrypoint", binary,
        "--env", f"AGENT2API_DATABASE_URL=postgresql://{ROLE}:{APP_PASSWORD}@127.0.0.1/{DATABASE}",
        "--env", "AGENT2API_PROXY_HOME=/tmp/agent2api-schema-only-home",
        image, "--init-postgres-schema",
    ).strip()
    track_container(cleanup, container)
    for _ in range(2):
        docker("start", container)
        require_check(docker("wait", container, timeout=30).strip() == "0",
                      "PostgreSQL schema-only initialization failed")
    receipt = postgres_client(
        postgres, ROLE,
        "SELECT min(version) = 1 AND count(*) = max(version) AND max(version) = 20 "
        "AND NOT EXISTS (SELECT 1 FROM agent2api.kv) "
        "AND NOT EXISTS (SELECT 1 FROM agent2api.accounts) "
        "FROM agent2api.schema_migrations", password=APP_PASSWORD,
    )
    require_check(receipt == "t", "Schema-only initialization started application writes")
    changes = docker("diff", container)
    require_check("/tmp/agent2api-schema-only-home" not in changes,
                  "Schema-only initialization touched the runtime data directory")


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
            "--env", "AGENT2API_SELF_UPDATE=1",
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


def require_check(condition, message):
    if not condition:
        raise RuntimeError(message)


def postgres_value(container, statement):
    return postgres_client(container, ROLE, statement, password=APP_PASSWORD)


def query_path(path, **parameters):
    return f"{path}?{urlencode(parameters)}"


def fixture_account(gateway, headers):
    created = gateway.require("/api/custom-providers", method="POST", body={
        "name": "Local smoke provider", "protocol": "chat_completions",
        "baseUrl": f"http://127.0.0.1:{UPSTREAM_PORT}/v1",
        "apiKey": UPSTREAM_KEY, "proxy": {"source": "direct"},
    }, headers=headers)
    provider, account = created["provider"]["id"], created["account"]["id"]
    gateway.require("/api/custom-providers/models", method="POST", body={
        "providerId": provider, "models": [{"id": MODEL, "enabled": True}], "mappings": [],
    }, headers=headers)
    gateway.require(f"/api/accounts/{account}", method="PATCH", body={
        "name": "Updated fixture account", "maxConcurrent": 2, "maxRpm": 40, "rpmWaitSeconds": 30,
    }, headers=headers)
    verify_account(gateway, headers, account)
    return account, provider


def verify_account(gateway, headers, account):
    entries = gateway.require("/api/accounts", headers=headers)["accounts"]
    matches = [row for row in entries if row["id"] == account]
    require_check(len(matches) == 1, "Fixture account missing from the account list")
    require_check(matches[0]["name"] == "Updated fixture account" and matches[0]["maxConcurrent"] == 2,
                  "Account update did not persist")
    require_check(matches[0]["maxRpm"] == 40 and matches[0]["rpmWaitSeconds"] == 30,
                  "Account RPM settings did not persist")
    require_check("apiKey" not in matches[0], "Account list exposed the upstream API key")


IMPORTED_ACCOUNT = "fixture-imported-account"


def fixture_account_import(gateway, headers, postgres, account, provider):
    path = "/api/accounts/import"
    postgres_value(postgres, """
        INSERT INTO agent2api.accounts (id, provider, priority, enabled, data)
        VALUES ('fixture-unreadable-account', 'workbuddy', 700, false, 'not-json')
    """)
    imported = {
        "id": IMPORTED_ACCOUNT, "provider": provider,
        "apiKey": "fixture-imported-key", "name": "Imported fixture account",
        "enabled": False, "priority": 0, "addedAt": 1,
    }
    report = gateway.require(path, method="POST", body={"version": 2, "accounts": [
        {"id": account, "provider": provider, "apiKey": UPSTREAM_KEY},
        imported,
        {"id": "raccoon-desktop", "desktop": True},
        "invalid record",
    ]}, headers=headers)
    require_check(
        [report[key] for key in ("total", "added", "updated", "skipped", "failed")] == [4, 1, 1, 1, 1]
        and report["importedIds"] == [account, IMPORTED_ACCOUNT],
        "Account import did not report the expected merge results",
    )
    report = gateway.require(path, method="POST", body={
        "success": True,
        "data": {"accounts": [dict(imported, id="suggested-different-id", name="Reimported fixture account")]},
    }, headers=headers)
    require_check(report["added"] == 0 and report["updated"] == 1
                  and report["importedIds"] == [IMPORTED_ACCOUNT],
                  "Account re-import did not retain the original local ID")
    status, _ = gateway.request(path, method="POST", body={"accounts": [
        dict(imported, name="This update must roll back"),
        dict(imported, id="fixture-unreadable-account", apiKey="fixture-other-key"),
    ]}, headers=headers)
    require_check(status == 500, "Conflicting import did not fail on the unreadable account")


def verify_account_import(gateway, headers, postgres):
    accounts = gateway.require("/api/accounts", headers=headers)["accounts"]
    matches = [row for row in accounts if row["id"] == IMPORTED_ACCOUNT]
    require_check(len(matches) == 1 and matches[0]["name"] == "Reimported fixture account"
                  and matches[0]["enabled"] is False and "apiKey" not in matches[0],
                  "Imported account did not retain its fields in the panel")
    stored = postgres_value(postgres, """
        SELECT count(*) = 1 AND bool_and(
            NOT enabled AND added_at > 1 AND data LIKE 'enc1:%'
            AND priority = 701
        )
        FROM agent2api.accounts WHERE id = 'fixture-imported-account'
    """)
    require_check(stored == "t", "Imported account did not use local queue order and encrypted storage")
    unreadable = postgres_value(postgres, """
        SELECT data FROM agent2api.accounts WHERE id = 'fixture-unreadable-account'
    """)
    require_check(unreadable == "not-json", "Import changed an unreadable account")


def verify_selective_account_export(gateway, headers, account, provider):
    path = "/api/accounts/export-files"
    status, _ = gateway.request(path, method="POST", body={"id": IMPORTED_ACCOUNT})
    require_check(status == 401, "An unauthenticated request reached account file export")
    single = gateway.require(path, method="POST", body={"id": IMPORTED_ACCOUNT}, headers=headers)
    files = single["files"]
    require_check(single["total"] == 1 and not single["failed"] and len(files) == 1,
                  "Single account file export did not return exactly one account")
    entry = files[0]
    content = entry["content"]
    require_check(entry["id"] == IMPORTED_ACCOUNT and entry["fileName"].endswith(".json")
                  and content["provider"] == provider and content["format"] == "agent2api-account"
                  and content["apiKey"] == "fixture-imported-key"
                  and content["customProviders"][0]["id"] == provider,
                  "Authorized account file export did not retain the portable fields")

    group = gateway.require(path, method="POST", body={"provider": provider}, headers=headers)
    require_check(group["total"] == 2 and not group["failed"]
                  and [entry["id"] for entry in group["files"]] == [account, IMPORTED_ACCOUNT],
                  "Provider export did not preserve account ordering")
    broken = gateway.require(path, method="POST", body={"provider": "workbuddy"}, headers=headers)
    require_check(broken["total"] == 1 and not broken["files"]
                  and [entry["id"] for entry in broken["failed"]] == ["fixture-unreadable-account"],
                  "Provider export did not keep a per-item error for an unreadable account")
    missing = gateway.require(path, method="POST", body={"id": "missing-fixture-account"}, headers=headers)
    require_check(missing["total"] == 1 and not missing["files"]
                  and [entry["id"] for entry in missing["failed"]] == ["missing-fixture-account"],
                  "Single account export did not keep a per-item error for a missing account")


def fixture_requests(gateway, headers, provider, account):
    key = secrets.token_urlsafe(24)
    gateway.require("/api/keys", method="POST", body={
        "name": "Local smoke key", "key": key, "allowedProviders": [provider], "allowedModels": [MODEL],
    }, headers=headers)
    gateway.require("/api/debug", method="PUT", body={"debugMode": True}, headers=headers)
    try:
        for index in range(2):
            status, response = gateway.request("/v1/chat/completions", method="POST", body={
                "model": MODEL, "stream": False,
                "messages": [{"role": "user", "content": f"fixture request {index + 1}"}],
            }, headers={
                "Authorization": f"Bearer {key}",
                "X-Request-Id": f"fixture-downstream-request-{index + 1}",
            })
            require_check(status == 200, f"Local chat fixture returned HTTP {status}")
            require_check(response["choices"][0]["message"]["content"] == "fixture reply",
                          "Gateway did not return the local upstream response")
    finally:
        gateway.require("/api/debug", method="PUT", body={"debugMode": False}, headers=headers)

    row = verify_history(gateway, headers, account, provider)
    request_id = row["id"]
    upstream = query_path("/api/debug/traffic", id=request_id)
    downstream = query_path("/api/stats/requests/raw", id=request_id)
    captured_upstream = gateway.require(upstream, headers=headers)
    require_check(
        captured_upstream["status"] == 200
        and captured_upstream["requestHeaders"]["authorization"] == "[redacted]"
        and "fixture reply" in captured_upstream["responseBody"],
        "The upstream record lost its response data or disclosed an authorization header",
    )
    captured_downstream = gateway.require(downstream, headers=headers)
    require_check(
        "fixture request" in captured_downstream["requestBody"]
        and "fixture reply" in captured_downstream["responseBody"],
        "The downstream record did not contain the synthetic request and response",
    )
    removed = gateway.require(
        query_path("/api/stats/requests", mode="raw", provider=provider),
        method="DELETE", headers=headers,
    )
    require_check(removed["upstreamRaw"] == 2 and removed["downstreamRaw"] == 2,
                  "Raw-only cleanup did not remove both sides of both requests")
    for path in (upstream, downstream):
        status, _ = gateway.request(path, headers=headers)
        require_check(status == 404, "Raw data remained accessible after cleanup")
    verify_history(gateway, headers, account, provider)


def verify_history(gateway, headers, account, provider):
    pages = [
        gateway.require(query_path(
            "/api/stats/requests", view="list", model=MODEL, provider=provider,
            status="ok", limit=1, offset=offset,
        ), headers=headers)
        for offset in range(3)
    ]
    require_check(
        all(page["matched"] == 2 and page["running"] == 0 for page in pages)
        and [len(page["entries"]) for page in pages] == [1, 1, 0],
        "Stored request history or pagination boundary is incorrect",
    )
    latest, earliest = pages[0]["entries"][0], pages[1]["entries"][0]
    require_check(latest["rowId"] > earliest["rowId"], "Request pages returned duplicate or unordered rows")
    for index, row in enumerate((earliest, latest), start=1):
        require_check(
            row["downstreamRequestId"] == f"x-request-id: fixture-downstream-request-{index}"
            and row["upstreamRequestId"] == "x-request-id: fixture-upstream-request",
            "Request list did not preserve the upstream and downstream tracing headers",
        )
    detail = gateway.require(query_path("/api/stats/requests/detail", rowId=latest["rowId"]), headers=headers)
    require_check(detail["id"] == latest["id"] and detail["accountId"] == account
                  and detail["totalTokens"] == 8 and detail["status"] == 200,
                  "Request detail did not preserve routing, status, or usage")
    require_check(
        detail["downstreamRequestId"] == latest["downstreamRequestId"]
        and detail["upstreamRequestId"] == latest["upstreamRequestId"],
        "Request detail did not preserve the upstream and downstream tracing headers",
    )
    summary = gateway.require("/api/stats/summary?range=all", headers=headers)
    require_check(
        summary["overview"]["requests"] == 2 and summary["overview"]["tokens"] == 16,
        "The daily request and token aggregates did not persist",
    )
    return latest


def verify_request_visibility(gateway, headers):
    requests = "/api/stats/requests"
    page = gateway.require(query_path(requests, view="list", clientIp="127.0.0.1"), headers=headers)
    require_check(page["matched"] == 2 and all(row["clientIp"] == "127.0.0.1" for row in page["entries"]),
                  "Client IP was not persisted or filtered correctly")
    row = page["entries"][0]
    preview = gateway.require(requests + "/clear-preview", headers=headers)
    require_check(preview["reportTokens"] == 16 and preview["reportDays"] >= 1 and preview["creditRows"] > 0,
                  "Report cleanup preview is incomplete")
    status, _ = gateway.request(query_path(requests, clientIp="127.0.0.1", clearReports=1),
                                method="DELETE", headers=headers)
    require_check(status == 400, "A filtered selection allowed resetting all reports")
    removed = gateway.require(query_path(requests, clientIp="127.0.0.1", clearRequests=1),
                              method="DELETE", headers=headers)
    require_check(removed["deleted"] == 2 and not removed["reportsCleared"],
                  "Log-only cleanup unexpectedly reset report data")
    status, _ = gateway.request(query_path(requests + "/detail", rowId=row["rowId"]), headers=headers)
    require_check(status == 404 and gateway.require(requests, headers=headers)["matched"] == 0,
                  "Cleared requests remained accessible")
    summary = gateway.require("/api/stats/summary?range=all", headers=headers)
    require_check(summary["overview"]["tokens"] == 16 and summary["clientIps"][0]["id"] == "127.0.0.1",
                  "Log cleanup changed IP usage or totals")
    source = gateway.require(query_path("/api/stats/summary", range="all", view="sourceDetail",
                                        client=row.get("client") or "__unknown__"), headers=headers)
    require_check(source["clientDetail"]["modelsComplete"] and source["clientDetail"]["totalTokens"] == 16,
                  "Client model details did not survive log cleanup")
    verify_credit_history(gateway, headers)
    reset = gateway.require(query_path(requests, all=1, clearReports=1), method="DELETE", headers=headers)
    preview = gateway.require(requests + "/clear-preview", headers=headers)
    require_check(reset["reportsCleared"] and preview["reportDays"] == 0 and preview["creditRows"] == 0,
                  "Report reset left daily or credit statistics")


def fixture_assistant(gateway, headers):
    gateway.require("/api/assistant/sessions", method="POST", body={
        "id": ASSISTANT_SESSION, "title": "Fixture chat", "model": MODEL,
        "messages": [
            {"id": "fixture-user", "role": "user", "content": "fixture prompt"},
            {"id": "fixture-reply", "role": "assistant", "content": "fixture reply"},
        ],
    }, headers=headers)
    gateway.require(f"/api/assistant/sessions/{ASSISTANT_SESSION}/fork", method="POST", body={
        "id": ASSISTANT_FORK, "messageId": "fixture-reply",
    }, headers=headers)
    verify_assistant(gateway, headers)


def verify_assistant(gateway, headers):
    summaries = gateway.require("/api/assistant/sessions", headers=headers)["sessions"]
    require_check({row["id"] for row in summaries} == {ASSISTANT_SESSION, ASSISTANT_FORK},
                  "Assistant session list did not retain the original and fork")
    for session in (ASSISTANT_SESSION, ASSISTANT_FORK):
        detail = gateway.require(f"/api/assistant/sessions/{session}", headers=headers)["session"]
        require_check(len(detail["messages"]) == 2 and detail["messages"][1]["content"] == "fixture reply",
                      "Assistant session messages failed to persist")


def fixture_maintenance(gateway, headers):
    run = gateway.require("/api/maintenance/run/credentialMaintenance", method="POST", headers=headers)
    run_id = run["id"]
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        detail = gateway.require(f"/api/maintenance/records/{run_id}", headers=headers)
        if detail["status"] != "running":
            require_check(detail["status"] in {"completed", "skipped"}, "Local credential maintenance failed")
            verify_maintenance(gateway, headers, run_id)
            return run_id
        time.sleep(0.2)
    raise RuntimeError("Local credential maintenance did not finish")


def verify_maintenance(gateway, headers, run_id):
    data = gateway.require("/api/maintenance?source=manual", headers=headers)
    require_check(any(row["id"] == run_id and row["status"] != "running" for row in data["records"]["items"]),
                  "Completed local maintenance was missing from history")


def fixture_credit_history(postgres):
    # The second account switched wallet types. Its daily total must use one series only.
    postgres_value(postgres, """
        INSERT INTO agent2api.account_credit_snapshots
            (account_id, wallet_type, ts, credit_used, credit_remaining, credit_total)
        SELECT id::bytea, wallet::bytea, 1704110400000 + minutes * 60000, used, remaining, 0
        FROM (VALUES
            ('balance-only', 'balance:remaining', 0, 0, 100),
            ('balance-only', 'balance:remaining', 5, 0, 92),
            ('balance-only', 'balance:remaining', 10, 0, 130),
            ('balance-only', 'balance:remaining', 15, 0, 124.5),
            ('mixed', 'balance:remaining', 0, 0, 105),
            ('mixed', 'balance:remaining', 5, 0, 90),
            ('mixed', 'meter:usageTotalPackageCredit', 10, 10, 90),
            ('mixed', 'meter:usageTotalPackageCredit', 15, 13, 87)
        ) samples(id, wallet, minutes, used, remaining);
    """)


def verify_credit_history(gateway, headers):
    report = gateway.require("/api/stats/credits?range=all", headers=headers)
    # The balance-only account had no requests on that date, so both drops
    # count as expiry. The mixed account uses only the cumulative wallet.
    totals = {row["id"]: (row["creditUsed"], row["creditExpired"], row["resets"])
              for row in report["accounts"]}
    require_check(totals == {"balance-only": (0, 13.5, 0), "mixed": (3, 0, 0)},
                  "Balance-only credits, recharge handling or cumulative-wallet priority differed")


def verify_database_state(postgres, account_count=1):
    observed = postgres_value(postgres, """
        SELECT (SELECT count(*) FROM agent2api.accounts),
               (SELECT count(*) FROM agent2api.requests WHERE model = 'fixture-local-model'::bytea),
               (SELECT count(*) FROM agent2api.assistant_sessions),
               (SELECT count(*) FROM agent2api.maintenance_runs WHERE source = 'manual'::bytea),
               (SELECT count(*) FROM agent2api.debug_traffic),
               (SELECT count(*) FROM agent2api.request_raw)
    """)
    require_check(observed == f"{account_count}|2|2|1|0|0", "PostgreSQL rows disagree with the gateway's isolated fixture")


def smoke(
    gateway_image, postgres_image, binary_volume=None, *, trace_opens=False,
    upstream_image="python:3.12-alpine", account_import=False,
):
    if binary_volume:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", binary_volume):
            raise RuntimeError("Expected the name of a local build-cache volume")
        docker("volume", "inspect", binary_volume)
    with ExitStack() as cleanup:
        postgres = start_postgres(cleanup, postgres_image, uuid.uuid4().hex[:12])
        initialize_schema(cleanup, gateway_image, postgres, binary_volume)
        start_upstream(cleanup, postgres, upstream_image)
        gateway = registered_gateway(
            cleanup, gateway_image, postgres, binary_volume=binary_volume, trace_opens=trace_opens,
        )
        gateway.wait()
        status, _ = gateway.request("/api/config")
        if status != 401:
            raise RuntimeError(f"Unauthenticated config request returned HTTP {status}")
        headers = gateway.login()
        gateway.verify_storage(headers)
        update = gateway.require("/api/update/status", headers=headers)
        require_check(update["selfUpdate"] is False, "Gateway offered an upstream in-place update in PostgreSQL mode")
        status, message = gateway.request("/api/update/install", method="POST", headers=headers)
        require_check(status == 400 and "PostgreSQL" in str(message),
                      "Gateway did not reject installation of the upstream update in PostgreSQL mode")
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
        schedule = gateway.require("/api/usage-schedule", headers=headers)
        recheck_enabled = not schedule["activeRecheckEnabled"]
        updated = gateway.require("/api/usage-schedule", method="PUT", headers=headers,
                                  body={"activeRecheckEnabled": recheck_enabled})
        require_check(updated["activeRecheckEnabled"] == recheck_enabled,
                      "Balance query schedule update did not apply")
        account, provider = fixture_account(gateway, headers)
        if account_import:
            fixture_account_import(gateway, headers, postgres, account, provider)
            verify_account_import(gateway, headers, postgres)
            verify_selective_account_export(gateway, headers, account, provider)
        fixture_requests(gateway, headers, provider, account)
        fixture_assistant(gateway, headers)
        run_id = fixture_maintenance(gateway, headers)
        fixture_credit_history(postgres)
        verify_credit_history(gateway, headers)
        verify_database_state(postgres, account_count=3 if account_import else 1)
        gateway.assert_no_sqlite()
        gateway.verify_open_trace(1)

        docker("restart", "--time", "10", gateway.container)
        gateway.wait()
        if gateway.require("/api/config", headers=headers)["locale"] != locale:
            raise RuntimeError("Configuration change did not survive gateway restart")
        schedule = gateway.require("/api/usage-schedule", headers=headers)
        require_check(schedule["activeRecheckEnabled"] == recheck_enabled,
                      "Balance query schedule did not survive gateway restart")
        gateway.verify_storage(headers)
        verify_account(gateway, headers, account)
        if account_import:
            verify_account_import(gateway, headers, postgres)
            verify_selective_account_export(gateway, headers, account, provider)
        verify_history(gateway, headers, account, provider)
        verify_assistant(gateway, headers)
        verify_maintenance(gateway, headers, run_id)
        verify_credit_history(gateway, headers)
        verify_database_state(postgres, account_count=3 if account_import else 1)
        gateway.verify_open_trace(2)
        verify_request_visibility(gateway, headers)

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
    parser.add_argument("--upstream-image", default="python:3.12-alpine", help="local mock upstream image with Python")
    parser.add_argument(
        "--binary-volume",
        help="use debug/agent2api-server from this local build-cache volume, mounted read-only",
    )
    parser.add_argument(
        "--trace-opens", action="store_true",
        help="trace filesystem opens in the disposable gateway with /usr/bin/strace from the image",
    )
    parser.add_argument(
        "--account-import", action="store_true",
        help="also test management account file import with an updated PostgreSQL-enabled binary",
    )
    args = parser.parse_args()
    try:
        smoke(
            args.image, args.postgres_image, args.binary_volume,
            trace_opens=args.trace_opens, upstream_image=args.upstream_image,
            account_import=args.account_import,
        )
    except (KeyError, OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        print(f"PostgreSQL gateway smoke failed: {error}", file=sys.stderr)
        for note in getattr(error, "__notes__", ()):
            print(note, file=sys.stderr)
        return 1
    print("PostgreSQL gateway passed panel, accounts, forwarding, history, assistant, maintenance, and restart checks.")
    if args.account_import:
        print("PostgreSQL account import and selective export passed merge, queue, encryption, and restart checks.")
    if args.trace_opens:
        print("Filesystem-open traces recorded no SQLite database or sidecar attempts.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
