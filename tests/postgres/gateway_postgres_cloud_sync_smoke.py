"""Exercise PostgreSQL cloud sync through the panel and a disposable WebDAV service."""

import argparse
from contextlib import ExitStack
import json
import re
import secrets
import subprocess
import sys
import time
import uuid

from gateway_postgres_smoke import (
    UPSTREAM_KEY, PostgresGateway, docker, fixture_account, postgres_value,
    require_check, start_postgres, track_container, verify_account,
)


PORT = 18181
USER = "fixture-dav-user"
GROUP = "/dav/cloud-fixture/v1/smoke"
ARTIFACTS = ["snapshot.json", "account.key.enc", "manifest.json"]

WEBDAV = r"""
from base64 import b64encode
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
import json
import sys

port, user, password, group, *artifacts = sys.argv[1:]
authorization = 'Basic ' + b64encode(f'{user}:{password}'.encode()).decode()
root = Path('/tmp/cloud-sync-fixture')
root.mkdir()
collections = ['/dav', '/dav/cloud-fixture', '/dav/cloud-fixture/v1', group]

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def reply(self, status, payload=b''):
        self.send_response(status)
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def target(self):
        if self.headers.get('Authorization') != authorization:
            self.reply(401)
            return None
        return urlsplit(self.path).path.rstrip('/')

    def do_PROPFIND(self):
        path = self.target()
        if path is not None:
            self.reply(207 if path in collections and self.headers.get('Depth') == '0' else 404)

    def do_MKCOL(self):
        path = self.target()
        if path is not None:
            self.reply(201 if path in collections[1:] else 404)

    def artifact(self):
        path = self.target()
        if path is None:
            return None
        prefix = group + '/'
        component = path.removeprefix(prefix)
        if path == component or component not in artifacts:
            self.reply(404)
            return None
        return component

    def do_PUT(self):
        name = self.artifact()
        if name is None:
            return
        size = int(self.headers.get('Content-Length', '0'))
        if not 0 < size <= 1024 * 1024:
            self.reply(400)
            return
        (root / name).write_bytes(self.rfile.read(size))
        with (root / 'puts').open('a', encoding='utf-8') as order:
            order.write(name + '\n')
        self.reply(201)

    def do_GET(self):
        name = self.artifact()
        if name is None:
            return
        path = root / name
        if not path.is_file():
            self.reply(404)
            return
        contents = path.read_bytes()
        if name == 'snapshot.json' and (root / 'corrupt').exists():
            contents = bytes([contents[0] ^ 1]) + contents[1:]
        self.reply(200, contents)

ThreadingHTTPServer(('127.0.0.1', int(port)), Handler).serve_forever()
"""


def start_webdav(cleanup, postgres, image, password):
    container = docker(
        "create", "--pull", "never", "--name", f"agent2api-pg-webdav-{uuid.uuid4().hex[:12]}",
        "--network", f"container:{postgres}", "--entrypoint", "python", image,
        "-B", "-c", WEBDAV, str(PORT), USER, password, GROUP, *ARTIFACTS,
    ).strip()
    track_container(cleanup, container)
    info = json.loads(docker("inspect", container))[0]
    require_check(info["HostConfig"]["NetworkMode"] == f"container:{postgres}"
                  and not info["HostConfig"]["PortBindings"] and not info["Mounts"],
                  "WebDAV fixture is outside the disposable namespace or has host storage")
    docker("start", container)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            docker("exec", container, "python", "-c",
                   f"import socket; socket.create_connection(('127.0.0.1',{PORT}), 1).close()")
            return container
        except RuntimeError:
            time.sleep(0.2)
    raise RuntimeError("WebDAV fixture did not become ready")


class CloudGateway(PostgresGateway):
    def request(self, path, **options):
        if not path.startswith("/api/cloud-sync"):
            return super().request(path, **options)
        method = options.get("method", "GET")
        args = ["exec", self.container, "curl", "--silent", "--show-error", "--noproxy", "*",
                "--max-time", "35", "--write-out", "\n%{http_code}", "--request", method]
        if "body" in options:
            args += ["--header", "Content-Type: application/json", "--data-binary", json.dumps(options["body"])]
        for key, value in options.get("headers", {}).items():
            args += ["--header", f"{key}: {value}"]
        try:
            response = docker(*args, f"http://127.0.0.1:{self.port}{path}", timeout=45)
        except RuntimeError as error:
            raise RuntimeError(f"{method} {path} failed: {error}") from error
        content, _, status = response.rpartition("\n")
        return int(status), json.loads(content)


def smoke(image, postgres_image, python_image, binary_volume):
    dav_password = secrets.token_urlsafe(24)
    sync_password = secrets.token_urlsafe(24)
    with ExitStack() as cleanup:
        postgres = start_postgres(cleanup, postgres_image, uuid.uuid4().hex[:12])
        dav = start_webdav(cleanup, postgres, python_image, dav_password)
        gateway = CloudGateway(image, postgres, binary_volume=binary_volume)
        gateway.create()
        track_container(cleanup, gateway.container)
        gateway.verify_isolation()
        docker("start", gateway.container)
        gateway.wait()
        status, _ = gateway.request("/api/cloud-sync/upload", method="POST")
        require_check(status == 401, "Unauthenticated cloud upload was accepted")
        headers = gateway.login()
        gateway.verify_storage(headers)
        account, _ = fixture_account(gateway, headers)
        require_check(re.fullmatch(r"[a-zA-Z0-9_-]+", account) is not None, "Unexpected fixture account ID")

        def require_cloud(path="", **options):
            data = gateway.require("/api/cloud-sync" + path, headers=headers, **options)
            require_check(all(secret not in json.dumps(data) for secret in (dav_password, sync_password, UPSTREAM_KEY)),
                          "Cloud sync response returned a fixture credential")
            return data

        settings = {
            "provider": "webdav", "enabled": True, "autoSync": False,
            "webdavBaseUrl": f"http://127.0.0.1:{PORT}/dav", "webdavUsername": USER,
            "webdavPassword": dav_password, "syncPassword": sync_password,
            "remoteRoot": "cloud-fixture", "profile": "smoke",
        }
        saved = require_cloud(method="PUT", body=settings)
        require_check(saved["webdav"]["hasPassword"] and saved["hasSyncPassword"] and not saved["autoSync"],
                      "Cloud settings flags did not persist")
        require_check(postgres_value(postgres, """
            SELECT value::json->'webdav'->>'password' LIKE 'enc1:%'
                AND value::json->>'syncPassword' LIKE 'enc1:%' FROM agent2api.kv WHERE key = 'cloudSync'
        """) == "t", "PostgreSQL did not encrypt the saved cloud credentials")
        require_cloud("/test", method="POST", body=settings)
        require_check(require_cloud("/remote")["empty"], "New WebDAV target was not empty")
        gateway.require("/api/config", method="POST", headers=headers, body={"locale": "zh-CN"})
        postgres_value(postgres, """
            INSERT INTO agent2api.logs (ts,level,category,message)
            VALUES (1,'info','cloud-local-log','fixture'::bytea);
            INSERT INTO agent2api.kv (key, value) VALUES ('accountCredentialEpoch', repeat('a', 64))
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
        """)
        uploaded = require_cloud("/upload", method="POST")
        require_check(uploaded["status"] == "uploaded" and uploaded["rows"]["accounts"] == 1,
                      "Cloud upload receipt is missing the fixture account")
        require_check(docker("exec", dav, "cat", "/tmp/cloud-sync-fixture/puts").splitlines() == ARTIFACTS,
                      "WebDAV artifact/manifest order differs")
        remote = require_cloud("/remote")
        require_check(remote["compatible"] and not remote["keyRequired"] and remote["hasKeyArtifact"]
                      and remote["snapshotId"] == uploaded["snapshotId"], "Remote preview has the wrong revision or key")

        row_hash = f"SELECT md5(data) FROM agent2api.accounts WHERE id = '{account}' AND data LIKE 'enc1:%'"
        original = postgres_value(postgres, row_hash)
        require_check(len(original) == 32, "Uploaded account was not encrypted in PostgreSQL")
        gateway.require("/api/config", method="POST", headers=headers, body={"locale": "en-US"})
        gateway.require(f"/api/accounts/{account}", method="PATCH", headers=headers, body={"name": "Local before restore"})
        before = postgres_value(postgres, row_hash)
        require_check(len(before) == 32 and before != original, "Account edit did not reach PostgreSQL")
        docker("exec", dav, "touch", "/tmp/cloud-sync-fixture/corrupt")
        status, response = gateway.request("/api/cloud-sync/download", method="POST", headers=headers)
        require_check(status == 502 and "sha256" in json.dumps(response), "Artifact tampering was accepted")
        require_check(postgres_value(postgres, row_hash) == before
                      and postgres_value(postgres, "SELECT value FROM agent2api.kv WHERE key = 'accountCredentialEpoch'") == 'a' * 64,
                      "Rejected download changed the account or credential epoch")
        docker("exec", dav, "rm", "/tmp/cloud-sync-fixture/corrupt")

        downloaded = require_cloud("/download", method="POST")
        require_check(downloaded["status"] == "downloaded" and downloaded["snapshotId"] == uploaded["snapshotId"],
                      "Cloud download did not apply the uploaded revision")
        verify_account(gateway, headers, account)
        require_check(gateway.require("/api/config", headers=headers)["locale"] == "zh-CN"
                      and postgres_value(postgres, "SELECT value FROM agent2api.kv WHERE key = 'locale'") == '"zh-CN"',
                      "Download did not reload the restored configuration")
        require_check(postgres_value(postgres, row_hash) == original, "Download changed the archived account data")
        require_check(postgres_value(postgres, """
            SELECT length(value) = 64 AND value <> repeat('a', 64)
                AND EXISTS(SELECT 1 FROM agent2api.logs WHERE category = 'cloud-local-log')
            FROM agent2api.kv WHERE key = 'accountCredentialEpoch'
        """) == "t", "Cloud restore did not replace the credential epoch and retain local logs")
        safety = downloaded["safetyBackup"]
        require_check(re.fullmatch(r"[a-zA-Z0-9_.-]+\.json", safety) is not None, "Invalid safety backup filename")
        docker("exec", gateway.container, "test", "-s", f"{gateway.home}/backups/{safety}")
        require_check(require_cloud()["status"]["lastAction"] == "download", "Download status was not published")
        gateway.assert_no_sqlite()
    print("PostgreSQL cloud sync passed panel authentication, WebDAV upload, tamper rejection and download.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", help="local PostgreSQL gateway image or runtime image with --binary-volume")
    parser.add_argument("--postgres-image", default="postgres:18-alpine")
    parser.add_argument("--python-image", default="python:3.12-alpine")
    parser.add_argument("--binary-volume", help="local Docker volume containing debug/agent2api-server")
    args = parser.parse_args()
    try:
        smoke(args.image, args.postgres_image, args.python_image, args.binary_volume)
    except subprocess.SubprocessError:
        print("PostgreSQL cloud sync smoke failed while running a fixture command.", file=sys.stderr)
        return 1
    except (KeyError, OSError, RuntimeError, ValueError) as error:
        print(f"PostgreSQL cloud sync smoke failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
