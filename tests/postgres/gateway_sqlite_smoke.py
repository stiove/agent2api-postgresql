"""Verify the Docker gateway's SQLite compatibility path in a fresh container."""

import argparse
import json
import secrets
import subprocess
import sys
import time
import uuid


def docker(*args, timeout=30):
    result = subprocess.run(
        ["docker", *args], capture_output=True, text=True, timeout=timeout,
    )
    if result.returncode:
        raise RuntimeError(f"Docker {args[0]} failed with exit code {result.returncode}")
    return result.stdout


class Gateway:
    port = 13065

    def __init__(self, image):
        suffix = uuid.uuid4().hex[:12]
        self.name = f"agent2api-sqlite-smoke-{suffix}"
        self.home = f"/tmp/{self.name}"
        self.image = image
        self.username = "smoke-fixture-admin"
        self.password = secrets.token_urlsafe(24)

    def create(self):
        # An explicitly supplied local image, an isolated network namespace,
        # and a new writable layer are the only inputs to this gateway.
        docker(
            "create", "--pull", "never", "--name", self.name, "--network", "none",
            "--env", "AGENT2API_DB_BACKEND=sqlite",
            "--env", "AGENT2API_DATABASE_URL=",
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
            self.image,
        )

    def verify_isolation(self):
        info = json.loads(docker("inspect", self.name))[0]
        if info["HostConfig"]["NetworkMode"] != "none" or info["HostConfig"]["PortBindings"]:
            raise RuntimeError("Expected no external network or host port bindings")
        if any(mount["Type"] != "volume" for mount in info["Mounts"]):
            raise RuntimeError("Gateway has an unexpected filesystem mount")
        # The upstream Dockerfile's anonymous /data volume is automatically
        # created by Docker and removed with the test container. It is unused.
        if any(self.home.startswith(mount["Destination"].rstrip("/") + "/")
               or self.home == mount["Destination"] for mount in info["Mounts"]):
            raise RuntimeError("Gateway fixture data would overlap a volume")

    def request(self, path, *, method="GET", body=None, headers=None):
        args = [
            "exec", self.name, "curl", "--silent", "--show-error",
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

    def require(self, path, **options):
        status, payload = self.request(path, **options)
        if status != 200 or payload.get("success") is not True or not isinstance(payload.get("data"), dict):
            raise RuntimeError(f"{path} did not return a successful response (HTTP {status})")
        return payload["data"]

    def wait(self):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                status, payload = self.request("/health")
                if status == 200 and payload.get("status") == "ok":
                    return
            except (RuntimeError, ValueError, subprocess.TimeoutExpired):
                pass
            time.sleep(0.5)
        raise RuntimeError("Gateway fixture did not become healthy")

    def login(self):
        data = self.require(
            "/api/panel/login", method="POST",
            body={"username": self.username, "password": self.password},
            headers={"x-panel-auth-mode": "body"},
        )
        token = data.get("accessToken")
        if data.get("loggedIn") is not True or not token:
            raise RuntimeError("Gateway did not return a panel access token")
        return {"x-panel-token": token}

    def verify_storage(self, headers):
        debug = self.require("/api/debug", headers=headers)
        if debug.get("debugMode") is not False:
            raise RuntimeError("Expected debug mode to remain off in the gateway fixture")
        expected_file = f"{self.home}/agent2api.db"
        database = self.require("/api/storage", headers=headers)["database"]
        if database.get("available") is not True or database.get("file") != expected_file:
            raise RuntimeError("Gateway did not report its fresh SQLite database")
        docker("exec", self.name, "test", "-s", expected_file)


def smoke(image):
    gateway = Gateway(image)
    gateway.create()
    try:
        gateway.verify_isolation()
        docker("start", gateway.name)
        gateway.wait()
        status, _ = gateway.request("/api/config")
        if status != 401:
            raise RuntimeError(f"Unauthenticated config read returned HTTP {status}")
        headers = gateway.login()
        gateway.verify_storage(headers)
        original = gateway.require("/api/config", headers=headers)["locale"]
        locale = "en-US" if original == "zh-CN" else "zh-CN"
        gateway.require("/api/config", method="POST", body={"locale": locale}, headers=headers)
        if gateway.require("/api/config", headers=headers)["locale"] != locale:
            raise RuntimeError("Gateway did not apply the locale update")

        docker("restart", "--time", "10", gateway.name)
        gateway.wait()
        headers = gateway.login()
        if gateway.require("/api/config", headers=headers)["locale"] != locale:
            raise RuntimeError("Locale change did not persist after the gateway restart")
        gateway.verify_storage(headers)
    finally:
        docker("rm", "--force", "--volumes", gateway.name)
    print("SQLite gateway passed panel authentication, configuration persistence and isolation checks.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", help="local Agent2API Docker image tag or ID")
    args = parser.parse_args()
    try:
        smoke(args.image)
    except (KeyError, OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        print(f"SQLite gateway smoke failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
