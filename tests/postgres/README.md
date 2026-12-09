# PostgreSQL integration fixture

Run from the repository root with Python 3 and Docker Compose v2:

```sh
python tests/postgres/with_postgres.py
```

The fixture starts PostgreSQL 18 in a uniquely named Compose project on an automatically assigned loopback port. The smoke check verifies a non-superuser application role, password authentication over TCP, and a transaction rollback. The account integration test uses a separate database owned by the same disposable role so it can verify whole-queue operations while other tests write their own account rows. The project and its volume are removed after the run.

To run a host integration test against the fixture, pass its command after `--`. The harness supplies a synthetic connection URL in `AGENT2API_TEST_POSTGRES_URL` to that command and returns the command's exit status. For example, to check that the handoff is available:

```sh
python tests/postgres/with_postgres.py -- python -c "import os; assert os.environ['AGENT2API_TEST_POSTGRES_URL'].startswith('postgresql://')"
```

To run the PostgreSQL repository tests from a machine with the Rust toolchain and build dependencies installed, run this command from the repository root:

```sh
python tests/postgres/with_postgres.py -- cargo test --manifest-path desktop-tauri/src-tauri/Cargo.toml --locked -p agent2api-server --lib --features postgres-backend server::db::postgres -- --include-ignored
```

The repository tests cover backend storage operations. The process-level smoke checks below exercise the headless gateway.

Use `--container-only` to keep PostgreSQL inside the disposable container network namespace. The child command receives `AGENT2API_TEST_POSTGRES_CONTAINER` and `AGENT2API_TEST_POSTGRES_CONTAINER_URL`. Pass the container ID to `docker run --network container:<id>` and use the container URL inside the test container. The harness omits the host URL in this mode.

```sh
python tests/postgres/with_postgres.py --container-only -- sh -c 'docker run --rm --network "container:$AGENT2API_TEST_POSTGRES_CONTAINER" postgres:18-alpine psql "$AGENT2API_TEST_POSTGRES_CONTAINER_URL" -Atc "SELECT current_database()"'
```

## SQLite gateway compatibility

Pass a local, Docker-compatible Agent2API image to the gateway smoke check.

```sh
python tests/postgres/gateway_sqlite_smoke.py aimodcc/agent2api:3.6.3
```

The check starts a fresh container with SQLite selected, a private network namespace, and a new data directory in the container's writable layer. It verifies that config requests require authentication, signs in with a fixture administrator, updates the locale, and confirms the change survives a restart. It checks the SQLite file and verifies debug mode is off before and after the restart. The container's disposable filesystem and anonymous volumes are removed at the end.

## PostgreSQL gateway

Build a local PostgreSQL-enabled image and pass its tag to the smoke check.

```sh
docker build --build-arg AGENT2API_POSTGRES=1 -t agent2api-postgres-test .
python tests/postgres/gateway_postgres_smoke.py agent2api-postgres-test
```

The fixture starts a dedicated PostgreSQL container and uses only its private network namespace. The gateway selects PostgreSQL with `AGENT2API_DB_BACKEND=postgresql` and the fixture's `AGENT2API_DATABASE_URL`. The check exercises panel configuration, accounts, model setup, request forwarding against a local upstream, history and reports, assistant forks, and manual maintenance. It verifies the persisted state and administrator session after restart. It also checks the sanitized rejection of incorrect database credentials and inspects the gateway's disposable filesystem for the SQLite database and its sidecars. Add `--account-import` to check account merge, queue order, encryption, and transactional rollback.

For a locally compiled Linux gateway in a Docker build-cache volume, pass the local stock runtime image and `--binary-volume <volume>`. The fixture executes `debug/agent2api-server` from that read-only volume and retains an independent writable data directory.

To verify SQLite file-open attempts, add `--trace-opens` and use a local test image that includes `/usr/bin/strace`. This PowerShell command adds it to the stock runtime image.

```powershell
@'
FROM aimodcc/agent2api:3.6.3
RUN apt-get update && apt-get install -y --no-install-recommends strace && rm -rf /var/lib/apt/lists/*
'@ | docker build --pull=false -t agent2api-postgres-smoke-strace:fixture -

python -B tests/postgres/gateway_postgres_smoke.py agent2api-postgres-smoke-strace:fixture --binary-volume a2api-pg-dev-target --trace-opens
```

The test requires a trace probe for each launch and checks `open`, `openat`, `openat2` and `creat` on startup, restart, and failed PostgreSQL authentication.

## Encrypted PostgreSQL panel archive

```sh
python tests/postgres/gateway_postgres_archive_smoke.py agent2api-postgres-test
```

This separate fixture downloads an encrypted archive from the running gateway and restores it using the recovery command in a disposable container with matching keys. It verifies the restored PostgreSQL rows and sequence positions, tests a wrong archive password and an occupied target, and checks for SQLite file artifacts. It also accepts `--binary-volume` for a locally compiled Linux gateway.

## PostgreSQL cloud sync

```sh
python tests/postgres/gateway_postgres_cloud_sync_smoke.py agent2api-postgres-test
```

The fixture runs a local WebDAV server in the disposable network namespace. It verifies panel authentication, upload with the manifest written last, rejection of a modified artifact, and application of a valid snapshot. It also checks that the active panel session and local logs remain usable after the restore.
