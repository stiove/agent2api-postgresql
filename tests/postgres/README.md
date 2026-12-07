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

The repository tests cover storage operations. Gateway integration tests can use the same runner once the service backend is ready.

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
