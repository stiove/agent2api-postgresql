# Agent2API PostgreSQL migration tools

## Current PostgreSQL gateway

For a standalone SQLite schema v45 snapshot and a fresh PostgreSQL application schema v20 database, use `import_snapshot_v20.py`. Run the source check first, then import with the gateway stopped. The importer checks the same 32 application tables as the v17 importer and verifies the added columns against their v18–v20 defaults. See the [Docker migration guide](../../docs/postgresql-docker.zh-CN.md#导入旧库).

```sh
python tools/postgres-migration/import_snapshot_v20.py /path/to/stopped-snapshot.db --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v20.py /path/to/stopped-snapshot.db --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

## Source checks and earlier schema versions


`snapshot_audit.py` inventories a standalone SQLite backup of Agent2API v3.6.3 (SQLite schema 45). It prints schema metadata, row identity rules, foreign keys and reviewed sequence high-water marks. It never prints application rows, default expressions, credentials or raw request bodies. The structural hash compares the reviewed metadata only. It does not establish row parity or certify an input database as safe to import.

```sh
python tools/postgres-migration/snapshot_audit.py /path/to/stopped-snapshot.db --strict
python tools/postgres-migration/snapshot_audit.py /path/to/stopped-snapshot.db --strict --count-rows
```

Use a standalone backup made from a stopped instance or via the [SQLite Backup API](https://www.sqlite.org/backup.html). SQLite 3.37 or newer is required. The auditor opens the snapshot read-only and refuses a file with a WAL, shared-memory or rollback-journal sidecar. It must be run against a stable copy. The row count option can scan large tables. Exit code 2 in strict mode means at least one review finding. Exit code 1 means the snapshot could not be audited.

Current audit coverage includes account order via implicit `rowid`, public pagination identifiers, deleted-high-water values for automatic sequences, foreign-key parents and the tables lazily created for account credit tracking. Strict mode flags unsupported schema versions, absent required tables and unsupported table or trigger shapes.

`import_kv.py` is the first import slice, limited to the Agent2API key-value table. It copies every KV row, including the reserved keys used by code beyond the configuration repository. It verifies exact key/value equality before commit. A retry against an identical target is a no-op. A different nonempty target is refused and left intact. Keep the PostgreSQL test target offline from the application while testing an import. The tool requires initialized PostgreSQL application schema v1, UTF-8 and a `psql` executable available on PATH. Set `PGHOST` and `PGUSER` explicitly. Use a [libpq password file](https://www.postgresql.org/docs/18/libpq-pgpass.html) or equivalent local setup for authentication. Pass a target database name, without credentials, to `--database`.

```sh
python tools/postgres-migration/import_kv.py /path/to/stopped-snapshot.db --check-source
python tools/postgres-migration/import_kv.py /path/to/stopped-snapshot.db --database agent2api_migration_fixture
```

For initialized PostgreSQL schema v2, use `import_accounts_and_kv.py` to import both domains together.

```sh
python tools/postgres-migration/import_accounts_and_kv.py /path/to/stopped-snapshot.db --check-source
python tools/postgres-migration/import_accounts_and_kv.py /path/to/stopped-snapshot.db --database agent2api_migration_fixture
```

The combined importer validates the source account projections and copies the encrypted `enc1:` data verbatim. It refuses malformed envelopes and legacy plaintext. Complete the upstream account encryption on a private copy before retrying. The importer never reads the account key. Retain the original `account.key` or equivalent key configuration separately and verify decryption at application acceptance. Source `rowid` becomes `storage_order`, and the importer restarts the PostgreSQL identity above the largest imported order within the same transaction. Run as the owner of the target schema and its identity sequence. An identical retry leaves the identity and revisions alone. A partially populated target or conflicting data is refused unless both domains already match the source.

Initialized PostgreSQL schema v3 can import encrypted accounts, KV and event logs in the same transaction.

```sh
python tools/postgres-migration/import_accounts_kv_and_logs.py /path/to/stopped-snapshot.db --check-source
python tools/postgres-migration/import_accounts_kv_and_logs.py /path/to/stopped-snapshot.db --database agent2api_migration_fixture
```

The importer preserves log IDs, signed millisecond timestamps, the routine flag, nullable log data and the exact UTF-8 message bytes, including zero bytes. It keeps the original `logsNextId` KV entry and sets the PostgreSQL next log ID to the greater of that watermark and the highest imported ID plus one, with a minimum of one. It applies the watermark even if the source logs table is empty after pruning. The importer rejects a malformed or unrepresentable counter. It streams log rows directly to PostgreSQL without a workstation staging file. A source validation failure, a conflicting target or a failed parity check prevents the transaction from committing. An identical replay leaves both identities intact.

Initialized PostgreSQL schema v4 adds assistant sessions and image attachments to the same transaction.

```sh
python tools/postgres-migration/import_assistant_snapshot.py /path/to/stopped-snapshot.db --check-source
python tools/postgres-migration/import_assistant_snapshot.py /path/to/stopped-snapshot.db --database agent2api_migration_fixture
```

This importer preserves the original message JSON text, title flag, nullable model and reasoning fields, timestamps, and attachment bytes. It encodes reviewed SQLite text fields as UTF-8 bytes for the v4 columns that allow embedded zero bytes. A raw zero byte in a field that must stay PostgreSQL TEXT is rejected. Sessions are inserted before their images under the target foreign key. Orphaned source images prevent import. Both tables participate in existing-target checks and exact comparison before the transaction commits.

Initialized PostgreSQL schema v6 adds request details, historical daily statistics, upstream debug traffic and downstream raw request bodies to the same transaction. Use Python 3.10 or later and the matching agent2api-server executable built with the postgres-backend feature. Run the importer while the target gateway is stopped.

~~~sh
python tools/postgres-migration/import_snapshot_v6.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v6.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
~~~

The server executable runs a read-only SQLite decoder in a subprocess. The importer sends decoded rows through pipes and keeps them out of progress reports. Request history keeps its original row IDs, including duplicate request correlation IDs. New request IDs continue above the SQLite automatic sequence watermark. Daily rows retain stored totals and per-dimension data even when older detail rows have expired. Traffic keeps the original content bytes, stored sizes, optional response fields and row IDs for sorting same-time entries. Those two PostgreSQL identities continue above their largest surviving SQLite row IDs.

The importer compares all nine tables before committing. An identical retry is a no-op, and a conflicting target causes the transaction to roll back. The earlier entry points remain specific to initialized PostgreSQL schema versions v1 through v4. The v6 entry point covers the nine tables described above. The source auditor also inventories tables scheduled for subsequent migration slices.

Initialized PostgreSQL schema v7 adds API key usage and account limiter events to the same import. It preserves the original row IDs, request deduplication IDs, and the SQLite sequence high-water marks left by deleted entries. The entire batch of eleven tables must pass comparison before commit. Use the v6 entry point for a v6 target.

```sh
python tools/postgres-migration/import_snapshot_v7.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v7.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Initialized PostgreSQL schema v8 adds check-in history to the import transaction. It preserves the original row IDs, the deleted-row sequence high-water mark, and history for accounts that were removed. The importer keeps messages and errors as UTF-8 bytes, preserving the distinction between NULL and empty values. SQLite integer flags keep their boolean meaning.

```sh
python tools/postgres-migration/import_snapshot_v8.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v8.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Initialized PostgreSQL schema v9 adds local-direct references and collection checkpoints to the same transaction. It preserves file paths, request IDs and device metadata as their original UTF-8 bytes, and retains references whose request detail rows have expired. The imported rows hold metadata about external files. Carry those files separately when they must remain available.

```sh
python tools/postgres-migration/import_snapshot_v9.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v9.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Initialized PostgreSQL schema v10 adds account balance observations to the same transaction. It preserves last successful and attempted query timestamps, the raw usage and diagnostic payloads, and the stored double-precision balance. Observations for removed accounts retain their original keys. The unlimited flag follows the SQLite reader's interpretation of a nonzero integer.

```sh
python tools/postgres-migration/import_snapshot_v10.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v10.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Initialized PostgreSQL schema v11 adds model recency and its backfill cursor. It preserves the source model bytes, timestamps, and saved cursor. During the request insert, the transaction disables the two model recency triggers to keep the saved history. It enables them again before verifying and committing the imported data.

```sh
python tools/postgres-migration/import_snapshot_v11.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v11.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Initialized PostgreSQL schema v12 adds maintenance runs and their items. It preserves the item positions, raw payloads, nullable fields, and retry references to pruned runs. The source check rejects items whose parent run is missing.

```sh
python tools/postgres-migration/import_snapshot_v12.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v12.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Initialized PostgreSQL schema v13 adds the five credit history tables. It preserves wallet snapshots, the account registry, daily credit aggregates, completed rollup days, and the registry backfill marker. The SQLite credit tracker creates these tables as needed, so any of them can be missing in the source. The corresponding PostgreSQL table is verified as empty. Stored floating-point values are compared by their binary representation.

```sh
python tools/postgres-migration/import_snapshot_v13.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v13.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Initialized PostgreSQL schema v14 adds daily balance samples. It imports each sample at its original timestamp and preserves the unit, nullable credit usage, and binary floating-point values. If the daily tracker never created the SQLite table, the corresponding PostgreSQL table is verified as empty.

```sh
python tools/postgres-migration/import_snapshot_v14.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v14.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Initialized PostgreSQL schema v15 adds task plugins, jobs, and runs. It preserves encrypted job fields, schedule and run status, both forms of trigger metadata, and the run identity high-water mark. Jobs may reference an uninstalled plugin. The importer verifies that each run has its parent job.

```sh
python tools/postgres-migration/import_snapshot_v15.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v15.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Initialized PostgreSQL schema v16 adds legacy coding submissions and thread settings. It preserves the scope and thread keys, submission state, nullable turn ID, and sandbox setting.

```sh
python tools/postgres-migration/import_snapshot_v16.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v16.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Initialized PostgreSQL schema v17 adds tool image jobs and files. It preserves job ownership, reservation size, deadline, expiry, and file bytes. The importer verifies each file has a job and checks that the source table inventory is covered, including SQLite tables created on demand.

```sh
python tools/postgres-migration/import_snapshot_v17.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --check-source
python tools/postgres-migration/import_snapshot_v17.py /path/to/stopped-snapshot.db \
  --stats-extractor /path/to/agent2api-server --database agent2api_migration_fixture
```

Reports include scope, status and verified counts only.

## PostgreSQL archive and gateway files

Update a PostgreSQL gateway by building a Docker image with `AGENT2API_POSTGRES=1` and recreating the container from that image. The panel keeps upstream in-place updates disabled in PostgreSQL mode because an upstream binary may lack PostgreSQL support.

Stop the gateway before backup so the database and its filesystem assets describe the same state. Use Python 3.11 or newer and a PostgreSQL client that supports the server version. Set `PGHOST`, `PGPORT`, `PGUSER`, and `PGPASSFILE` for the dedicated database role. The command accepts a database name and keeps connection details out of its output.

```sh
python tools/postgres-migration/operator_backup.py create \
  --database agent2api --data-dir /srv/agent2api/data \
  --bundle /srv/private-backups/agent2api-2026-12-07
python tools/postgres-migration/operator_backup.py verify \
  --bundle /srv/private-backups/agent2api-2026-12-07
```

For the local Sonus fix, pass `--sonus-pack` with its registered package ID and `--sonus-version 0.1.2-local.1`. The tool checks the active registry entry, package manifest, and entry file. Use `--umid-dir native-helpers/qoder-umid/1.1.89` when the gateway uses that managed UMID component. The tool checks the presence and, on POSIX, the executable mode of the runtime helper. After restoring onto the same platform and architecture, use the gateway to verify the installed package, UMID status, and a complete Sonus stream.

The bundle contains a custom-format PostgreSQL archive, a copy of the gateway data directory, and a manifest of sizes and SHA-256 digests. It omits the root `agent2api.db` file and its SQLite WAL, shared-memory and journal sidecars. It preserves keys present in the data directory. Keep environment-supplied keys, external mounts and deployment configuration separately. The bundle holds unencrypted copies of database rows and key files. Store it in protected storage, using an account with appropriate filesystem permissions.

On POSIX the tool preserves file and directory modes and ownership. The account running it needs the corresponding ownership permissions. Use the same numeric UID and GID when restoring the container and retain permissions when moving a bundle between hosts. Windows verifies contents and relies on destination ACLs. For Linux containers, create and restore on Linux to preserve mode and ownership end to end. The tool rejects symbolic links and junctions inside the data tree. If a deployment uses these for an external mount, preserve the external files and their mount configuration.

Restore a bundle from a trusted source into a fresh, empty database and a new, non-overlapping data directory. The database role should own the restore destination. The tool uses one `pg_restore` transaction and verifies the resulting schema.

```sh
python tools/postgres-migration/operator_backup.py restore \
  --database agent2api_restored --data-dir /srv/agent2api/recovered-data \
  --bundle /srv/private-backups/agent2api-2026-12-07
```

Keep the prior database and data volume available until a test startup with the restored pair succeeds. When a restore is interrupted, inspect the destination database before retrying. A newly committed schema can be verified separately. A partial or failed rehearsal can be repeated with a fresh destination database and data directory.

## Encrypted panel archive restore

The gateway's PostgreSQL panel export creates a password-protected `.a2ab` archive. Restore it while the recovery gateway is stopped, using a new dedicated database that has never been initialized by Agent2API. The connection role must own that database. Set `AGENT2API_DATABASE_URL` to the recovery database and `AGENT2API_PROXY_HOME` to the private recovery data directory containing the matching key files or configured key sources. Keep the archive password in a private UTF-8 file.

```sh
agent2api-server --restore-postgres-archive /srv/private-backups/gateway.a2ab /run/secrets/archive-password
```

The command checks the archive and key match, then initializes the schema and restores reviewed table data and sequence positions in one transaction. It rotates the account credential epoch and clears archived access and refresh sessions. After recovery, sign in again with the restored administrator credentials. The filesystem bundle above preserves the matching keys, plugin files and UMID component.

The v4 test suite also dumps the imported PostgreSQL schema with `pg_dump -Fc` and restores it into an empty fixture database with `pg_restore --single-transaction`. It verifies the restored rows against the SQLite snapshot and compares all three account and log sequence states. Application files and keys are outside this database archive.

Run the synthetic tests from the repository root:

```sh
python -m unittest discover -s tools/postgres-migration
python tests/postgres/with_postgres.py --container-only -- python -m unittest discover -s tools/postgres-migration
```

Set `AGENT2API_TEST_OFFLINE_STATS_BIN` to the matching native executable to include the v6 through v17 end-to-end restore tests. For a Linux debug build in the Docker volume `a2api-pg-dev-target`, use the PowerShell commands below. The extractor container sees only the read-only build volume and the synthetic snapshot. Each test restores the archive into a fresh database in the disposable PostgreSQL container. The v17 test verifies all thirty-two reviewed application tables, ten sequences, and the two recency triggers.

```powershell
$env:AGENT2API_TEST_OFFLINE_STATS_DOCKER_VOLUME = 'a2api-pg-dev-target'
python -B tests/postgres/with_postgres.py --container-only -- python -B -m unittest discover -s tools/postgres-migration -p 'test_import_snapshot_v*_acceptance.py' -v
Remove-Item Env:AGENT2API_TEST_OFFLINE_STATS_DOCKER_VOLUME
```
