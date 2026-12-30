# Agent2API PostgreSQL

[简体中文](docs/README.zh-CN.md) · [Changelog (Chinese)](CHANGELOG.md)

Agent2API PostgreSQL is the `stiove` fork of Agent2API for self-hosted gateway deployments. It runs the headless gateway with PostgreSQL as its primary database. The management panel still handles provider accounts, model mappings, routing groups and gateway keys from the browser.

## PostgreSQL support

- **Configuration and accounts.** PostgreSQL stores gateway and routing settings, API keys, account order and encrypted account records. Reuse the matching account key when migrating or restoring an instance.
- **Requests and usage.** Request logs, daily usage, credit history and task state use PostgreSQL. Request logs and usage reports can be cleared independently.
- **Migration and restore.** The repository includes tools for importing a consistent SQLite snapshot and restoring a PostgreSQL panel archive into a new database.
- **Gateway files.** Keep the gateway asset directory alongside the database volume. It holds file-based assets such as credential key files, installed plugins and attachments.

## Quick start

| Goal | Entry point |
| --- | --- |
| Deploy a new gateway with PostgreSQL 18 | Set up the environment using the [Docker guide](docs/postgresql-docker.zh-CN.md#初始化), then build from source with [docker-compose.postgres.yml](docker-compose.postgres.yml). The Compose image is `agent2api-postgresql:local`. |
| Upgrade an existing PostgreSQL gateway | Use the [Docker deployment and upgrade guide](docs/postgresql-docker.zh-CN.md#已有-postgresql-实例升级) to reuse the database and gateway assets. |
| Migrate from SQLite or restore a PostgreSQL archive | Follow the [migration and recovery guide](tools/postgres-migration/README.md) for compatible snapshots and restore commands. |
| Run database integration checks | Use the [PostgreSQL test fixture](tests/postgres/README.md) with a disposable database. |

## Versions and license

The `beta` branch contains the PostgreSQL fork. In a version such as `3.7.10-pg-stiove0.7`, `3.7.10` is the upstream Agent2API version and `pg-stiove0.7` is the fork revision.

Based on [Agent2API](https://github.com/aimod-cc/Agent2API) by `aimod-cc` and upstream contributors. Licensed under [AGPL-3.0](LICENSE).
