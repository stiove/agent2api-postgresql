# Docker 单实例 PostgreSQL 迁移

使用仓库中的 `docker-compose.postgres.yml`。它构建含 PostgreSQL 支持的网关，使用独立 PostgreSQL 18 数据卷和数据库所有者账号。数据库只接入 Compose 的内部网络，网关另接可访问提供商的网络。SQLite 部署仍可使用原有 Compose 文件。

## 已有 PostgreSQL 实例升级

`3.7.10-pg-stiove0.8` 沿用应用表结构 v20（v20 在调试报文表增加采集模式与错误尝试记录列，并为积分快照及日汇总增加过期积分列），可沿用 `3.7.10-pg-stiove0.7`、`3.7.8-pg-stiove0.6` 或 `3.7.4-pg-stiove0.5` 的 Compose 项目、数据库、网关资产目录和账号密钥直接升级（从 v19 升级时启动会自动迁移到 v20）。注意旧版 v19 镜像会因数据库结构版本高于程序支持版本而拒绝启动，回退前请先备份数据库。

## 初始化

在仓库外建一个受保护的目录，存放部署环境文件、迁移副本和备份。创建一个独立的空目录作为新的网关资产目录。在环境文件设置以下变量。

| 变量 | 值 |
| --- | --- |
| `AGENT2API_PG_ADMIN_PASSWORD` | PostgreSQL 初始化管理员密码。单独生成并保存在私有环境文件 |
| `AGENT2API_PG_PASSWORD` | 应用数据库所有者的密码。用 `openssl rand -hex 32` 生成 64 位十六进制字符串 |
| `AGENT2API_PG_DATA_DIR` | 新网关资产目录的绝对路径 |
| `AGENT2API_BIND_IP` | 默认 `127.0.0.1`。正式供局域网访问时使用实际宿主机地址，例如 `192.168.31.25` |
| `AGENT2API_PORT` | 默认 `3065`。如需同时验证，用独立的端口和隔离数据 |
| `AGENT2API_ACCOUNT_KEY` | 旧部署若已使用此变量，保留原值 |
| `TZ` | 新部署默认 `Asia/Shanghai`，已有部署指定原时区可保持报表日期边界一致 |
| `AGENT2API_TRUSTED_PROXIES` | 可选，可信反向代理的 CIDR 列表，多个网段用逗号分隔。默认使用直连地址 |
| `AGENT2API_TLS_CERT`、`AGENT2API_TLS_KEY` | 可选，启用 Compose 中的证书目录挂载后，同时设置两个容器内路径，例如 `/tls/fullchain.pem` 和 `/tls/privkey.pem` |

Windows PowerShell 可用 `[Convert]::ToHexString([System.Security.Cryptography.RandomNumberGenerator]::GetBytes(32))` 生成应用数据库密码。先确认该项目的 PostgreSQL 卷是新建的。已有项目的角色密码由 PostgreSQL 管理，改环境文件不会改库内密码。

以下命令使用独立 Compose 项目。将环境文件路径替换为实际路径。

```sh
docker compose --env-file /srv/private/agent2api.env -f docker-compose.postgres.yml -p agent2api-pg config --quiet
docker compose --env-file /srv/private/agent2api.env -f docker-compose.postgres.yml -p agent2api-pg up -d --wait postgres
docker compose --env-file /srv/private/agent2api.env -f docker-compose.postgres.yml -p agent2api-pg build gateway
```

新站可以直接启动网关。导入 SQLite 时，先用同一镜像完成建表，保持网关停止。

```sh
docker compose --env-file /srv/private/agent2api.env -f docker-compose.postgres.yml -p agent2api-pg run --rm --no-deps gateway --init-postgres-schema
```

恢复 PostgreSQL 面板导出的 `.a2ab` 时，使用从未初始化的空库和匹配密钥，按[加密归档恢复](../tools/postgres-migration/README.md#encrypted-panel-archive-restore)操作。

如果现有备份是 SQLite 网关导出的 `.a2ab` 或旧 `.sql`，先在独立且断网的原版 SQLite 网关中利用面板恢复，再把恢复后的 SQLite 库做成只读迁移快照。使用能解密原账号的匹配密钥，并等原版迁移和历史整理完成后再取快照。

## 导入旧库

以下步骤适用于 **SQLite 应用表结构 v45 → PostgreSQL 应用表结构 v20**。先用 `PRAGMA user_version` 确认 SQLite 快照版本。导入器会校验两端的表结构、字段和行数据，并检查 v18 至 v20 新增字段的默认值。已运行 PG 版本的实例直接按上方升级流程更新网关。

1. 在隔离环境先跑完整演练。正式迁移时停止旧网关和写入方，保留原容器、镜像、环境文件和数据目录。用 SQLite Backup API 或已关闭且已完成 WAL 检查点的库文件制作独立快照。请使用与 v45 兼容的网关完成后台历史整理，见[存储清单](postgresql-storage-inventory.md)。
2. 将全部匹配的密钥文件、已注册插件版本目录、插件注册表、UMID 和附件复制到新的资产目录。保留文件所有权与可执行位。环境变量或独立挂载提供的密钥和文件按原方式配置到新容器。SQLite 主库和 WAL、SHM、journal 留在原数据目录和独立快照中。
3. 使用能访问 Docker 内部网络 `agent2api-pg_database` 的 Linux 工具容器或受控迁移主机。迁移工具需要 Python 3.11 或以上、SQLite 3.37 或以上、`psql` 和同平台的 PostgreSQL 版 `agent2api-server`。使用下方命令从已构建镜像中提取二进制，制作工具容器，并为 libpq 准备独立的密码文件。
4. 先验证源库，再导入新建的专用空库。对同一快照重跑且收到 `already_identical`，即完成逐表比对。数据库大时需要为快照、暂存与备份预留空间。完整工具选项见[迁移手册](../tools/postgres-migration/README.md)。

```sh
docker build -t agent2api-pg-migration-client - <<'DOCKERFILE'
FROM postgres:18
RUN apt-get update && apt-get install -y --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*
DOCKERFILE

extractor=$(docker create agent2api-postgresql:local)
docker cp "$extractor:/usr/local/bin/agent2api-server" /srv/private/migration/agent2api-server
docker rm -v "$extractor"
```

用私有编辑器创建 `/srv/private/migration/pgpass`，按 `postgres:5432:agent2api:agent2api:<应用密码>` 填写一行。将独立的 SQLite 快照保存到 `/srv/private/snapshot/agent2api.db`。从仓库根目录运行以下命令。在工具容器内给密码文件设为 `0600` 并给提取的二进制设为可执行，可以兼容不保留 POSIX 权限的宿主文件系统。

```sh
docker run --rm --network agent2api-pg_database --entrypoint sh \
  --env PGHOST=postgres --env PGUSER=agent2api \
  --mount "type=bind,source=$PWD/tools/postgres-migration,target=/tools,readonly" \
  --mount type=bind,source=/srv/private/snapshot,target=/snapshot,readonly \
  --mount type=bind,source=/srv/private/migration,target=/migration,readonly \
  agent2api-pg-migration-client -ec '
    install -m 0600 /migration/pgpass /tmp/pgpass
    install -m 0700 /migration/agent2api-server /tmp/agent2api-server
    export PGPASSFILE=/tmp/pgpass
    python3 -B /tools/import_snapshot_v20.py /snapshot/agent2api.db \
      --stats-extractor /tmp/agent2api-server --check-source
    python3 -B /tools/import_snapshot_v20.py /snapshot/agent2api.db \
      --stats-extractor /tmp/agent2api-server --database agent2api
  '
```

## 验收、切换和回滚

先用隔离数据库和资产副本验证管理员登录、`/api/storage` 后端、账号、统计和插件。隔离演练时，用新项目和测试环境文件重复初始化，给 Compose 增加如下覆盖文件。用 `docker compose exec gateway` 在测试容器内访问 `http://127.0.0.1:3065`。

```yaml
services:
  gateway:
    networks: !override [database]
    ports: !reset []
```

使用支持 `!override` 的 Compose 2.24.4 或以上版本。正式启动使用正式项目和正式环境文件。确认原 `3065` 端口已释放，数据文件与密钥匹配，并用演练通过的同一镜像启动。

```sh
docker compose --env-file /srv/private/agent2api.env -f docker-compose.postgres.yml -p agent2api-pg up -d --no-build gateway
```

登录正式面板核对存储后端为 PostgreSQL，验证账号、报表、Sonus 插件版本和 UMID 状态。PostgreSQL 网关更新使用新构建且验收通过的自定义 Docker 镜像。启用正式外部访问前若需回滚，先停止 PostgreSQL 网关，再启动原 SQLite 容器。PostgreSQL 已接受新写入、处理后台任务或产生外部操作时，先停止写入并保留数据库与文件备份，核对差量后再决定切回方式。现场保留原数据库卷及 Docker 镜像。
