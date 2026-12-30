# Agent2API PostgreSQL 二开版

[English](../README.md) · [更新历史](../CHANGELOG.md)

这是 `stiove` 维护的 Agent2API 二开版，面向用 Docker 自托管网关的用户。服务端使用 PostgreSQL 存储主要数据，浏览器面板可管理提供商账号、模型映射、路由组和网关 Key。

## PostgreSQL 适配

- **配置和账号**写入 PostgreSQL，包括网关与路由设置、网关 Key、账号排序和加密后的账号记录。迁移或恢复时沿用匹配的账号密钥。
- **请求和用量**使用 PostgreSQL 保存，包括请求日志、每日用量、积分历史和任务状态。请求日志与用量报表可分别清理。
- **迁移与恢复**提供 SQLite 一致性快照导入工具，也支持将 PG 面板导出的归档恢复到新库。
- **网关资产**使用独立目录保存，包含密钥文件、已安装的插件和附件。迁移实例时同时保留该目录和数据库卷。

## 快速开始

| 要做的事 | 入口 |
| --- | --- |
| 新建 PostgreSQL 18 网关 | 按 [Docker 初始化说明](postgresql-docker.zh-CN.md#初始化) 准备环境，再用 [docker-compose.postgres.yml](../docker-compose.postgres.yml) 从源码构建。Compose 镜像名为 `agent2api-postgresql:local`。 |
| 升级已有 PG 网关 | 查看 [Docker 部署与升级说明](postgresql-docker.zh-CN.md#已有-postgresql-实例升级)，沿用现有数据库和网关资产目录。 |
| 从 SQLite 迁移或恢复 PG 归档 | 查看[迁移与恢复手册](../tools/postgres-migration/README.md)，确认快照版本和导入方法。 |
| 在隔离数据库跑集成测试 | 查看 [PostgreSQL 测试说明](../tests/postgres/README.md)。 |

## 版本和许可

PG 二开代码维护在 `beta` 分支。以 `3.7.10-pg-stiove0.7` 为例，`3.7.10` 是合入的上游版本，`pg-stiove0.7` 是二开版本标识。

基于 `aimod-cc` 与贡献者维护的 [Agent2API](https://github.com/aimod-cc/Agent2API)，使用 [AGPL-3.0](../LICENSE) 许可证。
