# Agent2API PostgreSQL 二开规划

把当前 Agent2API Docker 部署的全站应用数据库迁到 PostgreSQL，保留现有账号、配置、历史和 Sonus 修复。首版支持单网关实例。启用 PostgreSQL 后，它是全站应用数据唯一的读写后端，包括管理面板、网关 API、助手和后台任务，运行不需要 `agent2api.db`。实现进度和验收范围见[存储清单](postgresql-storage-inventory.md)，初始化、导入和切换步骤见[Docker 迁移手册](postgresql-docker.zh-CN.md)。

开发基线为 Agent2API [v3.6.3](https://github.com/aimod-cc/Agent2API/releases/tag/v3.6.3)，提交 [8711222](https://github.com/aimod-cc/Agent2API/commit/8711222031b2282656aba44a2d13a3cd7b1ef1ca)。实现时从该版本建立开发分支，保留上游许可与来源说明，安排独立提交以便跟进上游。

## 存储设计

现有 `Db::with` 和 `Db::with_mut` 直接暴露 `rusqlite::Connection`，读写由同一个连接的锁串行保护。按业务逐步抽出账号、配置、任务和统计存储接口，在 SQLite 上先验证行为一致，再接入 PostgreSQL。参见[现有数据库实现](https://github.com/aimod-cc/Agent2API/blob/v3.6.3/desktop-tauri/src-tauri/server/src/server/db/mod.rs)。

### 全站覆盖边界

实现阶段按基线的数据库架构逐表建立迁移清单，并纳入后续上游新增的表。SQLite 表、索引、视图、触发器、约束、序列和迁移记录都要有明确的迁移或替代实现。

| 应用数据 | PostgreSQL 覆盖范围 |
| --- | --- |
| 设置、鉴权与账号 | 管理员和持久化会话、网关 API Key、账号与凭据、启停及队列顺序、提供商和模型配置、模型映射、路由、代理、脱敏、留存等持久化设置 |
| 请求与统计 | 请求明细、事件日志、上下游原始报文、日报、用量与配额流水、余额与积分记录、模型活跃记录 |
| 任务与助手 | 签到、凭据维护、计划任务、任务执行与历史、助手会话、生成图片与工具作业的数据库记录 |
| 扩展和同步 | 数据库里的插件任务、状态、设置和授权，备份恢复、云同步、客户端直连用量的入库记录 |

已有持久化文件继续随数据目录备份，如插件包和清单、UMID、图片或附件、`account.key`。读取第三方客户端自有的 SQLite 文件，以及离线导入旧库，属于外部输入。旧版 SQLite 兼容入口和桌面端默认值可保留，但 PostgreSQL 模式不创建、不打开也不回写 Agent2API 的 SQLite 主库。

- **后端选择**：启动时显式选择 SQLite 或 PostgreSQL，拟用 `AGENT2API_DB_BACKEND` 和 `AGENT2API_DATABASE_URL`。PostgreSQL 用 Rust 异步连接池，优先评估 `sqlx::PgPool`。独立维护 DDL、索引和版本迁移。连接或迁移失败时明确报错，避免悄悄回退到另一套数据。
- **账号和配置**：保留 ID、加密凭据、未知 JSON 字段、时间戳、启停状态和队列顺序。用显式顺序列代替 SQLite `rowid`，区分新增和普通编辑的排序行为。凭据续期使用带版本条件的更新。队列重排放在事务内。SQLite 更新钩子的缓存和云同步通知改为事务提交后触发。参见[账号存储](https://github.com/aimod-cc/Agent2API/blob/v3.6.3/desktop-tauri/src-tauri/server/src/server/core/account_store/sql.rs)。
- **统计与任务**：迁移请求明细、日志、日报、用量、签到、任务和助手数据。保留分页游标，导入后重设自增序列。通过唯一约束、条件写入和事务防止重复领取任务或重复入账。验证 JSON 投影、时区、空值和分页边界。调试正文继续按现有开关采集，日常保持关闭。参见[请求统计实现](https://github.com/aimod-cc/Agent2API/blob/v3.6.3/desktop-tauri/src-tauri/server/src/server/request_stats/sql.rs)和 [PostgreSQL 事务隔离](https://www.postgresql.org/docs/18/transaction-iso.html)。
- **文件和备份**：保留数据目录挂载，用于插件、UMID、附件和 `account.key`。使用私有网络上的专用数据库及角色，连接串和密钥由部署环境提供。为 PostgreSQL 设计备份与恢复入口，明确旧 SQLite 面板备份的导入方式。用于读取其他客户端数据的 SQLite 只读功能继续使用 SQLite。参见[现有备份实现](https://github.com/aimod-cc/Agent2API/blob/v3.6.3/desktop-tauri/src-tauri/server/src/server/db/backup.rs)。

## 实施顺序与验收

| 阶段 | 工作 | 完成标准 |
| --- | --- | --- |
| 1. 盘点与基准 | 盘点表、触发器、SQLite 专用 SQL 和文件依赖。记录账号与报表在代表性负载下的读取延迟 | 每张表都有迁移、重建或跳过的理由。SQLite 回归测试通过 |
| 2. 核心存储 | 接入连接池，移植配置、账号、鉴权、API Key、路由和凭据更新 | PostgreSQL 环境可登录、读取账号和转发模型请求。并发续期不会覆盖新凭据 |
| 3. 完整服务端 | 移植统计、日志、签到、调度、助手和备份。提供隔离的 Compose 测试环境 | 双后端通过同一套行为测试。并发领取不重复，统计不重复入账，分页不漏记录 |
| 4. 迁移演练 | 实现离线导入工具，先用合成数据测坏行和中断，再用本机快照演练 | 行数、摘要、引用、聚合和序列通过核对。测试备份可以恢复 |
| 5. 切换 | 停写、取最终快照、导入并对账，随后恢复原网关地址的流量 | 账号、配置、历史和插件验收通过，Sonus 正常收尾，旧库可回滚 |

前两阶段完成后可演示核心路径。全站验收必须用没有 `agent2api.db` 的干净运行目录，验证账号和模型管理、网关转发、请求明细与报表、助手、签到、调度、插件、同步和备份恢复。检查 PostgreSQL 写入与重启后的数据留存，确认运行目录未生成 SQLite 主库，并模拟 PostgreSQL 断开时的失败行为。通过上述验收、迁移对账和回滚演练后，再切换当前 Docker 网关。多实例和高可用另立阶段。

## 迁移与回滚

1. **准备快照。** 使用停写后的 SQLite 快照，或通过 SQLite 的一致性备份机制获取在线副本。记录源库版本、摘要和行数。备份 `account.key`、插件注册表与版本目录、UMID、附件和 Compose 配置。现有数据库、备份、日志正文、密钥和环境文件都留在本机。清理后已删除的调试正文不从旧备份重新导入。参见 [SQLite 一致性备份](https://www.sqlite.org/backup.html)。
2. **离线导入。** 源库只读，目标使用新建的隔离数据库。逐表定义列和类型，保持加密字段、ID、时间单位与队列顺序。未知表或不可转换的数据应报告并中止。以快照摘要标记迁移运行，失败后从干净的隔离目标重跑。演练环境关闭真实签到、续期等后台操作。
3. **对账与验收。** 按稳定主键比较行数和规范化摘要，核对管理员登录、原网关 Key、账号、模型、请求分页、日报、用量和签到记录。凭据仅在进程内验证可解密。保留 Qoder 国际版 Sonus 本地插件 `0.1.2-local.1` 和 UMID，核对 WASM 的 SHA-256，实测流式与非流式调用。用同等数据量、并发与留存策略比较两个后端的延迟，包含大图片请求场景。
4. **上线与回滚。** 先暂停请求及后台写入，导入最终快照并验收。开放流量前失败时，使用原镜像和 SQLite 快照恢复。若 PostgreSQL 已接受新写入，先停写并备份 PostgreSQL，再对账并决定如何补回差量，避免丢失新增数据。分别演练 SQLite 恢复和 `pg_dump` / `pg_restore`，恢复时使用匹配的文件与密钥。参见 [PostgreSQL 备份工具](https://www.postgresql.org/docs/18/app-pgdump.html)。
