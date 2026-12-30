# Agent2API PostgreSQL 更新历史

按北京时间记录二开版本的主要改动。文中的 v17、v18、v19 和 v20 指网关管理的 PostgreSQL 应用表结构版本。

## 3.7.10-pg-stiove0.8

2026-12-31

- 分离调试报文、请求记录和额度台账的写入锁，限制大报文并发写入数。请求按 ID 串行更新，日报按日期合并。统计写入失败时，限流和 API Key 用量可以单独入账。
- PostgreSQL 跟踪上游过期流水和即将到期的积分包，保留采样间隔内的过期信息。首次汇总时按请求活跃度复核历史数据，仅调整有日报、采样数和积分总额均可核对的记录。
- 福利兑换码的客户端标识与领取记录写入 PostgreSQL，支持并发合并和重启后回看。
- 增加 SQLite v45 快照导入 PostgreSQL v20 的工具，校验新增字段的默认值和重复导入结果。现有 PG 实例继续使用 v20。
- 统一管理面板和前端测试中的二开版本号，更新网关和归档恢复测试中的表结构版本与积分断言。
- 隔离验证通过。默认后端 1,568 项、启用 PostgreSQL 的后端 1,608 项、前端 200 项。另用网关自带的统计提取器验证了 v45 快照导入 v20、归档恢复和重复导入。

## 3.7.10-pg-stiove0.7

2026-12-30

- 跟进上游 Agent2API v3.7.9 与 v3.7.10（二开继续维护在 `beta` 分支并保留 `beta` 的 CI 触发）。主要更新：原生内置 GitHub Copilot 订阅提供商（设备码登录、自动续期、动态模型目录、多端点分流与配额查询）、16 款内置预置 API 提供商模板与阿里云百炼/火山方舟按量模板、全局与模型路由及分组「主力满载策略」、路由分组直接添加映射别名并沿用其思考等级与速度档位、模型/别名速度档位透传与追踪、手机端路由管理与更新中心、移动端指定网关 Key 连通测试与模型指纹检测、10 款人机验证引擎签到/领取、OpenRouter 余额查询、保留客户端自定义思考档位不被网关覆盖、Magpie 官方与推荐分类合并，以及插件开发文档与内置插件制作 Skill（1.0.17）同步更新。
- PG 表结构沿用 v20，无新增迁移；v3.7.8 到 v3.7.10 上游改动未新增原生 SQLite SQL，新增 Copilot 订阅提供商沿用 PG 账号存储。
- 合并冲突处理：路由工作台 `routing_workspace.rs` 保留二开 PG `edit_routing` 事务保存路径，并将上游新增 `KEY_ROUTING_BUSY_POLICY` 纳入 PG 全局设置持久化列表；README 与前端构建产物按合并源码重新生成。
- 隔离环境验证：PG feature lib 测试编译、二进制 check、默认 feature lib 测试编译均通过；默认 feature lib 单测 1568 项通过、0 失败，启用 `postgres-backend` 并配合一次性 PostgreSQL fixture 运行 1605 项测试通过、0 失败（含 PG 冷恢复与 v19→v20 归档恢复）；前端产物已随合并源码重建提交。
- 线上 WorkBuddy 国内版与国际版插件已由网关自动更新至官方当前最新版 `0.1.13` 与 `0.1.11`，签名校验通过并热加载就绪。

## 3.7.8-pg-stiove0.6

2026-12-29

- 跟进上游 Agent2API v3.7.8 及 `main` 最新提交（PR 指南 Skill、PR 模板与单主干协作说明；二开继续维护在 `beta` 分支并保留 `beta` 的 CI 触发）。v3.7.8（含 v3.7.5–v3.7.7）主要更新：新增管理面板安全入口、管理员改名、全局 IP 白名单与 Fail2ban 风格 IP 黑名单、三档调试报文模式、账号 FIFO 排队与耗时瀑布图、流式心跳与超时处理、密钥筛选、积分过期与用量拆分报表、语音转写与语音合成、Antigravity 独立多开、插件 ZIP 导出/导入与版本兼容预检、模型测试后台任务、表格冻结窗格与列宽交互优化，以及网关 Key 与核心配置防误删保护。
- PG 表结构从 v19 升到 v20：`debug_traffic` 新增 `capture_mode`、`error_attempts` 列；`account_credit_snapshots` 与 `account_credit_daily` 新增 `credit_expired` 列。启动时自动迁移，可沿用旧版 Compose 数据库直接升级。
- 安全与入口配置适配 PG：IP 黑白名单、安全入口与管理会话等持久化到 PG KV；配置写入与 `write_key_and_remove` 走 PG `ConfigStore` 并排除受保护 Key，避免误清空配置。
- 调试流量与积分报表适配 PG：`debug_traffic` 写入和读取新列；PG 积分报表输出 `creditExpired` / `totalCreditExpired` 并按活跃用户当日成功用量判定积分过期状态。
- 兼容冷恢复：支持将 schema v17–v19 的 PG 面板归档恢复到 v20 数据库，新增列由数据库默认值补齐；新增 v19 归档恢复到 v20 的集成测试。
- 隔离环境验证：默认 feature 下 lib 单测 1524 项全部通过、二进制 check 通过；启用 `postgres-backend` 并配合一次性 PostgreSQL fixture 运行时 1561 项测试全部通过（含 v20 与 v19→v20 冷恢复）；前端产物重建零差异。

## 3.7.4-pg-stiove0.5

2026-12-20 · [PG 合并提交](https://github.com/stiove/agent2api-postgresql/commit/462fddec)

- 模型指纹记录支持在 PostgreSQL 中保存、查询和删除。并发保存的记录在网关重启后仍可读取。
- 积分报表补充现有及已删除账号的名称和提供商。来源报表支持按日期读取，调试开关可单独写入 PostgreSQL。
- 路由组支持自动纳入同一提供商的新账号并保留排除名单。自动签到迁移为符合条件的旧计划补上 WorkBuddy 国际版。
- 沿用 PG 表结构 v19。隔离验证通过了从 `3.6.11-pg-stiove0.4` 升级、回退和再次升级。
- GitHub 首页改为二开项目介绍，增加简体中文入口。 [README 提交](https://github.com/stiove/agent2api-postgresql/commit/3b81c0f)

## 3.6.11-pg-stiove0.4

2026-12-16 · [PG 合并提交](https://github.com/stiove/agent2api-postgresql/commit/fe9a204b)

- PG 表结构从 v18 升到 v19，支持记录和筛选客户端 IP，并可分别清理请求日志与用量报表。
- 从保留的请求记录补齐历史客户端的模型用量，缺少旧 IP 时显示为「未记录 IP」。
- 适配上游配置与后台任务改动，兼容 v17、v18 的 PostgreSQL 面板归档恢复。

## 3.6.8-pg-stiove0.3

2026-12-12 · [PG 合并提交](https://github.com/stiove/agent2api-postgresql/commit/10a9e110)

- PG 积分报表支持从余额下降计算消耗，按天处理充值和余额恢复，并区分累计额度与余额账户。
- 本地直连历史支持设备名称修改、重复上报去重和生成速度统计。
- PG 表结构从 v17 升到 v18，持久化任务插件的人机验证权限。

## 3.6.6-pg-stiove0.2

2026-12-11 · [PG 路由修复](https://github.com/stiove/agent2api-postgresql/commit/791c2cb3)

- 跟进上游 3.6.6，继续使用 PG 表结构 v17。
- 修复路由工作台保存配置时报「账号数据库不可用（数据库未打开）」的问题。全局路由设置和账号顺序在同一事务提交。

## 3.6.4-pg-stiove0.1

2026-12-09 · [PG 存储与迁移基础](https://github.com/stiove/agent2api-postgresql/commit/55978932)

- 提供以 PostgreSQL 18 为主库的 Docker 部署，使用 PG 应用表结构 v17。
- 账号、面板与路由配置、请求日志和用量统计可读写 PostgreSQL。密钥文件、插件和附件保存在网关资产目录。
- 提供 SQLite 快照导入、PG 面板归档导出和空库恢复工具。
