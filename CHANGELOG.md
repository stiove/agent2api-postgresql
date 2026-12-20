# Agent2API PostgreSQL 更新历史

按北京时间记录二开版本的主要改动。文中的 v17、v18 和 v19 指网关管理的 PostgreSQL 应用表结构版本。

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
