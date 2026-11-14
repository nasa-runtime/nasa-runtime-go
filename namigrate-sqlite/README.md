# namigrate-sqlite

为 SQLite 事务迁移冻结有界脚本、SQLx 原文 SHA384 和严格递增的业务版本，并核对已有历史是否为计划的
连续前缀。它能拒绝未完成记录、已应用脚本被替换、额外历史，以及在较新记录之前补插旧迁移。
导入 `nasa/namigrate-sqlite`，Go 包名为 `namigratesqlite`。本组件当前提供纯内存计划与历史比较，
不连接数据库、读取历史表、执行脚本或授予事务及文件权限。

## 原文与不可变计划

`NewMigrationScript(MigrationScriptConfig)` 接受明确的 Version、Description、SQL 与 NonTransactional。
Version 表示真实业务 schema 序号，必须为正 int64；NonTransactional 必须为 false。脚本不从文件名、
目录顺序或时间推导版本和执行权限，迁移文件应使用语义化名称。

| 声明 | 边界 |
| --- | --- |
| Version | 1 至 int64 最大值 |
| Description | 1 至 1024 字节，合法 UTF8，无 NUL |
| SQL | 1 字节至 1MiB，合法 UTF8，无 NUL |
| NonTransactional | 只接受 false；true 返回核心 NonTransactionalEvidenceRequired，保留原业务版本 |

checksum 只按原 SQL 的 UTF8 字节计算 SHA384，与 SQLx Migration 的正文摘要相同。不会 trim、
统一换行、去除 BOM 或重写注释；空白与换行变化也会改变摘要。Version 和 Description 是独立声明，
不进入 SQL checksum。Go 的单脚本、描述与文本完整性约束是显式接入边界，不能据摘要算法一致推断
所有其它实现接受相同的输入范围。

`script.Metadata()` 返回 [namigrate-core](../namigrate-core/README.md) 的独立 EmbeddedMigration，
包含原 Version、48 字节 Checksum、Transactional=true 与 Reversible=false。`script.Snapshot()`
显式交付 Valid、原 Description、SQL 与独立 Checksum；修改快照不能改变原脚本。默认格式化和 JSON
不展开私有正文，显式快照包含 SQL，应由宿主控制其日志和访问范围。

`NewMigrationPlan(scripts)` 固定原脚本实例，版本必须严格递增且唯一，最多 1024 项，SQL 原文累计最多
16MiB；不自动排序或以重复项覆盖旧定义。每条描述仍受独立字节限制。输入在调用期间必须稳定，
返回后改写输入切片或公开脚本句柄不能重绑原计划。`plan.Metadata()` 每次返回完整有序元数据与独立摘要。
显式空计划合法；零值脚本和零值计划没有有效声明证据。

## 历史前缀与门禁

`plan.CheckHistory(applied)` 接受已读取的有序 `[]core.AppliedMigration`。每条 Version 为严格递增正数，
Checksum 恰好 48 字节，Success=false 始终保留未完成事实；每批最多 1024 条。调用期间不得修改输入。
这些字段约束只验证传入元数据，不证明真实数据库历史表的布局、类型、触发器或来源可信。

比较按以下顺序进行：

1. 拒绝非法、重复、无序或超限历史。
2. 沿核心合同依次拒绝 dirty、checksum drift 和 extra；不提供忽略这些事实的选项。
3. 要求已有成功记录逐项等于原计划的开头；例如计划 `[1, 2, 73]` 的历史 `[1, 73]` 不是合法前缀。

已有历史可以接续时返回不可变 `core.MigrationComparison`，仍可能有 Pending。
调用 `comparison.EnsureValid(false)` 会继续拒绝 Pending；`IsClean()` 只有全部声明已经匹配才为 true。
比较及快照都不保留可改写的输入摘要。检查成功不是数据库执行、真实提交或启动路由已经开放的凭据，
读取历史后的数据库仍可能改变；实际运行门禁必须在正确的锁和同一物理事务内读取、复验及执行。

ErrInvalid、ErrHistory 和 ErrHistoryPrefix 分别表达声明、历史形状与连续前缀拒绝。
容量和核心历史差异沿用 `core.MigrationError`，可显式用 errors.Is 核对 Capacity、Dirty、
ChecksumMismatch、Extra 或 Pending。默认错误不包含 SQL、描述、路径或数据库错误正文。

本入口不解析 SQL 语法或拆分多语句，不提供脚本发现、down 执行、原生迁移会话、历史表创建、锁、
DDL 应用、dirty 覆盖、后台重试或应用自动装配。声明事务性也不使脚本取得 BEGIN、COMMIT、PRAGMA
或历史表写入权限。
