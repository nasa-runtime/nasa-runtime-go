# namigrate-sqlite

为SQLite事务迁移冻结有界脚本、SQLx原文SHA384和严格递增的业务版本，在与业务Mapper相同的
[natx-sqlite](../natx-sqlite/README.md) 来源内验证或应用整批计划。已有历史必须是计划的连续前缀，
未完成记录、已应用脚本被替换、计划外历史及回插旧迁移均阻断运行。
Apply在同一个IMMEDIATE原生事务中执行全部pending脚本并登记历史，确认COMMIT后才交付成功；
Validate只读核验并真实ROLLBACK，Disabled跳过数据库。导入 `nasa/namigrate-sqlite`，
Go包名为 `namigratesqlite`。组件不拥有Source的关闭权，也不自动开放业务路由。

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
读取历史后的数据库仍可能改变；下述运行门禁会在原维护互斥和同一物理事务内重新读取、复验及执行。

ErrInvalid、ErrHistory 和 ErrHistoryPrefix 分别表达声明、历史形状与连续前缀拒绝。
容量和核心历史差异沿用 `core.MigrationError`，可显式用 errors.Is 核对 Capacity、Dirty、
ChecksumMismatch、Extra 或 Pending。默认错误不包含 SQL、描述、路径或数据库错误正文。

## 同源运行门禁

`RunGate(ctx, source, plan, settings)` 使用冻结的 `core.MigrationSettings`，默认整批执行预算为30秒。
`RunGateWithTimeout(ctx, source, plan, settings, executionTimeoutMS)` 可以显式收紧或提高执行预算。
SQLite的锁等待及执行预算均为1至3600000毫秒，Disabled也须通过声明核对；核心设置允许的更大锁预算
不能直接用来扩大SQLite上限。父context及Source的 `OperationTimeout` 仍限制整个调用。

计划构造时已固定供Native使用的完整批次，RunGate在任何宿主context方法前固定原Source、计划和模式。
不从文件、目录或配置自动发现脚本。已有业务借用、同源环境事务或其它后端SQL域一律拒绝，
即使调用方吞掉声明错误或Disabled拒绝，原业务Root仍保留rollback-only。运行不取得Source关闭权，
同源并发运行经原维护门串行，每个调用仍受Source总调用容量和自身预算约束。

| 模式 | 实际行为 |
| --- | --- |
| Disabled | 核对声明、独立SQL域、原Source与预算，不借出物理连接、不读取历史、不执行或解析SQL |
| Validate | 同一BEGIN DEFERRED核验真实SQLx布局与全部历史，拒绝dirty、drift、extra、非连续前缀和pending；确认ROLLBACK后成功 |
| Apply | 同一BEGIN IMMEDIATE核对历史，只执行连续pending，固定历史创建/记录与全部脚本共同确认COMMIT |

成功返回完整 `core.MigrationReport`，Applied只计本次确认应用项。幂等Apply返回Applied=0，仍确认物理COMMIT；
空Apply创建并提交空历史表。Disabled不证明数据库已匹配，Validate也不保证未来数据库不会改变。
运行诊断由实际持有Source、维护门和原生责任的natx-sqlite发出，使用固定有界nalog事件；
适配层在Native返回后只转换确定字段，不附加终态IO或重试。Disabled的终态日志仍在原Source及文件引用责任内。
Source自身的初始化会准备受检连接；Disabled不撤销或替代这项已有生命周期工作。

Native每次核验 `_sqlx_migrations` 的真实表、固定六列、相关schema对象和完整有序记录，
不接受同名view、额外用户index或trigger。全部pending脚本及成功历史处于同一未提交事务，
提交前再次核验历史和main外键完整性。SQLite自身逐条解析多语句，支持trigger内部的分号；
脚本不取得事务控制、历史写、附加库、TEMP/虚表、独立PRAGMA或危险文件/扩展函数权限。
Go拒绝未绑定占位符，不把缺失参数当NULL；查询结果直接消费且不交付集合。
完整历史最多1024项、固定布局复制最多64KiB、记录复制最多512KiB；列名使用SQLx规范小写，
表名和类型按ASCII大小写不敏感核对。具体原生边界见natx-sqlite的迁移说明。

## 错误与真实提交证据

失败返回零 `core.MigrationReport`，没有部分应用成功数；已经执行的脚本不会自动重放。
`MigrationGateError.Kind()` 和 `errors.Is(err, core.Dirty)` 等保留中立历史分类，
`Details()` 显式交付独立版本、版本集合或被拒绝的SQLite锁预算。错误匹配 `ErrHistoryPrefix` 表示
已有成功历史不是计划连续前缀；`ErrExecutionTimeout` 表示执行预算声明非法。
SQLite的InvalidLockTimeout按一小时上限裁决，不能用核心构造设置的更宽上限重新解释此拒绝。

`failure.Evidence()` 返回独立的 `MigrationExecutionEvidence` 及包装证据是否可用，字段包括
Begun、MayHaveChanged、CommitAttempted、Committed、RolledBack与首个查询NativeCode。
包装存在不表示BEGIN或SQL已经执行，须逐项检查真实字段。可显式 `errors.As` 获取原Native错误，
但改写外部视图不能改变GateError保留的事实。默认fmt、JSON和slog不展开SQL、描述、路径、
业务版本、checksum或原错误正文。

错误或取消仍等待独立受保护的真实ROLLBACK；清理、事务连续性或提交未知先停止原来源并禁用缓存复用，
随后等待真实原生关闭。引擎自动结束事务不等于已取得ROLLBACK收据。即使迟到取消或日志失败导致交付错误，
已经确认的Committed=true也会保留，不能把错误返回解释为已回滚或据此重放。适配层不会用独立读快照
与另一个业务事务拼接Apply。首次写前开启原来源缓存隔离，真实裁决后推进保守代际；外部绕过owner的写入
不属于缓存隔离保证。

组件不提供脚本发现、down执行、非事务迁移、dirty覆盖、忽略extra、定制历史表、跳过锁、后台重试
或应用自动装配。业务应在开放路由或执行工作负载前显式运行门禁，失败时保持业务关闭。
