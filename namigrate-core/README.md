# namigrate-core

以同一套规则裁决数据库迁移声明与执行历史，在执行新脚本或开放业务前识别未完成记录、历史摘要变化、
额外历史和待执行迁移。核心只比较有界元数据，不连接数据库、保存 SQL 正文或执行 DDL。

导入 `nasa/namigrate-core`，Go 包名为 `namigrate_core`；也可显式使用别名 `migration`。

## 比较与门禁

后端提供 `EmbeddedMigration` 与 `AppliedMigration`，调用 `CompareMigrations` 后得到不可变结果。
输入在调用期间不得并发修改；函数返回后不保留输入切片或 checksum。Snapshot 的列表和指针均为独立副本。

| 事实 | 含义 |
| --- | --- |
| Pending | 声明存在，但没有成功执行记录的版本，升序排列 |
| Extra | 存在成功执行记录，但声明中不存在的版本，升序排列 |
| ChecksumDrift | 成功记录与对应声明摘要不同的最小版本 |
| Dirty | Success=false 的最小版本，包括声明之外的未完成记录 |

这些事实可以同时存在。`EnsureApplicable(ignoreExtra)` 按 dirty、checksum drift、extra 的顺序拒绝，
允许 pending 留给后端执行；`EnsureValid(ignoreExtra)` 在这些检查之后继续拒绝 pending。
`ignoreExtra=true` 只允许额外的成功历史，不忽略 dirty 或 drift，不改变比较结果与 IsClean。

只有已构造且四类差异全空的结果 IsClean 才为 true。零值没有完成比较的证据，不能用来批准启动或执行。
真实数据库在读取历史后仍可能变化，后端必须在正确的锁和原物理会话内读取、复验与执行。

版本完整保留 int64，包括零、负数和边界值。每侧最多 16384 项，版本必须唯一，checksum 必须为
1 至 128 字节；两侧合计按每条 32 字节加 checksum 字节计量，最多 4MiB。重复版本、空或过长摘要
返回 InvalidMetadata，集合或总预算越界返回 Capacity。不能依赖输入顺序覆盖重复记录。

checksum 是不透明字节，本包不选择 SQL 摘要算法、不规范化内容。Reversible 与 Transactional
保留为声明字段，不参与摘要比较，也不授予回滚、非事务执行或重放权限。迁移文件应使用语义化名称；
业务版本由后端明确提供，不能把内部批次标签或文件日期当成执行证据。

## 冻结设置

`DefaultMigrationSettings()` 返回 Validate、30000 毫秒、AllowDirty=false 的候选；
`NewMigrationSettings` 验证并冻结，后续修改候选和 Snapshot 不影响原设置。

| 设置 | 合同 |
| --- | --- |
| Mode | Disabled、Validate、Apply；零值非法 |
| LockTimeoutMS | 0 至 31536000000 毫秒，最多一年 |
| AllowDirty | 只能为 false，即使 Disabled 也拒绝 true |

`ParseMigrationMode` 只接受精确的 `disabled`、`validate`、`apply`，不 trim、不按未知值停用校验。
合法模式下先拒绝 dirty 覆盖，再检查锁预算。`LockTimeBudget` 将有效正毫秒转换为时长；零值表示
不追加锁截止，后端仍必须保留原 context 的取消与期限，不能使用 Background 替换。

Disabled 是后端的运行声明；创建设置本身不会关闭已有门禁、开放业务或获取任何数据库权限。

## 错误与完成事实

`MigrationError` 用固定类别交付有限版本和预算事实。NewMigrationError 拒绝与类别矛盾的字段组合，
Pending 和 Extra 的版本列表必须非空、严格升序且唯一。Details 返回独立副本；普通格式化只输出固定
类别，不展开版本、SQL、schema、endpoint 或任意原错误。`errors.Is(err, migration.Dirty)` 等可识别类别。
原 cause 只供宿主显式读取；主动遍历错误链时由宿主负责原错误方法及其材料边界。
InvalidLockTimeout 可以记录零预算被要求正数的后端阶段拒绝，也可以记录超过一年的预算；这不改变
MigrationSettings.LockTimeoutMS=0 表示不追加锁截止的合法语义。NonTransactionalTimeout 携带原版本
和正的阶段毫秒，不能代替实际 SQL、探针或物理关闭已经退出的证据。

MigrationReport.Valid 只检查模式与计数是否自洽：只有 Apply 可声明正的应用数量，应用数不能超过
声明数。它不是数据库提交凭据，不能把事务内执行、响应超时或未确认提交记成已完成迁移。

本包不提供 catalog、SQL 分割、迁移文件加载、锁、重试、后台任务或非事务 DDL 恢复。后端应明确同会话
锁、提交结果、取消后真实驱动退出和弃置连接责任；未知副作用与 dirty 记录始终需要数据库事实核实。
