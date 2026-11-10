# namigrate

MySQL 只读迁移启动门禁。在业务接流之前，用固定原生来源的同一独占物理会话读取 SQLx 历史，
拒绝未完成记录、已应用摘要变化、额外历史和待执行迁移。门禁完成后才由宿主决定业务准入。

导入 `nasa/namigrate`。本包借用已准备的 `natx.Source`，不拥有连接池、后台任务或关闭权。

## 接入与运行架构

先准备原生 MySQL `natx.Source`，显式设置正的 MaxSessions，再用 `namigrate-core` 冻结设置。
将来源、设置、嵌入迁移描述和 IgnoreExtra 交给 NewMySQLMigrationGate。声明在构造后不受原切片、
checksum 或候选设置修改影响。准备阶段仅核对声明与来源身份，不取池，不提前批准数据库历史。

```text
冻结来源与声明 → Run取得单个执行位 → 原Source借用独占会话
→ 只读当前库及catalog → 比较与门禁 → 行关闭与物理退役 → 最终日志 → 返回
```

Run 必须使用原 context，并发生在 listener Ready 和任何业务读写之前。它不操作应用共享 Gate。
配置、元数据和统一裁决见 [namigrate-core](../namigrate-core/README.md)，会话与关闭合同见
[natx](../natx/README.md)。

| 模式或选项 | 当前行为 |
| --- | --- |
| Validate | 只读 `_sqlx_migrations`，全部门禁通过才成功，Applied 固定为 0 |
| Disabled | 明确跳过核验，不取池，报告模式仍为 Disabled，不能称为历史已验证 |
| Apply | 构造返回 ErrApplyUnsupported，不执行或降级为 Validate |
| IgnoreExtra | 只允许源声明之外的成功历史，不允许绕过 dirty、摘要漂移或 pending |

Validate 保留父 context 的预算，不使用 LockTimeoutMS 给查询追加截止，也不按步骤重置期限。
调用方需要有限启动等待时，给原 context 设置总期限。AllowDirty=true、非法模式或超一年锁预算
先由核心设置拒绝，即使停用校验也不能安装这些声明。

## 历史、容量与失败

catalog 不存在视为空历史：没有嵌入项可通过，有嵌入项返回 Pending，不创建表或运行脚本。
catalog 必须为当前默认库的真实表，视图拒绝；无默认库或 autocommit 不为 1 也拒绝。
只读取 version、checksum、success，不保存 SQL 正文、description 或连接材料。

查询最多物化 16385 条以识别超限；版本文本最多 20 字节、摘要只允许 1 至 128 字节、success
必须为 0 或 1，超长值在数据库侧转换为空证据后拒绝。历史每侧上限、重复版本及声明加历史的
4MiB 逻辑预算遵守核心规则。客户端输出有界不表示数据库扫描耗时有界，原 context 仍须覆盖查询。

dirty、checksum drift、extra、pending 按顺序裁决，历史版本保留完整 int64。合法的空比较可以
通过；零值门禁返回 ErrInvalid。MigrationReport 只在整个读取及清理确认后返回有效摘要；失败
不交付可被误认成准入许可的报告。数据库在校验后仍可变化，本包不获取锁，也不承诺排斥并行 DDL。

本包只接受原生 `github.com/go-sql-driver/mysql.MySQLDriver` 来源。独立门禁不能在已有 SQL
事务或 Session 内运行，拒绝会锁存原作用域的失败，即使调用方忽略返回值也不能提交局部业务。

每个门禁及其值副本共享一个执行位，并发调用立即返回包含 ErrBusy 的 Backend 错误，不排队。
取消和 Source.Close 观察超时不释放正在查询、行关闭、驱动退役或最终日志中的责任。真实物理关闭
由原 Source 承担；首次关闭未确认会永久撤销来源会话能力，后续不能靠另一个成功 Close 覆盖该事实。
本包不重试查询，不更换来源，不执行 COMMIT、ROLLBACK、GET_LOCK、DDL 或历史写入。

SQL、驱动和物理关闭失败返回固定 Backend 摘要，原证据仅供宿主显式读取。元数据与比较失败交付
核心有限类别。不要按错误文本判断状态，也不能把响应超时解释为历史一致。

## 观测与边界

SourceIdentity 交付冻结来源代际，InFlight 表示真实执行位是否仍占用，不暴露池或改变资源所有权。
日志通过 nalog.For("namigrate")，使用原 context 的可选任务标识；准备、真实校验完成、明确停用、
固定类别拒绝、取消和恢复均可观察。拒绝使用有限固定来源限频，不输出版本、摘要、数据库名、SQL、
凭据或任意原错误正文。

宿主负责创建和关闭原来源、加载语义化迁移文件、选择业务版本与摘要算法、配置启动期限及业务准入。
本包不提供 MySQL apply、非事务 DDL 恢复或自动 dirty 处置；需要执行迁移时应由拥有明确执行与
提交合同的迁移任务负责，不能把本只读门禁当作数据库迁移执行器。
