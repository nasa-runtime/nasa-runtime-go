# namigrate

固定原生 MySQL 来源的迁移启动门禁。Validate 只读核对数据库历史，Apply 在同一物理会话锁内
执行冻结 SQL 并维护 SQLx catalog；宿主在门禁成功后决定业务准入。DDL 可能部分提交，失败与取消
始终保留原事实，不自动重试或把回滚解释成所有数据库变更已经撤销。

导入 `nasa/namigrate`。本包借用已准备的 natx.Source，不拥有连接池、后台任务、关闭权或应用共享 Gate。

## 初始化与模式

先准备原生 `github.com/go-sql-driver/mysql.MySQLDriver` 来源，显式设置正的 MaxSessions，再使用
[namigrate-core](../namigrate-core/README.md) 冻结 MigrationSettings。把来源、设置、Scripts 或
Embedded、IgnoreExtra 交给 NewMySQLMigrationGate；构造只核对和冻结声明，不取池或执行 SQL。

| 模式 | 行为 |
| --- | --- |
| Validate | 只读 `_sqlx_migrations`，不获取锁、不建表，全部差异通过才成功，Applied 为 0 |
| Disabled | 明确跳过核验，不取池，报告仍为 Disabled，不能称为历史已验证 |
| Apply | 持同会话锁核对历史，创建或审计 catalog，按版本升序执行 pending Scripts |

Embedded 与非空 Scripts 必须只选一种。Apply 需要真实脚本，非空 Embedded 返回
ErrApplyUnsupported；空脚本集合允许创建空 catalog。IgnoreExtra 只允许源声明之外的成功历史，
不能忽略 dirty、checksum drift 或 pending 校验。默认设置为 Validate、30000 毫秒、AllowDirty=false；
非法模式、dirty 覆盖或超过一年的锁预算由核心拒绝。

Run 必须发生在 listener Ready 和任何业务读写之前；它不替宿主开放路由。已有 SQL 事务或 Session
不能调用独立门禁，拒绝先锁存原作用域失败，忽略返回值也不能继续提交混入独立连接动作的业务。

## 冻结脚本与原始摘要

NewMigrationScript 接收明确的 Version、Description 和 SQL，冻结原始 UTF8 字节，并生成与 SQLx
相同的 48 字节 SHA384。换行、BOM、注释和空白完整保留，不 trim、不重排、不拆分多语句。

描述允许 1 至 1024 UTF8 字节，SQL 允许 1 至 1MiB；均不含 NUL。每份门禁最多 16384 个脚本，按
每项 32 字节加描述与正文长度计量，总量最多 16MiB，重复版本和零值脚本拒绝。版本完整保留 int64；
迁移文件由宿主使用语义化名称，不从日期或内部标签推导身份。

脚本和列表在安装后不可改变原门禁。Metadata 只交付独立版本与摘要，Validate 不保留 SQL 正文；
Apply 冻结脚本句柄并按版本排序，原对象被重新赋值也不改变已安装脚本。Snapshot 是明确需要正文时
的完整视图；普通格式化只输出固定类型。NonTransactional 默认 false，Metadata.Transactional 为其
反值，均不改变原 SQL 摘要。普通 SQLx 声明不证明 MySQL DDL 可回滚；MySQL Apply 明确拒绝
NonTransactional=true，返回 ErrNonTransactionalUnsupported，不把默认事务路径冒作非事务恢复。
该冻结脚本也供 [PostgreSQL](../namigrate-pgsql/README.md) 的显式完成证据路径使用。

SQL 必须来自受信迁移材料，本包不提供 SQL 沙箱、语法或权限审核。不得把请求参数拼入脚本，也不得
让脚本切换数据库、操纵迁移锁、事务控制或必要历史。正文整份交给原驱动；多语句需要宿主明确配置
原 mysql.Config.MultiStatements，未启用或语法错误会真实失败，不会被当成已经执行。mysql 命令行
的 DELIMITER 等客户端指令不由本包解释。

## 历史、锁与期限

只读和应用都核实当前默认库、autocommit=1 及真实 catalog。缺表视为空历史；Validate 不创建它，
有声明则返回 Pending。视图不能代替执行事实。历史只读取 version、checksum、success，按 dirty、
checksum drift、extra、pending 裁决；Apply 允许 pending 留给实际执行。

查询最多物化 16385 条以识别超限，版本文本最多 20 字节、摘要只允许 1 至 128 字节、success 必须
为 0 或 1；非法字段在数据库侧变为空证据后拒绝。每侧最多 16384 项、版本唯一、两侧逻辑元数据合计
最多 4MiB，遵守核心比较规则。客户端材料有界不代表数据库扫描耗时有界。

Apply 使用以下 SQL 计算当前数据库的锁名，与 SQLx 迁移实例互斥。

```sql
SELECT LOWER(HEX(1026731422 * CRC32(DATABASE())));
```

取池、目标与 UTF8mb4 字符集核实、争锁共用从 Run 入口开始的单次 LockTimeoutMS；0 不追加锁截止。
确认取得原会话锁后停止附加计时器，并等待已开始的取消回调退出。之后 catalog、DDL、提交、解锁与
实际关闭只受原父 context 约束，不继承已结束的锁截止，也不获得新的父预算。

Validate 不使用 LockTimeoutMS 给查询追加期限。两种模式都需要宿主为父 context 设置有限启动预算。
同一物理会话贯穿全部动作，不从池随机选择连接分别加锁与执行。

## Apply 顺序与完成事实

```text
原context与共享执行位 → 原Source借用独占会话 → 取得SQLx同域锁
→ 读取历史并阻断dirty/漂移/extra → 创建或审计catalog
→ 每个pending脚本：BEGIN → INSERT dirty → 执行原SQL → 复验权威 → 标记success → COMMIT
→ 记录已确认应用下界 → 写execution_time → 确认解锁 → 真实物理退役 → 最终日志
```

必要 catalog 使用 InnoDB、SQLx 默认六列和完整升序版本主键；已有表的类型、可空性、时间默认值、
UTF8mb4 描述或主键不成立均拒绝，不自动改造。可见 catalog 触发器拒绝；宿主必须控制该表及元数据
可见性，不能用权限隐藏触发器或允许其它入口任意改写历史。

执行及发布历史前复验原数据库、物理连接、autocommit 和锁归属；失权立即停止，不重新取锁掩盖中间
失去排他性的事实。必要写入必须确认影响一行，成功标记限定原版本、checksum 和 dirty 状态。普通
DML 与必要历史遵守原事务回滚；DDL 可隐式提交此前 dirty 记录，脚本部分失败会留下实际 DDL 和
未完成历史，下一轮必须拒绝 dirty。

必须先检查 Run 返回的错误。Apply 失败时报告可保留此前真实 COMMIT 已确认的 Applied 下界；
MigrationReport.Valid 只检查字段自洽，不能替代整轮成功。后续取消、elapsed 写入、解锁或关闭失败不会倒扣
已经确认的迁移。Applied=0 不证明数据库没有变化，提交未知的当前脚本不计入确认数，也不自动重执。

提交结果未知时，显式核对数据库历史及业务事实；后续显式调用重新读取到成功且摘要一致的记录会
跳过该脚本。dirty 没有通用自动续跑语义，必须依据数据库实际状态处理。本包不提供删除 dirty、
改写 checksum、撤销 DDL 或非事务恢复探针。

## 真实关闭与观测

每个门禁及其值副本共享一个执行位，并发调用立即返回包含 ErrBusy 的 Backend 错误，不建立内部
等待者。SQL、驱动事务、Rows.Close、物理退役、Source 观察和最终日志真实结束后才归还该执行位。
Source.Close 观察超时或 context 取消不等于这些工作已经退出。详见 [natx](../natx/README.md)。

只有 RELEASE_LOCK 明确返回 1 才确认解锁；失败不发送补偿或重试，原 Source 始终退役物理连接。
首次物理关闭不确认会撤销来源会话能力，后一次成功 Close 不能覆盖该事实。驱动退出不构成远端
DDL 已撤销的证明，取消后仍须保留可能的数据库副作用和 dirty 责任。

元数据与历史差异使用核心有限类别；SQL、提交、锁权威、行数及清理未确认默认返回 Backend，原
natx.RunError 及驱动证据供宿主显式核对。默认格式化不输出 SQL、数据库名、凭据或任意原失败材料。

SourceIdentity 返回冻结来源代际，InFlight 反映真实执行位。日志通过 nalog.For("namigrate") 与原
context 的可选任务标识，记录准备、取锁与解锁、每份已确认脚本、校验或应用完成、明确停用、有限
类别拒绝与恢复；应用下界不带版本、摘要或正文。拒绝按固定有限来源限频，不按任意迁移身份建状态。

本包不加载迁移文件、不选择替代来源、不启动迁移调度、不重试原业务，也不阻止绕过相同锁域的任意
数据库 DDL。宿主负责可信脚本、原生连接配置、catalog 控制、完整启动预算、业务准入和唯一关闭者。
