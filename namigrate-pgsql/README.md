# namigrate-pgsql

PostgreSQL 只读迁移启动门禁。在同一原生物理会话内核实数据库与目标 schema，持有跨进程 advisory
lock 后读取 SQLx 历史，拒绝 dirty、摘要漂移、额外历史和待执行迁移。宿主在门禁成功后决定业务准入。

导入 `nasa/namigrate-pgsql`，Go 包名为 `namigrate_pgsql`。本包借用已准备的 natx.Source，
不拥有连接池、后台任务、来源关闭权或业务共享 Gate。

## 配置与运行架构

使用核心 [MigrationSettings](../namigrate-core/README.md) 冻结模式与锁预算，将原 Source、
Embedded、IgnoreExtra、Schema、Topology 交给 NewPostgreSQLMigrationGate。构造只冻结和核对声明，
不取池或探测数据库；原候选和 checksum 在构造后的修改不影响门禁。

| 配置 | 合同 |
| --- | --- |
| Source | 原生 pq 或 pgx 的 natx.Source，准备时显式设置正的 MaxSessions |
| Schema | 必须显式声明；1 至 63 个 ASCII 字节，首字母或下划线，其余可含数字 |
| Topology | DirectSession 或 SessionPool；未知值和事务级代理不能安装 |
| Settings.Mode | Validate 只读校验；Disabled 不取池；Apply 返回 ErrApplyUnsupported |
| Settings.LockTimeoutMS | 0 至一年，从 Run 入口到取锁确认的单次预算，0 不追加锁截止 |
| IgnoreExtra | 只允许额外成功历史，不绕过 dirty、摘要漂移或 pending |

Topology 是宿主对实际连接路径的明确声明，不能把事务级代理标成 SessionPool 来获得 session affinity。
业务来源与专用迁移 endpoint 不同时，目标一致性由宿主在安装门禁前确认，本包不自动创建替代池。

```text
冻结原来源与目标 → 原context内预留执行位 → 借用独占会话 → 核实database/schema/backend
→ 同会话取得稳定锁 → 停止附加锁期限 → 读取及裁决历史 → 确认原backend解锁
→ 行关闭与物理退役 → 最终日志 → 返回
```

Validate 同样需要会话锁。锁域按原数据库、NUL 分隔及精确 schema 计算稳定 FNV-1a，有符号 64 位
结果与既有迁移实例互斥，不使用进程随机 hash。取锁与解锁都复验 pg_backend_pid，backend 变化时拒绝。
争锁采用短间隔非阻塞查询，所有尝试保留同一取池及取锁期限，不排入新的连接或刷新预算。

计时器在取锁确认后停止，并与已开始的取消回调同步完成。catalog 查询、解锁、真实驱动收尾和日志
继续受原父 context 约束，不继承已结束的附加锁截止，也不获得新的父预算。需要有限启动时长时，
宿主应为父 context 设置总期限。纯锁阶段耗尽返回核心 LockTimeout，保留原毫秒声明。

## 目标与历史裁决

目标 schema 必须已存在，缺失返回 SchemaNotFound，不自动创建或改读默认路径。Schema 大小写完整
保留，catalog SQL 精确引用该标识；本包不修改 search_path，不允许临时同名表或其它路径替代目标。
原连接必须使用 UTF8。使用普通小写 schema 可与依赖未引号 search_path 的调用方保持一致目标。

只支持目标 schema 内的默认 `_sqlx_migrations` 普通表。缺表视为空历史：没有嵌入项可通过，
有嵌入项返回 Pending；视图、物化视图、分区表及其它对象不能代替执行事实。只读 version、checksum、
success，不保存 SQL 正文、description、连接材料或任意数据库错误文本。

查询最多物化 16385 条以识别超限；数据库侧将超 20 字节的版本和非 1 至 128 字节的摘要变为空证据
后拒绝，空 version 或 success 同样拒绝。每侧最多 16384 项、版本唯一、两侧合计 4MiB 逻辑元数据，
遵守核心比较规则。客户端材料有界不代表数据库扫描耗时有界，父 context 仍须覆盖查询。

比较顺序为 dirty、checksum drift、extra、pending；版本完整保留 int64，摘要为不透明字节。
比较结果可以同时存在多类差异。只有读取、解锁和实际清理均确认才交付有效 Validate 报告，Applied
始终为 0。Disabled 报告仍标明 Disabled，不能解释成数据库已核验。零值门禁不能开放业务。

## 控制权、失败与真实关闭

独立门禁不能在已有 SQL 事务或 Session 内运行。拒绝先锁存原作用域失败，调用方忽略错误也不能
继续提交混入独立连接动作的业务。每个门禁及其值副本共享一个执行位，并发调用立即返回包含 ErrBusy
的 Backend 错误，不建立内部排队者。

锁取得后才读取历史；只有原 backend 明确返回解锁 true 才能声明成功。查询失败、取消、解锁 false
或响应未确认时不发送重试或新的补偿 SQL，也不换连接；原 Source 始终退役物理连接兜底释放会话锁。
物理关闭首次证据不成立会撤销来源会话能力，后一次成功 Close 不能覆盖该事实。

Source.Close 观察超时和 context 取消不代表资源已经退出。SQL、Rows.Close、物理关闭、原 pgx
CleanupDone、Source 观察及最终门禁日志仍由真实执行位监督，全部结束后才归还。详见 [natx](../natx/README.md)。

元数据与比较失败使用核心有限类别；SQL、身份、解锁和关闭未确认默认返回 Backend，原材料只供宿主
显式读取。失败不交付有效报告，不以超时推断没有锁或历史一致，不自动处理 dirty。

## 观测与边界

SourceIdentity 返回冻结来源代际；InFlight 反映包含实际关闭和最终日志的责任。日志使用
nalog.For("namigrate-pgsql") 与原 context 的可选任务标识，记录准备、取锁、解锁、校验、明确停用、
固定类别拒绝和恢复。拒绝按有限来源限频，不输出数据库名、schema、锁键、版本、摘要、SQL、凭据
或任意原错误正文。

本包不运行 DDL、不写迁移历史、不提供 Apply 或非事务迁移完成探针，不选择 SQL 摘要算法。
宿主负责语义化迁移文件、明确业务版本、父期限、真实连接拓扑和业务准入。会话锁只约束使用相同
锁域的迁移调用方，不能阻止其它入口的任意数据库 DDL。
