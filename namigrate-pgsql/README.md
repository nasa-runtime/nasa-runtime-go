# namigrate-pgsql

PostgreSQL 迁移启动门禁。在同一原生物理会话内核实数据库和精确 schema，持有跨进程 advisory lock
后校验 SQLx 历史，或按显式 Apply 声明提交普通事务脚本。宿主在门禁成功后决定业务准入。

导入 `nasa/namigrate-pgsql`，Go 包名 `namigrate_pgsql`。本包借用已准备的 natx.Source，不拥有连接池、
后台任务、来源关闭权或应用共享 Gate。

## 配置与冻结脚本

使用 [namigrate-core](../namigrate-core/README.md) 冻结 MigrationSettings，再将原 Source、Schema、
Topology、Scripts 或 Embedded、IgnoreExtra 交给 NewPostgreSQLMigrationGate。构造只核对并冻结声明，
不取池或提前批准数据库历史。原脚本对象、列表和观察视图的修改不改变已安装的执行身份。

| 配置 | 合同 |
| --- | --- |
| Source | 原生 pq 或 pgx 的 natx.Source，显式设置正的 MaxSessions |
| Schema | 必须显式声明；1 至 63 个 ASCII 字节，首字母或下划线，其余可含数字，大小写完整保留 |
| Topology | DirectSession 或 SessionPool；未知值与事务级代理不能安装 |
| Mode | Validate 校验历史；Disabled 不取池；Apply 执行真实普通事务 Scripts |
| LockTimeoutMS | 0 至一年，从 Run 入口到取锁确认的单次预算，0 不追加锁截止 |
| IgnoreExtra | 只允许额外成功历史，不绕过 dirty、摘要漂移或 pending 校验 |

默认设置为 Validate、30000 毫秒、AllowDirty=false。Embedded 与非空 Scripts 必须只选一种；
Apply 只有元数据无法执行，非空 Embedded 返回 ErrApplyUnsupported。空脚本 Apply 允许创建空 catalog。

NewMigrationScript 冻结 Version、Description 和受信 SQL，按原始 UTF8 字节生成 SQLx 相同的 SHA384。
换行、BOM、注释和空白完整保留，不 trim、不拆分 SQL，也不解释文件注释中的非事务权限。描述为
1 至 1024 UTF8 字节、SQL 为 1 至 1MiB，均不含 NUL；最多 16384 项，每项 32 字节加描述和正文的
逻辑总量最多 16MiB。版本完整保留 int64，重复、零值及超限拒绝。

Metadata 只交付版本与独立摘要，Validate 不保留 SQL；Snapshot 是明确需要正文时的完整视图，普通
格式化只输出固定类型。宿主使用语义化迁移文件名，明确业务版本，不从日期或内部标签推导身份。

## 连接、锁与期限

Topology 是宿主对真实连接路径的明确声明，不能把事务级代理标成 SessionPool 来获得 session affinity。
专用迁移 endpoint 与业务来源不同时，宿主应在安装前确认目标一致性，本包不自动创建替代池。

```text
冻结原来源和目标 → 原context预留执行位 → 原Source借用独占会话 → 核实数据库/schema/backend与UTF8
→ 同会话取得稳定锁 → 停止附加锁期限 → 校验历史或逐份提交脚本
→ 确认原backend解锁 → 真实物理退役 → 最终日志 → 返回
```

Validate 与 Apply 都需要会话锁。锁域使用原数据库、NUL 分隔及精确 schema 计算稳定 FNV-1a 有符号
64 位键，与既有迁移实例互斥。取锁和解锁都复验原 backend，争锁采用短间隔非阻塞查询，始终保留
同一取池及取锁预算，不按步骤刷新期限，也不换连接继续。

锁确认后停止附加计时器，并等待已进入的取消回调实际退出。随后历史、脚本、提交、解锁与真实关闭
继续受原父 context 约束，不继承已经结束的锁截止，也不获得新预算。锁阶段耗尽返回核心 LockTimeout，
保留原毫秒声明。宿主仍须给父 context 设置有限启动和关闭预算。

Run 发生在 listener Ready 与业务读写之前，不替宿主开放路由。已有 SQL 事务或 Session 不能调用
独立门禁；拒绝先锁存原作用域失败，忽略返回值也不能继续提交混入独立连接动作的业务。

## 目标、历史与容量

目标 schema 必须存在，缺失返回 SchemaNotFound，不自动创建或改读默认路径。数据库及客户端编码
都必须为 UTF8。catalog SQL 精确引用原 schema，不依赖临时同名对象或外部 search_path；大小写不
自动折叠。与依赖未引号路径的调用方共用目标时，使用普通小写 schema。

只支持目标内默认 `_sqlx_migrations` 永久普通表，RLS 拒绝，避免受策略隐藏的历史被当作完整证据。
缺表视为空历史，Validate 不创建它；没有嵌入项可通过，有嵌入项返回 Pending。视图、临时对象、
物化视图、分区表及其它对象不能代替执行事实。

只读取 version、checksum、success，按 dirty、checksum drift、extra、pending 顺序裁决；Apply
允许 pending 留给实际执行。查询最多物化 16385 条以识别超限，数据库侧将超 20 字节的版本、非
1 至 128 字节的摘要变为空证据后拒绝，空 version 或 success 也拒绝。每侧最多 16384 项、版本唯一、
两侧逻辑元数据合计最多 4MiB，遵守核心比较规则。客户端材料有界不代表数据库扫描耗时有界。

Apply 创建或审计 SQLx 六列、基本类型、非空属性、时间默认值及完整唯一版本主键；RLS 或用户
触发器不取得发布资格。已有不一致对象拒绝，不自动改造。宿主必须控制 catalog 及其写权限，
不能允许绕过同一锁域的入口任意改写历史。

## 普通事务应用与完成事实

```text
原会话锁 → 原历史允许应用 → 创建或审计catalog → 按版本升序选择pending
→ 每份脚本：BEGIN → LOCAL精确schema路径 → 原SQL → 复验权威 → INSERT成功历史 → COMMIT
→ 立即记录已确认下界 → 写execution_time → 确认解锁 → 实际关闭
```

每份 SQL 与成功历史位于同一原生事务，明确回滚或 COMMIT 拒绝时共同撤销。历史只在 SQL 成功后
写入，普通事务失败不会被改记成成功。发布前复验原数据库、backend、会话锁与事务目标；失去证据
立即停止，不通过重新取锁掩盖中间失去排他性的事实。

业务 SQL 的 LOCAL search_path 以精确引用的目标 schema 为首，pg_catalog 与 pg_temp 置后，保证
未限定对象在原目标创建和读写，临时影子不会优先接管。事务结束恢复原路径，物理会话最终仍退役。
关键控制函数使用 pg_catalog 引用。SQL 必须来自受信迁移材料，本包不提供 SQL 沙箱；脚本不得
操纵事务控制、会话锁、目标路径或必要历史，也不能把请求参数拼入正文。

必须先检查 Run 的错误。Apply 失败时可返回此前已确认 COMMIT 的 Applied 下界；MigrationReport.Valid 只检查
字段自洽，不代替整轮成功。后续 elapsed 写入、日志异常、取消、解锁或关闭失败不倒扣既成提交。
Applied=0 不证明数据库没有变化，提交未知的当前脚本不计入确认数，也不会自动重执。

COMMIT 回包丢失时保留原 natx.RunError 和 CommitUnknown 事实；后续显式调用重新读取到成功且
checksum 相同的记录会跳过该脚本。历史 dirty 始终拒绝，需要依据数据库事实处理，本包不删除记录、
改写摘要或自动续跑。

当前 Apply 只支持普通事务脚本。CREATE INDEX CONCURRENTLY 等不能在该事务内运行的 SQL 由数据库
拒绝，不自动转成非事务执行；非事务超时与完成探针不在本包当前执行范围。事务只覆盖原数据库域，
不能撤销 SQL 函数或外部系统已经发生的独立副作用。

## 真实关闭与观测

每个门禁及值副本共享一个执行位，并发调用立即返回包含 ErrBusy 的 Backend 错误，不建立内部排队。
Source.Close 观察超时与 context 取消不等于资源已经退出；SQL、事务驱动、Rows.Close、物理退役、
原 pgx CleanupDone、Source 观察和最终门禁日志全部结束后才归还。详见 [natx](../natx/README.md)。

只有原 backend 明确返回解锁 true 才确认成功。查询失败、取消、解锁 false 或响应未确认时不补发
重试或新的补偿 SQL；原 Source 始终退役物理连接兜底释放会话锁。首次关闭不确认会撤销来源会话
能力，后一次成功 Close 不能覆盖该事实。

元数据与历史差异使用核心有限类别；SQL、身份、提交、行数、解锁或关闭未确认默认返回 Backend，
原证据供宿主显式核对。默认诊断不展开 SQL、schema、endpoint、凭据或任意原失败材料。

SourceIdentity 返回冻结代际，InFlight 反映包含实际关闭和最终日志的责任。日志通过
nalog.For("namigrate-pgsql") 与原 context 的可选任务标识，记录准备、取锁、解锁、每份确认提交、
校验或应用完成、停用、固定类别拒绝与恢复；只记录计数下界，不输出版本、摘要、数据库名、锁键
或正文。拒绝按有限固定来源限频，不按任意迁移身份建立状态。
