# 普通池连接作用域

`Source.WithConnection`为命名来源提供同步 prepared 查询。健康连接完成后返回原池，失败或异常连接
保守退役；不隐式发送 BEGIN，也不授予事务提交权。独立容量覆盖取池等待、实际查询、宿主消费、
Rows/Stmt 关闭、连接收尾和终态日志，观察超时不提前归还名额。

本入口适用于普通池查询，不提供业务事务回滚。SQL 仍遵守连接器的 autocommit 配置，语句成功后
可能已经产生持久副作用；随后消费失败、取消、回调报错或物理退役都不能撤销此前已提交的效果。
需要原子更新及明确提交证据时使用 Source.Run；会话锁等需要固定物理退役的流程使用
[Source.WithSession](SESSION.md)。

## 开启与调用

SourceConfig.MaxConnections 默认为0，普通入口返回 ErrConnectionsDisabled。宿主显式设置1至1024，
与 MaxTransactions、MaxSessions 分别计费。支持实际 mysql、pq、pgx stdlib 驱动；NewSource 在 Ping
前拒绝不支持的独立连接驱动。驱动描述不替代连接器、数据库权限及代理拓扑的信任，池及网络期限
仍由宿主配置和关闭。

```go
source, err := natx.NewSource(startupCtx, natx.SourceConfig{
    Name:            "reporting",
    DB:              configuredPool,
    MaxTransactions: 16,
    MaxConnections:  8,
})
if err != nil {
    return err
}
var amount int64
err = source.WithConnection(ctx, func(scopeCtx context.Context, conn *natx.Connection) error {
    return conn.Query(scopeCtx, "SELECT amount FROM account WHERE id = ?", []any{id}, func(rows *natx.Rows) error {
        if !rows.Next() {
            if err := rows.Err(); err != nil {
                return err
            }
            return sql.ErrNoRows
        }
        return rows.Scan(&amount)
    })
})
if err != nil {
    return err
}
```

示例采用 MySQL 问号；PostgreSQL 使用 `$1`。本入口不重写方言、不插值值、不安装全局来源，也不
从应用 YAML 自动推断普通连接容量。调用者使用宿主已配置的池和独立启动 context。

WithConnection 只接受不携带本包 SQL 标记的 context。已有同源事务中调用会先保留 rollback-only
再拒绝，跨来源返回 ErrSourceMismatch；已有独占会话或普通借用内也不取得第二个连接。保存的旧
scope context 不会恢复独立资格。

## 真实取池等待报告

Source.WithConnectionWithReport(ctx, purpose, action)提供与WithConnection相同的原来源和清理责任，
action签名为func(context.Context, *Connection, ConnectionAcquireReport) error。
purpose只能是ConnectionPurposeMapper、Migration、Probe、Direct四个固定用途；旧WithConnection
继续使用Direct且不增加等待计时。两入口保留相同的事务、会话、旧作用域和容量拒绝规则。

ConnectionAcquireReport包含Observed、原SourceIdentity描述、Purpose、Outcome及完整Duration。
来源关闭、容量或SQL作用域拒绝等预检不会调用db.Conn，报告Observed为false；
Observed为true只说明已实际调用SDK取池入口，不证明服务器执行过SQL或已经建立物理连接。
Duration从调用db.Conn到它返回的同一结束时刻确定，包括池等待、建连和SDK重试，
不包含后续清理证据检查、SQL、消费者、回调defer或日志。

成功取得连接记ConnectionAcquireOK；只有原context检查明确给出标准DeadlineExceeded或Canceled时，
取池失败才分别记Timeout或Cancelled，其它证据保留Other，不解析错误文本推测池关闭或worker失败。
报告层不增加错误对象方法调用；驱动和database/sql自身的错误检查仍按其原合同执行。
取得连接成功的报告不会因后续回调、取消或关闭失败改为取池失败，最终业务结果仍由返回error表达。

先登记原连接的真实清理责任并确认驱动清理证据，再进入action交付独立报告副本。
回调及其defer真正退出前Source仍持有责任，日志堵塞、panic或Goexit不能跳过物理收尾；
异常保持原传播方式，不正常返回报告。最终返回的报告与回调副本独立，返回时普通借用已退出；
需要在原来源责任内输出等待日志时，应在回调中使用该报告及原来源政策裁决。
本入口不自动输出等待日志、建立等待指标或发送超时通知，也不改变池与来源容量。

## 显式等待日志

Source.WithObservedConnection(ctx, purpose, policy, action)返回与WithConnectionWithReport相同的取池报告，
action使用普通func(context.Context, *Connection) error签名。policy必须是
NewConnectionWaitLogPolicy为该原Source建立的政策，不接受nil、零值或同名新来源的政策。
来源和政策句柄在宿主context回调前捕获；已有事务、会话或普通连接的拒绝先于政策资格错误，
因此无效政策不能绕过原SQL作用域的失败保护。

真实取池成功、原连接清理证据登记完成后，以同一报告裁决许可；命中时通过nalog.For("natx")
按Info或Warn输出connection_acquire_wait，再执行action。四个取池用途共享该政策窗口，事务槽政策独立。
日志字段仅为来源代际、固定用途、完整duration_ns、threshold_ms、许可sequence及suppressed，
不输出SQL、参数、连接串或原错误。非空且非unnamed的nalog任务标识保持关联。

等待日志调用及其defer结束前，连接、来源容量和清理责任都保持，业务SQL尚未开始。
日志堵塞不改变已固定的取池耗时；日志panic或Goexit保持原传播并完成原物理收尾，不执行后续业务SQL。
日志过滤或输出失败不退还许可，许可不证明实际写入成功；默认停用的政策仍交付报告并继续业务。
取池失败继续原分类与保护诊断，不输出成功延迟日志；本入口不发送超时通知、不增加等待队列，
也不自动把事务Run、独占会话或其它调用装配为等待观测。

## 查询与结果

Connection 只提供 Query(ctx, query, args, consume)，没有 Raw、Close、Begin、Exec、池或提交接口。
它真实 Prepare，按位置绑定，再调用同步 consume。查询 context 必须是原 scope context 或其子
context，不能更换成独立预算。整个作用域同时只允许一条查询，重入或并发返回 ErrConnectionBusy，
并停止原作用域后续 SQL。

| 限额 | 合同 |
| --- | --- |
| MaxConnectionQueryBytes | 单条非空、合法 UTF-8 SQL 最多1 MiB，拒绝 NUL |
| MaxConnectionArguments | 最多4096个位置参数，不支持命名参数 |
| MaxConnectionColumns | 实际结果最多1024列，在宿主消费前检查 |
| 参数/目标间接层 | 最多32层基本指针 |

SQL 必须受信。库不分析只读性、服务器开销或完整语法，禁止通过此入口遗留显式事务、会话锁、
角色、schema、连接参数或其它会影响下一位借用者的状态。池的 SessionResetter 及代理行为不被
当作任意业务会话状态已经清空的证明。本入口不是可在结束时统一回滚的沙箱。

参数只复制外层列表，引用对象在调用期间须稳定。driver.Valuer 在实际 Prepare 后、标准库执行
借用锁之前同步求值一次；回调及其 defer 结束后才执行 SQL。空值接收者及指针沿标准 SQL 空值
合同处理，返回值不递归执行另一个 Valuer。具体数值、数组、时间和其它 SQL 类型的编码由固定驱动
决定，不自动填补各驱动接受集合的差异。

Rows 只提供 Columns、Next、Scan 和 Err，没有原始 Rows、Close 或后续结果集接口。列名为独立
副本。消费须按顺序使用 Next/Scan/Err，不支持并发读取；并发拒绝、扫描或驱动首错都会保留，
即使消费函数忽略它，整个查询和借用仍失败。

基本扫描由 database/sql 转换，直接 sql.Scanner 在独立列值上执行，宿主 panic 或 Goexit 不会
遗留标准库扫描关闭锁。RawBytes 在任意指针层拒绝，间接隐藏的 Scanner 以 ErrConnectionScanTarget
拒绝。自定义 Scanner 应直接传入实际接收者，并按对象寿命复制保留的数据。扫描失败时目标可能
已被部分赋值，业务须丢弃失败结果。

消费退出时先封闭结果准入，等待已进入扫描及其 defer 真实退出，再关闭 Rows 和 Stmt；结束后的
句柄拒绝访问。容量不限制单列字节、驱动内存、服务器扫描量或宿主对象图，业务须为自己的 SQL
和同步消费设置边界。消费可以提前结束，实际驱动关闭仍可能读取剩余响应。

## 责任、返池与错误

回调须等待所有查询和其它派生工作。WithConnection 返回时仍有查询运行，会先撤销新准入，保留
ErrConnectionUnjoinedWork，取消并等待原执行者；不能把回调返回或取消请求当作资源已经结束。
保存的 Connection 及 Rows 不因公开句柄重新赋值而切换正在执行的私有绑定。

健康借用依照 database/sql.Conn.Close 的合同返池。本次返池直接触发原 pgx 逻辑关闭时，还会等待
SQL 前捕获的原 CleanupDone；原生类型和 IsClosed 观察器均按名义类型复验。健康返池之后由宿主池
策略触发的退役，仍属宿主持池者责任，池内部未公开的物理 Close 错误不被声称为本入口取得的证据。

查询、消费或回调失败及异常退出会保守弃置原连接，先记录驱动首次 Close，再让标准库按 ErrBadConn
移除连接；pgx 继续等待原 SDK 清理。失败不自动重试，也不保证远端语句没有执行。首次关闭错误、
异常或原清理链路缺失，会在日志前永久停止 Source 新准入，后续 Source.Close 保留 ErrDriverCleanup；
重复 Close 的 nil 不能覆盖原证据。详情见[原生驱动清理责任](DRIVER_CLEANUP.md)。

Query 或控制冲突的首错停止该借用后续 SQL，不能撤销已自动提交的语句。Run、Conn、MandatoryConn、
WithSession、WithConnection、AfterCommit、AfterCommitOnce 及 RequireIndependentContext 均识别普通
scope 标记，不能从它回退到默认池、开启另一个 SQL 域或登记没有提交证据的通知。

natx-sqlite 的受管连接借用也参与共同后端门禁。本包各 SQL 与控制入口拒绝其 context，SQLite 的独立入口同样拒绝本包普通借用；拒绝发生在取池之前，先保留原域失败。混用两个活跃后端的 context 与句柄会撤销两端资格，旧已结束 context 不影响原物理连接的后来使用者。该门禁不提供跨库事务。

参数求值失败保留 ErrConnectionArguments 及宿主原原因，Rows/Stmt 关闭失败保留
ErrConnectionQueryClose，供上层按固定阶段观察；原原因仍须显式脱敏。关闭失败不会因同时取消降级。

Source.InFlight 是事务、独占会话和普通借用合计，InFlightConnections 单独观察普通借用。
StopAdmission 无 I/O 撤销全部新域资格；Close 等待实际工作和日志结束，不关闭宿主池，取消等待
不恢复准入。不要在借用回调内等待关闭自身 Source；应先停业务入口，在外部排干所有借用者后关池。

普通失败默认摘要不含 SQL、参数或原错误，errors.Is/As 可显式读取原原因。宿主错误方法仍须自行
收敛，默认日志不对任意原因调用格式化。组件通过 nalog.For("natx") 记录准备 INFO、成功 DEBUG、
拒绝/等待超时 WARN、协作取消 INFO、执行/硬关闭/异常 ERROR；固定类别限频及恢复保留抑制数。
硬关闭失败或未等待工作不会因同时取消降级，保护先于锁外日志，最终日志退出前保留普通容量。
