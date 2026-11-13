# 命名SQL独占会话

`Source.WithSession`为会话锁、持有连接的派发器等流程保留同一个物理SQL连接。作用域结束时始终关闭并弃置原连接，首个驱动关闭失败永久保留；持锁连接不会因普通池归还而继续服务后续业务。

Session按数据库会话语义执行SQL，autocommit遵守连接配置。闭包返回错误不会回滚此前已提交的语句。同一数据库业务事务使用Source.Run；需要保持原会话锁并在同一物理连接上原子写入时使用Session.Transaction。显式发送BEGIN/COMMIT的结果不会由会话入口自动解释成natx提交裁决。

## 开启与使用

默认MaxSessions为0，WithSession返回ErrSessionsDisabled。宿主显式设置1至1024开启独立容量；仅支持实际`github.com/go-sql-driver/mysql`、`github.com/lib/pq`和`github.com/jackc/pgx/v5/stdlib`驱动，其它驱动仍可使用普通事务。NewSource在Ping前拒绝不支持的独占驱动，SQL连接、TLS、网络期限和池容量仍由宿主配置。

原生pgx还须在本次实际连接上提供Conn().PgConn().CleanupDone()链路。框架在SQL前捕获原通道，物理处置时等待SDK真实退出；sql.DB的Driver描述不能替代原生driver.Conn类型。链路不符在业务前拒绝并保护原Source，重复Close不会抹去未确认清理事实。详见[原生驱动清理责任](DRIVER_CLEANUP.md)。

连接须直连数据库，或经过保持服务器会话绑定、并保证客户端断开终止原会话的代理。事务级或语句级连接复用不适用于会话锁，同一个sql.Conn不能证明代理后端未切换。构造器不解析DSN或认证代理拓扑，宿主在接流前完成部署门禁。

```go
source, err := natx.NewSource(ctx, natx.SourceConfig{
    Name: "events",
    DB: configuredPool,
    MaxTransactions: 16,
    MaxSessions: 2,
})
if err != nil {
    return err
}
return source.WithSession(ctx, func(scopeCtx context.Context, session *natx.Session) error {
    var acquired int64
    if err := session.Scan("SELECT GET_LOCK(?, 0)", []any{lockName}, &acquired); err != nil {
        return err
    }
    if acquired != 1 {
        return ownerUnavailable
    }
    return dispatchClaimed(scopeCtx, session)
})
```

示例中的GET_LOCK适用于MySQL。锁名、命名空间、owner、fencing及跨语言顺序合同由具体适配器确定；本入口不自动取锁、续租、派发、重试或判断控制资格。SQL成功不等于业务锁已取得，所有返回的业务值仍须检查。远端授权是否释放以数据库后续裁决为准，不能把本地作用域结束当作新owner已经取得控制权。

## 真实取池等待报告

`Source.WithSessionWithReport(ctx, purpose, action)`返回`ConnectionAcquireReport`与原会话结果，
并在清理证据和会话作用域准备完成后，将报告独立值交给action的第三个参数。
取池使用四个固定用途Mapper、Migration、Probe、Direct，原Source在宿主context回调之前捕获。

```go
report, err := source.WithSessionWithReport(ctx, natx.ConnectionPurposeMigration,
    func(scopeCtx context.Context, session *natx.Session, acquired natx.ConnectionAcquireReport) error {
        return migrateInSession(scopeCtx, session)
    },
)
```

Observed只在真正调用原`db.Conn`后为true，Duration止于同一次SDK返回，
不含后续清理证据、会话锁、SQL、结构化事务、消费者、业务defer、物理退役或日志。
成功获取Outcome为OK，后续预算取消、业务或首个物理关闭失败不改写这份获取事实；
返回的原error继续表达会话和清理结果，取池成功不证明控制权已取得或会话动作成功。

实际获取失败仅按原context的标准DeadlineExceeded或Canceled区分Timeout、Cancelled，其余为Other。
报告层不解析驱动错误文本或增加原错误的方法调用；标准库自身可能访问错误的Is或Unwrap。
非法purpose、停用、容量、来源或SQL作用域预检拒绝返回零报告，不新增排队或把拒绝记为等待。
嵌套调用仍保留原Session失败或事务rollback-only，不回退到其它连接。

报告完成不释放任何会话责任。回调包括defer真实退出后仍须等待原物理连接退役和pgx原CleanupDone；
关闭未确认继续永久保护来源，不能以报告成功或第二次Close覆盖首次失败。
回调修改报告不改变返回值；panic或Goexit保持原传播与清理，不正常交付返回报告。
旧WithSession没有新增等待计时，本入口不自动裁决等待日志许可或装配完整等待指标。

## 显式取池等待日志

`Source.WithObservedSession(ctx, purpose, policy, action)`使用原来源ConnectionWaitLogPolicy，
返回同一次真实取池报告。政策和来源在宿主context回调之前固定；nil、零值或同名新来源政策
在实际取池前拒绝，原SQL作用域的拒绝及保护优先，不因政策无效绕过原Session失败或事务rollback-only。

成功取池并完成原清理证据和会话作用域准备后，先裁决并同步输出等待事件，再进入action。
它与WithObservedConnection、RunObserved显式使用同一政策时共享取池窗口，四种用途不扩展窗口数量。
日志使用natx目标的INFO或WARN，固定operation=connection_acquire_wait，
只带原来源代际、purpose、报告duration_ns、阈值、抑制数和序号，沿context保留可选任务标识。
SQL、参数、会话锁名、连接材料及原错误不进入事件；过滤须允许natx目标。
政策可以从[napp原来源目录计划](../napp/README.md#原来源目录的连接等待日志配置)显式取得。

```go
report, err := source.WithObservedSession(ctx, natx.ConnectionPurposeMigration, waitPolicy,
    func(scopeCtx context.Context, session *natx.Session) error {
        return migrateInSession(scopeCtx, session)
    },
)
```

取池时长不含日志、业务会话锁、SQL或关闭，容量与获取失败不发本政策延迟事件。
日志阻塞时会话及Source仍在途，业务SQL尚未开始；Close等待超时不释放连接。
日志panic或Goexit仍完成原物理退役及pgx清理等待，首次关闭失败继续永久保护来源，原异常保持传播。
许可在输出之前消费，过滤、阻塞或失败不退回，也没有后台补发。
本接口不自动装配迁移器、业务锁超时通知、完整等待指标或事务连接槽观测。

## SQL作用域

| 方法 | 同步责任 |
| --- | --- |
| Exec(query, args...) | 在原连接执行，返回驱动Result；不自动重试 |
| Scan(query, args, destinations...) | 完成单行读取、扫描和结果关闭，缺行仍是错误 |
| Query(query, args, consume) | 在消费闭包中使用Rows，返回前强制关闭结果流 |

全部SQL使用WithSession原context派生的固定期限，不接受逐语句新预算。闭包获得的scopeCtx用于其它同步工作；SQL方法不会因传入其它context而延长预算，因为其签名不接收context。

一个Session只允许一个实际SQL方法或一项完整Transaction，重入或并发立即ErrSessionBusy，并使原作用域失败。SQL、消费或关闭的首错停止该Session后续SQL；即使闭包吞掉错误，WithSession仍返回失败。调用者不得在方法返回前并发修改参数引用，不得把Rows或依赖它的工作移交给未等待的后台任务。

Session值副本共享原门禁和连接，没有Raw、Close、BeginTx、Prepare或池访问权。保存的Session在作用域结束后返回ErrSessionClosed；保存的scopeCtx也不能通过命名Run、包级Run或包级Conn回退到独立池。包级Conn在该context内返回nil，其它独立作用域调用返回ErrSessionInScope，并影响原活跃Session的结果。

WithSession不能进入已有业务事务：同来源环境事务会被标记rollback-only，跨来源保留ErrSourceMismatch；均在取池前拒绝。业务DAO仍应留在原Source.Run中；同会话原子控制流程使用下述结构化入口，不能混接两个事务域。

本会话及其结构化子事务的 context 也由 natx-sqlite 入口识别并拒绝；原会话停止后续 SQL，原子事务保留失败并回滚。反向传入 SQLite 受管借用 context 时，本包会话与其它 SQL 入口在取池之前拒绝并保护原借用。子事务保留自己的原状态，不能因只拒绝了父会话而继续提交；这不构成跨库原子事务。

## 同会话原子事务

`Session.Transaction(action)`在原连接上执行一次原生BEGIN、同步业务闭包和一次COMMIT或ROLLBACK。不会额外取池，连接池最大连接数为1也可使用。MySQL的GET_LOCK等会话控制权跨COMMIT继续由原连接持有；事务成功后原Session仍可查询或开始下一笔事务，最终物理退役仍由WithSession承担。

```go
return session.Transaction(func(txCtx context.Context, tx *natx.SessionTransaction) error {
    if _, err := tx.Exec("INSERT INTO handled_event(event_id) VALUES(?)", eventID); err != nil {
        return err
    }
    _, err := tx.Exec("DELETE FROM pending_event WHERE event_id=?", eventID)
    return err
})
```

示例采用MySQL占位符。SessionTransaction仅提供Exec、Scan、Query，含义与会话方法一致，没有Raw、Prepare、Commit、Rollback或池访问权。SQL必须由宿主控制并参数化；库不解析SQL。不得在结构化入口中自行发送事务控制语句或执行MySQL隐式提交DDL，也不得在尚未结束的手工事务中调用Transaction。

子context继承WithSession的原总期限，不能逐阶段续期。BEGIN迟到返回会复验原期限和作用域，再决定是否进入业务；业务闭包必须等待全部SQL与defer。回调返回时先关闭子SQL准入，等待实际SQL及Rows.Close，再提交或回滚。保留的子句柄立即失效；子context在事务实际收尾后取消。

该context不具有REQUIRED事务、普通DAO或提交后通知能力。命名或包级Run、Conn、MandatoryConn、WithSession、AfterCommit和AfterCommitOnce均拒绝，并撤销活跃作用域的提交资格。不得重入原Session的方法或嵌套Transaction；即使忽略这些错误也只能回滚。成功后需要的外部动作由宿主在确认提交后显式执行，并自行处理幂等与崩溃恢复。

| 结果 | 证据与后果 |
| --- | --- |
| nil | 原COMMIT确认；最终观察已返回。之后的外层会话清理失败不会撤销已经落地的事务 |
| BusinessRollback或RollbackOnly | COMMIT未尝试；RollbackError为空才表示原驱动确认回滚 |
| RollbackFailure | 原业务首因与RollbackError均保留，不能声称写入已撤销 |
| CommitRejected | 仅依据受支持PostgreSQL驱动的明确结构化数据库拒绝证据，不交付成功 |
| CommitUnknown | 已进入COMMIT但回包不确定；不能推断未提交、回滚或盲目重执 |

失败通过RunError保留提交裁决和原错误，外层会话失败可能合并多份证据，使用errors.As读取。BEGIN失败不进入业务，COMMIT失败不再尝试ROLLBACK或重执闭包。业务panic或Goexit先排干子SQL并回滚，再继续传播；panic伴随回滚失败时PanicError同时保留原值和失败。驱动事务阶段的panic或Goexit转为固定错误；COMMIT阶段仍按Unknown处理。

完整BEGIN、业务、驱动及其defer、COMMIT/ROLLBACK和最终日志占用原Session的唯一执行位和来源会话额度。取消只能请求停止，不能证明驱动退出；已确认COMMIT也不会因随后取消而改写成失败。观察日志panic或Goexit可能使调用方拿不到返回值，不能据此重执。事务失败后原Session停止后续SQL，外层仍完成物理退役；尚未确认的关闭证据仍永久保护原Source。

## 真实责任与容量

MaxSessions与MaxTransactions分别限制独占会话及外层事务。会话额度在取池等待之前保留，覆盖整个闭包、实际SQL、行消费和关闭、物理连接退役及最终日志。满时立即ErrSessionCapacity，没有内部等待队列；宿主需要为两个责任域配置足够的池容量和原总期限。

InFlight返回事务、独占会话和普通连接三种真实责任的合计，InFlightSessions只返回独占会话数。StopAdmission无I/O阻止全部新SQL域，已接纳工作仍按原合同收尾；Close等待全部责任结束。观察期限只结束当前等待，不取消或归还仍在运行的会话，也不关闭宿主池。普通返池查询单独使用[WithConnection](CONNECTION.md)，它不提供会话锁退役合同。

闭包必须同步等待全部SQL、发布与派生工作。框架能等待已经进入Session方法的SQL；闭包返回时仍有SQL运行，会先关闭新SQL门禁、请求取消并等待实际退出，返回ErrSessionUnjoinedWork。外部发布及其它派生工作仍由闭包自己等待，context取消不能代替这些工作完成。

作用域结束先撤销新SQL，再取消并等待已进入的SQL和行关闭，最后退役物理连接。闭包panic或Goexit同样保留这些责任。驱动或消费函数忽略取消、Close阻塞时，Source继续持有真实额度；Close观察可以超时，实际执行者仍负责完成。

外部context父级停止回调的panic或Goexit也不会跳过SQL排干和连接退役，错误以固定取消分类保留。行关闭异常即使被闭包自行恢复，仍会停止该Session后续SQL。

## 物理关闭与失败证据

database/sql的坏连接退役会忽略驱动Close的错误。因此本入口在Raw内部先调用驱动首次Close并保留证据，再以ErrBadConn要求标准库移除原连接；标准库可能再次调用驱动Close。支持驱动的重复关闭不会把第一次失败变为成功。即使闭包显式解除会话锁，也会弃置物理连接，不复用未经完整会话审计的状态。

首次物理关闭错误、panic或Goexit使来源在日志之前永久停止新事务和会话。WithSession及随后每次Source.Close均保留ErrSessionCleanup；后一次Close返回nil或其它作用域成功不能清除原证据。SQL阶段已自动标坏连接、无法再核对首次驱动Close时，也不能仅凭ErrConnDone宣称关闭确认。

失败默认摘要不包含SQL、地址、凭据、context或原错误；errors.Is/As/Unwrap只供授权宿主读取原证据。会话错误不被解释为业务回滚，网络或提交相关错误也不能泛化成自动重试许可。驱动行关闭异常若使标准库仍保留未释放的借用，来源会继续保持未排干，观察超时不会强制释放它。

所有内部诊断借用nalog.For("natx")，使用固定有界门禁，不按锁名、SQL或任意错误建立日志状态。发送前取消INFO，准入与等待超时WARN，正文、SQL和关闭失败ERROR；可恢复观察INFO恢复，未确认关闭保持永久保护。保护和状态收敛先于锁外日志，最终日志返回前保留会话额度；日志异常不把旧连接放回池。宿主应先停止业务、观察来源真实排干，再关闭池与日志manager。

独占会话可通过原生Source使用，也可在[napp命名SQL来源](../napp/README.md#命名sql来源组件)中显式启用MaxSessions，以SQLSessions资源和SQLSessionBinding持有整个真实会话借用。SQLTransactions接口仍只开放事务操作，InFlight统计原来源的事务与会话之和。本入口不读取YAML、不安装全局会话，也不改变默认事务池的所有权。
