# natx

通过显式 `context.Context` 传播本地 SQL 事务。嵌套调用共享同一笔物理事务；即使外层忽略嵌套错误，也不能提交其中的部分写入。业务失败与物理回滚失败分别保留，COMMIT 回包丢失时保留未知结果，不自动重跑闭包。

## 初始化与使用

宿主创建并配置 `*sql.DB`，设置连接数量、连接寿命与驱动 I/O 超时，完成启动时的连通性检查后调用 `natx.Init(db)`。池由宿主拥有，`natx` 不负责创建或关闭。`Init(nil)` 停止新的默认事务；已有事务仍使用原连接，不能据此立即关闭旧池。

```go
err := natx.Run(ctx, func(txCtx context.Context) error {
    conn, err := natx.MandatoryConn(txCtx)
    if err != nil {
        return err
    }
    _, err = conn.ExecContext(txCtx,
        "INSERT INTO payment_intent (id, amount) VALUES (?, ?)", id, amount)
    return err
})
```

`Run` 使用 REQUIRED 传播：带事务的 context 加入现有事务；否则从默认池开始事务。DAO 必须传递 `txCtx` 并通过 `Conn` 或 `MandatoryConn` 取得连接。`MandatoryConn` 在事务缺失或关闭时拒绝；`Conn` 在事务外允许池的 autocommit，因此关键写入宜使用前者。SQL 占位符由数据库驱动决定。

## 结果与恢复责任

外层 `Run` 返回 nil 表示 `Commit` 已成功返回。内层返回 nil 只表示该闭包正常结束，最终提交仍由最外层决定。

| `RunError.Kind` | 已知事实 | 调用方责任 |
| --- | --- | --- |
| `InfrastructureFailure` | 没有执行业务闭包 | 处理输入、池或事务建立失败 |
| `BusinessRollback` | 业务要求回滚，且 Rollback 成功返回 | 通过 `errors.Is/As` 读取原业务原因 |
| `RollbackOnly` | 嵌套失败使整笔事务只能回滚，且 Rollback 成功返回 | 同时保留 `ErrRollbackOnly` 与首个嵌套原因 |
| `RollbackFailure` | 物理回滚没有获得成功确认 | 同时检查 `Cause`、`RollbackError`；不能宣布已回滚 |
| `CommitFailure` | Commit 返回错误，结果为 `CommitUnknown` | 保留原业务身份，通过持久事实查证；不自动重放、退款或 ACK |
| `CommitRejectedFailure` | 指定PostgreSQL驱动提供明确拒绝证据，结果为CommitRejected | 本地事务未提交，仍须检查业务外部副作用；不自动重跑闭包 |

只有实际驱动描述为github.com/lib/pq.Driver或github.com/jackc/pgx/v5/stdlib.Driver，且实际Commit错误链的SQLState()来自对应的pq.Error或pgconn.PgError具体类型时，23502、23503、23505、23514、23P01、40001、40P01才归为CommitRejected。仅实现同名方法的网络或用户错误不构成服务端证据。其余代码、空证据、未知驱动、取消或传输错误保守Unknown；不解析错误文本。40003明确属于完成未知，不能把整个40类统称回滚。数据库错误码及约束时机见[PostgreSQL SQLSTATE](https://www.postgresql.org/docs/17/errcodes-appendix.html)与[延迟约束](https://www.postgresql.org/docs/17/sql-set-constraints.html)。

命名Source和默认Run遵循同一裁决。这里只识别上述明确证据，不声明全部PostgreSQL失败均可精确分类。MySQL及其它驱动的Commit错误继续保守Unknown。CommitNotAttempted仅表示本入口没有调用Commit，不证明回滚成功。任何Commit失败，包括明确拒绝，都丢弃该物理连接；提交未知或回滚未确认时也不能把会话交给后续事务。

错误默认格式化只显示稳定分类；`Cause`、`RollbackError` 与 panic 原值可能包含驱动或业务敏感信息，应按业务规则脱敏。可恢复的业务拒绝使用返回 error；panic 在回滚确认后原样传播，回滚失败则传播保存原值与 `RunError` 的 `PanicError`。

## 生命周期与边界

业务闭包顺序组织事务操作，必须等待所有子调用、关闭 Rows 和 Stmt 后返回。禁止将事务句柄逃逸到后台，或断言为 `*sql.Tx` 后自行 Commit/Rollback。已返回的事务 context 不能用于启动新事务，也不会回退到新安装的池。若外层退出时仍有已进入的嵌套调用，框架先停止嵌套准入、等待其退出，再强制回滚；这不提供任意后台 SQL 的监督或强制终止。

每次外层事务先借用专用 `sql.Conn`，在该连接上 BeginTx，事务结束后归还连接。BeginTx 使用原 context，驱动与标准库共同控制取消。Commit 没有独立的 context 接口，框架不会另起 goroutine 等待一小段时间后就释放责任；必须由驱动 I/O 期限保证物理调用可收敛。标准库可能在取消后异步开始回滚，此时额外调用 Rollback 得到的 `sql.ErrTxDone` 不包含那次回滚的最终结果，按 `RollbackFailure` 保留证据缺失，同时通过连接寿命等待实际操作退出。等待完成不会把缺失的回滚结果改写为成功。

业务闭包中的runtime.Goexit会执行回滚收尾，但没有返回错误通道，不能用它表达事务结果。本包不提供跨库原子提交或自动重试；外部HTTP与数据库写入也不会因处于同一闭包而成为一个原子事务。

提交失败通过nalog.For("natx")的两个固定分类有限输出ERROR，不包含SQL、连接或原错误。后续确认成功恢复观察INFO，不能把此前的Unknown改写为已提交；常规完成DEBUG。成功观察位于连接归还和全部提交后通知真实退出之后，日志异常不撤销事实或重跑通知。命名Source的真实责任包含这段观察，Close等待超时不释放它；日志manager由宿主持有。

## 命名数据源

`NewSource(ctx, config)`在启动context内探测连接，冻结名称、实际驱动类型与进程内资源代际。MaxTransactions限制外层事务，MaxSessions显式开启独立的[物理会话作用域](SESSION.md)，MaxConnections开启健康返池且不隐式BEGIN的[普通prepared查询借用](CONNECTION.md)，后两者默认0停用。每次构造都是独立事务域，即使名称或`*sql.DB`相同也不会复用旧代际。Identity只交付描述，不能用名称或代际数值伪造加入资格。

```go
orders, err := natx.NewSource(startupCtx, natx.SourceConfig{
    Name:            "orders",
    DB:              db,
    MaxTransactions: 32,
})
if err != nil {
    return err
}
err = orders.Run(ctx, func(txCtx context.Context) error {
    conn, err := orders.Conn(txCtx)
    if err != nil {
        return err
    }
    _, err = conn.ExecContext(txCtx,
        "INSERT INTO payment_intent (id, amount) VALUES (?, ?)", id, amount)
    return err
})
```

DAO 构造时绑定 `*Source`，在事务内调用其 `Conn`。它要求当前事务来源完全相同，不提供事务外 autocommit；跨源、跨代际或从默认事务误入命名事务时返回 `ErrSourceMismatch`，在 SQL/闭包执行前拒绝，并使现有事务只能回滚。包级 `Run/Conn` 在命名事务内仍继承当前事务，适用于无需自行选择来源的共享逻辑。

`MaxTransactions` 包含取池等待、业务、提交、回滚、连接收尾及提交后通知；同源嵌套不重复计费。达到上限立即返回 `ErrCapacity`，不会继续积累排队调用。驱动类型描述不等于后端能力认证，SQL 方言、错误分类、事务隔离和会话代理拓扑仍须由对应驱动与部署合同约束。

原生pgx在部分失败路径异步清理底层连接。默认Run、命名Source的弃置路径和独占会话会在SQL前捕获原CleanupDone，并把等待纳入实际调用寿命；驱动逻辑closed或再次Close的nil不提前释放责任。原链路不可认证时拒绝SQL，Source永久保留ErrDriverCleanup；清理证据不重写原CommitOutcome。详见[原生驱动清理责任](DRIVER_CLEANUP.md)。

不能随SQL回滚的控制配置可先调用RequireIndependentContext(ctx)。它在本包事务、独占会话、普通借用或 natx-sqlite 受管借用 context 内返回ErrActiveSQLScope，并使原作用域保留失败；即使检查用的派生context已经取消，原事务也不能因调用者忽略错误而继续提交，其它原作用域不能继续SQL。已结束的SQL标记同样不能取得独立资格，应使用原独立父context。提交后通知收到的原context可通过这一检查。检查不取池、不执行SQL，不授予控制动作授权，也不识别框架外的任意SQL事务。

本包与 natx-sqlite 共享私有后端标记。事务、会话、普通连接、DAO、事务连接槽和提交后通知入口遇到 SQLite 借用 context 时，先撤销原域后拒绝，不借用默认池；SQLite 的来源、借用及独立原生入口也拒绝本包 SQL context，并使原事务只能回滚或原会话/借用停止后续 SQL。会话中的结构化子事务使用自己的原域标记，忽略跨后端错误不能让子事务继续提交。旧 context 不恢复独立资格，也不影响后来使用同一物理连接的业务。该门禁阻止隐式跨库副作用，不提供跨库原子事务；自行丢弃 context 或使用框架外连接的工作由宿主负责。

`Source.StopAdmission()`无I/O关闭新的外层事务、独占会话与普通借用准入，不等待已有责任或关闭池；应用可先撤销全部入口，再统一排干。Source.Close包含同一不可逆撤权并等待已受理责任退出；等待超时保留责任，可重复观察。已受理事务仍可通过同源嵌套完成既有工作，其它已受理域继续按原合同收尾。来源关闭不会关闭宿主池，也不影响同名新代际。不要在SQL闭包中同步等待关闭自身来源；宿主应先停止入口，在闭包之外等待全部来源和其它借用者退出，再关闭池。InFlight返回三类真实责任合计，InFlightSessions和InFlightConnections分别观察会话和普通借用。独占物理关闭未确认会永久保留ErrSessionCleanup，普通借用的未确认退役保留ErrDriverCleanup，不能把再次Close当成已安全结束。

`ValidateSourceConfig(config)`只校验基本名称、非nil池、正事务容量及各0至1024的独占会话/普通连接容量，不探测连接或声明远端能力。NewSource额外核对开启独立连接时的实际驱动；Session.Transaction可在原物理连接上保持会话锁并原子写入，保留明确回滚、提交拒绝和未知结果证据。会话作用域及关闭边界见[独占会话说明](SESSION.md)。使用统一应用生命周期时，可通过[napp命名SQL组件](../napp/README.md)连接事务准备、撤权、排干与可选独占池关闭；直接Source继续保持宿主池所有权。

## 外层事务真实取池报告

`Source.RunWithReport(ctx, purpose, action)`保留Run的REQUIRED、原来源、容量和事务裁决，
并返回`ConnectionAcquireReport`。成功BEGIN后，action收到原事务context与报告的独立值。
四个固定purpose沿用Mapper、Migration、Probe、Direct；用途必须显式声明，不从SQL或任务标识推断。

```go
report, err := orders.RunWithReport(ctx, natx.ConnectionPurposeDirect,
    func(txCtx context.Context, acquired natx.ConnectionAcquireReport) error {
        conn, err := orders.Conn(txCtx)
        if err != nil {
            return err
        }
        _, err = conn.ExecContext(txCtx,
            "UPDATE accounts SET balance = balance - ? WHERE id = ?", amount, accountID)
        return err
    },
)
```

只有真正进入外层`db.Conn`时Observed才为true，Duration止于同一次SDK返回，不含后续驱动清理证据、
BEGIN、SQL、消费者、业务defer、COMMIT、ROLLBACK、通知或日志。取池成功Outcome为OK，
后续BEGIN、业务或提交失败不将其改写成获取失败；事务结果继续由独立error及RunError.CommitOutcome表达。
报告Source只作原来源描述，不是授权凭据。

同源嵌套加入原事务，不取池、不重复计费，回调和返回报告均为零值。来源、容量或作用域预检拒绝也为零值；
这不是等待时长为零的实际获取。跨源、普通连接或会话中的拒绝仍保护原SQL域，
忽略无效用途等嵌套失败不能使外层恢复提交资格。事务容量达到上限立即拒绝，不增加内部排队。

实际取池失败仅按原context的标准DeadlineExceeded或Canceled区分Timeout、Cancelled，其余为Other，
不解析驱动错误文本，也不声称完整识别Closed或Worker。返回保留原SDK错误；
SDK自身可能调用错误的Is或Unwrap，报告层不增加对原错误的方法访问。

原Source在宿主context回调前固定。报告完成后，来源容量继续覆盖业务、真实事务收尾和提交后通知，
调用者取消Close等待不会提前释放责任。回调报告被修改不影响返回报告；
panic或Goexit沿原事务回滚及清理路径传播，不正常交付返回报告。未启用来源级观测的 `Run` 直接获取连接，报告入口可按需读取真实等待时长。

## 外层事务显式等待日志

`Source.RunObserved(ctx, purpose, policy, action)`使用原来源的完整ConnectionWaitLogPolicy，
沿RunWithReport返回同一次真实取池报告。来源与政策在宿主context回调之前捕获，
同名新来源、nil或零值政策在实际取池及BEGIN之前拒绝；其它原SQL作用域的拒绝先保留，
事务内忽略政策失败也不能恢复外层提交资格。

```go
report, err := orders.RunObserved(ctx, natx.ConnectionPurposeDirect, waitPolicy,
    func(txCtx context.Context) error {
        return transfer(txCtx)
    },
)
```

只有外层真实取池且BEGIN成功，才在已登记原回滚责任的事务正文入口裁决等待事件，
随后执行业务。同源嵌套仍可加入原事务，返回零报告，不重发或消耗取池许可；
取池或BEGIN失败不发本入口等待事件，报告仍独立保留实际获取结果。
它和WithObservedConnection共用同一政策的取池单元，四种purpose不另建窗口。

事件使用natx目标的INFO或WARN，固定operation=connection_acquire_wait，
包含原source_generation、purpose、duration_ns、threshold_ms、suppressed、sequence，
沿原context保留可选任务标识，不带SQL、绑定参数、连接材料或原错误。
等待纳秒来自固定报告，不包括BEGIN、日志或事务业务。日志过滤须允许natx目标；
Allowed计数只证明许可已消费，不证明输出成功。

日志阻塞时BEGIN已完成，原事务、连接和Source在途责任继续保留，业务尚未开始；
Close等待超时不释放它们。日志panic或Goexit沿原事务回滚和驱动清理路径传播，
回滚未确认仍保留原失败证据，已消费许可不退还。事务超时仍由原预算和驱动协作，
不会因为日志阻塞而提前宣布物理事务结束。事务槽、完整等待指标及通知各自使用原来源配置。
同代配置可以通过[napp来源目录计划](../napp/README.md#原来源目录的连接等待日志配置)显式准备政策。

## 固定原来源完整等待观察

`NewConnectionWaitObserver(source)`为一个已构造原Source固定五个观察单元：
取池的Mapper、Migration、Probe、Direct，以及独立的Direct事务连接槽。
它不按请求或未知名称创建槽，不取得Source容量或关闭权，同名新来源不能借用原观察域。
显式复制同一 observer 句柄共享统计。为 `SourceConfig` 启用 `ObserveConnectionWaits` 后，`NewConnectionWaitObserver` 交付此原来源唯一的共享等待域。普通连接、独占会话、外层事务、Mapper 和事务连接槽沿实际原操作记账，显式报告与共享观测共用一次完成事实。未启用共享观测时，每次构造得到独立域。

`ObserveConnectionWait(ctx, observer, source, kind, purpose, action)`围绕同步获取动作及其defer，
返回原值、独立ConnectionWaitReport和原错误。宿主须先完成实际来源准入，
action只包含真实获取，不包含后续SQL、消费者、业务锁或日志；观察层不证明任意回调实际取过连接，
也不自动包裹Source、Mapper或迁移器。该通用观察函数不建立连接槽；实际受管事务连接使用下述WithTransactionConnection。

入口已取消、身份或参数无效不执行action、不产生报告或完成样本。
开始后的取消不提前归还在途，action真实返回的成功仍按成功计量；
panic及Goexit沿原栈传播，全部defer展开后记Cancelled，不重试或调用原错误的方法。
原Source与observer状态在宿主context回调前捕获，公开句柄重赋不改绑完成责任。
完成声明必须在驱动类型擦除前由调用方确定；未知分类、nil错误却声明失败或非nil错误却声明成功，
仅将统计收敛为Other，原值和原错误保持不变。

Snapshot按上述固定顺序返回五个独立值，包含Source描述、Kind、Purpose、Open、六类Completed及三类Durations。
六类结果为ok、timeout、closed、worker、cancelled、other；耗时状态依次为success、failure、cancelled，
只有OK进入success，Cancelled进入cancelled，其余四类进入failure。
每个单元的完成量、耗时和在途在同一短锁下发布，快照单元自洽，跨单元不承诺同一时刻。
Source描述不授予连接权限。

ConnectionWaitDuration保存完整uint64次数与纳秒、十六个非累计桶和Saturated。
ConnectionWaitLatencyBounds返回十五个升序有限上界的独立副本，从500微秒到30秒，末桶为超过30秒。
每个样本只进入一个桶；次数、纳秒与桶溢出时饱和，不通过浮点中转或回绕。
报告与累计共用同一次完成时长，发布累计后才返回报告；快照或报告的修改不改变原单元。

完整观察与ConnectionWaitLogPolicy各自独立，日志停用、阈值或冷却不影响本观察域。
该入口不登记全局指标、自动采集、Prometheus出口、通知或池诊断；
ConnectionWaitLogPolicy.Snapshot仍只表示超阈值事件许可，不能替代这里的全部获取统计。

## 实际SDK取池的显式完整监测

`NewConnectionWaitMonitor(source, observer, policy)`冻结实际原Source、必须同原来源的
ConnectionWaitObserver，以及可选的同原来源ConnectionWaitLogPolicy。nil政策只关闭本入口的延迟日志，
完整统计照常记录；非nil零值或同名新来源的政策、观察域整体拒绝。
构造不取池、不改全局配置，不取得来源或数据库的关闭权。

```go
observer, err := natx.NewConnectionWaitObserver(orders)
if err != nil {
    return err
}
monitor, err := natx.NewConnectionWaitMonitor(orders, observer, waitPolicy)
if err != nil {
    return err
}
report, err := monitor.Run(ctx, natx.ConnectionPurposeDirect,
    func(txCtx context.Context) error {
        return transfer(txCtx)
    },
)
```

monitor.WithConnection、WithSession、Run分别沿原普通借用、独占物理会话和REQUIRED事务合同执行，
均返回ConnectionAcquireReport与原业务结果。每个入口仍使用原Source容量和SQL作用域门禁，
不增加内部等待队列。外层事务同源嵌套直接加入原事务，不重复取池、统计或消费日志许可。
预检、来源、停用、容量或原scope拒绝没有SDK等待样本，不改变原作用域保护和rollback-only。

完整统计仅在真实`db.Conn`之前进入对应用途的Open，SDK返回时固定唯一耗时终点，
再按原context的标准取消或期限证据分类并发布终态。报告与累计使用同一纳秒值，
不包含后续清理证据、BEGIN、业务、SQL、消费者、日志、提交或物理退役。
实际取池错误只区分Timeout、Cancelled及Other，不从错误文本推测Closed或Worker；
原SDK错误保持，也不增加其Error、Is、As或Unwrap调用。SDK自身的错误方法访问仍属于驱动边界。
SDK异常展开后记录Cancelled，不重试或提前丢弃正在退出的SDK动作。

SDK成功后，即使清理证据、BEGIN、业务、日志或最终关闭失败，获取终态仍为OK；
原error独立表达后续结果。可选等待日志只在原作用域及清理责任就绪后输出，
日志阻塞时完整获取统计已经完成，原Source和连接责任仍在途，业务尚未开始。
日志panic或Goexit不会把成功获取改写为取消，也不能绕过原回滚、物理退役或首次关闭保护。

监测入口与原Source、observer、policy的公开变量独立，宿主context回调清空或重赋变量不改变原绑定。
Snapshot返回所绑定observer的五个固定完整快照，包含其它显式共享该observer的调用，
与日志许可Snapshot各自独立。统计层不取代Source的准入或关闭，宿主仍等待Source真实排干。

旧Source入口只有显式使用监测入口才加入该observer；这三个SDK入口不自动包装Mapper或迁移器，
不建立事务连接槽、Prometheus指标源、桥接器、通知或池诊断。Source旧入口在报告、observer和取池超时通知均停用时
保持没有新增计时和取消读取，原显式报告及日志入口继续沿同一SDK完成边界。

## 原事务连接的独占执行范围

`Source.WithTransactionConnection(ctx, action)`只加入当前原Source的活跃事务，
以同步回调界定同一物理事务连接的独占执行范围。缺少事务时返回ErrNoTx，不隐式BEGIN或取池。
已占用时立即返回ErrTxConnectionBusy，不排队等待持有者；递归调用也不会等待自己释放。
竞争拒绝、正文错误、取消或异常会保留原事务首次失败，忽略这些失败也不能恢复外层提交资格。

```go
err := orders.Run(ctx, func(txCtx context.Context) error {
    report, err := orders.WithTransactionConnection(txCtx,
        func(operationCtx context.Context, conn natx.DBTX) error {
            _, err := conn.ExecContext(operationCtx, "UPDATE accounts SET balance = balance - ? WHERE id = ?", amount, id)
            return err
        },
    )
    _ = report
    return err
})
```

回调必须同步完成SQL、关闭全部Rows和Stmt并等待子工作及defer，不能保存DBTX、断言底层事务后自行提交回滚，
或把连接和结果带出回调。槽包含正文与终态诊断责任；日志阻塞或异常时也不提前释放。
外层返回却留下未等待的槽正文时，事务先封口并保留rollback-only，等实际责任退出后才进行物理回滚；
Source.Close的观察期限不代表连接、行关闭或defer已经结束。
后续顺序调用可再次取得原槽，原事务结束后的context不能开启新执行范围。

返回的ConnectionWaitReport固定Kind=ConnectionWaitTransactionSlot、Purpose=ConnectionPurposeDirect，
只计实际尝试取得槽的时长，不包含SQL、连接持有、消费者或日志；成功为OK，忙槽为Other，
预检、跨源或已有其它SQL作用域拒绝不产生获取样本。
`ConnectionWaitMonitor.WithTransactionConnection`沿同一实际控制边界，把报告和完全相同的纳秒值写入
原observer的第五单元，统计先于正文及可选等待日志完成，其它四个取池用途不产生样本。
可选日志只对成功且超过事务槽阈值的获取发放许可，停用日志不影响完整统计。

普通业务错误及异常ERROR、取消INFO、资格或busy及期限WARN；固定故障门禁限频，恢复只说明执行范围正常完成，
不清除已保留的rollback-only。诊断保留任务标识，不输出SQL或任意错误正文。
此控制只约束通过上述入口组织的访问；原Source.Conn、MandatoryConn及默认池入口不自动获得槽保护，
也不改变其DBTX生命周期约定。调用方应避免将受管范围与同事务的原始并发访问混用。

## 固定等待指标Reader

`NewConnectionWaitMetricsSource(config)`实现`nametrics-core.Reader`，直接提供固定Catalog与中立Snapshot，
可交给Collector、已有HTTP指标入口或Snapshot.Prometheus显式输出。构造不读取统计或数据库，
没有内部采集循环，不取得观察域、来源或池的关闭权。

```go
config := natx.DefaultConnectionWaitMetricsConfig()
config.Observers = []*natx.ConnectionWaitObserver{
    waitObserver,
}
reader, err := natx.NewConnectionWaitMetricsSource(config)
if err != nil {
    return err
}
collectorConfig := nametrics_core.DefaultCollectorConfig()
collectorConfig.Readers = []nametrics_core.Reader{
    reader,
}
collector, err := nametrics_core.NewCollector(collectorConfig)
if err != nil {
    return err
}
```

Observers最多64项，空目录得到空Catalog；只接受已经绑定实际原Source的非零观察域。
当前支持原生MySQL及pq/pgx，driver标签分别为mysql、postgresql，SQLite和其它驱动拒绝。
构造时固定观察域与来源身份，后续重赋公开变量不改绑；新来源或目录变更需要新建Reader。
这里只采集显式Observer已记录的路径，不推导Source未接入的其它获取、SQL或池状态。

| 指标 | 类型 | 固定标签 |
| --- | --- | --- |
| natx_connection_acquires_total | counter | datasource、driver、purpose、outcome |
| natx_connection_acquire_duration_seconds | histogram | datasource、driver、purpose、status |
| natx_connection_acquire_in_flight | gauge | datasource、driver、purpose |
| natx_transaction_slot_waits_total | counter | datasource、driver、outcome |
| natx_transaction_slot_wait_duration_seconds | histogram | datasource、driver、status |
| natx_transaction_slot_wait_in_flight | gauge | datasource、driver |

purpose只有四种固定用途，outcome只有六类获取结果，status只有success、failure、cancelled。
不按SQL、错误、任务或请求创建标签。事务槽族可投影实际monitor.WithTransactionConnection的完成事实，
也可投影显式观察值；指标Reader本身不实现连接槽控制。
当前Reader不包含拒绝、池连接数或通知系列，也不增加未知来源回退槽。

固定标签不包含进程代际，同driver与datasource重复的条目整体拒绝，包括同一观察域重复、
同一Source的独立观察域以及同名重建来源；不同原责任不能在出口暗中合并。
需要多个client共同计量时，显式共享同一原Observer，并在目录中只登记一次。
MySQL和PostgreSQL Mapper可通过ClientConfig.WaitObserver交入该Observer。
只导出单个监测入口或client的原观察域时，也可直接调用monitor.MetricsSource(config)或
client.WaitMetricsSource(config)，此时config.Observers必须为空，不允许外部目录覆盖原绑定。
这些入口支持默认观察域，Reader继续读取原计数，不因公开句柄重赋改绑。

每个来源固定50个结构化样本和305条展开序列，包含全部零值、六类结果、
三个状态直方图的十五个有限桶、无限桶、sum/count及gauge。
CatalogLimits与DomainLimits在构造时审计完整目录和每族全部标签组合，
Snapshot(ctx, limits)另审计整批标签字节；预算不足或取消不截断或交付部分结果。
目录和快照均保留原中立身份，可与其它无冲突指标族组合。

counter与桶计数保持uint64，Prometheus文本不经浮点中转。gauge超过2^53时返回
ErrConnectionWaitMetricsPrecision，不静默舍入在途数；histogram的sum转换为float64秒，
原精确纳秒仍由Observer.Snapshot保留。桶为非累积存储，由中立文本出口求前缀和，饱和证据继续保留。
每个等待单元自洽，跨单元及来源不承诺同时；公开Catalog、描述符及Snapshot副本修改不影响Reader。

## 七类执行前拒绝计数

`ConnectionWaitObserver.Reject(source, reason)`记录连接权威已经决定的执行前拒绝，
必须属于同一原Source，不能以相同名称或代际描述替代。记录只增加固定计数，不执行拒绝本身，
不访问数据库、产生获取样本、输出日志或改变原业务结果；连接权威仍须先保护并返回其原拒绝原因。
调用方不得把计数成功当作业务准入，也不能因计数失败恢复已经失去的资格。

| ConnectionRejection | reason标签 |
| --- | --- |
| ConnectionRejectionTxRequired | tx_required |
| ConnectionRejectionTxForbidden | tx_forbidden |
| ConnectionRejectionCrossDatasource | cross_datasource |
| ConnectionRejectionCrossDriver | cross_driver |
| ConnectionRejectionUnknownDatasource | unknown_datasource |
| ConnectionRejectionRegistryUnavailable | registry_unavailable |
| ConnectionRejectionTxConnectionBusy | tx_connection_busy |

只有上述七个原因可记录，未知值或观察域与来源不符时返回ErrConnectionRejectionInvalid且不改变计数。
热路径无分配或I/O，计数达到uint64上限后保持饱和，不回绕。
`Rejections()`按表中顺序交付七个独立快照，包含原Source描述、Reason、Rejected及Saturated；
保留零值，修改返回值不改变原单元。单元内自洽，跨单元和其它等待统计不承诺同一时刻。

`NewConnectionRejectionMetricsSource(config)`为显式观察目录提供独立指标Reader：

```go
config := natx.DefaultConnectionRejectionMetricsConfig()
config.Observers = []*natx.ConnectionWaitObserver{
    waitObserver,
}
rejectionReader, err := natx.NewConnectionRejectionMetricsSource(config)
if err != nil {
    return err
}
```

该Reader只有`natx_connection_rejections_total`一个counter族，固定标签为datasource、driver、reason。
每来源完整保留七条系列，最多64个原观察域；MySQL及pq/pgx投影mysql、postgresql，
同driver和datasource碰撞、零观察域、未知实际驱动或完整预算不足均拒绝，空目录交付空Catalog。
来源及观察域在构造时固定，公开变量或快照字段重赋不会切换Reader的归属。
counter保留完整uint64，可与等待Reader显式交给同一Collector：每来源完整目录为312条系列及57个结构化样本。
等待Reader本身仍为305条系列，两者不重复记录获取或业务SQL，指标输出不会代替连接权威。

基础计数及独立Reader只处理已经记录的路径，不自动包装Source.Conn、Run或数据源注册表；
事务监测入口的自动记录范围见下节。
UnknownDatasource及RegistryUnavailable须由了解真实目录状态的权威给出，
不从任意错误正文、零Source或请求名称推断，也不创建全局未知名称回退槽或动态标签。
Reader读取和文本投影不取连接、不关闭来源、不创建后台采集、端口或通知任务。

## 事务监测入口的实际拒绝

`ConnectionWaitMonitor.WithTransactionConnection`在原权威边界自动记录以下拒绝，
无需宿主对其返回错误再调用Reject，避免同一次拒绝重复计数：

| 实际拒绝 | reason |
| --- | --- |
| 缺少原事务，返回ErrNoTx | tx_required |
| 原Source私有身份不符，返回ErrSourceMismatch | cross_datasource |
| 原Source不符且两端已知命名后端不同，仍返回ErrSourceMismatch | cross_driver |
| 原事务连接槽已占用，返回ErrTxConnectionBusy | tx_connection_busy |

跨后端按mysql或postgresql规范身份判断，pq与pgx属于同一后端，不能因SDK类型不同记为cross_driver。
相同名称但不同Source代际仍是来源不符；原默认池事务或未识别的自定义驱动不推断其后端，
只按已确认的命名来源不符记录cross_datasource。
原事务保护先于拒绝计数及日志，统计不会改写返回值、取得目标池或恢复外层提交资格。
忙槽只在真实try拒绝处记录一次，向外传播的正文错误不再次记录该拒绝。
缺少事务及跨来源不产生获取样本；忙槽同时保留一次真实Other槽获取终态。

```go
rejections, err := monitor.Rejections()
if err != nil {
    return err
}
rejectionReader, err := monitor.RejectionMetricsSource(natx.DefaultConnectionRejectionMetricsConfig())
if err != nil {
    return err
}
```

这两个入口复用监测器的原observer，读取也包含其它显式共享该observer的调用。
RejectionMetricsSource要求config.Observers为空，不能重绑外部目录；
Reader在构造时固定原观察域，公开monitor、Source或observer句柄重赋不改变既有Reader，来源结束后仍可读已记录事实。
原Source.WithTransactionConnection未显式提供观察域，不隐式创建拒绝统计。
零输入、取消、观察配置无效、事务已经结束及普通连接或独占会话作用域拒绝，
不会被本入口猜成unknown_datasource或registry_unavailable；不增加没有发生的SQL或取池事件。

## 连接获取前的事务资格

`ConnectionWaitMonitor.CheckTransactionScope(ctx, requirement)`在原来源内检查当前事务资格，
不会取池、BEGIN或占用事务连接槽：

| requirement | 没有SQL作用域 | 当前活跃事务属于同一原Source |
| --- | --- | --- |
| TransactionOptional | false和nil，可继续原池路径 | true和nil |
| TransactionRequired | false和ErrNoTx，记录tx_required | true和nil |
| TransactionForbidden | false和nil，可继续独立路径 | false和ErrActiveSQLScope，记录tx_forbidden |

已有事务的可选及必需模式先核对原Source身份，再核对context预算；来源不符按前节规范记录
cross_datasource或cross_driver。禁止事务模式保留独立执行门禁先于取消和来源选择的顺序，
即使子context已取消或请求另一来源，也先拒绝已有事务并记录tx_forbidden。
普通连接及独占会话标记继续保护各自原作用域，但不会被记作事务禁止计数。
零输入、未知要求、已结束事务或取消不推断未知来源与注册表状态。

已有事务中的资格失败先使原事务只能回滚，再发布计数和有限诊断；
真实嵌套责任覆盖context回调和诊断退出，调用方忽略错误也不能恢复提交资格。
当前返回true只说明本次资格检查通过，不是连接租约或稍后执行的永久权限。
实际使用仍须调用WithTransactionConnection复验原事务并取得独占槽，
不可将该布尔值用于跨调用缓存或绕过后续门禁。
资格检查与槽入口共享监测器的原observer；成功检查不增加任何获取样本。
无事务的可选模式只选择后续原池路径，取消由实际执行入口检查；该返回不代表剩余预算可用。
MySQL和PostgreSQL Mapper资格入口使用此检查；直接Source.Conn不因构造监测器自动改接。

## 原池诊断指标Reader

`NewConnectionPoolMetricsSource(config)`把原Source实际借用的sql.DB统计接入中立Reader，
直接适配Collector及已有Prometheus、HTTP出口。它只在Snapshot时读取本地db.Stats，
不探测数据库、取得连接、采样轮询或接管池关闭；Source的MaxTransactions、MaxSessions、MaxConnections
是业务额度，不能代替SDK池上限。

```go
config := natx.DefaultConnectionPoolMetricsConfig()
config.Sources = []natx.Source{
    *orders,
    *ledger,
}
poolReader, err := natx.NewConnectionPoolMetricsSource(config)
if err != nil {
    return err
}
```

Sources最多64个原值句柄，MySQL及pq/pgx分别使用固定mysql、postgresql标签。
空目录得到空Catalog；零值、不支持的驱动及同driver与datasource标签碰撞整体拒绝，
不能按同名重建来源或公开身份描述合并池。构造时冻结真实原状态和目录，公开Source变量重赋不改绑。
不同名称的原Source可以借用同一宿主池，此时按各自固定名称报告同一池，不应将这些别名相加为独立物理池总数。

| 指标 | 固定标签与含义 |
| --- | --- |
| natx_pool_connections | datasource、driver、state；state为total、idle、in_use |
| natx_pool_max_connections | datasource、driver；真实SDK MaxOpenConnections配置 |

每池固定四条gauge序列，零值保留。total和idle来自同次Stats读取，in_use使用total减idle的饱和差，
即使近似状态出现idle大于total也不下溢。Go的最大连接数为0表示不设上限，输出保留0，
不能解释成连接不可用，也不从Source业务额度补出一个有限上限。

单池一次读取、跨池近似，不是远端服务器、代理或物理清理协议的完成证据。
Source.StopAdmission或Close仅处理原业务责任，不关闭宿主池；Reader仍可报告池状态，
SDK已经归还的数量也不证明pgx底层清理或Source日志已经退出。
宿主实际关闭池后读取反映SDK当前规模，Reader不会为了恢复旧规模发起连接。

CatalogLimits和DomainLimits在构造时审计两族及全部固定标签组合，Snapshot另审计完整标签字节预算。
任何预算不足、取消、负SDK值或超过2^53的gauge整体拒绝，不截断或舍入为其它数量。
默认目录和快照句柄保持原中立身份，可与等待Reader组合，每个来源合计309条序列。
它不包含等待结果、Source容量、拒绝、事务槽控制或通知，也不改变任何连接或业务路由。

## 原来源等待日志许可

NewConnectionWaitLogPolicy(source, acquire, transactionSlot)为已经构造的原Source冻结两份完整等待政策。
它只裁决日志许可，不安装政策或自动包裹Source.Run、WithConnection、WithSession，不取得连接，
不为事务容量拒绝增加排队，不替调用方持有或释放来源在途责任。
独占会话可用[WithSessionWithReport](SESSION.md#真实取池等待报告)，外层事务可用前述RunWithReport。
普通借用可用[WithConnectionWithReport](CONNECTION.md#真实取池等待报告)在实际取池后取得固定报告，
并在仍持有原来源的回调中显式申请许可；报告不把后续SQL或消费者时间算作等待。
[WithObservedConnection](CONNECTION.md#显式等待日志)可按该原政策同步裁决成功等待事件，
保留原来源与连接清理责任，等待日志调用退出后才执行业务SQL。

DefaultConnectionWaitLogConfig默认停用、阈值250毫秒、WARN、冷却60000毫秒。
ThresholdMilliseconds只接受1至300000，Level只接受slog.LevelInfo或slog.LevelWarn，
CooldownMilliseconds为0至86400000；两份政策即使停用也必须完整合法。
原来源句柄在构造时绑定，同名新Source或公开Identity描述不能取得旧政策资格；
ValidateSource复验同一原状态，来源关闭不抹去此前已受理等待的终态观察资格。

Decide(source, kind, purpose, outcome, duration)接收已完成的真实等待事实。
ConnectionWaitAcquire接受Mapper、Migration、Probe、Direct四种显式固定用途，它们共享同一冷却窗口；
ConnectionWaitTransactionSlot使用独立窗口，purpose必须为ConnectionPurposeDirect。
事务槽指既有事务连接的访问等待，不代表MaxTransactions容量准入或新建事务排队。
ConnectionAcquireOutcome包含OK、Timeout、Closed、Worker、Cancelled、Other；只有OK且
原始time.Duration达到阈值时Delayed为true，失败、取消和超时不申请本政策日志许可。
等待时长不能混入SQL、消费者、连接持有或日志耗时；本入口不能证明调用方确实进行了连接获取。

零冷却逐次许可；正冷却按单调毫秒时刻裁决，取池或事务槽的下一许可带出此前Suppressed数。
许可先于输出交付，过滤、堵塞或写入失败不退还窗口，没有后台补发或请求动态状态。
Snapshot只提供两个固定类别的Delayed、Allowed、Suppressed、PendingSuppressed及Saturated，
计数饱和不回绕，单元内部自洽而非跨单元同一时刻；Allowed与Sequence只表示许可，不证明日志写入。
本政策不携带SQL、错误或连接材料，也不提供全部等待指标、通知投递或连接池诊断。

## 提交后通知

`AfterCommit(txCtx, callback)` 登记内存通知，返回独立的 `Notification`。同一物理事务最多登记 `MaxAfterCommitCallbacks` 个，同源嵌套共享上限；超限使整笔事务只能回滚。通知只在 COMMIT 明确成功、物理连接归还后按登记顺序执行，回滚或提交未知均跳过。回包丢失时，即使服务端实际上已经提交，也不能在本地缺少确认的情况下执行通知。

`AfterCommitOnce(txCtx, key, callback)` 将同一物理事务中的同一动作合并为一次登记。`key` 必须是指向非零大小对象的非 nil 稳定指针，以指针身份比较，不读取或格式化对象内容；不接受字符串、地址数字、typed nil 或零大小对象指针。相同 key 保留首次回调、首次位置及同一个通知结果，后续回调不执行；不同事务仍会独立登记。适合批量追加时合并同一个本地唤醒动作，不提供持久业务幂等。

两个入口共用 64 条通知预算。已有 key 即使在满额时也能复用；新 key 超限或去重入口参数非法，会先使当前事务只能回滚，吞掉错误或再次复用旧 key 不能恢复提交资格。已封闭的事务 context 一律拒绝登记。提交后通知真实退出或跳过后，通知状态释放 key 和回调引用。登记诊断采用固定分类，在事务控制锁外输出，不包含 key、回调及原材料；调用方需要在事务闭包退出前等待自己发起的并发登记操作完成。

业务提交与通知结果分开：通知失败、panic 或 Goexit 不改变外层 Run 已确认提交的 nil 返回值，后续通知继续执行；通过每个 `Notification.Wait(ctx)` 读取独立结果。原始通知错误由调用方处理和脱敏，panic/Goexit 使用稳定分类。没有确认提交的通知返回 `ErrCommitUnconfirmed`，它不证明数据库已回滚。只能在事务外等待通知，否则会形成等待自身提交的循环。

通知收到原调用 context，保留原取消与期限，但不继承已结束的事务。框架不因 context 取消就跳过一个已确认提交后的通知，而是让闭包协作处理取消；等待者超时也不会提前释放仍在执行的通知。Source 的责任和 Close 排干覆盖全部通知。连接已归还，可使用池做独立操作；若通知重新进入同一个 Source，它是新的外层事务，仍受容量和关闭门禁限制。

这些通知没有崩溃后恢复能力，也不会自动重试。需要可靠发起、消息投递或缓存失效时，应把对应意图与业务变化一起记录到 Outbox；内存通知只能作为提交后的唤醒提示。

## 接入与配置来源

导入 `nasa/natx`，当前模块以源码替换接入，见 [快速开始](../docs/quickstart.md)。配置通过本组件的 Go 构造参数和宿主依赖显式注入，不自动读取 Rust 的统一 YAML。

[组件索引](../README.md) · [架构](../docs/architecture.md) · [运维](../docs/operations.md)


## 固定来源的取池超时通知

`NewConnectionAcquireAlertPolicy` 冻结具体AlertRoute、NotificationIdentity、Severity、CooldownMilliseconds及Purposes，结果放入 `SourceConfig.AcquireAlert`。政策为只读值，零值停用，Source构造时固定原声明；不提供运行期安装、替换或按名称重绑。构造政策不取池、不调用渠道或日志，路由与身份必须已构造，用途必须为mapper、migration、probe、direct中的1至4个唯一值。

NewSource在Ping之前验证实际驱动资格，目前取池超时通知支持原生mysql、pq及pgx，消息驱动统一为mysql或postgresql。每个Source代际独立维护一个冷却窗口，四种用途共享，复制Source句柄共享原窗口；同名新Source不会继承旧许可。冷却以非负单调毫秒判断，零允许每次命中，完整uint64上界采用饱和加法，不创建计时器、等待队列或延后补发。

通知挂在真实db.Conn返回边界，只有SDK返回失败且原context明确为DeadlineExceeded时命中，并要求用途在原集合内。普通池借用、独占会话和外层REQUIRED事务，包括未请求报告或统计的Source入口，都使用同一边界；同源嵌套不额外取池。取消、来源关闭、容量拒绝、事务连接槽以及后续BEGIN、SQL或业务超时不产生取池超时通知。没有显式Source的包级入口不会借名字使用其它Source政策。

SDK等待终点先固定，完整等待统计先发布，再尝试原有界队列。通知Event为acquire_timeout，Operation为acquire，Outcome和ErrorKind为timeout；Purpose来自固定用途，Duration与同次ConnectionAcquireReport完全相同，四个部署身份来自原NotificationIdentity。不附带SQL、绑定参数、原始错误或任务context。ID使用有界来源指纹、原进程内来源代际、事件毫秒与本来源序号，长度不超过103字符；这不提供跨副本持久去重。序号耗尽后停止生产并标记饱和，不回绕重复ID。

许可在构造和入队前提交，满队列、停止或未安装default不会归还冷却许可，也不重发。热路径只做有界构造、固定短锁及TrySend，不调用通知实现、日志或后台任务；队列结果不改写原SQL错误、确认事实或Source清理责任。Source.Close不取得队列关闭权，也不改变已接受通知的宿主排干责任。

`AcquireAlertState` 返回是否配置及原来源固定快照：Matched为选中用途的真实SDK超时，Allowed为已取得许可，Suppressed为冷却拒绝，Enqueued、Full、Stopping、Ignored、Invalid为入队结果，Saturated保留计数、冷却或序号边界事实。来源关闭后仍可读取。计数和通知队列在不同短锁下发布，快照不构成跨来源与队列的同一时刻事务，也不新增指标族；队列完整指标仍由nanotify-core提供。

独立Source可显式构造政策并传入SourceConfig；napp提供严格同代配置计划，并可通过SQLSourceOptions.AcquireAlertPlan在原Service准备阶段绑定队列。事务连接槽通知不由此入口提供。渠道缺失与拥塞只影响通知自身，不能当作数据库readiness失败。


`CancellationCause(err)` 为诊断读取明确标准取消事实，最多核对64个错误节点，只展开标准库实际名义包装和
natx自身事务、连接及会话错误。未知业务错误的Error、Is、As或Unwrap方法不会执行，普通方法签名不能取得
解包许可。未确认提交、回滚或驱动清理失败、panic及节点容量失证返回nil，避免被其它取消分支降低严重性。
返回值只可能为context.Canceled、context.DeadlineExceeded或nil；nil不证明请求没有取消，函数也不授予重试或提交判断权。
