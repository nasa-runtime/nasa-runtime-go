# natx-sqlite

为 SQLite 本地私有文件提供独占文件权威、受检原生连接、有界池、SQL、同步及独立或原事务内的单槽拥有型只读流与独立行数据快照、环境事务与派生工作显式提交等待、原生执行观察、存储压力准入、固定维护、SQLx迁移历史只读快照、同事务整批迁移、独立持久备份及恢复到新文件。导入 `nasa/natx-sqlite`，包名 `natxsqlite`。独立数据源将关闭 owner 与业务使用句柄分离，按固定策略复用连接，在存储压力下拒绝新写入并保留读取诊断；回调、执行、结果消费和收尾完成前持续持有实际容量及文件权威。备份和恢复均从真实数据库复制、校验并关闭独立副本，再以不可覆盖方式发布。业务迁移模式与冻结计划可使用独立的 [namigrate-sqlite](../namigrate-sqlite/README.md) 运行门禁。强类型只读查询与事务内写命令由独立的 [namapper-sqlite](../namapper-sqlite/README.md) 绑定本组件来源。受信迁移批次在同一原生事务内执行脚本并登记SQLx历史，确认提交后才交付应用成功。

## 独立数据源与池

```go
// runLocalQuery 业务作用：在独立宿主中准备文件来源并执行一次有界读取，打开失败与未交付owner同样保留原准备关闭观察。
// 参数说明：
// - startupContext：整个来源准备与预热共用的启动预算。
// - requestContext：取池、SQL及结果交付共用的请求预算。
// - shutdownContext：宿主给予实际关闭的观察预算。
// 返回：SQL与关闭的共同错误；失败不代表先前写入已回滚。
func runLocalQuery(startupContext, requestContext, shutdownContext context.Context) (err error) {
    options := natxsqlite.DefaultDataSourceOptions()
    options.File = natxsqlite.FileOptions{
        Path:                    "./data/local.db",
        CreateIfMissing:         true,
        CreateParentDirectories: true,
    }
    preparation, err := natxsqlite.NewDataSourcePreparation("local", options)
    if err != nil {
        return err
    }
    defer func() {
        err = errors.Join(err, preparation.Close(shutdownContext))
    }()
    owner, err := preparation.Open(startupContext)
    if err != nil {
        return err
    }
    source, err := owner.DataSource()
    if err != nil {
        return err
    }
    statement, err := natxsqlite.NewStatement(
        "SELECT 42 AS value",
        nil,
        natxsqlite.DefaultStatementOptions(),
    )
    if err != nil {
        return err
    }
    _, err = source.Run(requestContext, statement)
    return err
}
```

示例使用标准库 `context` 与 `errors`。长期运行的宿主应在启动时保留唯一 owner，只向业务交付 `DataSource()` 使用句柄，在停机阶段调用 `StopAdmission()`/`Close(ctx)`；使用句柄提供身份、能力、快照、`Run`、`WithConnection` 和 `Transaction`，不授予整源关闭、原文件或裸连接权。

`DefaultDataSourceOptions()` 为最大 4 个物理责任、预热 1 个连接、取池 3 秒、总操作 30 秒，以及 WAL/FULL 原生策略。文件路径及两种创建权限仍须显式提供。MaxConnections 为 1 至 64，MinConnections 为 0 至上限；即使为 0，也实际建立首连接确认文件、引擎和能力。取池与操作预算均为正整毫秒且最多 60 秒。来源名称为 1 至 128 个 ASCII 字母、数字、点、下划线或连字符，区分大小写，只用于固定身份，不安装全局名称或应用 Ready。

文件准备、全部预热和交付日志共享启动时固定的 OpenTimeout 与更早请求期限。所有连接复用同一原文件、完整固定策略和能力基线；来源最终身份、日志及原预算复验成立才发布。部分打开的原生状态也在实际打开之前登记到来源；停止可以立即撤销其准入，但真实工厂、context 回调与日志退出之前不并发执行原生 close。

`DataSource.Run` 在无环境事务时取得一个独立逻辑借用，原生实际完成及来源终态日志退出后才归还；单独调用不隐式 BEGIN。在 `Transaction` 提供的 context 内则加入原物理事务，不再取池。可复用的健康连接先从空闲池选择，没有候选且仍有物理名额才同步建连。准备中、关闭中或关闭未确认的原生责任继续占物理容量，只有原生 `done` 真正确认且来源观察结束才撤销记录。

来源同时最多登记 64 项调用，包含执行、排队、context 回调和日志；不创建无界等待者。逻辑借用上限与物理上限相同，等待按独立凭证 FIFO 授予，取消只移走本次凭证。逻辑名额已授予就离开排队，慢建连不遮挡后面的健康空闲候选。请求期限、OperationTimeout、语句 Timeout 取最早值；局部 AcquireTimeout 从本次调用开始计算，覆盖等待和建连，不替换已接纳 SQL 的总期限。超时不重试 SQL，也不提前归还真实工作责任。

`Snapshot()` 的 ActiveCalls 包含全部已登记调用，Waiting 为尚未授予逻辑名额的申请，LeasedConnections 为尚未实际归还的借用，Physical 为仍登记的原生责任，Watching 为尚未实际退出的原生关闭观察。数值是时刻事实，关闭中的物理责任与尚未归还的逻辑借用可以不同；原生已结束而来源日志仍阻塞时，借用和文件引用仍保留。

来源停止先关闭业务与文件门禁，再通知全部已登记连接；已有调用按实际原生与同步收尾退出，停止不等于文件已经释放。来源持有的独立文件守护引用覆盖全部调用、建连及原生观察，最后才归还它并实际关闭文件。原生关闭未确认时，`Close` 保存 `ErrDataSourceClose`，保留来源根、原生上下文和 OS 锁；正常观察结束也不把该结果改写为成功。日志异常与真实物理关闭通过 `Close` 错误及 `Snapshot().Closed` 分别表达。

最终来源日志后再次复验原文件身份、取消与固定期限，拒绝迟到结果。一次写入可能在取消、结果拒绝、context 或日志异常前已经生效，`ExecutionError.MayHaveWritten` 与下文单语句合同一致；来源不自动重试写入，不因回池或关闭恢复旧调用资格。源 owner 和公开使用句柄重赋不能更换已经捕获的原实例，关闭后的身份与能力只是历史描述。

### 来源级业务结果上限

DataSourceOptions.MaxResultRows缺省10000，范围1至1000000；MaxResultBytes缺省16MiB，范围1KiB至64MiB。
实际业务SQL同时受原来源及Statement声明约束，行数和字节各取较小值，不改写原Statement。
Source.Run、借用及事务Connection、只读资格检查与同步Stream共用这份原来源政策；Mapper实际SQL沿同一路径执行。
游标仍累计全部已复制行，不因逐行交付而重置预算。只读资格检查只对实际元数据计费，不执行step或虚构行数。

字节计费使用SQLResult.MaterializedBytes的逻辑复制合同，包含列元数据、行结构、单元格结构及载荷，
不能解释为数据库文件、RSS、缓存编码或业务自行保留副本的总内存。该计费比只累计TEXT/BLOB及标量载荷更严格。
来源业务上限不缩小内部迁移历史与维护操作的独立预算，不能以配置小行数跳过完整历史门禁。
超过上限返回ErrStatementResult，不交付成功缓冲；流可能已有消费副作用，写入可能已经发生。
活跃事务保留失败，忽略结果错误不能恢复提交资格；已确认写入与回滚仍以实际执行证据为准。

### 连接自动checkpoint策略

ConnectionOptions.WALAutoCheckpointPages为零表示可写WAL采用1000页；显式页数接受1至2147483647，
只能用于可写WAL，只读文件和DELETE模式拒绝显式声明。这里的零值表示缺省，不授予停用checkpoint的权限。
缺省与显式1000页在同一FileOwner内按等价策略冻结；其它页数不能在该文件owner的连接间混用。

每个连接在确认持久日志模式后设置自动checkpoint，再回读确认，失败不交付能力。
该设置只作用于当前连接的写提交，不代表周期维护、磁盘容量预留、持续WAL大小保证或共享事务。
ConnectionCapabilities.WALAutoCheckpointPages保存实际读到的连接阈值；只读或DELETE下的数值不代表可写WAL权限。
普通业务SQL仍不能读取或设置PRAGMA，维护权限继续只属于原owner。

### 可观察的来源准备

`NewDataSourcePreparation(name, options)` 纯内存验证并冻结名称和完整声明，不执行文件、context或日志IO。
宿主先保留此控制端，再同步调用 `preparation.Open(ctx)`。它使用与OpenOwned相同的文件、原生策略、
预热及最终门禁；同一控制端及值副本只能打开一次，重复返回ErrDataSourcePreparationUsed，
已经停止则返回ErrDataSourceClosed，不重放打开。Open不创建后台工厂。

文件取得诊断前，准备状态就锚定原文件及独立引用；随机身份读取时即使尚无完整Source，
关闭端仍能观察原文件责任。该引用只持续到原Open及其全部context、日志和defer真实退出，
不占业务ActiveCalls或Native物理连接，不替代业务生命周期的显式保活。
准备开始诊断共享首次固定的OpenTimeout；停止、取消或期限在诊断后复验，不为后续文件IO续期。

打开失败、panic或Goexit会先保护原准备、文件和已登记来源，再启动唯一收尾，原异常保持。
`StopAdmission()`无IO撤销准入；尚未调用Open时关闭直接封口，不创建文件。
`Close(ctx)`等待原工厂实际退出后，再观察同一Native及文件真实关闭和终态日志；观察预算取消不释放责任。
成功交付的owner与准备端指向同一原来源，宿主应统一安排关闭，不能同时转授多个生命周期管理者。
来源外部LifecyclePin同样可以延后准备Close，控制端不强放其它保活或未知原生责任。

`Snapshot().Finished`只表示Open实际退出；关闭先于打开时Finished为true而Started为false。
Prepared只记录曾成功交付；Closed表示已确认的物理状态，终态日志仍可能运行，完整等待以Close返回为准。
原生关闭未确认保留ErrDataSourceClose及文件根；部分文件关闭未确认保留ErrFileClose和原进程登记；
关闭观察异常保留ErrFileObservation。重复Close读取同一结果，不重试未知析构或按同名新文件换源。
OpenOwned原入口仍保留失败不交付部分owner的合同；需要观察初始化失败的完整收尾时使用准备端。

### 原物理池指标

`DefaultConnectionPoolMetricsConfig()` 提供中立目录与标签域的默认预算。宿主将原使用句柄的值放入
`config.Sources`，例如`[]natxsqlite.DataSource{*source}`，再调用`NewConnectionPoolMetricsSource(config)`。
由napp组件管理的来源可在原Prepare中通过
[`BindSQLiteConnectionPoolMetrics`](../napp/README.md#sqlite原池指标接线)取得同一只读读者，
无需向业务交付原DataSource。来源必须属于原应用且声明直接依赖，不自动安装指标出口。
目录最多64个已经准备的原来源，冻结原实例和名称，driver固定sqlite；关闭后仍可观察原历史。
相同名称的重复声明或新owner不能合并到同一标签目录，空目录合法。构造不连接数据库或安装采样任务。

`source.ConnectionWaitObserver()` 交付原文件池的只读等待域，可交给 `natx.NewConnectionWaitMetricsSource`。实际 FIFO 排队、原生建连和成功领取计入 `purpose="direct"`。达到取池期限或原调用取消时保留各自终态。连接交给业务后，SQL、回滚和后续返池继续使用原借用责任，等待时长在交接前结束。

指标使用与其它SQL后端相同的两族固定合同，每来源四条gauge系列：

| 指标 | 标签与实际含义 |
| --- | --- |
| natx_pool_connections | datasource、driver、state；state为total、idle、in_use |
| natx_pool_max_connections | datasource、driver；原固定MaxConnections，SQLite始终为1至64 |

total来自一次原池Snapshot.Physical，保留已登记的准备、执行、关闭与未确认原生责任；
尚未登记原生状态的纯准备名额不冒充已存在连接。idle只计来源仍接纳、child就绪、未借出、无未知状态且原生未停止/关闭的候选。
in_use为total减idle的非负值，包含非空闲的准备或关闭责任，不等于正在执行SQL的数量。
上限来自物理池配置，不能用64项逻辑调用准入或ActiveCalls替代。单池取同一原池快照，跨池不承诺同时。

`Catalog()` 返回固定中立目录；`Snapshot(ctx, limits)` 仅本地读取与整份标签复制，返回的中立快照可调用Prometheus。
目录必须完整容纳两族及每池四系列，标签域、快照复制与最终文本另有独立预算；不足或取消不交付部分样本/正文。
标签不包含文件路径、SQL、请求或错误材料，公开目录和来源句柄重赋不改变已冻结的原实例。

读者不登记业务活动或取得文件引用，也不拥有关闭权；采集context自身阻塞不妨碍原来源正常关闭。
Source停止后闲置原生连接可以先实际关闭，而业务回调仍在退出；pool的total为零不表示Source或文件权威已经排干。
原生调用或原生关闭仍未退出时保留其已登记物理责任，最终关闭证据仍须读取Owner.Close与来源Snapshot。

## 同步连接借用

`DataSource.WithConnection(ctx, action)` 在整个回调内保留同一物理连接的借用，向回调交付受管 context 和提供 `Run(ctx, statement)`、`Reject()` 的 `Connection`。多条单语句可在同一物理连接顺序执行，每条仍独立采用下文完整绑定、结果及原生安全门禁；不执行隐式 BEGIN，已经成功的写入不会因回调返回错误而撤回。

回调及其每条 SQL 必须传播收到的 context 或保留私有标记的派生 context。取池、回调、SQL、封闭、实际排干和终态日志共享进入时固定的请求期限与 OperationTimeout；每条 SQL 还受自身 Timeout 约束。受管 context 在原请求取消、固定期限、来源停止、借用失败或封闭时取消，即使原 context 只有 Deadline 而无定时通知，也会发出 Done。取消只撤销资格，不证明业务回调或底层 IO 已退出。

同一借用同时只接纳一条 SQL。并发调用返回 `ErrBorrowBusy`，缺少或混用其它借用的 context 返回 `ErrBorrowScope`；混用会撤销两个仍活跃的借用。在活跃借用 context 内重新调用 `DataSource.Run` 或 `WithConnection` 同样拒绝，不退回池中另取连接。任一已受理 SQL 或作用域失败保留到整个回调结束，忽略方法错误不能恢复本域健康或把失败物理连接返池。

回调须等待派生工作真正完成。退出先永久封闭旧句柄，再等待所有已受理 SQL、context 方法和日志实际退出；留下尚未结束操作时返回 `ErrBorrowUnjoined`，同时保留原来源调用、逻辑借用和文件引用。旧句柄及其 context 此后固定拒绝，不执行 SQL、不重新取池，也不能停止已回池连接上的后来使用者。回调自行脱离受管 context 的其它工作由宿主负责；组件不能追踪任意业务 goroutine。

`BorrowError` 的默认格式化和结构化日志只给固定摘要，`MayHaveWritten` 汇总本域任何实际非只读 step 开始的事实，后续读取或回调失败不清除该标志。`errors.Is`/`errors.As` 可由业务主动识别固定原因及原回调错误；原宿主错误链可能含敏感材料，组件不遍历或打印它。失败、panic、Goexit 或终态日志异常先退役本次原连接，真实析构仍沿原生命周期完成；没有自动 SQL 重试、补偿或回滚。

`Connection.TransactionBound()` 只读取原句柄曾绑定事务的固定事实，供集合缓存默认绕过事务视图。
零句柄为false，封闭后仍保留原历史值；两种返回值都不授予执行、提交或来源权限。

`BorrowError.Cancellation()` 是独立的固定事实读取：仅返回原框架门禁、封闭或最后交付明确保留的
context.Canceled、context.DeadlineExceeded，或 nil。读取不调用 context、日志、Error、Is 或 Unwrap，
也不改变原原因链与 MayHaveWritten。nil 只表示没有明确框架取消证据，不能证明请求未取消；
宿主正文返回的任意错误不被展开或补推为取消，适配器应优先保留已经明确的执行、映射或消费失败。
本入口不授予新SQL资格，不证明提交、回滚、原生关闭或资源已经释放。

映射或业务校验已经失败、需要在回调内继续执行宿主诊断时，可先调用 `connection.Reject()`。
该方法只做短内存撤权：保留首次固定失败、停止原生复用并通知原 context，不等待 C、文件或日志 IO。
首次显式拒绝返回 ErrBorrowRejected；已有失败保留原首次原因，重复拒绝不能恢复资格。即使回调吞掉
拒绝并返回 nil，整个借用仍失败，后续 Run 不能继续执行；原 SQL、宿主回调、defer 和同步观察仍须
真实退出后才归还逻辑容量及文件权威。在途 C 调用不会被并发析构，已复制 Go 结果后的 C 关闭不代表
宿主回调或整个借用已经结束。显式拒绝不撤回已经自动提交的写入，MayHaveWritten 仍保留原事实。
已封闭、零值或 nil 的 Connection.Reject 返回 ErrBorrowClosed，旧句柄不能停止后来复用原连接的使用者。

该借用标记也由 natx 的事务、会话、普通借用、DAO、事务连接槽和提交后通知入口识别：跨后端调用在取池之前拒绝并保留原域失败。反向传入 natx 的 SQL context 时，SQLite 的 `OpenOwned`、`OpenConnection`、`DataSource.Run`、`WithConnection` 及独立 `ConnectionOwner.Run` 同样拒绝，不创建文件或取得独立连接，并使原事务只能回滚或原会话/借用停止后续 SQL。`natx.RequireIndependentContext` 也拒绝本借用 context，包括已经封闭的旧标记。混用两个活跃借用的 context 与句柄时，两端都保留失败；旧已封闭域不接触回池后的物理连接。

共享门禁阻止隐式跨库副作用，不构成跨库原子事务，也不识别框架外的任意事务。业务不得依靠丢弃 context 获得任何事务传播或隔离保证。

## 统一受管执行回调

`source.WithExecution(ctx, requirement, action)` 为显式 Mapper 等适配器提供同一受管回调形状：
TransactionOptional 无事务时借原池、有原事务时加入；TransactionRequired 必须加入原同源环境事务；
TransactionForbidden 只允许独立无事务。它不会为任何模式隐式创建 BEGIN，普通借用或其它后端仍拒绝。
拒绝先保留原域失败，传播声明、来源或容量不符不能被吞掉后继续提交。

```go
err = source.WithExecution(requestContext, natxsqlite.TransactionOptional,
    func(scopeContext context.Context, connection *natxsqlite.Connection) error {
        _, err := connection.Run(scopeContext, statement)
        if err != nil {
            return err
        }
        return nil
    },
)
```

SQL、独立 Go 结果的映射、宿主回调、defer 和同步观察都应在 action 内完成。映射已经失败时可先
connection.Reject 再访问宿主错误或记录诊断；独立借用保留失败，环境事务中也会撤销原提交资格。
普通 SQL 结果已经完整复制到 Go 后，宿主处理仍持有原逻辑借用或嵌套凭证及文件权威，不用后台
工作提前归还；调用必须等待已进入的工作真实退出，取消不证明它们已经结束。

环境事务分支在 Deadline、Done、Err 等宿主方法之前登记原凭证，固定 Joined context 的原私有身份
与标准取消树，传播业务值，既不取另一个连接，也不封闭整个父事务。回调内仍只有每条 Run 的
单操作权限，不提供整个 action 的独占 SQL 槽；已确认写入及未知事务结果沿原合同裁决。

回调得到的 Connection 只有本次许可。退出先永久封闭，再等待已经进入的 Run 及其同步日志；
未等待的工作保留 ErrBorrowUnjoined，原事务不能提前提交。已封闭句柄的 Run/Reject 返回 Closed，
即使父事务还活跃、后来回调复用同一物理连接，旧句柄也不能继续 SQL 或拒绝后来使用者。正常
结束只取消本回调派生 context，不取消健康父事务。BorrowError 默认摘要保持不透明，环境分支的
MayHaveWritten 是原事务内的聚合事实，不表示本回调独立提交或已经回滚。

### 原事务连接独占范围

`source.WithTransactionConnection(ctx, action)` 只接受已有原同源事务，在整个同步action及来源终态诊断中
持有唯一连接槽，不独立取池、不创建BEGIN，也不提供提交或回滚权限。可在原JoinTransaction正文内使用。
回调只通过收到的Connection.Run、CheckReadOnly及Reject使用原物理连接，并传播本次回调context。
SQL还须保留本回调私有许可，父事务context不能替代；局部较早期限固定在许可中，删除期限不续期，
调用方未提供Done通知时仍读取原许可的取消通知。

已有普通WithExecution连接回调、尚未实际退出的Source.Run/CheckReadOnly包装或其它独占时，立即返回
ErrBorrowBusy，不排队等待事务自己释放；拒绝先保留原Root失败，调用方忽略也不能提交先前写入。
独占期间其它Source.Run、CheckReadOnly、WithExecution及重复独占同样拒绝，即使使用本回调context；
业务须使用已交付的Connection执行多条SQL，不能再次借用来源或从Mapper取得另一连接范围。
没有其它普通连接范围时，已有事务正文或JoinTransaction本身不妨碍取得槽。

Connection每条SQL仍采用原单语句准入、编译、绑定、完整结果和实际finalize门禁；单个独占内并发SQL仍拒绝。
回调须等待已开始的子工作及全部defer。退出先封闭本次Connection与context，再等待已受理的Run，
逃逸工作保留ErrBorrowUnjoined并真实排干；来源终态日志结束之前仍持有槽和原事务等待凭证。
取消或Close等待超时不能提前归还槽、原生责任或文件权威。正常退出不提交事务，也不取消健康父事务。

旧Connection的Run/Reject及旧context的来源、资格或连接入口固定Closed，不能重入仍活跃的父事务，
也不能撤销后来持有者。旧context仍保留SQL域标记，不能被其它后端当作独立请求；其跨后端拒绝只作用于
原已封闭许可，不触碰后来使用者。活跃许可的跨后端冲突仍立即撤销原Root提交权。
本入口复用固定有界Source/借用终态事件；不提供独立槽等待报告或指标，不把整段持有时间称为SQL执行时间。

## 环境事务

`DataSource.Transaction(ctx, mode, action)` 使用同一来源和同一物理连接执行 BEGIN、同步正文及唯一最终 COMMIT 或 ROLLBACK。正文通过 `source.Run(scopeCtx, statement)` 执行受检单语句；必须传播回调收到的 context 或其派生 context。同源嵌套 `Transaction` 共享原物理事务，不发出新的 BEGIN、SAVEPOINT 或独立提交；内层成功只代表正文完成，最外层才裁决提交。

```go
err = source.Transaction(requestContext, natxsqlite.TransactionImmediate, func(scopeContext context.Context) error {
    _, err := source.Run(scopeContext, statement)
    return err
})
```

`TransactionDefault` 在最外层使用 DEFERRED，嵌套时继承原模式；显式 `TransactionDeferred` 或 `TransactionImmediate` 在嵌套时必须一致。IMMEDIATE 在进入正文前取得写事务资格，只读来源拒绝 IMMEDIATE；DEFERRED 延后到实际读写时取得相应锁。来源按不可替换的实例身份裁决，名称相同不能代替原 owner。

已有事务的适配器可使用 `source.JoinTransaction(ctx, action)` 保留同步 SQL、Go 结果映射和观察责任。
它只加入活跃的原同源环境事务；缺少事务返回 ErrTransactionRequired，不取池、不新建 BEGIN，普通
借用、其它来源和旧域仍按原作用域拒绝。成功仅说明内层正文和原资格完整成立，不表示外层提交。

```go
err = source.JoinTransaction(requestContext, func(scopeContext context.Context) error {
    _, err := source.Run(scopeContext, statement)
    return err
})
```

原来源与事务凭证在宿主 Deadline、Done、Err 等方法之前固定。加入后的 context 优先保留原私有 SQL
身份和标准取消树，同时传播调用方业务值；宿主后来改变 Value 不能让正文 SQL 回退成独立自动提交。
原请求取消、原事务撤权或更早固定期限会通知 Done，Deadline-only context 同样有效。正文和同步日志
真正结束后才取消本次派生 context、等待其唯一监督退出并归还原嵌套凭证，父事务 context 不因此取消。
业务必须传播收到的 context 或保留其标记的派生 context，不能自行丢弃标记取得其它执行路径。

任何内层业务错误或异常先保留 rollback-only，再进行原终态观察；调用方可以在外层加入回调里观察
已经失败的内层结果，外层凭证仍持有真实责任。忽略内层错误不能恢复提交，错误方法由宿主显式调用，
组件不展开原 Error、Is 或 Unwrap。JoinTransaction 不提供新的 SAVEPOINT、独立提交、整个回调的
独占 SQL 槽或跨库原子性；每条 SQL 继续遵守原单操作门禁，宿主必须等待其派生工作实际退出。

取池、BEGIN、全部正文和 SQL、提交及终态日志共享进入时固定的请求期限与 TransactionTimeout，不因嵌套或下一条 SQL 重新计时。
TransactionTimeout默认30秒，只接受1毫秒至1小时的整毫秒；它独立于普通操作的OperationTimeout。
缩短OperationTimeout不会缩短事务正文等待；整笔事务的取消必须传播回调context，并由TransactionTimeout或更早请求期限约束。
每条SQL及显式WithExecution/WithTransactionConnection仍受各自OperationTimeout限制，SQL还受自身Timeout和结果预算约束，不能延长原事务总期限。
回滚另有固定5秒清理预算，允许在请求取消、来源停止或域失败后收口原C事务；该预算不恢复业务执行资格，也不保证硬中断底层文件IO。
来源最大64项调用包含外层、嵌套正文及SQL包装，嵌套不增加物理连接或建立无界等待队列。

内层业务失败、SQL 失败、模式或来源不符、容量及控制冲突都保留 rollback-only。即使外层忽略返回错误，原事务也不能继续提交；业务或日志 panic、Goexit 和已恢复的内层 panic 同样撤销资格。回调必须等待全部派生工作。同一事务只接纳一条实际 SQL；context 可显式传播给其它 goroutine，但不能因此并行持有原生执行权。

外层退出先永久封闭 SQL 与嵌套准入，再等待全部已登记正文、宿主 context 方法、SQL 包装及其同步日志实际退出，最后才裁决提交或回滚。未等待工作保留 `ErrBorrowUnjoined`，旧 context 此后不能执行 SQL 或退回独立池，也不影响后来使用原物理连接的业务。整个事务持有额外原生活动引用，停止来源不会并发关闭仍需真实回滚的 C 句柄；实际事务收口和终态日志之后才归还逻辑借用与文件权威。

`TransactionError` 默认 fmt、详细格式化及 slog 只给固定摘要。业务可显式用 `errors.Is`/`errors.As` 读取原原因，但须自行脱敏宿主错误链。其字段含义为：

| 字段 | 事实 |
| --- | --- |
| CommitNotAttempted | COMMIT 未进入真实 step，不表示正文没有执行写入 |
| CommitConfirmed | 实际 COMMIT 成功且引擎已离开事务；后续取消或日志失败不撤销该事实 |
| CommitRejected | 引擎明确拒绝 COMMIT、原事务仍存在，且后续真实 ROLLBACK 已确认 |
| CommitUnknown | COMMIT 曾执行但缺少上述确认，必须按实际数据库事实协调，不能直接重试 |
| RollbackNotNeeded | 没有需要回滚的已接纳物理事务，或已确认提交 |
| RollbackConfirmed | 原生 ROLLBACK 实际成功并确认离开事务 |
| RollbackUnconfirmed | 缺少真实回滚确认，不以观察超时、自动结束状态或 Close 成功补写该证据 |
| MayHaveWritten | 本域曾进入非只读 step；不能单独据此推断提交、回滚或对其它连接可见性 |

提交未知或回滚未确认会先停止整个来源，再记录固定诊断；宿主须关闭原 owner、核对实际数据并决定是否重新建立来源。真实 C 关闭成功只证明物理责任退出，不把未知事务结果改成已确认。实际 COMMIT 已确认后才发生的取消或交付检查失败，错误仍保留 CommitConfirmed，框架不再次回滚、不重放事务。异常退出没有正常错误返回通道，业务应同时考虑已发生提交与自身幂等规则。

事务中的业务 SQL 继续拒绝任意 BEGIN/COMMIT/ROLLBACK/SAVEPOINT，只有框架固定控制命令取得对应原生授权。`WithConnection` 是独立普通借用，在环境事务内拒绝；事务连接整段独占使用 WithTransactionConnection，不提供持久 Outbox 或跨库原子性。本包事务也参与共享后端 context 门禁，natx 的独立控制或 SQL 入口不能脱离原事务取池或写入。

### 派生工作的显式事务责任

`source.RetainTransactionWork(ctx)` 在当前调用栈取得 `*TransactionWork`，为已存在的原同源环境事务
登记派生工作的提交等待及独立来源引用。适用于游标或其它内层执行已经退出，外层结果处理、观察及defer
仍须留在原提交边界内的场景。必须在派生工作开始前取得；缺少事务、普通借用、错源、跨后端及旧域均拒绝，
不创建BEGIN或独立取池。该句柄不提供Connection或context，不授SQL、提交或关闭权，也不独占连接；
实际SQL继续使用原入口及其并发门禁。

来源和原事务凭证先于宿主Deadline、Done、Err登记。首次请求期限、Source.OperationTimeout和原事务
根期限取早，覆盖取得、实际工作及同步收尾，不在Finish时重新起算。后台只等待固定取消通知和原事务
私有取消树；删除调用方取消链不能隔离原事务取消，Finish也不重新调用任意宿主context方法。

成功取得后，持有者必须在全部工作、子任务及defer真实退出后调用 `Finish(cause)`。
cause非nil时只保存原失败引用，先保留原事务rollback-only再诊断，不遍历Error、Is或Unwrap；
该显式失败优先于随后取消。直接的context.Canceled和context.DeadlineExceeded保留标准取消类别；
任意宿主封套不展开或猜测为取消。cause为nil时仍复验原来源、事务及首次预算，终态日志后再次复验，
迟到成功不能取得提交资格。Finish的同步日志、取消监督及原来源引用结束后才归还原事务凭证。
重复Finish读取已封闭的同一结果，不追加后来原因或影响新事务；并发收尾返回ErrTransactionWorkBusy。
收尾日志panic或Goexit保持调用方原栈，原事务先保护，所有已登记责任仍在真实defer退出后归还。

`Cancellation()` 返回只读撤权通知，原取消、期限、父事务或来源停止及Finish都会关闭；它不证明工作
已经退出。`Done()` 只在显式Finish及全部真实归还之后关闭，也不证明父事务已提交或回滚。
控制端公开句柄重赋不能替换已取得的旧通知或正在归还的原责任；零句柄拒绝。

父正文在责任尚未归还时返回会保留ErrBorrowUnjoined，撤权后继续等待持有者实际Finish，之后才真实回滚。
取消或等待超时不会自动释放句柄；遗漏Finish会继续阻止原事务和Source.Close完成，不由GC代为归还。
持有者应把Finish安排在整个派生任务的最外层收尾，并自行保证调用前所有工作真实结束。
来源64项ActiveCalls及原事务64项嵌套上限同样约束这些责任，不创建无界登记。


### 提交后动作与独立结果

`source.AfterCommit(transactionContext, callback)`只加入活跃原同源环境事务，不取池或创建BEGIN。
每笔物理事务及全部同源嵌套共享MaxAfterCommitCallbacks（64）个动作，按成功登记的顺序处理；
缺失事务、普通借用、跨来源、跨后端与旧封闭域拒绝。nil回调或新增动作超量先保留原事务rollback-only，
不能部分登记后仍提交业务；没有持久意图或自动重试。

登记成功返回 `*Notification`，只有原生CommitConfirmed才允许启动。回滚、提交拒绝、提交未知或提交前异常时，
动作不运行，结果为ErrCommitUnconfirmed。确认提交后先归还原物理连接与逻辑借用，再依次等待动作；
单连接池中的动作可使用收到的独立context执行新的来源读取，不能使用已经封闭的事务context。
原来源调用容量和文件引用持续覆盖全部动作及诊断，Close等待其真实退出，不把等待超时当作动作已经完成。

回调收到独立标准context，不携带已结束事务标记或原业务值；所需业务材料由闭包显式冻结。
全部动作共享原事务剩余期限与提交后五秒上限，原捕获请求取消及来源停止会通知Done；
预算耗尽或来源停止后不再启动后续动作，其结果为ErrCallbackNotStarted。
在途动作必须合作取消，正文及其全部defer真实退出前仍保留来源责任，不按动作续期或强制结束。
需要较长或可靠执行的动作应在原业务事务中写入持久任务，再由独立宿主处理。

普通回调错误保留原引用，panic（包括nil）归ErrCallbackPanic，Goexit归ErrCallbackExit；
每条动作使用独立执行栈隔离异常，当前事务调用始终等待它结束，再处理下一条。
这些结果不改写已确认提交、不触发回滚或重放；回调阶段结束后的来源、请求及原期限仍复验，
晚取消或停止可拒绝最终交付，但TransactionError继续保留CommitConfirmed。
提交后终态日志异常也不抹去已确认事实，动作仍受同一共享预算和实际责任约束。

`notification.Wait(waitContext)`等待本条动作及其诊断真实结束；等待取消不取消动作，可再次等待。
不得在登记它的事务正文中同步等待提交后结果。零值通知或nil等待context拒绝；
默认fmt、GoString和slog只给固定摘要，显式Wait返回的宿主原因须由业务自行脱敏。
诊断只使用固定来源数字、动作槽和有限类别，成功与恢复INFO、跳过或取消WARN、失败或异常ERROR，
不输出闭包、业务错误正文、SQL或参数。动作只是本地尽力执行，不证明外部送达或持久投递。

`source.AfterCommitOnce(transactionContext, key, callback)`可让同事务内多个组件复用一个完整动作意图。
key必须是指向非零大小对象的非nil普通指针，不接受字符串、地址数字、零大小对象或其它任意值。
同key复用原Notification状态和首次有效callback，保持首次登记顺序，不增加64项共享额度；
即使额度已满，活跃健康域中的同key仍可复用，新的key超量则使原事务只能回滚。
后续callback也必须非nil，非法key或回调同样拒绝并保留原失败。
封闭与失权检查先于复用，旧context不能借已存在key取得新资格；不同物理事务各自独立，
没有进程全局去重、跨进程保证或持久幂等。动作完成或跳过后清除key和闭包引用。

## 原来源事务资格检查

`source.CheckTransactionScope(ctx, requirement)` 为 Mapper 等显式适配器核对当前来源和事务传播资格，
不取池、不执行 SQL、不创建隐式事务。TransactionOptional 允许独立调用或加入原同源环境事务，
TransactionRequired 必须已有原同源环境事务，TransactionForbidden 拒绝环境事务；未知声明拒绝。
返回 bool 表示这次检查成功时是否处于原同源事务，错误时固定为 false。

普通 WithConnection context、其它来源、其它后端、已经封闭的旧域均不能冒充可加入的环境事务。
来源按原实例身份核对，同名新 owner 不能替代；传播拒绝先保留活跃原域失败，忽略错误不能恢复
提交资格。Forbidden 在原事务内先于取消裁决，返回 ErrTransactionForbidden 并保留 rollback-only；
缺少事务返回 ErrTransactionRequired，未知声明为 ErrTransactionRequirement，其它拒绝沿原固定类别。

检查在宿主 context 回调前登记来源调用；识别原事务后，在 Deadline、Done、Err 等宿主方法之前
登记原提交等待凭证，保留到检查、文件权威复验和同步日志实际退出。超期、停止或日志异常不会
提前解除这些责任；根回调未等待检查退出就结束时，原事务不能越过本次调用直接提交。旧已封闭域
的拒绝不停止后来复用物理连接的使用者。

结果仅是本次控制观察，不是可缓存的后续执行许可证、健康证明或物理连接槽。适配器实际执行
仍须通过 WithExecution、Run 或原受管连接复验上下文，并将映射、宿主回调及日志放在其真实责任内；不能仅凭
先前返回 true 就直接使用裸连接。本入口本身不提供 Mapper client、自动事务或缓存授权。

## 磁盘与 WAL 压力

`DataSourceOptions.MinFreeBytes` 默认 64 MiB，`MaxWALBytes` 默认 256 MiB。前者可为零，后者至少 4096 字节，配置在文件打开前整体验证并按值固定。可用空间小于 MinFreeBytes 或 WAL 字节数大于等于 MaxWALBytes 时，来源返回 `ErrStoragePressure` 拒绝实际写入；低空间优先于 WAL 压力分类。阈值是写入前的准入条件，不是磁盘预留，也不是单次写入量上限：已经开始的写入可能越过阈值，SQLite 仍可能遇到 FULL 或 IO 错误。

来源启动及每条业务 SQL 真正 step 前采样。磁盘数据来自被文件权威保活的原目录 fd，使用当前账号可用块数和平台块/fragment 单位；宽乘积按 uint64 饱和。WAL 元数据通过原目录的相对名字取得，明确不跟随符号链接，并沿用私有普通单链接文件检查；已不存在为零。身份或权限失效先永久停止来源，不作为可自动恢复的普通压力。

准入采用实际 `sqlite3_stmt_readonly`，不根据 SQL 文本或 Write 声明猜测读写。已知压力下仍允许真正读取，即使可写来源的计划声明 Write 但实际编译为只读；只读文件仍遵守其原写合同拒绝。统计不可用返回 `ErrStorageObservation`，不把失败解释为零 WAL 或充足空间。独立 `AcquireFile`/`OpenConnection` 没有来源配置；本压力门禁只对 `OpenOwned` 建立的受管来源生效。

环境事务中的写入拒绝会保留 rollback-only，不能吞掉后提交；已经接纳的物理事务仍可沿原权限执行 COMMIT 或 ROLLBACK，避免压力阻断清理。普通空间/WAL 压力可在后来实际样本恢复后解除，不关闭整个来源；文件失权、未知事务和未确认物理关闭仍沿各自永久保护合同。

`source.Snapshot().Storage` 不执行 IO，提供最近已发布样本：Observed、Sequence、AvailableBytes、WALBytes、Pressure、ObservationFailed 和三个固定类别的 Suppressed 计数。Pressure 为 StorageHealthy、StorageLowSpace、StorageWALLimit 或 StorageUnavailable；Suppressed 顺序为低空间、WAL、统计失证。失败保留前次成功字节值并标记失证，不能把它们当成当前可用容量。关闭后快照仍只是历史事实。

并发采样按开始时固定序号发布，迟到旧样本不能覆盖后来已发布状态；观测日志后还会复验最近已知压力，不能因日志阻塞继续使用旧健康证据。事件限频与状态发布同序裁决，输出在控制锁外。没有后台空间扫描、自动 WAL 删除或持续空间承诺；闲置来源不会自行更新快照，可通过受管只读查询取得新样本。正常关闭并重新建立来源或下述受管 checkpoint 后，只有新的真实采样才构成压力恢复证据。

## 受管 checkpoint

关闭 owner 另提供固定维护入口 `owner.Checkpoint(ctx, mode)`；普通 `DataSource` 使用句柄不取得这项维护权。维护 context 必须独立于 SQLite 或 natx 的受管 SQL 作用域，拒绝会先保留原域失败；只读来源和未知模式拒绝，停机后不能开始新维护。

```go
result, err := owner.Checkpoint(maintenanceContext, natxsqlite.CheckpointTruncate)
if err != nil {
    return err
}
_ = result
```

`CheckpointPassive` 是零值，另外支持 `CheckpointFull`、`CheckpointRestart` 和 `CheckpointTruncate`，对应 SQLite 原生四种策略。PASSIVE 不等待读者释放快照；其它模式等待仍受原 BusyTimeout、请求期限与 OperationTimeout 约束。维护门、取池、真实原生调用、存储采样和终态日志共享进入时固定的预算，AcquireTimeout 也从本次调用开始，不因维护门等待重置。

同一来源的 checkpoint 串行，维护门保留至实际原生、context 与终态日志退出。其它业务连接仍按原规则执行，活跃读取快照可能使 checkpoint 只能部分回写或返回忙碌。维护同样计入最大 64 项来源调用；Snapshot.ActiveCalls 包含等待维护门的调用，Waiting 只描述已经进入池队列的申请。

`CheckpointResult.Busy` 只表示原生返回 SQLITE_BUSY；BUSY 是有效结果，不使原来源失效或撤销此前提交。WALFrames 和 CheckpointedFrames 是独立 `*uint32`，nil 表示引擎未提供（例如 DELETE 数据库），不是零帧。PASSIVE 即使 Busy 为 false，也可能已回写帧数少于 WAL 帧数；不能据此声称全部完成。TRUNCATE 在引擎条件成立后截短 WAL，组件不直接删除活动日志，也不保证未来 WAL 不再增长。

`CheckpointError` 默认展示只给固定摘要，可显式识别固定原因和取消。MayHaveChanged 表示原生调用已开始，Completed 表示原生已返回有效 OK/BUSY 结果；二者都不代表所有帧已回写。NativeCode 只有对应原生调用返回后才有含义。取消、原文件复验或日志后的交付失败可以发生在实际 checkpoint 完成之后，错误仍保留这些证据，不自动重试。维护截止撤销后续资格，当前调用仍等待同步 C、context 和日志真实退出，不用后台任务提前返回；owner.Close 的观察期限可以结束单次等待，但不能释放这些仍在使用的责任。

checkpoint 绕过业务写压力门禁以保留恢复路径，完成后按真实文件状态刷新 Storage 快照；这不绕过来源停止、文件身份或原预算。源引擎或策略失败先停止来源；普通 busy 保留业务读取与后续维护资格。此入口不开放任意 PRAGMA、原生句柄或文件替换权限。

## 固定完整性检查

`owner.Inspect(ctx)` 在同一个维护门内，顺序执行固定 `PRAGMA main.quick_check`、`PRAGMA main.foreign_key_check` 和 `PRAGMA main.user_version`。只读来源也可调用；普通 DataSource 使用句柄不取得这项维护权限。调用必须来自独立 context，进入受管事务或普通借用时先拒绝并保留原域失败。取维护门、取池、全部检查、真实 statement 关闭、存储采样和终态日志共享原预算及实际责任。

只有 quick_check 返回唯一的 `ok`、外键检查没有行、user_version 返回唯一非负 uint32 时，才交付 `DatabaseInspection.UserVersion`。检查只复制判定需要的最小证据，外键或错误行不收集为无界集合，也不写入日志。授权窗口仅允许当条固定只读 PRAGMA 及必要读取；quick_check核对SQLx默认值时另允许无副作用的CURRENT_TIMESTAMP函数，不授予其它函数、设置值、业务 SQL 或下一条命令其它权限；所有 statement 实际 finalize 后恢复原安全策略。

`InspectionError` 默认展示保持固定摘要，可显式识别 ErrInspection、ErrInspectionIntegrity、ErrInspectionForeignKey、ErrInspectionVersion 或取消。Completed 表示原生固定检查阶段曾全部通过，不能代替最终文件身份、原预算和交付检查；交付失败时不返回部分报告。结构、约束、schema 标识或源引擎失证会先停止来源，宿主必须核对原文件并明确决定后续处置，组件不修改错误数据或自动重新开放。

检查结果是实际观察证据，不提供跨业务并发的一致快照，不保证检查后数据库不再变化，也不是备份、密码学校验或恶意内容可信证明。宿主应在受控启动或维护阶段组织它与业务入口的先后顺序。检查成功不代表 checkpoint 的忙碌读者已退出，不清除这项独立的 busy 事实。取消和日志异常仍等待真实资源收口，不能提前释放维护门或文件权威。

## 外部生命周期保活

应用集成器在发布受管资源前，可由关闭owner调用 `owner.RetainLifecycle()` 取得 `LifecyclePin`。
该凭证只保留原文件引用，不授予SQL、事务、维护、重新开放来源或关闭其它引用的权限，普通DataSource不能取得它。
每个Source最多64份独立凭证，不占普通ActiveCalls或物理连接容量；来源与文件已经停止时拒绝新凭证。
成功只固定获取时刻的原文件关闭责任，不承诺此后Source仍开放。

`StopAdmission()` 会撤销Source和文件准入并自动开始真实关闭；全部Native连接及业务调用已经结束时，
外部资源回调、defer或终态日志可能仍未结束。集成器应等这些外部责任真实退出后，再调用 `pin.Release()`，
最后用 `owner.Close(ctx)` 观察原文件和Source关闭确认。在此之前，即使Snapshot的Physical和ActiveCalls均为零，
凭证仍使Closed保持false，同文件的新owner不能取得权威。

同一凭证的值副本共用一次Release，并发调用等待同一次真实归还。不同凭证独立归还。
Release包含固定同步归还开始事件；该事件及全部defer退出前 `Held()` 仍为true，随后才归还实际引用。
日志异常也会归还本份引用且保留原异常语义；构造期间未交付的凭证会撤销，不依赖宿主清理。
Held=false只说明本份归还已完成，不代表Source、文件或未知Native关闭已经确认。

来源停止、Close等待超时、调用方取消或GC都不会替宿主归还已交付凭证。集成器必须保存并显式Release，
丢失最后一个凭证将使原关闭责任持续等待；没有强制释放接口。Release不能解除未知Native句柄、其它引用或失败的关闭根，
不会恢复业务路由、重启来源或把同名文件绑定到新实例。默认格式化、JSON和日志不展开路径或内部引用。

## SQLx 迁移历史只读快照

`source.ReadMigrationHistory(ctx, options)` 使用原 Source 的维护互斥、池和物理连接，在独立
BEGIN DEFERRED 快照内核验并读取 `main._sqlx_migrations`，返回前确认 ROLLBACK 与安全策略恢复。
普通 DataSource 只取得这项固定读取能力，不取得 owner、提交或历史写入权限。只读来源也可读取。
调用必须来自独立 context；业务事务、普通借用、封闭域或其它后端 SQL 域拒绝并保留原域失败。
门等待、取池、全部查询、真实清理、采样与终态日志共用原 Source 的固定总期限，不自动重试。

建议从 `DefaultMigrationHistoryOptions()` 开始设置 MaxRecords，合法范围为 1 至 1024，默认 1024。
原配置在任何宿主回调前固定，不接受请求表名、SQL 或 PRAGMA。累计记录超过上限时整体拒绝，
不以截断前缀冒充完整历史；schema 对象最多 64 项，schema 与布局各有 64KiB 完整复制预算，
记录复制最多 512KiB，仍受完整原生类型和字节门禁。

`MigrationHistory.Exists=false` 区分缺表；有表时返回独立有序的 Records。每条 MigrationRecord 包含
正 int64 Version、固定 `[48]byte` Checksum 与 Success。Success=false 保留未完成事实，不当作成功，
具体 dirty、drift、extra 和计划前缀由 [namigrate-sqlite](../namigrate-sqlite/README.md) 的计划比较裁决。
本次读取不提供后续 Apply 或启动路由权限，也不保持数据库快照直到调用者以后执行其它动作。

读取只接受 SQLx 的真实历史表及其自动索引，拒绝同名 view、关联 trigger 和额外用户索引。
六列依次为 version BIGINT、description TEXT、installed_on TIMESTAMP、success BOOLEAN、
checksum BLOB、execution_time BIGINT，首列为唯一主键，其余列 NOT NULL，全部 hidden=0。
表名与类型按 ASCII 不区分大小写；列名要求 SQLx 默认的小写形式，包括空表。
这项明确约束避免空表通过后，有记录时其它按规范列名读取的实现才拒绝，不能据布局大小写比较推断
所有实现的接受范围完全相同。固定复制预算同样是本入口的额外有界接入约束。

实际记录要求 typeof(version)=integer 且大于零、success 为整数 0 或 1、checksum 为恰好 48 字节
BLOB、description 与 installed_on 为 TEXT、execution_time 为不小于 -1 的整数，版本严格递增。
同一 SQLite 快照覆盖 schema、布局、类型检查和记录查询，外部连接在其间提交的修改不会混入本报告；
之后的新调用会取得新的快照，报告不提供与未来写入的原子性保证。

MigrationHistoryError 的 Completed 只在原生完整读取及物理快照收口成立时为 true，最终交付仍可因
迟到取消或 Source 终态失败而拒绝；NativeCode 仅保留明确的实际查询故障码，零不是成功证明。
普通错误、格式化与日志不输出路径、版本、checksum 或 schema 材料。完整完成 INFO，容量、资格和
期限拒绝 WARN，取消 DEBUG，历史不兼容及真实失败 ERROR，固定门禁保留抑制和恢复事件。
历史不兼容只拒绝该快照；事务连续性或策略失证先停止原权威，不能靠换连接继续。

取消、panic、Goexit 或 Close 等待超时不解除实际快照责任。清理使用原连接的独立有限回滚预算，
必须确认 ROLLBACK 与安全策略恢复，不能把业务期限到达当作原生已经退出。
业务 Statement 仍拒绝 `_sqlx_migrations` 写入和任意 PRAGMA；固定 table_xinfo 许可只属于内部历史读取。
本只读入口不创建历史、应用脚本或提交迁移事务；整批执行使用下述独立入口。


## 同事务整批迁移

`NewMigrationBatch([]MigrationDefinition)` 冻结受信的正序事务脚本，每项包含正 `Version`、
`Description` 与原始 `SQL`。业务版本严格递增且唯一，最多1024项；描述1至1024字节，
单项SQL为1至1MiB，SQL合计最多16MiB，所有文本须合法UTF8且不含NUL。摘要由原文SHA384计算，
不接受调用方自报checksum，不修剪空白或统一换行。空批次有效，零值批次无效。

`source.RunMigrations(ctx, batch, options)` 拒绝任何业务借用、环境事务和其它后端SQL域。
原Source、批次及选项在宿主context方法前固定，整次调用共用原维护互斥、物理借用和文件权威。
`DefaultMigrationRunOptions()` 默认验证，`Apply=true` 显式选择应用；`Disabled=true` 只跳过数据库，
不能同时Apply，仍核对有效批次、预算和独立SQL域，并在终态日志退出前保留Source与文件责任。
Disabled不借出物理连接、不读取历史或解析脚本；Source初始化仍会准备受检连接。验证可使用只读来源，
应用需要可写来源。`LockTimeout` 与 `ExecutionTimeout` 各为1毫秒至1小时，默认各30秒。
锁预算覆盖维护互斥、取池和BEGIN；确认BEGIN后才启动整个批次的固定执行预算。
父context和Source的 `OperationTimeout` 仍共同限制整次调用，因此执行预算不能延长原总期限。

验证使用 BEGIN DEFERRED，应用使用 BEGIN IMMEDIATE。在同一事务内先核验完整SQLx历史，
依次拒绝dirty、checksum变化、计划外记录及非连续前缀。验证还拒绝pending，成功后真实ROLLBACK，
不创建历史或执行脚本。应用仅执行连续pending；缺表时用固定DDL创建 `_sqlx_migrations`，
每项脚本完成后在同一未提交事务中写入原版本、描述、48字节checksum、success和实际非负纳秒耗时。
完整脚本由SQLite自身逐条解析，保留引号、注释及trigger内部的分号语义，不按字符串拆分。

迁移脚本仍不能执行BEGIN/COMMIT/ROLLBACK/SAVEPOINT、附加库、TEMP/虚表、独立PRAGMA、
危险扩展或文件函数，也不能写入、删除或改变SQLx历史。创建和登记历史仅使用本包固定SQL的私有许可，
不会扩散到脚本或后续业务Statement。脚本允许查询，但不交付查询结果或复制结果集合。
Go明确拒绝包含未绑定占位符的脚本，避免把缺失参数静默解释为NULL；本入口没有业务参数绑定。

全部脚本完成后，在原事务内再次核验完整历史和main外键；任何违规均阻止COMMIT。
业务DDL、DML和历史须共同确认COMMIT才返回 `MigrationRunReport`，`Applied`只计本批新应用项。
幂等应用仍确认零工作量COMMIT；空应用也会创建并提交空历史表。验证报告 `Committed=false`。
所有失败均无部分成功报告，已执行脚本不自动重试。失败或取消仍等待独立最多5秒的受保护真实ROLLBACK；
未知清理、原生安全策略或事务连续性失证先停止原来源，再记录诊断并等待真实关闭。

`MigrationRunError` 显式保留 `Begun`、`MayHaveChanged`、`CommitAttempted`、`Committed`、
`RolledBack` 和首个查询 `NativeCode`。MayHaveChanged表示实际非只读step已开始，
不是提交；RolledBack只表示实际ROLLBACK收据。引擎自动结束事务而没有可确认收据时保持未知，
不能根据autocommit或code零推断提交/回滚成功。确认COMMIT后，迟到取消、期限或日志失败仍可能拒绝交付，
此时Committed保留true，不能据此重放脚本。已确认回滚的脚本策略拒绝不停止健康来源。

首次实际写入前关闭本来源的缓存复用窗口，真实提交或回滚后推进保守代际再解除窗口；
提交未知会永久旁路缓存并停止来源。独立读快照不能授权后续应用，外部绕过原owner写入仍不在缓存隔离保证内。
实际原生收口、存储采样、同步日志及最终预算检查结束前持续持有原维护门、借用、Source和文件责任。
日志只记录固定来源、模式、计数和物理阶段，不输出SQL、描述、版本、checksum、路径或任意错误正文。

## 独立持久备份

`owner.BackupTo(ctx, destination)` 从原来源的受管原生连接复制完整数据库，最终副本固定为 DELETE 日志模式，可在来源关闭后独立读取。只读来源也可以备份，业务 `DataSource` 使用句柄不取得这项 owner 权限。目标父目录必须已经存在、可信且 group/other 不可写，最终主文件及其全部 sidecar 必须不存在；不创建备份目录、不覆盖已有文件、不替换活动数据库。

```go
backup, err := owner.BackupTo(requestContext, "./data/backups/snapshot.db")
if err != nil {
    return err
}
_ = backup.Path
```

备份与 checkpoint、Inspect 共用同文件维护门。维护门、FIFO 取池、目标准备、复制、校验、实际关闭、发布和日志共享原请求期限及 OperationTimeout；目标准备还受固定 3 秒打开上限约束。事务或普通借用 context 先拒绝并保留原域失败，不独立创建文件。复制不走业务新写入压力门禁，但仍受源身份、停止与总预算约束；不预留目标空间，也不限制副本总字节数，宿主须安排磁盘容量。

复制之前先取得最终路径的进程登记与稳定 owner 锁，在同目录创建独立私有临时文件。使用真实 SQLite backup API 每步最多 128 页，锁竞争合作式退避，成功 init 必须恰好 finish；仅 finish 返回成功不足以证明复制完成，还须实际观察 DONE。并发业务写入可能使引擎重新复制，原总期限不会续期。该完整副本按 SQLite backup 的一致性语义形成，不是逐个 SQL 查询拼装的快照。

副本归一为 DELETE，要求 quick_check 唯一 ok、foreign_key_check 无行、user_version 为非负 uint32，并实际关闭全部原生对象及目标 C 连接。之后同步候选文件，macOS 另执行 F_FULLFSYNC；复验源资格与目标权威，使用不可覆盖硬链接发布、移除临时名字并同步父目录。最终成功报告的 Path 为规范绝对目标，Pages 为复制页数，Bytes 为关闭后主文件字节数，JournalMode 为 JournalDelete；默认 fmt、详细格式化和 slog 不自动展开 Path。

`BackupError` 默认只给固定摘要，显式字段保留以下事实。取消、后置复验或日志失败可能发生在最终副本已经持久发布之后，失败时不交付报告，也不撤销最终文件。

| 字段或枚举 | 含义 |
| --- | --- |
| PublicationNotAttempted | 尚未调用最终链接发布；不表示没有临时文件或稳定锁 |
| PublicationUnknown | 发布调用未确认，必须核对实际最终文件，不能直接重试 |
| PublicationLinked | 最终硬链接实际成功，后续临时名移除或目录持久化未确认 |
| PublicationDurable | 文件和目录同步均实际确认；之后的取消或失败不清除该事实 |
| TargetClosed | 原目标 C 析构已实际确认，不代表文件关闭或发布成功 |
| Retained | 原生、文件或精确临时清理未确认，仍保留进程权威及可持有的锁 |
| NativeCode | 实际 SQLite 复制或校验状态，不提供文件故障归属证明 |
| Origin | 已知阶段归属 Source、Target、Publication，证据不足为 Unknown；不是按错误文本猜测 |

固定原因可用 `errors.Is` 识别 ErrBackupTarget、ErrBackupCopy、ErrBackupClose、ErrBackupPublication、ErrBackupCleanup、固定检查失败及取消。当前没有逐文件 VFS 故障归属追踪，复制中的 IO、空间或其它引擎错误若无明确证据保留 BackupOriginUnknown；目标侧失败和未知归属不会被当成源库损坏而停止整个来源，明确源权威失效仍先保护来源。日志只记录固定阶段与数字证据，不打印路径、内容或原始引擎错误。

取消、panic、Goexit 或日志阻塞不提前归还原来源调用、维护门、原生引用或目标锁。目标打开失败也保留实际原生 owner，待真实析构后才清理临时材料；未知关闭不自动重试、不开新同名实例，GC 不释放剩余权威。清理仅删除本次已核对身份的临时文件及其私有 sidecar，永不删除最终目标；稳定 owner 锁正常保留。底层文件 IO 和日志不承诺硬实时中断，异常退出也没有正常错误返回通道，宿主须结合实际文件协调后续动作。当前不提供备份轮换、远端上传、加密或自动重试。

## 恢复到新文件

`RestoreToNew(ctx, backup, destination, mode)` 独占打开已经关闭的完整 DELETE 备份，以只读原生连接恢复到尚不存在的新目标。源主文件必须存在且 `-wal`、`-shm`、`-journal` 全部缺失；活动合规 owner 的稳定锁、WAL 格式源、未知 sidecar、符号链接或不可信权限都会拒绝。不会删除源 sidecar 来获得准入，不转换源日志模式，不以写方式打开源文件，也不覆盖活动数据库。

```go
restored, err := natxsqlite.RestoreToNew(
    requestContext,
    "./data/backups/snapshot.db",
    "./data/restored.db",
    natxsqlite.JournalWAL,
)
if err != nil {
    return err
}
_ = restored.Path
```

mode 必须显式为 JournalDelete 或 JournalWAL，没有隐式模式。源和目标必须遵守前述私有本地文件及稳定锁合同，目标父目录已经存在，目标主文件和所有 sidecar 尚不存在。恢复使用独立唯一的源原生连接，不对业务开放临时数据源或全局名称。事务、普通借用及跨 natx 的 SQL context 在任何源文件打开或目标创建前拒绝，并保留原域失败；同名源与目标也不能绕过原进程登记。

原请求期限和从入口起算的 30 秒取更早值，覆盖源打开、完整复制、检查、目标实际关闭、发布、日志及最终交付；源和目标准备各另受固定 3 秒打开上限约束，不因下个阶段续期。目标复用上述独立候选、真实 backup API、DELETE 归一、完整性/FK/schema 标识检查、真实 C 关闭、文件同步、不可覆盖链接与目录同步。WAL 恢复在副本检查之后只转换私有目标，实际回读确认模式，再关闭并确认目标无 sidecar 后发布。Report 的 JournalMode 反映最终声明模式，可按该模式显式 OpenOwned 使用新目标。

目标清理完成之后才关闭原只读源 C 连接和源文件；已经取消的业务预算不能跳过实际清理。发布日志返回之前继续持有源原生责任、源锁和目标锁，日志 panic 或 Goexit 同样沿 defer 收口。全部关闭与日志结束后再次检查原取消和期限；同步底层 IO 与关闭观察可能超过该期限，调用仍等待真实责任退出，不把它们改成后台假超时成功。

`RestoreError` 默认 fmt、详细格式化和 slog 保持固定摘要，可显式识别 ErrRestoreSource、ErrRestoreMode、ErrRestoreClose、共享备份固定失败或取消。Origin、Publication、TargetClosed、Retained、NativeCode 沿上述备份事实定义；额外 SourceClosed 表示本次取得的原源 C 和文件都已实际释放。没有取得源时该字段为 false，不能据此推断遗留资源。NativeCode 是复制或检查阶段的状态，不代替原生关闭结果。

持久发布后源关闭可能失败，此时返回 nil 报告及 RestoreError，并保留 PublicationDurable 和 TargetClosed。SourceClosed 为 false、Retained 为 true 时，原 C/TLS 与文件权威继续由有界进程登记保活，GC 不释放锁，不自动重试未知关闭，也不删除已发布新目标。宿主须按实际发布与源关闭事实协调，不直接覆盖重试。恢复不提供自动切换业务路由、替换活动文件、备份可信认证、加密或跨文件原子事务；业务应明确关闭旧来源后，再决定如何使用新文件。

## 文件权威

```go
owner, created, err := natxsqlite.AcquireFile(natxsqlite.FileOptions{
    Path:                    "./data/local.db",
    CreateIfMissing:         true,
    CreateParentDirectories: true,
})
if err != nil {
    return err
}
_ = created
if err := owner.Check(); err != nil {
    return err
}
return owner.Close(shutdownContext)
```

宿主持有 `FileOwner` 并负责显式关闭。`Path()` 交付规范父目录与原末级名称组成的绝对路径，只用于核对数据根，不授权绕过 owner 协议直接写库或另建原生连接。内部真实引用保活受管原生连接，不向业务开放任意延长或提前释放文件权威的接口；不能把本入口包在任意 SQL driver 外面就宣称已经取得原生生命周期保证。

文件路径最多 4096 字节，末级名称最多 200 字节，必须是有效 UTF-8；拒绝空白路径、控制字符、URI、内存库、query/fragment、目录尾分隔符及 `.`/`..` 末级。末级以 `.nasa-sqlite-` 开头的名字按大小写不敏感方式保留给内部独立候选，普通文件入口不能取得该名字。相对路径以调用时工作目录解析，保留合法名字中的空白，不做 trim。父目录先解析符号链接并固定实际 inode，主文件和锁都通过锚定目录的 `openat` 打开，末级明确不跟随符号链接。

父目录必须是真实目录且 group/other 不可写。主文件、`<name>.owner.lock` 和现存 `-wal`、`-shm`、`-journal` 必须属于当前账号、为普通单链接文件且无 group/other 权限。不会 chmod 既有材料。只有显式授权才以 0700 创建缺失父目录、以 0600 独占创建缺失主文件；主文件缺失且任一 sidecar 已存在时拒绝创建。`ReadOnly` 禁止两种创建授权，但仍可创建或使用稳定 owner 锁。

同一规范路径受进程登记及实际 OS 排他锁共同约束；进程最多持有 1024 个文件权威或未确认释放登记。稳定锁正常关闭后保留原 inode，不改名或删除。重新取得文件时继续竞争同一锁，不能通过删除锁文件完成交接。

进程登记同时保活原实际文件和完整关闭状态，文件准备阶段取得的句柄也受保护。公开句柄离开作用域或被 GC 回收不解除 OS 锁，不清除尚未确认退出的权威。宿主必须保留 owner 并显式 Close；遗失关闭句柄不会由 GC 自动补完，容量仍占用，可能需要停止进程后重建。

## 检查、保护与关闭

`Check()` 计入实际文件访问引用，复验原父目录、主文件和稳定锁身份以及所有现存 sidecar。原生关闭可能删除 sidecar，对普通文件零链接旧快照只复查一次当前路径；当前已缺失可以接受，仍存在则继续严格检查。主文件和 owner 锁不使用该例外。

任一身份、权限、类型或检查 IO 失败都先永久停止本实例的新访问，再记录固定诊断。把同名文件恢复原样不能重新激活旧 owner。`StopAdmission()` 是无 IO 的短内存保护；没有真实引用时交接唯一实际收尾，有引用时继续持有文件锁和进程权威。每个实例最多保留 1024 个内部真实访问引用，停止与引用接纳共享门禁。

`Close(ctx)` 停止后观察同一收尾。期限或取消只结束本次等待，不能替代真实引用退出、文件关闭或终态日志完成；后续调用可继续观察原结果。只声明 `Deadline` 而没有定时通知的 context 也受实际期限约束。主文件验证句柄、目录句柄和最后的稳定锁依序实际关闭后，才解除进程登记。

关闭返回未确认时，保留进程登记及尚未释放的锁，不凭未知状态重复关闭原 fd 或允许同名新实例。Go 文件句柄已进入不可重试状态时，可能需要停止进程后重新建立权威。日志异常仍沿独立收尾完成物理责任；`ErrFileObservation` 表示关闭观察异常，不应把它当作锁仍被持有的证据。

`Snapshot()` 不执行 IO，只观察原实例的引用、停止、收尾、物理关闭、隔离与失败状态。`Closed` 表示文件释放实际确认；终态日志仍可能使 `Closing` 为 true，此时 `Close` 仍未完成。公开 owner 副本共享原实例，旧实例不能借同名新 owner 恢复访问；默认 fmt、JSON 和 slog 不自动展开路径或 fd。

## 原生连接与能力

```go
connection, err := natxsqlite.OpenConnection(
    startupContext,
    owner,
    natxsqlite.DefaultConnectionOptions(),
)
if err != nil {
    return err
}
capabilities, err := connection.Capabilities()
if err != nil {
    return err
}
_ = capabilities
if err := connection.Close(shutdownContext); err != nil {
    return err
}
return owner.Close(shutdownContext)
```

`OpenConnection` 同步调用固定的 Go 移植 SQLite 引擎接口，不经过 `database/sql`、driver 注册、任意 DSN、用户连接回调或 statement 缓存，不依赖 cgo。打开只允许原已存在文件，禁止引擎隐式创建、URI 解释、末级符号链接与 shared cache；原文件在打开前后复验。

`DefaultConnectionOptions()` 为 WAL/FULL、busy 1 秒、总打开预算 3 秒。显式策略只接受 WAL/DELETE、NORMAL/FULL/EXTRA，两个预算均须为正整毫秒且最多 60 秒。同一 `FileOwner` 首次准备即固定完整策略，后续连接须完全一致；既有数据库的日志模式必须已与声明相符，不自动转换。只有原 owner 明确新建且仍为空的主文件可初始化日志模式。DELETE/EXTRA 可通过显式选项选择。

准备会实际核对引擎最低 3.51.3、原主文件路径与只读权限，启用并回读 defensive，关闭双引号字符串和动态扩展加载；SQL 长度限制 1 MiB、单值长度限制 16 MiB。每连接启用外键、关闭 trusted schema/read uncommitted、使用内存临时存储，macOS 的 fullfsync/checkpoint_fullfsync 在持久模式初始化之前启用。JSON 查询及实际 TEMP INSERT RETURNING 均须成功，临时对象与 statement 完整关闭。只读连接还开启 query_only。所有策略回读及能力基线一致后，安装默认拒绝全部编译的原生 authorizer，交付前再复验原期限、取消与停止状态。

`Capabilities()` 返回实际确认的历史事实副本，关闭后仍可读取；它不授予 SQL、裸连接、数据库重绑定或关闭其它连接的权限。原生连接准备不是数据库完整性检查、备份或断电持久性证明。公开句柄副本共享原责任，fmt/JSON/slog 不自动展开路径或原生指针。

每个文件最多保留 64 个实际原生连接责任，正在准备或关闭的连接继续占容量。首次打开前同时取得原生引用和本次调用栈引用，实际打开、失败 defer 和日志退出之前不能交回文件权威。取消或期限会拒绝迟到交付，不承诺中断底层文件系统 IO；原期限在调用开始时固定，后续 context 回调不能延长它。宿主须保留总在途额度直到调用实际返回。

每项原生责任从打开之前就锚定到原文件状态，直到真实析构确认且归还原生引用才解除。即使公开 `ConnectionOwner` 被遗失，SQLite 上下文、实际文件句柄及稳定锁仍由原有界权威保活；关闭未确认也不借 GC 释放剩余锁。正常关闭会撤销对应锚点，全部文件真实关闭后解除进程登记。

`ConnectionOwner.StopAdmission()` 是短内存停止；活动操作实际退出后，唯一收尾执行真实 `sqlite3_close`，成功才释放原生上下文，终态日志结束后归还文件引用。`Close(ctx)` 只观察这一真实责任，支持没有定时通知的 Deadline。未结束的 statement、BLOB 或 backup 会使真实 close 拒绝，不能用 `close_v2` 的延迟析构当作成功。关闭未确认时保留原生上下文、容量及文件权威，不自动重试未知析构；可能需要停止进程后重建。日志异常仍执行原生关闭，`ErrFileObservation` 与 `Snapshot().Closed` 分别表达观察异常和实际析构事实。

停止文件 owner 会禁止新连接；宿主还须逐个显式关闭已有 `ConnectionOwner`，文件 owner 才能完成关闭。原生关闭和日志未完成时，文件 `Snapshot().NativeConnections` 及真实引用仍保留，等待超时不使同名新实例取得文件。

## 有界单语句 SQL

```go
statement, err := natxsqlite.NewStatement(
    "SELECT ? AS value",
    []natxsqlite.SQLValue{
        {
            Kind:    natxsqlite.Integer,
            Integer: 42,
        },
    },
    natxsqlite.DefaultStatementOptions(),
)
if err != nil {
    return err
}
result, err := connection.Run(requestContext, statement)
if err != nil {
    var execution *natxsqlite.ExecutionError
    if errors.As(err, &execution) && execution.MayHaveWritten {
        return reconcileWrite(err)
    }
    return err
}
_ = result.Rows
```

示例中的 `errors` 为标准库；`reconcileWrite` 由业务按幂等键、数据库事实或补偿规则实现。组件不自动重试写入，不提供默认补偿。

`NewStatement` 是纯内存冻结：SQL 为有效 UTF-8、无 NUL、最多 1 MiB，完整输入最多 16 MiB，包含 SQL、绑定结构和载荷，最多 32766 项绑定。`SQLValue` 只接受 `Null`、`Integer`、有限 `Real`、UTF-8 `Text`、`Blob`；只有 Kind 对应字段可有材料，字符串中的 NUL 按显式长度保留，空 BLOB 与 NULL 不同。BLOB 在返回计划前复制；没有隐式布尔、时间、JSON、整数窄化或宿主编码回调。计划副本共享不可变原事实，公开句柄重赋不更换正在执行的计划，fmt/JSON/slog 不自动展开 SQL 或绑定。

绑定采用有序元组语义。匿名 `?` 顺序取值；`?NNN`、`$NNN` 显式选取从 1 开始的元组项，编号参数不推进匿名取值位置。SQLite 实际参数数量必须等于元组长度，编号形成的空洞也需要对应元组项。拒绝 `:name`、`@name`、非数字 `$name`、零及超出元组范围的编号，不把遗漏项静默当成 NULL。需要重复或重排参数时，建议完整使用显式编号并避免混用匿名参数。

`DefaultStatementOptions()` 声明只读、总预算 30 秒、最多 10000 行和 16 MiB 结果。显式 Timeout 为正整毫秒且最多 60 秒，MaxRows 最多 1000000，MaxBytes 最多 64 MiB；都必须为正。结果额度包含列名、列与行结构、每个 `SQLValue` 及其文本/BLOB 载荷，复制前扣费，最多 1024 列。它限制完整逻辑结果与工作量，不承诺 Go 分配器或引擎内部内存等于该数字；宿主仍须限制总在途与持有的计划、结果数量。

需要精确结果形状时，使用
`NewStatementWithResultColumns(sql, values, options, columns)`，同样只做纯内存冻结。
columns为零至MaxStatementColumns（1024）的精确列数；零表示必须无结果列，不能用来停用检查。
SQL、参数、写权限、总预算、单语句及完整结果门禁均与NewStatement相同，StatementOptions不增加新选项。
原NewStatement继续接受任意符合原结果预算的列数。

声明使用实际prepare后的完整列元数据，在首次step、写入、缓存写窗口及业务行回调之前核对。
空结果同样必须匹配；只读检查、同步流与拥有型流的派生计划继续保留此合同。
不匹配返回ErrStatementColumns且无部分结果，该次报告可为Attempted但StepStarted为false，
该条语句没有因此执行写入；父事务可能已有其它写入，仍须按原事务结果判断真实提交或回滚。
零列适用于不带RETURNING的命令，RETURNING按其实际结果列核对，不按影响行数推断列数。

精确声明采用禁止step自动重编译的模式。编译后并发schema变化使原VM失效时执行失败，
不自动换用另一种列形状或重放写入。普通NewStatement保持原自动重编译方式。
列数不核对名字、类型或业务schema，也不授予后续SQL资格；其它阶段失败仍遵循原MayHaveWritten及
真实事务证据合同，不能从精确列数声明推断所有执行失败都没有副作用。

`Run` 在同一物理连接上串行执行原生操作，同时最多登记 64 项执行或等待责任。等待原生窗口也消耗原总预算及活动容量。计划与连接都先于任意 context 回调捕获，原请求期限与 Timeout 取更早值，准备、锁等待、VM、完整结果消费、finalize 与最终交付共用这一固定截止点。原生 progress 与 busy 回调只读取固定期限、原 Done 通知和框架停止状态，不进入宿主 context、日志或其它可异常退出的函数。没有假超时后台任务；取消仍等实际原生调用返回，不承诺硬中断文件系统 IO 或单个引擎指令。

单语句边界由实际 SQLite prepare 的尾部编译确认，允许尾部空白、注释及 trigger 内分号，拒绝第二条语句或非法尾部。只读声明须同时通过原生 authorizer 与 `sqlite3_stmt_readonly`，写入必须显式设 `Write: true`，只读文件拒绝写合同。业务不取得事务或维护权限：BEGIN/COMMIT/ROLLBACK/SAVEPOINT、ATTACH/DETACH、TEMP/虚表、独立 PRAGMA、动态扩展及危险文件函数、`_sqlx_migrations` 写入均在真正编译或重新编译时拒绝。单条 ALTER ADD COLUMN CHECK 只允许引擎本身所需的 quick_check，不把该临时权限带给尾部或下一调用。

`SQLResult` 只有完整消费、实际 finalize、安全策略恢复、原身份及最终预算复验通过才交付；失败不返回部分行。Columns、Rows、文本和 BLOB 均可独立持有，不包含仍借用原生内存的视图。读取的实数须有限，文本须 UTF-8。`ReadOnly` 是实际编译事实，`Changes` 为本条执行期间的 `sqlite3_total_changes64` 差值，包含 trigger 与外键级联影响。

`MaterializedBytes` 是该完整结果按本次 `MaxBytes` 政策实际扣费的逻辑字节，包含列名、列与行结构、每个 `SQLValue` 及文本/BLOB 载荷；无列无行的结果为零，空集合仍计列元数据。它不包括引擎内部内存或分配器额外成本，不是编码后缓存大小。该数字不随结果副本后续改写而重算，也不证明事务已经提交；失败不交付数字或部分结果，仅编译的 `CheckReadOnly` 不提供完整结果字节事实。

`DirectChanges` 是本条 INSERT、UPDATE 或 DELETE 直接影响的行数，按 `sqlite3_changes64` 读取，不包含 trigger、外键动作或 REPLACE 为解决冲突而删除的行；通过 INSTEAD OF trigger 写视图的直接影响量为零。没有本条累计变更时归零，避免 SELECT、DDL 或 CREATE TABLE AS SELECT 继承连接上一次 DML 的计数；不一致或负计数拒绝交付。两种计数都不是外层事务提交证明，也不能用于估算完整磁盘写入量。获取具体新主键应显式使用 RETURNING，不推断历史 last_insert_rowid。

`ExecutionError` 支持 `errors.Is` 识别固定类别及取消/期限。`MayHaveWritten` 表示非只读 statement 已进入实际 step，失败不能据此推断提交或回滚。锁竞争、结果过限、取消、finalize、身份检查、context 回调或终态日志期间都可能发生在写入之后；返回失败或没有结果不证明数据未提交。写入开始后的正常失败会先停止这一连接复用，再记录固定诊断。宿主须核对实际数据库事实或执行自身幂等/补偿规则，不能直接重试。context 或日志异常退出同样撤销连接准入并沿 defer 完成真实责任。

### 同步只读游标流

来源StreamIdleTimeout默认10秒，只接受1毫秒至1小时整毫秒，限制每一行完整同步消费及其defer。
本行复制完成后才固定消费截止，与原操作期限取早；数据库step等待不占该闲置窗口，下一行可以开始新窗口，
整次SQL的原OperationTimeout和请求期限始终不续期。消费者收到的context保留SQL身份，在本行期限到达时取消。
即使回调忽略取消或不访问行，返回时仍复验原截止，不能交付下一行或恢复事务提交资格。
取消不能强制结束宿主代码；消费者、Decode、日志和defer真实退出之前，原生statement、连接及文件责任继续保留。
每行退出都会关闭自己的行令牌和context，旧行超期不能影响后面的独立借用；同步回调与下述独立拥有型流均保留这些约束。

`DataSource.Stream(ctx, statement, consume)` 与受管回调中 `Connection.Stream` 接受已有只读 Statement，
consume 为必填的 `func(context.Context, StreamRow) error`。来源入口先按原 auto 资格加入同源环境事务
或同步借用原池；跨后端、普通借用、错来源与已封闭域继续拒绝。原事务独占回调中使用收到的
Connection.Stream 及其原许可 context。写计划、nil消费者和资格检查计划拒绝，实际只读性仍由原生
authorizer 与 statement readonly 核对；流不取得写入、事务控制或维护权限。

SQL 只 prepare 一次，每次真实 step 得到一行后，先按累计预算复制到 Go，再同步交付 StreamRow。
不保留完整行集合，也不预先跑完整查询；消费者及其 defer 结束后才能 step 下一行。行的 Columns()
返回独立列名，Value(index) 按零基位置交付显式 SQLValue，BLOB 每次复制，空 BLOB 与 NULL 分开。
当前行退出后令牌永久封闭，旧行不能读取后续数据；越界或取消首错即使被消费者吞掉，也使整个流失败。
回调应同步等待自行启动的工作，不把已经返回的异步工作当作原流责任。

需要在回调之后保存完整行时，显式调用 `row.Snapshot()`。只有原行仍有效、没有访问首错且完整复制后
仍未超期，才交付 `*RowSnapshot`。快照私有保存列名和显式SQLValue，BLOB在创建及每次Value时分别复制，
空BLOB仍与NULL区分；Columns返回独立列名切片。快照不持有context、游标、Source或文件权威，
原行封闭及owner实际关闭后仍可读取历史数据；读取历史不表示原SQL完整成功或外层事务已提交。
快照没有Close或SQL能力，零快照拒绝，Value越界只影响该次历史读取，不改变原事务资格。
默认格式化和结构日志只展示类型摘要，业务值仅通过显式读取取得。

MaxRows 限制本次累计消费行数，MaxBytes 按普通结果相同的列名、行结构及实际类型载荷政策累计扣费，
不按行重置；新行尚未完整通过预算就不交付。元数据在第一行前核对，零行成功仍保留列信息。
复制额度限制累计逻辑结果和工作量，不等于峰值堆内存；消费者保留的值、行快照及重复读取产生的副本由应用限制。
原请求、Source 和 Statement 的更早固定期限覆盖取池、prepare、逐行消费、全部 defer、finalize 及日志。
消费者收到的标准 context 保留原 SQL 域，并响应原取消、期限与连接停止；无需轮询或行间续期。

成功返回 SQLStreamResult，包含 Columns、累计 Rows 和 CopiedBytes。CopiedBytes 与同一查询的
完整结果 MaterializedBytes 使用相同逻辑计费；它不表示持有完整结果、编码大小或事务提交。
失败不交付成功统计，但之前可能已交付若干行并产生外部副作用；后续 SQL、预算或消费失败不能撤回
这些副作用。原同源事务保留失败，吞错也不能提交先前写入；外部副作用的原子性由业务安排。
同步流不自动重试，不提供提前成功停止或共享缓存；独立拥有型消费使用下述控制端。

`StreamObserved(ctx, statement, consume, observer, report)` 在 DataSource 和 Connection 提供同样流程，
可选原固定观察器与单次报告。NativeDuration、Open 和慢窗口计数覆盖真实 statement 尚未 finalize 的
逐行消费等待，不能把消费者耗时解释为纯引擎 CPU 时间。完整成功的真实累计行数进入原 Rows 计数，
失败前已交付的行不充当完整成功结果计数；资格或参数拒绝不造原生尝试。取消、panic、Goexit 或
Close 等待超时都不能提前释放真实 statement、池容量及文件权威，必须等待回调和原生清理实际退出。

### 单槽拥有型只读流

`NewOwnedStream(source, statement)` 纯内存固定原来源与只读语句，先交付 `*OwnedStream` 控制端，
不执行SQL、不读取context或取得文件引用。Statement公开句柄后来重赋值不改变声明；写计划、
只读资格检查计划和已有流计划拒绝。控制端须显式Start或Close，不使用GC、终结器或全局注册。

`Start(ctx)` 只允许调用一次。它先在原来源登记真实调用和文件引用，再核对原请求的SQL域；
环境事务、普通借用、其它来源或后端的域都拒绝，不通过后台独立连接逃逸，并保留原活跃域失败。
确认无SQL域后，只为这一独立只读操作创建私有标准context，不向worker转授调用方Value或借用能力。
原Deadline和Done在首次读取时固定，总期限从Start开始取请求、Source和Statement的更早值，
覆盖取池、SQL、消费等待和同步收尾。单个取消转发器只等待首次原Done、Source停止或私有Done，不在后台执行宿主context方法；
本流停止后也须实际等待转发器退出。

Start成功表示已准入并启动单个worker，不保证已取得连接、prepare成功或已有首行。
worker使用原Source及唯一只读借用执行真实游标，当前行完整通过累计预算后形成RowSnapshot，
最多保留一个待领取行槽；收到Next收据前不step下一行。Start会主动开始查询，调用方从未Next时
仍受原逐行StreamIdleTimeout及总期限约束，缓冲不能无限保留连接。

`Next()` 返回 `(*RowSnapshot, bool, error)`。有行为快照、true、nil，完整EOF为nil、false、nil；
失败为nil、false及原原因。必须串行调用，并发Next返回ErrOwnedStreamBusy且不重排行序。
Next在领取时再次核对该行的原消费期限、取消及本流停止资格，旧缓冲不能在失效后迟到交付。
它等待原固定操作预算及真实终态，不另接收会续期的context；需要停止时可由其它goroutine调用
StopAdmission或Close。已交付快照是独立数据，可在以后读取；部分交付不证明完整查询成功或任何外部副作用已回滚。

需要把映射或同步业务处理保留在原游标范围内时，使用
`NextWith(action func(context.Context, *RowSnapshot) error) (bool, error)`。
action必填；有有效行且处理和最终行资格均成功才返回true、nil，完整EOF返回false、nil。
处理失败返回false及原流原因，即使如此，action可能已经产生副作用，Delivered仍保留已经进入处理的行。
Next和NextWith共享同一串行门禁，可以逐行混用；nil处理器直接拒绝，不推进当前行。

行先在同一个私有短锁内核对并认领，worker才把它视为已进入的同步责任。
没有领取者时闲置到期仍可结束游标；已经进入action时，idle、原请求取消或Stop只撤销资格并通知
context，worker继续等待action及其全部defer真实退出，然后才finalize、归还借用并发布报告。
NextWith收到的context保留原实际普通借用域，不能通过Source.Run重入其它SQL或取得独立写连接；
处理器内可调用本控制端的 `CheckDelivery()` 同步复验当前行的原借用首错、停止与固定期限，
上层发布业务值前不必依赖取消监督及时调度。该检查只读短内存事实，不执行SQL或文件IO，
不延长处理范围，不证明之后仍有权；无已认领处理、停止或真实终态均拒绝。NextWith返回前同样
同步复验原借用首错，吞掉重入拒绝也不能把当前行当成成功交付。
快照本身仍只是数据，Value越界等读取错误由action显式决定，不自动改变原生行访问状态。
action须等待全部派生工作，不应在内部用无期限预算等待本流自身Close或再次领取当前行。

显式处理错误优先于随后取消，框架不调用其Error、Is或Unwrap。处理或最终行资格失败先关闭本流后续
交付，再把原原因交给worker完成实际收尾；panic、panic(nil)和Goexit沿NextWith原调用栈传播，
全部处理defer退出后才向worker归还固定中断收据。该跨goroutine收据记为原生处理错误，
不伪造worker自身panic或SQLite故障码；Interrupted另记已经进入的处理异常。

`StopAdmission()` 先关闭本流交付并通知私有操作取消，再记录INFO，不关闭Source或停止其它借用。
`Close(ctx)` 发出同样信号并只以ctx观察本流完成；超时仅结束这次等待，后续可继续Close。
未开始即Close为nil且以后不能Start；运行中主动停止保留取消原因，完整EOF后Close为nil。
Next等待及Close完成都覆盖worker、游标finalize、已接纳的控制诊断、取消转发器和本流来源引用的实际归还。
日志和context的宿主代码不能被强制结束。原池对退役物理连接的关闭仍由Source管理，
本流Finished不表示整个Source或文件已关闭，最终文件权威仍须由原owner.Close确认。

`Done()` 返回 `(<-chan struct{}, error)`，提供原单次流的只读完成通知，不停止业务或轮询状态。
通知只在worker、已进入回调及defer、取消转发器和本流来源引用真实收尾后关闭；取池失败及未开始Close
同样有真实终态通知。零句柄拒绝，公开控制端重赋值不改变已经取得的旧通知。
通知关闭后可读取Snapshot和NativeReport；整体失败仍须通过Next或Close的原原因识别，
不能据通知关闭推断成功EOF或整个Source文件已释放。

Snapshot纯内存提供StreamID、原SourceID、Started、Stopped、Finished、Exhausted、Buffered及Delivered。
Finished只在本流实际收尾后发布，Exhausted还要求完整EOF与最终原来源及预算复验成功。
Delivered记录已经交付的部分行；Buffered最多1，终态清空。Interrupted另记开始、已进入的处理或worker收尾异常，
不覆盖已经确认的原SQL首错。Start中的宿主panic/Goexit沿原调用栈传播；worker中异常不跨goroutine
重放panic材料，Next及Close保留ErrOwnedStreamInterrupted，没有原首错时才使用该固定原因。
原生失败、取消、控制拒绝与终态日志只输出固定类别及进程身份，不输出SQL、值、路径或任意错误正文。

独立入口只提供原生显式类型的只读流，没有写返回、缓存、成功提前停止或
强类型Mapper观察接线。累计行数与复制字节仍沿原Source和Statement共同上限，应用须限制自己
保留的快照及重复读取副本；单槽不表示业务持有数据总内存受一个行槽约束。

`NewOwnedStreamObserved(source, statement, observer)` 在相同纯声明阶段固定可选StatementObserver，
原公开observer后来重赋值不改变该流归属；nil或零观察器保持无统计执行。只有真实prepare才登记
原生尝试，构造、未开始Close、传播拒绝及取池前拒绝不产生事件。观察容量不能登记时只累计原
Skipped，实际只读SQL及原生报告继续按原资格执行。

需要在原来源责任内接线生命周期观察时，使用
`NewOwnedStreamWithConfig(source, statement, OwnedStreamConfig)`。Config的Observer与上述原生观察相同，
OnEntered和OnNativeCompleted均可为空，函数值在纯构造时固定，不在构造或未开始Close时执行。
回调闭包捕获的可变对象仍由应用负责同步。

OnEntered的类型为 `func(context.Context) error`，只在取得真实原借用后、业务prepare前同步调用一次。
context保留该实际普通借用与原固定预算，不能用Source.Run取得独立连接；回调返回错误或异常时
原Source保留失败，尚未prepare不产生原生尝试或完成回调。原生执行时长不包含开始回调占用，
流或逻辑观察可使用这一明确边界区分取池等待与实际执行范围。

OnNativeCompleted的类型为 `func(context.Context, StatementReport)`，仅实际prepare过时调用一次，
位于原生及Source正文全部defer退出后、本流来源引用归还之前。此时原生统计可以已完成，
控制端Finished和NativeReport最终副本仍未发布；回调及其defer结束之前，Source.Close继续等待。
报告按值交付，改写不会改变原事实。回调context保留原标准总期限与取消树，但SQL域来自已封闭借用，
不能重新借用、执行SQL或恢复旧连接权限，也不会把拒绝作用到后来复用的借用。
本阶段可同步输出诊断或接线只读观察，不保留游标或连接，不在来源之外补造已排干的回调工作。

Source停止、原取消或操作期限会通知完成context；收尾已经封口时Close仍可通知取消，
但不强制结束忽略context的回调。所有回调须同步完成并等待其派生工作，不能用无期限预算等待
自身流或来源关闭。worker回调panic/Goexit只留下固定中断及Interrupted，已确认的原SQL首错优先保留；
原生报告不因后续回调异常改写。回调及终态日志之后继续复验原来源与总预算，失效时拒绝迟到EOF。

所有OwnedStream都可调用 `NativeReport()`，返回 `(StatementReport, bool, error)`。
报告位置由worker私有持有，本流尚未Finished时只返回零报告、false、nil；真实收尾后才返回
独立副本、true、nil，未prepare仍为全零报告。没有允许调用方并发读写的后台输出指针。
NativeDuration和慢窗口包含游标尚未finalize时的取行等待，完整成功行数才进入原Rows计数；
部分交付失败不补成完整原生行数。FailureCode及Outcome来自原真实窗口，不由外层错误链重建。

原生窗口与控制端终态分开：NativeReport成功不证明最终EOF交付，原生Open为零也不证明本流收尾
日志、Source引用或文件已释放。后续来源关闭或预算失效可以拒绝整体成功，同时保留真实原生报告。

### 原环境事务内的拥有型只读流

`NewJoinedOwnedStream(source, statement)` 与 `NewJoinedOwnedStreamWithConfig(source, statement, config)`
纯内存声明仅加入原同源环境事务的控制端。Next、NextWith、单槽、行预算、Done、原生报告和显式关闭
沿用上述合同；两个加入入口均不创建BEGIN，也不在事务缺失时独立取池。未开始即Close不影响任何事务。

Start必须收到原Source.Transaction或JoinTransaction传播的活跃context。它先登记原来源引用、
原事务提交等待凭证与整段连接独占，再读取调用方Deadline、Done和Err。缺少事务为ErrTransactionRequired；
普通借用、错源、跨后端或旧域拒绝。已有SQL、普通连接回调、其它独占或拥有流时立即拒绝并保留原事务失败，
不排队等待本事务自己的连接。构造及单纯资格观察都不替代Start取得的这份原凭证。

worker只持已证明的原事务、原连接许可和标准context，不在后台查询调用方context方法或传播任意Value。
总期限从Start起取请求、Source.OperationTimeout、Statement.Timeout及原事务根期限的最早值；
原事务停止或首次失败同时撤销本流，删除调用方期限或取消树不能续期原事务。查询可读取原事务尚未提交的写入。
连接独占覆盖开始观察、全部消费、finalize、完成观察、同步日志及本流来源引用归还，不能在SQL间隙插入其它动作。

OnEntered和NextWith携带原事务及本流许可，但不交付Connection；用这些context重入Source.SQL入口
仍会因本流独占而拒绝，原事务保留失败。原生正文退出先封闭本流许可，OnNativeCompleted及保存的旧context
随后只能看到封闭域：不能借仍活跃的父事务继续SQL，也不会因历史拒绝撤销父事务后续正常的连接持有者。

父事务正文必须在返回前消费至完整EOF并等待本流实际完成。开始、消费、原生或同步收尾失败不能被吞掉后提交；
提前Close、闲置到期及取消均不视为成功提前停止。父正文在本流仍活动时返回会保留ErrBorrowUnjoined，
撤权后继续等待实际worker、已进入的NextWith处理及defer、回调和日志退出，之后才执行真实回滚。
本流Done不表示父事务已经提交或回滚；最终事务结果由原Transaction返回值裁决。本组件不自动重试或重放。

已使用RetainTransactionWork固定外层处理责任时，可调用加入型控制端的
`StartWithTransactionWork(work)`。它只使用该责任已经固定的原事务与标准预算，不重新查询最初调用方
可变的SQL标记或context方法。原work仍活跃的复验与本流原凭证登记处于同一短门禁，Finish不能在
归属尚未固定时越过启动；门禁内没有宿主回调或日志IO。随后本流独立持有自己的来源、提交等待及整段连接独占。

该入口只接受加入型声明；把活跃work用于独立声明、其它来源或已失败预算会拒绝并保留原事务失败。
已经开始Finish或完成的旧work只返回封闭拒绝，来源预检失败同样复验这条边界，不影响仍活跃的父事务。
来源容量、原生授权、累计结果和行预算等原门禁继续成立。启动日志和异常仍由StartWithTransactionWork
原调用栈承担，后台不会重放panic材料。

该调用不转移work：本流完整EOF和Done之后，外层结果处理及观察可以继续由work保留责任，最后显式Finish。
反过来，提前Finish只取消其预算；已经准入的本流仍必须真实退出，work.Done不能替代本流Done或实际回滚结果。

控制端报告及固定观察读者在来源关闭后仍可读取原历史；重赋返回报告不改变内部事实。

### 原生只读资格检查

`ConnectionOwner.CheckReadOnly(ctx, statement, report)`、借用Connection及DataSource的同名入口，
沿原连接、借用或来源的实际责任核对SQL，只准备、绑定和finalize，不调用sqlite3_step，
不执行表达式、不消费业务行，也不返回原生statement。statement原Write声明不授予检查写入权：
检查始终采用只读authorizer，再核对实际sqlite3_stmt_readonly。
完整参数数目与编号、冻结类型绑定、单语句尾部、列名字节预算、来源身份和压力门禁均保留。
MaxRows仍须是有效声明，但检查不消费行，不能据其成功证明实际执行满足行数或结果值字节预算。

成功返回独立 `ReadOnlyInfo`，Columns为当前完整列名，BindingCount为冻结参数数目；
默认fmt、GoString和slog只给固定摘要，业务须显式读取字段。成功只说明本次原生只读资格，
不执行查询、不证明查询表达式成功、业务结果或提交，也不授予后续SQL或缓存交付许可。
schema、来源、取消和写入代际可能在后续变化，调用者仍须落实自己的完整执行与缓存一致性门禁。

report可为nil；非nil时必须由本次调用独占，入口先清零，实际退出或异常展开后才可读取。
进入prepare可保留Attempted、NativeReturned、NativeDuration、Outcome和FailureCode，
StepStarted始终false。早取消、无效计划、资格或池拒绝不构成原生尝试。
有效原Source或借用中的nil/零值计划、编译、权限、参数、列容量和其它失败仍保留原域失败；
环境事务吞错不能提交先前写入。ExecutionError.MayHaveWritten在原事务内可能汇总先前写入，
不能用本条检查不step来清除整域已有事实。

总预算、实际finalize、日志及最后交付复验都沿原执行责任，等待超时或日志异常不提前释放容量。
成功日志使用statement_readonly_checked、borrow_readonly_checked或source_readonly_checked，
只记录固定数字身份与列数；检查使用独立固定限频/抑制/恢复门禁，不能用检查成功宣布业务SQL执行恢复。
检查不自动接入业务StatementObserver，也不安装缓存或后台任务；可选报告保留本次实际原生窗口。
原Run与RunObserved继续执行完整查询及其全部行和影响量门禁。

### 来源写窗口与保守缓存隔离历史

`source.CacheGeneration()`及独立的 `source.CacheGenerationReader()`读取原owner的隔离历史。
快照包含OwnerID、初始为1的Generation、ActiveWrites、Reusable和Saturated；每次读取内部自洽，
返回值可独立修改。读者只持计数状态，不含DataSource、连接、SQL或关闭权限；
原公开来源句柄改写、关闭或同名新owner不能重绑旧读者。

本来源实际非只读SQL首次进入step之前先登记写窗口。自动提交窗口在真实原生执行、finalize及全部原生defer退出后结束；
环境事务仅在首次实际写入时登记一次，全部同源嵌套和后续写SQL共享它，保持到真实COMMIT/ROLLBACK裁决收口。
窗口结束先推进Generation再减少ActiveWrites，事务的隔离发布早于终态日志、物理回池与AfterCommit。
只读SQL、只读资格检查、纯读事务、编译/绑定/压力等未step拒绝不推进；零影响量的实际写step仍推进。

Generation是保守隔离代际，包含回滚与可能已写入但返回失败的窗口，不能解释为已提交次数、变更行数或数据库全局序号。
存在写窗口时Reusable为false；自动提交写窗口失败或异常后，结果不足以授予缓存复用条件，本owner永久旁路。
事务确认回滚仍可在收口后恢复无写窗口条件，提交未知或回滚未确认沿原来源停止合同永久旁路。
来源停止先禁复用再通知关闭，历史读者在实际排干期间仍能看到真实在途写窗口。
计数或代际耗尽不回绕，只永久禁用缓存并有限WARN，不拒绝或重放已经取得资格的SQL；旁路不自动恢复。

Reusable仅描述读取快照的当时条件，不是缓存读取、填充或交付许可。本组件尚未安装缓存：
未来适配器仍须先核对原来源与实际SQL只读资格，复验同owner代际与写窗口，事务内默认旁路，
并在加载和交付前后落实完整门禁。原生只读检查通过或AfterCommit清理都不能单独证明缓存一致性。
隔离历史只覆盖本进程、本owner的受管写入，不感知绕过文件权威的外部writer，也不提供跨进程强一致证明。

`source.CacheNamespace()`显式读取启动时冻结的原owner缓存命名空间，格式为sqlite-及64位小写十六进制。
它使用32字节系统随机材料，不包含路径、SQL、数据源名称、PID或时刻；同owner内不随写入或隔离代际变化，
关闭后仍是原历史名称，同名新owner重新生成。命名空间用于避免进程重启或owner重建后的共享缓存旧值混用，
不能单独证明来源当前有效、数据未变或缓存可交付；OwnerID仍只是进程内数字身份。

随机读取属于原打开预算和真实启动责任。材料不足时保留SQL能力、永久旁路本owner缓存并有限WARN，
CacheNamespace固定返回ErrCacheNamespaceUnavailable，不退回进程内编号或其它弱身份，也不后台重试。
只有原启动预算、真实预热和最终身份检查均成立才交付来源；读取阻塞时不会提前放弃实际文件责任。
历史名称是显式读取的非秘密隔离描述，不是SQL/关闭权限，也不自动进入普通诊断日志。

### 单次原生执行事实

`ConnectionOwner.RunIntoReport`、借用 Connection 的 RunIntoReport 和 DataSource.RunIntoReport
接收与 Run 相同的 context、Statement，以及本次独占的非 nil `*StatementReport` 输出位置。
它们沿原执行与传播路径运行，不增加事务、重试、宿主回调或后台执行。入口先清空报告，
真实同步收尾或异常展开结束后交付已经发生的事实；调用结束前不得读写输出或与其它调用共享。
nil 输出按无效语句拒绝，不执行 SQL。
有效来源与 context 的缺失或零值 Statement、nil 报告输出，会在原来源及环境事务责任登记后拒绝，
不会取池或启动编译。已经识别的原事务先失去提交资格，吞掉这些参数错误也不能提交先前写入。

- Attempted：本条业务SQL首次真正进入sqlite3_prepare或sqlite3_prepare_v3，连接准备、事务控制、尾部编译不另计尝试。
- StepStarted：至少开始一次本条 sqlite3_step；编译、权限、绑定或元数据拒绝可能只有 Attempted。
- ColumnsRejected：仅实际精确列数门禁失败时true，此时尚未step；false不证明列数匹配，可能没有精确声明、尚未prepare或已在其它门禁失败。不虚构SQLite故障码。
- NativeReturned：已经尝试的原生执行函数及全部原生 defer 正常返回，错误返回同样为 true；不证明 finalize、安全策略或业务结果成功。
- Outcome：同一原生边界裁决的 StatementOK、StatementError、StatementCancelled 或 StatementPanic，与原生统计采用同一终态；没有实际尝试时为0。成功不证明外层结果交付或事务提交，异常展开也保留已发生的终态。
- NativeDuration：从首次业务 prepare 到原生执行及全部 defer 退出的单调耗时，包含本地编译、绑定、锁等待、消费、
  收口，以及窗口内已有的存储检查与同步诊断；不包含取池、编译前控制检查或窗口外的宿主 context 和日志，
  也不表示数据库纯 VM 时间。
- FailureCode：本条业务编译、绑定、step 或 finalize 实际返回并进入固定失败归类的首个数值码，
  先于取消归类保留，数值可按 SQLite 主码掩码解释。零仅表示没有明确保留码。
  观察器可在当前引擎句柄读取同一主码的扩展状态，用于 `ConstraintViolations` 的独立分类。

没有进入业务 prepare 的资格拒绝、池等待超时、旧借用、借用并发拒绝或早取消保留全零报告。
进入 SQLite 后发生的语法、权限、原生锁竞争和结果预算失败仍是实际尝试，不能与入场前拒绝混为一谈。
尾部检查即使又编译候选，报告仍只对应本条完整单语句合同。

实际 SQL 完成后发生晚取消、来源停止、日志 panic 或 Goexit，报告仍保留已发生的原生事实；
对应结果和错误继续按原 Run 语义处理。报告不包含 SQL、路径、绑定、引擎错误正文或可执行句柄，
不授予资格，也不证明提交、回滚、持久性或整个来源已关闭。已经完成回滚的事务仍可保留此前执行报告。
单次报告用于调用结束后的独占读取；并发观察可使用固定原生观察器，组件不安装自动物理指标或后台观察。

### 固定原生观察器与只读历史

`NewStatementObserver()` 创建一个纯内存固定单元，显式用于受信静态用途，不按请求、SQL、参数或错误文本
建立索引。`observer.Reader()` 返回绑定原域的独立只读 StatementReader，Snapshot() 交付自洽的值副本。
读者不包含 Source 或数据库权限，公开 observer 重赋值、Source 关闭和事务回滚均不改写原域执行历史。
nil 或零值观察器不能创建读者，nil 或零值读者返回 ErrStatementObservation。

ConnectionOwner、借用 Connection 和 DataSource 均提供 `RunObserved(ctx, statement, observer, report)`。
report 是可选独占输出，可传 nil；observer 为 nil 或零值时只关闭观察，SQL 仍沿原路径执行一次。
原观察私有状态在任何宿主 context 方法之前捕获，不以公开句柄的后来变化重绑。

Open 只从真实业务 prepare 边界开始，到原生执行函数和全部原生 defer 退出后结束。
窗口内的存储检查、同步压力诊断和清理仍属于 Open；窗口外的参数预检、取池、映射及终态日志不属于它。
Open 为零不表示整个 SQL 方法、借用或来源已退出，原 Source 和 Connection 的活动容量继续保留到实际收尾。

Completed 按 `StatementOutcome-1` 索引，固定记录 StatementOK、StatementError、StatementCancelled、StatementPanic。
完整原生正常成功记 OK，即使外层后来取消或回滚；固定原生失败记 Error，标准取消和 Goexit 记 Cancelled，
panic 保留原值并记 Panic，包括 panic(nil)。未进入 prepare 的资格、池或参数拒绝不增加完成量。
`ErrorsByPrimaryCode` 随 `StatementError` 在同一快照中累计 SQLite 主码。扩展码按低八位归类，0 表示没有原生失败码，31 汇总未单列的其它主码。`ConstraintViolations` 保留明确的主键、唯一、外键、非空及 CHECK 约束结果。取消及异常仍按各自终态计数。
默认慢窗口阈值为1000毫秒；`NewStatementObserverWithSlowThreshold(milliseconds)` 可在启动期冻结
1至300000毫秒阈值，零或超出范围拒绝。Reader.SlowThresholdMilliseconds() 单独读取原静态基线，
不把配置放入初始全零执行统计。Statistics.Slow 在完整原生窗口耗时大于或等于阈值时增加，
包含成功、失败、取消和异常展开，并与同次终态一起发布；它不是成功数或提交量。
纯慢窗口计数不运行日志、通知或宿主回调，观察器公开重赋值不会重解释原读者及运行中窗口的阈值。
Rows、DirectChanges、TotalChanges 只累计原生完整成功的返回行数与影响量，失败不记录部分候选；
这些执行事实均不是最终交付、事务提交或持久成功的证明。

Durations 依次为成功、失败和取消，Panic 归入失败；每个 StatementDuration 保留 Count、完整 Nanoseconds
及十六个非累计桶。StatementLatencyBounds() 返回十五个固定有限上界的独立副本，边界相等归该桶，
最后桶为超过最大值；一条尝试只进入一个桶。所有累计值饱和且显式标记，不发生整数环绕。

观察在途容量耗尽时只增加饱和 Skipped，不阻止、重试或替代原业务；未登记的尝试不补造完成量。
固定观察单元在原连接责任内记录有界 WARN 和后续真实登记恢复 INFO，诊断不持控制锁，也不进入原生回调。
已登记的观察纯短锁发布，内部不执行宿主方法或日志。该入口不安装全局指标、HTTP 端点或后台采集。

`Snapshot().ActiveOperations` 包括已登记的等待、真实执行、context 回调和终态日志。连接停止通知会唤醒本连接等待者，并让原生合作式回调停止继续执行；只有所有已登记责任实际退出，才开始物理关闭。原生 statement 已 finalize 而终态日志仍阻塞时，活动计数、连接容量和文件锁仍保留。终态日志之后再复验原文件身份、取消及固定期限；证据失效或跨过停止边界后拒绝迟到交付，完成过的写入仍可能已生效。

## 部署与边界

仅支持 Linux/macOS 的可信本地文件系统；其它平台明确返回 `ErrFileUnsupported`。不提供 NFS、SMB、多主共享卷、Windows 锁、SQLCipher 或透明加密。所有参与者必须遵循稳定锁协议，同账号绕过协议改写文件或替换锁不在互斥保证内，检查只在受控边界发现身份失效，不能撤回已发生的外部写入。

数据库及 sidecar 必须来自可信应用，权限与 owner 锁不验证恶意数据库内容。`AcquireFile`/`Check` 本身不打开引擎、不检查 SQLite 格式；显式原生连接或 `OpenOwned` 才执行受管准备，显式 `Run` 执行业务 SQL，`Transaction` 组织受管事务，`Inspect` 才执行上述固定完整性检查，`BackupTo` 形成独立持久副本，`RestoreToNew` 恢复到不存在的新文件。静态强类型只读查询及事务内写命令可使用 namapper-sqlite，本组件不安装 Mapper 目录。已准备owner可显式移交给[napp SQLite来源组件](../napp/README.md#sqlite来源生命周期)，由应用运行可选同源迁移并等待真实资源、Native和文件排干。需要由应用Prepare同步打开时，显式使用napp.NewSQLiteSourceFactoryComponent及固定文件选项；本组件不解析应用配置或安装全局来源。当前不提供全局命名注册、自动应用来源装配、缓存集成或跨库原子事务；宿主仍须限制总容量并处理实际磁盘故障与长期WAL增长。

日志借用 `nalog.For("natx-sqlite")`：取得、停止、释放及等待完成 INFO；竞争、容量和等待期限有限 WARN；非法材料、身份失效或关闭未确认有限 ERROR；普通观察取消 DEBUG。关闭期间的等待失败走 `nalog.Diagnostic` 独立 stderr，避免把等待诊断再次投递到尚未退出的 owner 普通输出路径。固定来源保留抑制及恢复事件，不记录路径、OS 错误正文或文件内容。保护先于日志，日志在控制锁外；等待结束不表示文件已释放，宿主仍须检查实际结果，底层日志 IO 本身不承诺硬实时中断。

[通用事务](../natx/README.md) · [应用生命周期](../napp/README.md) · [安全策略](../SECURITY.md)
