# 原生驱动清理责任

pgx在部分断连和取消路径先把连接标记为closed，再异步发送CancelRequest、关闭原socket并结束清理。此时再次调用驱动Close可以立即返回，底层工作仍未结束。natx把原CleanupDone纳入实际调用寿命，避免把驱动逻辑关闭当作来源已经排干。

## 原连接证据

对于实际github.com/jackc/pgx/v5/stdlib.Driver，事务在BEGIN前、独占会话在任何SQL前，从本次原物理借用捕获Conn().PgConn().CleanupDone()。链路必须是原生stdlib.Conn、pgx.Conn和pgconn.PgConn的非nil命名指针，访问器为无参数单返回方法，最终通道非nil。捕获不读取结构字段、不格式化原对象，也不向其它驱动调用同名方法。

sql.DB的Driver描述不能让自定义driver.Conn包装冒充原生连接。连接池的全部连接必须提供一致合同；不具备所需链路时，该次调用在业务SQL前拒绝，命名Source永久停止新准入，并保留ErrDriverCleanup。NewSource的Ping不代表池内未来全部连接的清理能力已经认证，实际借用仍须复验。

捕获必须发生在SQL前，因为错误后database/sql可能已把连接标坏，原sql.Conn不再允许Raw。不能另借一条连接查询清理状态，也不能以CancelRequest派生连接的退出代替原连接退出。其它驱动继续沿各自的同步Close合同处理，不因为存在同名方法自动启用pgx协议。

## 处置与排干

原生pgx事务需要丢弃连接时，先保留首次驱动Close及异常证据，再让database/sql移除连接，最后等待最初捕获的CleanupDone。默认Run与命名Source.Run共用这一路径。原事务的提交未知、明确拒绝和回滚失败分类保持不变，清理失败只补充原因，不重写提交事实或重执业务。

独占WithSession结束后始终处置原连接，并等待同一个SDK清理通道。原链路可认证时，Source的事务或会话额度持续到SDK实际清理、框架收尾、最终观察及defer结束。Source.Close仅取消本次观察时，不停止原SDK执行者、不释放实际额度、不恢复新准入；可再次等待原来源。库不为这段等待创建续期、轮询器或替代清理goroutine。

正常提交或确认回滚后归还健康连接到池时，不等待其CleanupDone：连接仍由原池持有，并未请求物理退役。Source不接管池，宿主仍须先排干Source和借用者，再按自己的所有权关闭sql.DB。

## 失败与观察

缺少原清理证据、首次物理Close错误或异常退出会保留ErrDriverCleanup或独占会话的ErrSessionCleanup；命名来源一旦保存未确认清理事实，不会被之后的成功或第二次Close的nil覆盖。Source.Close持续保留原原因供授权宿主通过errors.Is/As读取，默认摘要不包含连接、SQL或原错误。需要重新接流时，应由宿主明确处置旧池与旧责任，再准备新的来源代际。

CleanupDone只证明SDK的清理执行者已经退出，不是数据库提交、服务端会话锁解除或fencing权威转移的证据，也不能反推出驱动没有公开的后台错误。业务协议仍依据自己的持久提交、owner租约和接管门禁裁决。

独占作用域先撤销旧SQL资格，再登记不可跳过的退役责任，随后可及时观察正文异常。即使异常日志panic或Goexit，仍先完成原处置；标准库借用或原驱动尚未退出时，Source保持在途。首次关闭失败先进入保护状态，再输出诊断，日志不能掩盖已有未确认事实。

观察借用nalog.For("natx")。原SDK实际退出INFO；缺少清理证据有限ERROR及后续有效捕获INFO恢复；来源等待超时有限WARN、再次观察到排干INFO恢复。诊断均在控制锁外，不记录原类型值、连接材料、SQL、panic正文或错误正文。实际退出日志阻塞时，Source仍承担该调用的责任。
