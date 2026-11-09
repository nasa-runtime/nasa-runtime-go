# MySQL持久幂等

`NewMySQLIdempotencyStore(ctx, config)`把`IdempotencyStore`固定到命名事务来源。事务内调用与业务写共享同一物理事务；事务外每个操作使用独立REQUIRED事务，只在提交确认后交付裁决。后者提供持久响应重放，不能替代业务数据库的原子提交与唯一约束。

## 来源与初始化

宿主先通过`github.com/go-sql-driver/mysql`配置`*sql.DB`的连接数、寿命、TLS及网络期限，再创建`natx.Source`。先由迁移执行`MySQLSchema`或等价DDL，再构造store；构造器只读验证结构，不隐式建表、迁移或关闭借入来源。

```go
store, err := naidempotency.NewMySQLIdempotencyStore(ctx, naidempotency.MySQLConfig{
    Source: source,
    MaxOperations: 32,
    MaxResponseBytes: 64 << 10,
    AllowedHeaders: []string{"content-type", "x-result"},
})
if err != nil {
    return err
}
```

来源必须保持原`Identity`代际及REQUIRED语义，实际驱动类型须为上述MySQL驱动；不接受动态换池或用相同名称代替来源身份。MaxOperations为1至1024，包含真实取池、SQL、提交或回滚、响应解码及最终日志；超容量立即拒绝。来源本身的事务容量另行约束全部使用者。store不创建后台任务，不安装全局实例，不接管池，也没有独立的物理关闭动作。

使用[napp命名SQL组件](../napp/README.md)时，在依赖组件的Prepare中查找`Handle[napp.SQLTransactions]`，再通过`napp.BindSQLTransactions(ctx, handle)`取得`SQLTransactionBinding`，把它作为Source。绑定每次Run重新进入Handle.Use，Conn也复验原事务；Identity只是准备时的只读描述。禁止在一次Handle.Use中取得原SQLTransactions后，把该原值保存到长期store。

宿主可以用`Provide[naidempotency.IdempotencyStore]`登记store，并要求消费者通过Handle.Use同步调用。停止顺序仍是保护业务入口、等待实际业务及资源借用、最后关闭SQL来源和独占池。观察超时不表示使用者已退出，旧绑定退役后不能转向同名新应用。

## 持久身份与schema

保留共享表`idempotency_record_v2`及原字段名，状态0为在途、1为完成，fingerprint为32字节，lease为16字节。四段主键按原字节比较：tenant最多128字节，subject、route_id及client_key各190字节；全部非空、合法UTF-8且不含NUL，不trim、不改变大小写或归一化Unicode。

构造器验证InnoDB、13个所需字段、列类型/大小/精度/可空性，以及唯一的四段完整PRIMARY顺序。身份列必须分别为VARBINARY(128/190/190/190)，不接受字符collation或前缀索引，也不接受额外唯一索引。MySQLSchema使用这些字节列。其它组件能够读取相同表名和字段并不证明身份比较一致；使用字符列的既有表需先由宿主核对现有冲突、备份并安排显式迁移，构造器不会擅自转换它。

lease_expires_at为DATETIME(6)，约定存储UTC。Go通过数据库UTC_TIMESTAMP(6)写入、比较五分钟期限，不依赖客户端或会话本地时区。其它语言参与者也必须使用UTC会话或同一UTC时间表达式；不能把另一时区的DATETIME直接当作UTC。表结构由宿主维护，运行期间不得改变已经验证的主键、列、引擎或时间语义。

store没有持久记录数配额、自动清理或响应保留期限；磁盘、表规模、权限和归档由宿主管理。清理已完成证据前须满足业务去重窗口，不能把删除记录当作可安全重复执行业务的证明。

## 事务与执行权

| 记录状态 | Begin裁决 |
| --- | --- |
| 主键插入成功 | FirstExecution |
| 同指纹、在途且五分钟期限已过，原子UPDATE接管成功 | FirstExecution，新lease取得记录所有权 |
| 同指纹、在途且未接管 | ConcurrentInFlight |
| 同指纹、完成且响应符合固定策略 | Replay |
| 指纹不同 | FingerprintConflict，即使旧租约已过期也不改写指纹 |

只有1062且索引名明确为PRIMARY或本表PRIMARY的结构化驱动错误才进入既有记录裁决，其它数据库错误失败关闭。冲突读取使用同一事务的FOR UPDATE当前读，避免环境事务早先快照造成过期判断。并发插入与锁升级可能由数据库拒绝为死锁或锁等待失败，组件不会把它们伪装成成功，也不会自动重跑；宿主须结合原事务裁决决定后续动作。

Complete和Abort都要求在途态、原指纹及原lease共同匹配。新owner取得租约后，旧owner不能覆盖或删除它。到期只是允许接管，不会自动撤销尚未被接管的令牌；不会取消实际业务，也不保证旧owner不再产生外部副作用。事务外Begin后执行业务的最长时间必须满足租约合同，并由业务唯一约束或实际数据面fencing保护。强幂等优先把Begin、全部业务SQL与Complete放入同一个source.Run中。

必须检查每次业务裁决及Complete/Abort的bool。false表示不持有在途记录，不表示业务已经补偿或可以重新执行；它是业务裁决，不自动作为存储错误回滚。合法Replay同样不能再次执行业务。每次Begin尝试须使用全新随机lease，不能拿旧lease模拟新owner。

参数、响应、容量、来源或实际SQL失败都会使已有环境事务rollback-only，即使宿主忽略该错误也不能提交其中的业务写；来源已退役时也保留这一保护。原context没有活跃事务时，拒绝不会另开一个事务。跨来源或同名不同代际不能回退到另一个池。nil或零值store不能授予执行资格，但也没有可供识别的原来源；宿主应在接流前完成构造。

## 重放和未确认结果

沿用[核心响应策略](README.md)：200至599状态、正文0至1MiB、固定header白名单、最多32项及16KiB名称/值；拒绝凭据和连接控制header。保存的header使用共享`[{"name":"...","value":"..."}]`格式，保留重复项和顺序，空header保存为[]，空正文保存为非NULL空字节。

读取在数据库端先限制body和headers返回大小，再验证状态、非NULL字段、JSON结构及当前白名单。损坏、超限、重复JSON字段、未知字段、缺失字段或不兼容响应都返回ErrMySQLCorrupt，不降级成首次执行。不同语言必须约定一致的安全响应策略；其它实现允许的状态或header不自动取得Go重放许可。

ErrMySQLBackend表示操作未确认，默认摘要不包含SQL、凭据、身份或正文。errors.Is可识别固定分类，errors.As或Unwrap保留原natx提交、回滚及驱动证据。COMMIT回包丢失时，Begin交付零裁决，Complete/Abort返回false和错误；不能把这些返回值解释为数据库没有执行。只有确认回滚或可识别的拒绝才有资格讨论重试，提交未知时须先查明持久业务事实，不能泛化成自动重放。

日志在状态和事务裁决后执行，最终日志退出前仍计入操作额度；panic、Goexit或等待取消不撤销已经提交的持久事实。调用者和日志manager仍需按真实责任排干。所有内部诊断使用固定有界门禁；原错误只供授权宿主读取，不能直接输出给客户端。
