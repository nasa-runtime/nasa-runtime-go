# naoutbox-pgsql

通过固定`natx.Source`将稳定Outbox事件与业务SQL放入同一个PostgreSQL事务。强制事务入口禁止独立提交回退，目标事件身份重复时核对完整不可变内容；相同ID携带不同正文、租户或路由字段会拒绝，并撤销已有事务的提交资格。

当前提供持久追加、[租户在飞配额](QUOTA.md)、[冻结lane路由](CHANNEL.md)、global及独立lane的[持久租约投递](DISPATCH.md)、[独立聚合根轮转](AGGREGATE.md)、[独立fencing保留清理](RETENTION.md)，以及可选的[本地提交唤醒](#本地提交唤醒)。PostgreSQLDispatcher与PostgreSQLLaneDispatcher通过各自共享owner租约及fencing token保序发布有界前缀，并在一个短事务中原子确认。两个批次入口都可通过DispatchBatchWithDLT显式启用确定性死信预算，接受达到阈值后该位置不再阻塞同通道后续事件的业务取舍，瞬态与未知结果不计。global dispatcher另可显式选择DispatchNextAggregate，每轮仅尝试一个根的头事件，失败不阻挡其它根的下一轮机会。宿主负责调度与实际任务监督。事件预留及离流释放保持同事务原子性，终态清理不再释放名额；所有共享表参与者必须采用一致模式。

## 来源与接入

导入`nasa/naoutbox-pgsql`，包名`naoutbox_pgsql`。宿主使用`github.com/lib/pq`或`github.com/jackc/pgx/v5/stdlib`配置`*sql.DB`的TLS、容量、网络期限及连接寿命，再创建命名natx.Source。迁移先执行Schema或等价DDL，构造器只读验证，不隐式建表、改变权限或关闭借入池。

```go
outbox, err := naoutbox_pgsql.NewPostgreSQLOutbox(ctx, naoutbox_pgsql.Config{
    Source: source,
    MaxOperations: 32,
    MaxPayloadBytes: 64 << 10,
})
if err != nil {
    return err
}
event, err := naoutbox_core.NewOutboxEvent("Order", orderID, "OrderCreated", payload)
if err != nil {
    return err
}
return source.Run(ctx, func(txCtx context.Context) error {
    if err := writeOrder(txCtx); err != nil {
        return err
    }
    return outbox.AppendTransactional(txCtx, event)
})
```

业务DAO使用同一个source.Conn(txCtx)。AppendTransactional要求已有活跃同源事务，缺失时ErrNoTx，不回退到独立池；Append事务外使用独立REQUIRED事务。环境事务内nil仅表示语句或重复内容核验成功，仍须最外层Run确认提交。独立Append与其它数据库业务不构成原子双写。

来源保持原Identity代际，跨来源、同名不同代际和退役都失败关闭；参数、容量、来源及SQL错误使已有环境事务rollback-only，即使宿主忽略错误，也不能提交其中的业务写。没有活跃环境事务时，拒绝不会另开一个事务。store没有全局安装、后台任务、独立Close、池或可选提示实例的所有权。

受管应用在依赖组件Prepare中查找`Handle[napp.SQLTransactions]`，通过`napp.BindSQLTransactions(ctx, handle)`取得SQLTransactionBinding作为Source。长期对象保存绑定，不保存Handle.Use中的原借用值。可用精确`naoutbox_core.OutboxWriter`接口登记普通追加端；业务消费者在Handle.Use内同步使用，强制事务能力按相应精确接口登记。先保护入口、等待实际业务及资源借用，再关闭SQL来源和独占池；观察超时不能代替实际退出。旧绑定不能转向同名新应用。详见[napp生命周期](../napp/README.md)。

## 事件身份、租户和重复

沿用[Outbox核心事件](../naoutbox-core/README.md)：EventID、AggregateType和EventType分别1至128字节，AggregateID最多190字节，Tenant最多256字节且不含控制字符。字符串为合法UTF-8且不含NUL，原样保留大小写、尾空格和Unicode字节，不trim或归一化。PostgreSQL允许非UUID事件身份；MySQL写侧的规范UUID限制不会扩展到这里。

Append和AppendTransactional忽略自报event.Tenant，固定system归因；AppendTransactionalWithContext只使用宿主已认证的OutboxWriteContext，不从payload、aggregate_id或header推导租户。零上下文拒绝；显式安装非空配额并初始化后，受限租户在事件同事务预留名额，system配置也不能通过兼容入口绕过，详见[配额与初始化](QUOTA.md)。

正文允许任意字节，MaxPayloadBytes为0至1MiB，0只允许空正文；nil正文存非NULL空字节。Traceparent缺失存NULL，存在时1至64字节并原样传播，不验证W3C格式。调用期间不得并发修改事件正文或trace指针。

INSERT只通过`ON CONFLICT ON CONSTRAINT outbox_event_event_id_key DO NOTHING`处理目标事件唯一约束。重复时在同一事务FOR UPDATE读取原行，核对aggregate_type、aggregate_id、event_type、完整payload、trace的存在与值、受信tenant和本次冻结路由解析的channel，完全一致才nil。合法但不同的历史channel返回ErrConflict，非法持久lane返回ErrCorrupt；不能搬移或重新解释旧事件。其它唯一约束、序列化、死锁或连接错误不会冒充重复成功。

读取在数据库端先限制元数据及payload返回量，再检查非NULL、当前策略和状态合法性；超限或损坏返回ErrCorrupt，内容不同返回ErrConflict。同ID不同正文、租户、trace或聚合身份不能自动变成成功。只按ID忽略冲突的其它发布参与者，其成功不能作为内容一致的证明。

重复确认只证明这个事件的不可变内容已存在，不证明当前业务SQL已经去重，也不是再次执行业务的资格。业务仍须自己的持久幂等或唯一约束。事件ID跨attempt保持不变，aggregate_id不能代替全局event_id；下游仍须按event_id收敛至少一次重复投递。事件已经被派发不会改变其不可变内容核验规则。

## schema与共享模式

运行SQL固定`public.outbox_event`，不依赖会话search_path。Schema包含15个共享字段：BIGINT identity id、TEXT COLLATE C的事件与归因字段、BYTEA payload、BOOLEAN派发/死信标记、INTEGER attempts，以及BIGINT epoch毫秒时刻。创建时刻使用数据库clock_timestamp，不依赖会话时区；INSERT按冻结声明写入channel，默认global，同时显式设置未派发、非死信、零attempt及空终态时刻。

启动检查要求UTF8服务端和客户端、永久普通表、无继承父子、无RLS/强制RLS，核对完整字段的内建类型、可空性、C排序、无生成表达式及id identity。目标PRIMARY和事件唯一约束必须命名正确、有效、非延迟，并只包含预期单列。额外唯一约束仍可能使追加失败，绝不被目标ON CONFLICT吸收。

检查不完整审计CHECK、DEFAULT、触发器、权限及全部派发索引。宿主迁移维护完整合同，禁止运行中更改结构、客户端编码或安装改写事件身份、归因、正文或状态的触发器；同一来源的全部连接须保持相同数据库和编码配置。

默认global模式拒绝任何非global事件；显式lane模式按完整冻结声明核对历史通道，冲突返回ErrMode，包括已经派发或进入死信的行，详见[通道路由](CHANNEL.md)。空配额声明拒绝public.outbox_tenant_quota中的任何账本行，包括零计数；非空声明要求精确结构及全部受限租户已初始化。启动检查无法发现其它进程尚未产生事实的路由或配额配置；所有参与者须在开放写入前统一模式，运行期间不能单方面改变。开启受信归因不等于开启记账。

追加store不删除事件或标记派发，独立PostgreSQLDispatcher只确认本轮成功前缀；均不负责磁盘配额、备份、保留期或自动清理。清理和归档必须遵守持久派发及业务去重窗口，不能删除待投责任缓解空间压力。

## 持久积压观测

PostgreSQLOutbox实现核心DurableOutboxBacklog接口。PendingCount读取非dispatched且非dead的待投数，DeadCount读取dead集合数量，OldestPendingAgeMS按指定EventType返回最老待投事件的非负毫秒年龄。数据来自固定public.outbox_event，不依赖本地批次或队列缓存；年龄使用数据库clock_timestamp的epoch毫秒减去created_at_ms，无匹配或未来时刻为0。

```go
pending, err := outbox.PendingCount(ctx)
dead, err := outbox.DeadCount(ctx)
ageMS, err := outbox.OldestPendingAgeMS(ctx, "OrderCreated")
```

EventType须为1至128字节的合法UTF-8且不含NUL，在已校验的TEXT COLLATE C列按原字节匹配，大小写、尾空格及Unicode字节不合并。每个方法为独立观测，跨调用不保证同一快照。读取沿原来源REQUIRED事务及隔离规则：事务外独立读取，同源事务内加入原连接，能看到本事务未提交的变更；不能将事务内结果当作全局已提交事实。

读取与追加共享MaxOperations和固定来源，值副本共用额度，覆盖真实取池、SQL、事务提交或回滚与最终诊断。原预算不按步骤续期，没有替代池或autocommit回退。非法类型、来源或读取错误会使已有环境事务rollback-only，即使被忽略也不能继续提交业务。受管应用以完整任务或store资源借用覆盖全部调用和观察，退役绑定不转向同名新应用。

ErrBacklogUnavailable提供安全默认摘要，原SQL、事务及来源证据经errors.Is/As/Unwrap保留；异常负聚合返回ErrBacklogCorrupt，算术或解码失败也不会伪装成成功的零值。error非nil时的0不能作为空积压指标。数量和年龄会立即变旧，不是投递权威、配额预留、回放或清理许可。

固定有界读取门禁不按EventType创建状态，也不记录合同名、SQL或原错误。查询工作受表和索引规模影响，宿主须配置读取期限并维护索引，不能从整数返回值推断扫描成本有固定上限。

PostgreSQLOutbox还实现DurableOutboxChannelBacklog，`PendingCountChannel(ctx, "orders")`按C字节比较读取该channel中非dispatched且非dead的数量。名称须符合核心ValidChannelName：1至64字节的小写ASCII字母、数字及`_-.`；不支持空值、通配、尾空格或名称归一化。global只代表持久global行，PendingCount仍观察全部lane；合法但没有匹配行的lane返回0，读取不要求该名称是路由声明的目标，也不授予其租约或发布资格。

单lane读取复用相同MaxOperations、原来源、事务隔离及固定日志门禁，不按channel建立状态。同源事务能看到自己的未提交追加，回滚后这些变化消失；非法名称拒绝即使被忽略也会使原事务rollback-only。读取或读取事务COMMIT未确认时返回0及原错误，不能把它当作空lane或删除待投责任。异常持久通道的大小写或尾空格不合并到合法lane，这不表示它们已成为合法路由或可投递事件。

## 本地提交唤醒

Config.CommitWakeup可选地借用[CommitWakeup](../naoutbox-core/WAKEUP.md)。宿主使用source.Identity().Generation和有限MaxWaiters创建提示实例，再交给构造器。来源代际必须一致，零值、异源或准备时已经停止的实例拒绝；nil不启用。构造器冻结原实例的共享状态，替换调用方包装不会重定向原store，没有全局注册或后台轮询。

```go
signal, err := naoutbox_core.NewCommitWakeup(ctx, naoutbox_core.CommitWakeupConfig{
    SourceGeneration: source.Identity().Generation,
    MaxWaiters: 8,
})
if err != nil {
    return err
}
outbox, err := naoutbox_pgsql.NewPostgreSQLOutbox(ctx, naoutbox_pgsql.Config{
    Source: source,
    MaxOperations: 32,
    MaxPayloadBytes: 64 << 10,
    CommitWakeup: signal,
})
if err != nil {
    return err
}
reader, err := outbox.SubscribeCommittedAppends()
```

PostgreSQLOutbox实现核心DurableOutboxWakeup接口。SubscribeCommittedAppends只借出原global提示的私有观察包装，没有发布、关闭或SQL能力；未启用时返回ErrWakeupUnavailable，零值store返回ErrInvalid。此方法不访问数据库，不在SQL绑定退役时自动关闭提示，也不查找同名新来源；生命周期由宿主控制。

只有INSERT确实新增一行后才登记natx.AfterCommitOnce，完整核验成功的重复追加不产生新通知，内容冲突或损坏也不通知。同一store及其值副本在同一物理事务内的新增事件共用一次登记，后续重复核验不会删除首次登记。不同store和事务独立登记，连续提示仍可合并；提示次数不等于新增事件数量，更不提供业务幂等。

登记与其它natx通知共用64条上限，登记失败使原事务只能回滚，即使业务忽略错误也不能提交部分通知意图。自定义Source包装必须传播原natx事务context，不能只用同样的Identity制造提交证据。普通Append的独立REQUIRED事务同样登记，回滚、SQL错误、CommitRejected和CommitUnknown均不唤醒。只有外层COMMIT明确成功且连接归还后才用原调用context推进提示，不为通知延长期限。

提示繁忙、停止、原context取消或通知观察异常仅影响独立通知结果，不改变已确认提交的nil返回，不自动重跑业务或追加。提交应答丢失时，服务端事件可能已持久化而没有本地提示，后续必须由周期读取持久待投集合发现。首次数据库轮询前取得reader.Current基线，然后先读取数据库，再带原游标有界Wait；成功才接管新游标，超时保留旧游标并继续轮询。

global观察不区分lane，本地提示也不提供跨进程广播、持久checkpoint、配额或投递权威。宿主先保护业务并排干实际事务及全部提交后回调，再关闭提示实例。普通Append的额度包含提交后通知；环境事务中的追加返回后，由原Source承担回调和日志责任。受管应用以原SQL绑定或完整任务借用覆盖外层事务，关闭观察超时不能提前释放原池。提示Close只排干提示，不负责数据库和事件清理。登记及执行诊断分别借用natx与naoutbox-core的有限门禁，不包含事件、SQL或原错误。

### 精确lane提示

Config.ChannelWakeups可显式借入最多MaxChannelWakeups即1024个lane提示实例。每个值都须是未停止、与原SourceGeneration一致的有效CommitWakeup，nil值拒绝；名称符合核心ValidChannelName。构造器复制完整map、键与实例句柄，调用完成前不得并发修改map或实例包装，之后替换调用方map或包装不会重定向原store。提示配置不安装路由，未配置的lane不会惰性创建状态或另找来源。

```go
config.ChannelWakeups = map[string]*naoutbox_core.CommitWakeup{
    "orders": ordersSignal,
    "global": fallbackSignal,
}
outbox, err := naoutbox_pgsql.NewPostgreSQLOutbox(ctx, config)
if err != nil {
    return err
}
reader, err := outbox.SubscribeCommittedAppendsChannel("orders")
```

ordersSignal与fallbackSignal由宿主用相同原来源代际和有限MaxWaiters创建，关闭权仍由宿主持有。PostgreSQLOutbox实现DurableOutboxChannelWakeup，订阅只借出配置中原实例的私有观察包装；非法名称或零store返回ErrInvalid，未配置返回ErrWakeupUnavailable，没有发布、关闭或SQL能力。

每个物理事务中，同一store及其副本只为实际写入的每个已配置lane登记一次通知；可选CommitWakeup的global通知另登记一次。多次在同lane新增事件复用原通知，不触及的lane不通知。精确重复只核对原内容与channel，不登记提示；即使其它通知已经占满64额度，纯重复核验仍不新增动作。ChannelWakeups中的global只对应持久global回退行，CommitWakeup则提示该store的所有通道追加。不同store独立登记，即使指向同一提示实例也可产生多次可合并提示。若多个lane或global共用同一实例，它们的提示也会合并，不能据此区分lane；提示不携带事件或channel材料。

global、各个触及lane及其它natx通知共用64条上限。启用global时，一笔事务最多可为63个不同lane登记提示，业务自有通知会进一步占用额度。满额时重复触及已有lane仍可复用；新lane登记超限使整个原事务rollback-only，即使业务忽略错误，也不能提交被截断的通知集合。上限限制通知动作，不能通过少读SQL或静默丢弃登记来绕过。

通知只在最外层COMMIT明确成功且连接归还后使用原context执行，依首次登记顺序逐项完成。某个提示停止、繁忙或观察异常只影响其独立通知结果，不撤回业务提交，也不阻止其它正常通知；原context结束则各提示都受同一预算约束。回滚、SQL拒绝、提交拒绝或CommitUnknown均不发lane提示。宿主须排干全部真实回调与日志后关闭各实例；未收到提示仍应周期读取持久lane并按原event_id幂等。

## 额度与失败证据

MaxOperations为1至1024，值副本共享追加与积压读取额度，覆盖来源运行、SQL及有界重复核验、独立事务提交或回滚和最终日志。嵌套调用返回后，外层事务仍由原Source承担至实际退出。满时立即ErrCapacity，没有内部等待队列；Source本身另外限制全部使用者的事务容量。

ErrBackend是安全默认摘要，errors.Is/As/Unwrap保留原[natx提交和回滚证据](../natx/README.md)。可确认的PostgreSQL提交拒绝保留CommitRejected，无法确认COMMIT结果时保留CommitUnknown。Unknown不等于回滚，不自动重跑业务、删除事件或伪造接纳成功。之后核验同ID同内容也只确认事件事实，不能代替完整业务事实的收敛。

原期限不按步骤续期；取消不能伪造仍在运行的驱动、提交或日志已经结束。最终观察前状态及事务结果已经确定，日志异常不撤销持久事实；实际日志退出前保留操作额度。所有诊断借用`nalog.For("naoutbox-pgsql")`，固定有界门禁记录失败及恢复。发送前取消INFO，已经调用来源后的未知副作用保留ERROR，不输出SQL、连接材料、事件、租户、正文或原错误。

## 组合写入的事务预检

SourceIdentity 返回构造时冻结的来源描述，零值或空句柄返回无效身份；该描述不代替活跃事务。
RequireTransaction(ctx) 在组合写入端生成材料前证明原来源的当前事务存在，拒绝时撤销已有
SQL 作用域提交资格。预检不执行 SQL、取替代池或预留追加额度，也不保证后续事务仍然有效；
AppendTransactional 仍须用同一原 context 再次核验。需要同业务原子保存结构化审计时，可用
[PostgreSQL 审计适配器](../naaudit-pgsql/README.md)复用这些合同。
