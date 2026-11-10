# naoutbox-mysql

通过固定`natx.Source`将稳定Outbox事件与业务SQL写入同一个MySQL事务。`AppendTransactional`要求已有活跃同源事务，缺失时明确拒绝；普通`Append`在事务外使用独立REQUIRED提交。提交结果未知时保留原证据，不自动重跑或冒充成功。

当前提供持久追加、[租户在飞配额](QUOTA.md)、[冻结lane路由](CHANNEL.md)、global及独立lane的[有界保序投递](DISPATCH.md)、[收据与批准约束的保留清理](RETENTION.md)，以及可选的[本地提交唤醒](#本地提交唤醒)。MySQLDispatcher使用未分片唯一会话锁，MySQLLaneDispatcher使用固定单lane锁，均只确认下游已接纳的精确成功前缀。两个入口都可通过DispatchBatchWithDLT显式启用确定性死信预算，接受达到阈值后该事件不再阻塞同通道后续事件的业务取舍，瞬态和未知结果不计预算。宿主负责调度和任务监督。预留与事件同事务，投递及死信离流原子释放名额；保留清理不再释放名额，共享表的全部参与者必须采用一致模式。

## 接入与事务

导入路径`nasa/naoutbox-mysql`，包名`naoutbox_mysql`。宿主通过`github.com/go-sql-driver/mysql`配置连接池、TLS、网络期限和连接容量，创建命名natx.Source；迁移先执行Schema或等价DDL，构造器只读核对，不自动建表或改变权限。

```go
outbox, err := naoutbox_mysql.NewMySQLOutbox(ctx, naoutbox_mysql.Config{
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

业务DAO必须使用同一source.Conn(txCtx)，不能在闭包内改用另一个池或autocommit。环境事务中的nil仅表示本次INSERT完成，外层仍须提交；只有最外层Run的nil才表示提交确认。普通Append事务外的独立提交不能替代业务与事件的原子双写。所有追加错误必须由业务处理；参数、容量、来源、退役和实际SQL失败会使已有环境事务rollback-only，即使错误被忽略，也不能提交其中的业务写。

来源保持原Identity代际及REQUIRED语义，不按名称动态换池。运行期间不能改变连接的数据库、客户端字符集或表合同。store不拥有池或可选提示实例、不安装全局实例，也没有独立Close或后台工作。

受管应用可在依赖组件Prepare中取得`Handle[napp.SQLTransactions]`，通过`napp.BindSQLTransactions(ctx, handle)`创建SQLTransactionBinding作为Source。长期对象只保存这个绑定，不能保存一次Handle.Use中借出的原SQLTransactions。可按精确`naoutbox_core.OutboxWriter`接口登记普通追加端，消费者在Handle.Use内同步调用；强制事务入口可登记对应精确业务接口。停止顺序是保护入口、等待实际业务及资源借用、再关闭SQL来源和独占池。观察超时不能代替实际退出，旧绑定退役后不能转向同名新应用。详见[napp生命周期](../napp/README.md)。

## 稳定身份与租户

事件字段沿用[Outbox核心合同](../naoutbox-core/README.md)。MySQL的event_id限于36字节规范小写UUID，不转换大小写，不接受短ID或核心允许的其它长身份。相同事件跨重投使用原EventID，不能每次创建新UUID；聚合身份不能代替事件唯一身份。

Append和AppendTransactional固定system租户，忽略event.Tenant。AppendTransactionalWithContext只采用宿主已经认证的OutboxWriteContext，不从payload、aggregate_id或自报header推导身份；零上下文拒绝。已安装非空租户配额时，受限租户在事件同事务预留名额，包括兼容入口固定的system，详见[配额与初始化](QUOTA.md)。

AggregateType/EventType最多128字节，AggregateID最多190字节，Tenant最多256字节且不含控制字符；UTF-8身份不trim或归一化。可选Traceparent最多64字节，原样传播；不验证W3C语法。正文允许任意字节，MaxPayloadBytes为0至1MiB；空正文保存非NULL空字节，nil trace保存NULL。调用尚未返回时不得并发修改事件正文或trace指针。

唯一身份冲突始终是追加失败，不自动当成Duplicate。提交未知后，即使重试同ID得到唯一冲突，也不能据此证明原业务事务的完整结果；应按业务持久事实收敛。消费者仍须按event_id幂等去重，不能从同表唯一约束推导跨资源exactly-once。

## schema和共享模式

固定表名outbox_event及15个字段，InnoDB承担事务原子性。启动检查要求会话client/connection/results字符集均为utf8mb4，并核对字段类型、大小、时间精度、可空性、字符列utf8mb4、id自增，以及完整PRIMARY(id)和uk_event_id(event_id)，拒绝其它唯一约束。同一池的全部连接必须使用相同冻结的数据库与字符集配置。Schema包含共享派发索引，但当前构造器不完整审计所有非唯一索引、DEFAULT、触发器或权限；迁移须维护完整合同，不能安装改写事件身份、租户、正文或状态的触发器。

INSERT按冻结声明写入channel，默认global；同时显式写入dispatched=0、attempts=0、dead=0、空终态时刻及数据库CURRENT_TIMESTAMP创建时刻，不依赖这些字段的默认值。CHAR(36)身份只接受规范小写UUID，避免宽松字符排序把不同格式静默合并。路由解析及启动模式核对使用精确字节；其它字符列的保存与后续比较合同仍须由共享系统统一，不能把本写侧检查当作配额保证。

默认global模式的启动检查拒绝任何非global通道记录。显式lane模式核对现有记录与完整冻结声明，拒绝历史通道冲突，包括已经投递或进入死信的行，详见[路由准备与持久事实](CHANNEL.md)。默认空配额声明拒绝outbox_tenant_quota表中的任何账本行，包括零计数行；非空声明要求精确租户结构与全部受限租户已初始化。检查无法发现其它进程尚未写入事实的路由或配额配置；参与者必须在开放写入前统一模式，运行期间不能单方面变更。开启受信租户归因不表示启用了配额。没有模式一致性约束的混合部署不能使用本写侧省略账本。

追加store不删除事件或更改派发状态，独立MySQLDispatcher只确认本轮成功前缀；租户配额只限制在飞集合，不承诺历史记录总数、自动清理或磁盘上限。宿主维护表规模、备份、权限及保留期；不能删除待投事件来缓解容量，也不能把删除记录当作重复业务安全证明。

## 持久积压观测

MySQLOutbox实现核心DurableOutboxBacklog只读接口。PendingCount读取`dispatched=0 AND dead=0`的持久待投数，DeadCount读取dead=1的数量，OldestPendingAgeMS按指定EventType返回最老待投事件的非负毫秒年龄。年龄使用数据库CURRENT_TIMESTAMP(6)，无匹配或创建时刻在未来时返回0；不使用进程时钟推断积压。

```go
pending, err := outbox.PendingCount(ctx)
dead, err := outbox.DeadCount(ctx)
ageMS, err := outbox.OldestPendingAgeMS(ctx, "OrderCreated")
```

EventType须为1至128字节的合法UTF-8且不含NUL，按字节精确匹配，大小写、尾空格及Unicode字节不合并；不从payload推导合同名。每个方法是一次独立观测，多次调用不保证来自同一快照。数据可见性沿原来源的事务隔离：事务外使用独立REQUIRED读取，活跃同源事务内加入原连接，能看到本事务未提交的变更，不能把这种调用称为仅观察全局已提交事实。

读取与追加共享MaxOperations，值副本共用额度；取池、SQL、事务提交或回滚及最终日志实际退出前不释放读取额度。没有独立池或autocommit回退，不为每步续期。非法合同、来源不符或读取失败会撤销已有环境事务的提交资格，即使调用者忽略错误也不能继续提交其中的业务写。受管应用仍须以完整任务或store资源借用覆盖调用及最终观察，旧绑定退役后拒绝。

参数或零值store拒绝，数据库、提交及来源错误默认使用ErrBacklogUnavailable安全摘要，原证据经errors.Is/As/Unwrap保留；异常负聚合拒绝为ErrBacklogCorrupt，不伪装为空积压。error非nil时返回的0不可作为成功指标。积压数与年龄会立即变旧，不是投递claim、配额预留或删除资格，也不能代替持久轮询、事件幂等和任务排干。

读取使用固定有界诊断门禁，不按EventType创建状态，不记录合同名、SQL或原错误。查询开销与持久表及索引规模有关，宿主须维护索引和读取期限；只返回一个整数不代表扫描工作没有成本。

MySQLOutbox还实现DurableOutboxChannelBacklog，`PendingCountChannel(ctx, "orders")`按字节精确channel读取`dispatched=0 AND dead=0`数量。名称须符合核心ValidChannelName：1至64字节的小写ASCII字母、数字及`_-.`；不接受空值、通配符、尾空格或大小写归一化。global只代表持久global行，PendingCount仍观察全部lane；合法但没有匹配行的lane返回0，读取不要求该名称是路由声明的目标，也不授予该lane的claim资格。

单lane读取沿用相同MaxOperations、原来源、事务隔离、错误与日志门禁，没有按channel建立状态或独立连接池。同源事务可见自身未提交的追加，回滚后这些变化消失；参数拒绝即使被忽略也会使原事务rollback-only。读取或读取事务COMMIT未确认时返回0及原错误，不能把它当作空lane或据此丢弃待投责任。数据库比较显式使用BINARY，异常持久通道的大小写或尾空格不会合并到合法lane；这不表示它们已经成为合法路由或可投递事件。

## 本地提交唤醒

Config.CommitWakeup可选地借用[CommitWakeup](../naoutbox-core/WAKEUP.md)。宿主先以source.Identity().Generation和有限MaxWaiters创建提示实例，再把它交给构造器；来源代际必须一致，零值、异源或准备时已经停止的实例拒绝。构造器冻结原实例的共享状态，之后替换调用方的包装不会重定向原store。nil保持未启用，没有全局注册或自动后台轮询。

```go
signal, err := naoutbox_core.NewCommitWakeup(ctx, naoutbox_core.CommitWakeupConfig{
    SourceGeneration: source.Identity().Generation,
    MaxWaiters: 8,
})
if err != nil {
    return err
}
outbox, err := naoutbox_mysql.NewMySQLOutbox(ctx, naoutbox_mysql.Config{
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

MySQLOutbox实现核心DurableOutboxWakeup接口。SubscribeCommittedAppends只返回原global提示的私有观察包装，不能通过接口断言发布或关闭；未启用时返回ErrWakeupUnavailable，零值store返回ErrInvalid。它不访问SQL，也不随store的SQL资源退役自动关闭提示，观察寿命仍由宿主控制，不会查找同名新来源。

每次INSERT精确成功后，用natx.AfterCommitOnce登记到原物理事务。同一store及其值副本在同一事务内追加多条事件只占一个通知额度；不同store或不同事务独立登记，即使用同一提示实例也可能产生多次可合并提示。普通Append的独立REQUIRED事务同样登记，不使用语句成功冒充提交。回滚、SQL错误、明确提交拒绝或CommitUnknown均不通知。自定义Source包装必须保留原natx事务context，不能仅凭相同Identity制造提交确认。

去重登记与其它natx通知共用64条上限。登记失败使原事务只能回滚，不能提交事件而漏掉已声明的通知集合；业务忽略错误也不会恢复提交资格。通知只在外层COMMIT明确成功且连接实际归还后执行，收到原调用context，不为提示延长期限。提示繁忙、停止、原context取消或提示观察异常只影响独立通知结果，不改变已确认提交的nil返回，不自动重跑业务或追加。日志由natx和naoutbox-core各自的固定门禁观察，不输出事件材料。

首次持久轮询前取得reader.Current基线，随后先查询数据库，再带原游标有界Wait；成功才接管新游标，超时仍周期轮询。其它进程追加、提交应答丢失、提示取消或合并都可能没有本地提示。global观察不区分lane，唤醒也不提供跨进程广播、可靠投递或投递权威，消费者仍依据SQL持久事实和原事件ID工作。

宿主先保护业务入口并排干实际SQL事务和全部提交后回调，再关闭提示实例；不要在通知执行时关闭全局日志。普通Append的操作额度包含原提交后通知，环境事务中的追加返回后则由原Source继续承担回调责任，Source.Close观察超时不释放它。受管应用应以原SQL绑定或完整任务借用覆盖外层事务，实际回调与日志结束前不能关闭原池。提示实例的Close只排干提示，不负责数据库或事件清理。

### 精确lane提示

Config.ChannelWakeups可显式借入最多MaxChannelWakeups即1024个lane提示实例。每个值都须是未停止、与原SourceGeneration一致的有效CommitWakeup，nil值拒绝；名称符合核心ValidChannelName。构造器复制完整map、键与实例句柄，调用完成前不得并发修改map或实例包装，之后替换调用方map或包装不会重定向原store。提示配置不安装路由，未配置的lane不会惰性创建状态或另找来源。

```go
config.ChannelWakeups = map[string]*naoutbox_core.CommitWakeup{
    "orders": ordersSignal,
    "global": fallbackSignal,
}
outbox, err := naoutbox_mysql.NewMySQLOutbox(ctx, config)
if err != nil {
    return err
}
reader, err := outbox.SubscribeCommittedAppendsChannel("orders")
```

ordersSignal与fallbackSignal由宿主用相同原来源代际和有限MaxWaiters创建，关闭权仍由宿主持有。MySQLOutbox实现DurableOutboxChannelWakeup，订阅只借出配置中原实例的私有观察包装；非法名称或零store返回ErrInvalid，未配置返回ErrWakeupUnavailable，没有发布、关闭或SQL能力。

每个物理事务中，同一store及其副本只为实际写入的每个已配置lane登记一次通知；可选CommitWakeup的global通知另登记一次。多次写同lane复用原通知，不触及的lane不通知。ChannelWakeups中的global只对应持久global回退行，CommitWakeup则提示该store的所有通道追加。不同store独立登记，即使指向同一提示实例也可产生多次可合并提示。若多个lane或global共用同一实例，它们的提示也会合并，不能据此区分lane；提示不携带事件或channel材料。

global、各个触及lane及其它natx通知共用64条上限。启用global时，一笔事务最多可为63个不同lane登记提示，业务自有通知会进一步占用额度。满额时重复触及已有lane仍可复用；新lane登记超限使整个原事务rollback-only，即使业务忽略错误，也不能提交被截断的通知集合。上限限制通知动作，不能通过少读SQL或静默丢弃登记来绕过。

通知只在最外层COMMIT明确成功且连接归还后使用原context执行，依首次登记顺序逐项完成。某个提示停止、繁忙或观察异常只影响其独立通知结果，不撤回业务提交，也不阻止其它正常通知；原context结束则各提示都受同一预算约束。回滚、SQL拒绝、提交拒绝或CommitUnknown均不发lane提示。宿主须排干全部真实回调与日志后关闭各实例；未收到提示仍应周期读取持久lane并按原event_id幂等。

## 容量与失败证据

MaxOperations为1至1024，值副本共享追加与积压读取额度，覆盖来源运行、SQL、独立事务提交或回滚及最终日志。嵌套调用返回后，外层事务继续由原Source承担直到实际退出。满时立即ErrCapacity，没有内部等待队列。来源本身的事务容量另外约束所有调用者。期限不会在每步续期，取消请求不能把仍在执行的驱动或日志视为已经结束。

ErrBackend只提供固定安全摘要，errors.Is/As/Unwrap保留原[natx裁决](../natx/README.md)和驱动原因。COMMIT回包丢失仍为CommitUnknown：事件可能已持久化，不能把错误当作未执行，不自动补偿或重试。原错误可能含SQL或连接材料，只供授权业务读取，不直接交给客户端或普通日志。

状态及事务结果先于锁外观察，实际日志返回前继续占用操作额度。发送前已结束的context记录INFO；已经调用来源后发生的未知副作用保留ERROR，不因稍后取消而降低级别。所有内部观察借用`nalog.For("naoutbox-mysql")`，固定有界失败及恢复门禁不包含租户、事件、正文、SQL或原错误。日志异常不能撤销已经提交的事件，宿主仍须按真实调用责任排干。

## 组合写入的事务预检

SourceIdentity 返回构造时冻结的来源描述，零值或空句柄返回无效身份；该描述不代替活跃事务。
RequireTransaction(ctx) 在组合写入端生成材料前证明原来源的当前事务存在，拒绝时撤销已有
SQL 作用域提交资格。预检不执行 SQL、取替代池或预留追加额度，也不保证后续事务仍然有效；
AppendTransactional 仍须用同一原 context 再次核验。需要同业务原子保存结构化审计时，可用
[MySQL 审计适配器](../naaudit-mysql/README.md)复用这些合同。
