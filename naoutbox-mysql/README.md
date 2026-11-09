# naoutbox-mysql

通过固定`natx.Source`将稳定Outbox事件与业务SQL写入同一个MySQL事务。`AppendTransactional`要求已有活跃同源事务，缺失时明确拒绝；普通`Append`在事务外使用独立REQUIRED提交。提交结果未知时保留原证据，不自动重跑或冒充成功。

当前提供global通道、无租户配额的持久追加及[有界保序投递](DISPATCH.md)。MySQLDispatcher在唯一会话锁下读取有序批次，只确认下游已接纳的精确成功前缀；可通过DispatchBatchWithDLT显式启用确定性死信预算，接受达到阈值后该事件不再阻塞后续事件的业务取舍，瞬态和未知结果不计预算。宿主负责调度和任务监督。没有lane路由、配额账本、retention或提交通知。参与同一表的全部写入者和dispatcher必须采用相同的global、无配额合同。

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

来源保持原Identity代际及REQUIRED语义，不按名称动态换池。运行期间不能改变连接的数据库、客户端字符集或表合同。store不拥有池、不安装全局实例，也没有独立Close或后台工作。

受管应用可在依赖组件Prepare中取得`Handle[napp.SQLTransactions]`，通过`napp.BindSQLTransactions(ctx, handle)`创建SQLTransactionBinding作为Source。长期对象只保存这个绑定，不能保存一次Handle.Use中借出的原SQLTransactions。可按精确`naoutbox_core.OutboxWriter`接口登记普通追加端，消费者在Handle.Use内同步调用；强制事务入口可登记对应精确业务接口。停止顺序是保护入口、等待实际业务及资源借用、再关闭SQL来源和独占池。观察超时不能代替实际退出，旧绑定退役后不能转向同名新应用。详见[napp生命周期](../napp/README.md)。

## 稳定身份与租户

事件字段沿用[Outbox核心合同](../naoutbox-core/README.md)。MySQL的event_id限于36字节规范小写UUID，不转换大小写，不接受短ID或核心允许的其它长身份。相同事件跨重投使用原EventID，不能每次创建新UUID；聚合身份不能代替事件唯一身份。

Append和AppendTransactional固定system租户，忽略event.Tenant。AppendTransactionalWithContext只采用宿主已经认证的OutboxWriteContext，不从payload、aggregate_id或自报header推导身份；零上下文拒绝。本入口保存归因，不执行配额预留。

AggregateType/EventType最多128字节，AggregateID最多190字节，Tenant最多256字节且不含控制字符；UTF-8身份不trim或归一化。可选Traceparent最多64字节，原样传播；不验证W3C语法。正文允许任意字节，MaxPayloadBytes为0至1MiB；空正文保存非NULL空字节，nil trace保存NULL。调用尚未返回时不得并发修改事件正文或trace指针。

唯一身份冲突始终是追加失败，不自动当成Duplicate。提交未知后，即使重试同ID得到唯一冲突，也不能据此证明原业务事务的完整结果；应按业务持久事实收敛。消费者仍须按event_id幂等去重，不能从同表唯一约束推导跨资源exactly-once。

## schema和共享模式

固定表名outbox_event及15个字段，InnoDB承担事务原子性。启动检查要求会话client/connection/results字符集均为utf8mb4，并核对字段类型、大小、时间精度、可空性、字符列utf8mb4、id自增，以及完整PRIMARY(id)和uk_event_id(event_id)，拒绝其它唯一约束。同一池的全部连接必须使用相同冻结的数据库与字符集配置。Schema包含共享派发索引，但当前构造器不完整审计所有非唯一索引、DEFAULT、触发器或权限；迁移须维护完整合同，不能安装改写事件身份、租户、正文或状态的触发器。

INSERT显式写入global、dispatched=0、attempts=0、dead=0、空终态时刻及数据库CURRENT_TIMESTAMP创建时刻，不依赖这些字段的默认值。CHAR(36)身份只接受规范小写UUID，避免宽松字符排序把不同格式静默合并。其它字符列的保存与后续比较合同仍须由共享系统统一，不能把本写侧检查当作配额或lane查询已经获得字节精确保证。

启动检查发现任何非global通道记录，或outbox_tenant_quota表中存在任何账本行，返回ErrMode。它无法发现其它进程尚未写入事实的lane或配额配置；参与者必须在开放写入前统一停用这些模式，运行期间不能单方面启用。开启受信租户归因不表示启用了配额。没有模式一致性约束的混合部署不能使用本写侧省略账本。

追加store不删除事件或更改派发状态，独立MySQLDispatcher只确认本轮成功前缀；均不承诺持久记录数配额、自动清理或磁盘上限。宿主维护表规模、备份、权限及保留期；不能删除待投事件来缓解容量，也不能把删除记录当作重复业务安全证明。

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

## 容量与失败证据

MaxOperations为1至1024，值副本共享追加与积压读取额度，覆盖来源运行、SQL、独立事务提交或回滚及最终日志。嵌套调用返回后，外层事务继续由原Source承担直到实际退出。满时立即ErrCapacity，没有内部等待队列。来源本身的事务容量另外约束所有调用者。期限不会在每步续期，取消请求不能把仍在执行的驱动或日志视为已经结束。

ErrBackend只提供固定安全摘要，errors.Is/As/Unwrap保留原[natx裁决](../natx/README.md)和驱动原因。COMMIT回包丢失仍为CommitUnknown：事件可能已持久化，不能把错误当作未执行，不自动补偿或重试。原错误可能含SQL或连接材料，只供授权业务读取，不直接交给客户端或普通日志。

状态及事务结果先于锁外观察，实际日志返回前继续占用操作额度。发送前已结束的context记录INFO；已经调用来源后发生的未知副作用保留ERROR，不因稍后取消而降低级别。所有内部观察借用`nalog.For("naoutbox-mysql")`，固定有界失败及恢复门禁不包含租户、事件、正文、SQL或原错误。日志异常不能撤销已经提交的事件，宿主仍须按真实调用责任排干。
