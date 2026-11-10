# naoutbox-core

稳定事件身份、受信租户归因、保序成功前缀、有界进程内Outbox、显式本地提交唤醒、[冻结通道路由候选](CHANNEL.md)、[冻结租户配额候选](QUOTA.md)、[冻结保留策略候选](RETENTION.md)及[归档收据确认](ARCHIVE.md)。发布端只有取得明确的下游接纳收据才能返回成功；网络超时、断连及回包丢失保留待投责任，不允许据此越过失败事件。[本地提交唤醒](WAKEUP.md)仅缩短本进程轮询延迟，持久事实仍由数据库读取确认。

`InMemoryOutbox`只适用于允许进程退出后丢失待投事件的场景。它不与业务SQL原子提交，不跨副本共享，也不提供数据库Outbox、后台dispatcher、租户配额、死信或保留清理。[MySQL持久追加](../naoutbox-mysql/README.md)和[PostgreSQL持久追加](../naoutbox-pgsql/README.md)可将事件与各自原业务事务共同提交；[MySQL有界持久投递](../naoutbox-mysql/DISPATCH.md)提供独占会话下的保序前缀确认，[PostgreSQL持久租约投递](../naoutbox-pgsql/DISPATCH.md)提供owner fencing下的原子前缀确认；后台调度须按各自生命周期合同接入。

## 接纳与发布

```go
outbox, err := naoutbox_core.NewInMemoryOutbox(naoutbox_core.MemoryConfig{
    MaxEvents: 1024,
    MaxBytes: 16 << 20,
    MaxOperations: 32,
    MaxPayloadBytes: 64 << 10,
    MaxBatch: 64,
})
if err != nil {
    return err
}
event, err := naoutbox_core.NewOutboxEvent("Order", orderID, "OrderCreated", payload)
if err != nil {
    return err
}
writeContext, err := naoutbox_core.NewOutboxWriteContext(authenticatedTenant)
if err != nil {
    return err
}
if err := outbox.AppendWithContext(ctx, writeContext, event); err != nil {
    return err
}
report := outbox.DispatchOnce(ctx, naoutbox_core.PublisherFunc(publishConfirmed))
if report.FirstError != nil {
    return report.FirstError
}
```

导入路径为`nasa/naoutbox-core`，Go包名为`naoutbox_core`。publishConfirmed的签名是`func(context.Context, naoutbox_core.OutboxEvent) error`，必须同步等待实际发布及其派生工作退出；HTTP或gRPC发布端须取得Committed/Duplicate等明确业务确认，不能把请求已发出、连接已建立或未经验证的HTTP成功码直接当作确认。

NewOutboxEvent生成随机UUID，接管独立正文副本，默认system归因且无traceparent。事件ID跨重投保持不变，不随attempt、进程或发布语言重新生成；aggregate_id只表示聚合归属，不能代替event_id。业务可以显式带入已有稳定事件身份。队列不按ID去重，重复Append会重复排队；消费者仍须按event_id持久去重。

Append不信任event.Tenant，自报值一律替换为system。AppendWithContext只使用私有OutboxWriteContext中的租户；构造上下文不会执行认证，宿主必须从已认证入口提供身份。租户不得从payload、aggregate_id或自报header推导。发布端依据保存的Tenant选择授权空间，不能再次从正文推断。

## 字节与容量

| 字段或配置 | 约束 |
| --- | --- |
| EventID、AggregateType、EventType | 非空UTF-8、无NUL，分别最多128字节 |
| AggregateID | 非空UTF-8、无NUL，最多190字节 |
| Tenant | 非空UTF-8、最多256字节，不含Unicode控制字符 |
| Traceparent | nil表示缺失；存在时1至64字节UTF-8、无NUL，原样传播，不验证W3C语法 |
| Payload | 任意字节，MaxPayloadBytes为0至1MiB，0只允许空正文 |
| MaxEvents | 1至16384，排队和本轮正在发布的事件合计 |
| MaxBytes | 1至256MiB，每条固定128字节加全部字段及正文的逻辑计费 |
| MaxOperations | 1至1024，包含真实正文、发布等待与最终日志，满时立即ErrCapacity |
| MaxBatch | 1至1024，且不超过MaxEvents；一轮只取该数量的FIFO前缀 |

身份原样保留，不trim、不改变大小写、不归一化Unicode。原始字节合同不包含序列化格式；消息transport必须另行冻结字段与编码。不同持久后端可能有更窄的事件身份限制，128字节核心上限不表示MySQL CHAR(36)可接受全部核心事件。

输入、队列和每次发布的可变正文及trace指针相互隔离；调用者不得在Append或直接批次调用尚未返回时并发修改输入。队列不会因容量压力淘汰待投事件。逻辑保留量不是Go堆大小，slice、map之外的同步结构、在途观察和发布端副本仍有额外开销。Snapshot只输出数量、字节和门禁，不输出事件材料。

## 顺序、失败和取消

一份队列只有一个DispatchOnce轮次，门禁持续到该轮最终日志返回。其它轮次立即ErrBusy，不创建等待goroutine。不同值副本共享原队列、容量和投递门禁。并发追加排在当前批次之后；首错后的未确认后缀回到新增事件之前，保持接纳顺序。只有返回nil的连续前缀移除并归还记录容量，不自动重试失败项。

| 发布结果 | 后续责任 |
| --- | --- |
| nil | 本事件接纳已确认，可推进成功前缀 |
| NewTerminalPublishError | 明确的身份、路由或协议拒绝，停止本轮并保留事件 |
| NewTransientPublishError或任意未分类错误 | 瞬态或结果未知，停止本轮并保留事件，不消耗死信预算 |
| 发布端panic或Goexit | 恢复整个原批次至队首，再原样退出；允许重复此前已送达事件 |

类别只能由发布端直接声明，dispatcher不解析文本；包裹后的错误保守视为Transient，发布端需要保留Terminal时应重新明确声明。默认错误摘要不包含原错误，errors.Is/As/Unwrap只供授权宿主检查底层证据。Terminal也不会在本队列中自动变成死信或跳过；下次派发仍从原失败事件开始。

context取消阻止尚未开始的后缀，不会提前结束忽略取消的发布函数，也不伪造其实际返回。发布端已经返回nil的确认不会因稍后期限结束而撤销。发布函数未退出前，记录、字节、实际操作及唯一轮次仍被保留；到达期限不是重复发布的许可。

状态收敛和责任恢复先于锁外日志。最终日志panic或Goexit不撤销已经接纳的事件或已确认并移除的前缀，调用者可能拿不到报告，应按未交付结果处理。实际日志返回前仍占用操作额度和投递门禁，Snapshot不会被日志I/O持锁阻塞。所有内部观察借用`nalog.For("naoutbox-core")`，使用固定有界失败门禁；发送前取消INFO，已经调用发布端后的未知失败保留ERROR，不记录事件、租户、正文、trace或原错误。

DispatchInOrder对宿主持有的切片执行同样的串行发布和成功前缀算法，先验证全部事件；最多1024条且逻辑总量最多256MiB。它不接管、删除或恢复输入，没有跨调用互斥或共享容量，调用者负责限制并行和保留异常退出后的批次。零值报告不代表成功；只有IsComplete可确认有效完整轮次，空有效批次成功。

本包不读取YAML，不启动轮询，不安装全局队列，InMemoryOutbox没有Drain或隐式清空接口。宿主停止业务接纳并等待全部同步操作后，才能决定剩余事件的去向；丢弃整个队列会丢失未投责任。CommitWakeup的Close只排干本地提示责任，不清空事件。


## 持久积压观测接口

DurableOutboxBacklog只描述持久后端的PendingCount、DeadCount及OldestPendingAgeMS，不把InMemoryOutbox.Snapshot当作数据库观测。实现须保留原来源、预算与后端事务可见性，读取失败不能当作零积压。数量和年龄不是投递权威、配额或清理许可；调用者必须检查错误，仍须周期轮询。MySQL与PostgreSQL持久store均提供此接口，分别见[MySQL积压观测](../naoutbox-mysql/README.md#持久积压观测)和[PostgreSQL积压观测](../naoutbox-pgsql/README.md#持久积压观测)。

DurableOutboxChannelBacklog提供窄PendingCountChannel接口，按符合ValidChannelName的精确lane读取非死信待投数。未命中为0，失败不能解释为空积压，不支持通配、名称归一化或路由变更。可见性同样沿原事务，可能包含自己的未提交写入。MySQLOutbox与PostgreSQLOutbox均实现此接口。
