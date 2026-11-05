# Redis 分区消费

`nasa/nadis/partition` 使用 Redis Stream 消费组、分区锁、PEL 与隔离状态组织接管和消费。一个 `PollCoordinator` 对应一个逻辑消费组。

## 装配与公开入口

宿主通过 `NewWithHandlers(client, cfg, registrations...)` 注册业务回调，以有期限 context 执行 `Start`。逐项注册会在覆盖之前拒绝重复 topic/event，任意非法注册使整个构造失败。已有路由表可以使用 `New(client, cfg, map[HandlerKey]Handler)`；构造复制后冻结，调用方不得在构造期间并发修改输入。返回后修改原表不会改变消费路由，回调捕获的数据仍由业务自行同步。

`HandlerKey` 的 `Topic` 与 `Event` 是两个独立身份，保持大小写、Unicode 与分隔符原文，不 trim 或归一化。每个名称须为非空有效 UTF-8、无首尾空白和控制字符，最多 `MaxHandlerNameBytes`（256）字节；每个 coordinator 最多 `MaxHandlerRoutes`（4096）条路由。nil handler 拒绝。map 在交给构造器前已经覆盖的重复项无法追溯，合并多份配置时宜用逐项注册。

宿主已创建 `client` 并定义 `handleOrders` 后，可以装配：

```go
consumer, err := partition.NewWithHandlers(client, partition.PartitionCfg{
    Enabled:      true,
    DefaultGroup: "orders",
    Namespace:    "business",
    Count:        8,
    Profile:      partition.ProfileRustV2,
}, partition.HandlerRegistration{
    Topic:   "orders",
    Event:   "created",
    Handler: handleOrders,
})
```

处理构造错误后调用 `consumer.Start(startupContext)`，停机先调用并等待 `consumer.Shutdown(shutdownContext)`，最后由宿主关闭客户端。配置关闭、非法组、零分区、不支持的 profile 或非法回调表均在外部准备前拒绝。空表可构造发布/管理句柄，但 Start 拒绝启动消费；这是防止空计划确认丢弃全部消息的门禁。构造成功尚不代表已持有分区或 Redis 已准备成功。接口见 [注册](../partition/registration.go) 与 [运行时](../partition/runtime.go)。

## 执行与确认架构

```text
独立 holder 抢占 → 当前任期 worker → 读取批次 → 按 topic/event 分桶
                                            → handler 真实退出
                                            → 成功 ID 的 ACK 持续确认
                                            → 失败 ID 的精确重投
```

Handler 返回本桶失败 ID；成功部分只执行 ACK 确认，确认未知不再重跑业务，也不增加业务投递次数。ACK 列表保存在内存；崩溃或失权后仍可能重投，需要业务 Inbox、幂等键或下游 fence。

已经启动的消费组仍按兼容行为 ACK 未注册的 topic/event，不调用业务 handler，也不转死信。空表启动门禁不能替代完整业务路由清单；配置变更应构造新 coordinator 并按宿主生命周期切换，不在运行中修改路由。

按 topic/event 分桶会把 A/B/A 合成 A/A、B，不能承诺原始记录的逐条交错顺序。`HandlerTimeoutMs` 取消 context，实际正文及 defer 未退出前仍占批次容量；panic、Goexit 和非法失败 ID 均使本桶失败。

## 配置与权威

| 配置 | 当前语义 |
| --- | --- |
| `Count`、`DefaultGroup`、`Groups` | 固定分区与逻辑组布局，不自动在线迁移 |
| `InflightMax` | 本消费组读取/执行的批次额度，不替代共享来源预算 |
| `BatchSize` | 每个分区的新消息读取和 PEL 恢复批次数量上限，不能推导总正文内存上限 |
| `SourceBudget` | 多个消费组显式共用的批次、记录、正文估算与确认预留；nil 时使用本组独立默认值 |
| `HandlerTimeoutMs` | 单桶协作期限 |
| `DrainTimeoutMs` | 每次停机等待上限，不是强杀期限 |
| `MinIdleMs`、`MaxRedeliver`、`Poison` | 接管空闲阈值、重投上限和隔离/丢弃/死信策略 |
| `AutoTrimRateMs`、`DataExpireMs` | 裁剪周期与保留窗；保留策略必须覆盖业务恢复需求 |

`ProfileRustV2` 在 ACK Lua 内核对 holder 和 fencing 任期。`ProfileJavaV1` 使用持锁复验与独立 XACK，不具有同一原子保护。协议名是实际 API，不能根据本地配置宣称另一端也遵守相同合同。

异步结果同时携带原始 holder 和批次代际，新任期不能接受旧结果。sweep 每页前复验票据，但这不是 XAUTOCLAIM 服务端原子 fencing。分区权威也不自动约束已经发出的 SQL 或 HTTP。

## 共享来源容量

同一 Redis 来源下的多个消费组应把同一个 `NewSourceBudget(limits)` 返回值传入各组的 `PartitionCfg.SourceBudget`。句柄复制共享账本；分别构造多个预算则各自独立，不会根据 Redis 地址或客户端指针自动合并。预算没有连接或后台任务，不关闭宿主 Redis。

```go
limits := partition.DefaultSourceLimits()
limits.MaxRecords = 2048
limits.MaxACKRecords = 2048
shared, err := partition.NewSourceBudget(limits)
// 处理 err 后，各组使用同一个 shared。
cfg.SourceBudget = shared
```

每次新消息读取、PEL 恢复与孤立扫描前，预留完整 `BatchSize` 的记录、可能成功的 ACK 责任、一个批次和 `4 × BatchSize × MaxRecordBytes` 字节估算。四倍因子覆盖原文与解码字符的保守长度，包括无效 UTF-8 替代字符的扩张；不按当前短消息提前放宽预留。容量不足跳过读取，消息继续留在 Redis，不新增等待队列。业务失败后的退避和重投复用原额度；业务成功后 ACK 尚未收敛也持续占用。

默认上限为 256 个批次、4096 条记录、4096 条确认预留、512 MiB 正文估算和 1 MiB 单条原始 Envelope。所有字段须为正；批次数最多 65536，记录/确认预留最多 1048576，单条最多 64 MiB，正文估算最多 1 TiB。每组构造还校验能容纳一个最坏完整批次。`Count`、`BatchSize`、`InflightMax` 最多 65536，批次和在途参数负数拒绝；零值仍按默认规则解析。

分区状态、实际回调、恢复 I/O 与待归约事件分别持有同一批责任。失权或停机从当前分区表移除后，未退出的 handler、defer 或驱动操作仍占额度；调用 `Shutdown` 等待超时也不归还。只有最后一个实际持有者退出才释放，成功停机后该运行时不再占共享预算。

单条正文超大、合批响应超出 COUNT 或无法绑定到原读取分区时，该批进入保护：不调用 handler、不确认这批记录，也不自动继续读取。超量持久重投意图同样保护。远端 PEL 保留，宿主应调查来源并在关闭原运行时、调整合同后重新构造；这是容量保护，不是毒消息 Drop/DLQ。一个合批响应非法会保护该次读取的全部分区。保护态保留最坏预留，可使其它共享组继续等待；容量没有公平份额或组间最低保障。

`shared.Snapshot()` 或 `consumer.SourceBudgetSnapshot()` 可读取全共享范围的 `Batches`、`Records`、`PayloadBytes`、`ACKRecords`、`ProtectedBatches` 与容量拒绝次数 `Rejected`。这些值是整批最坏预留，不能解释为当前实际待确认条数或实际分配字节。`Rejected` 计每次准入失败，包含轮询再次尝试。

字节预算不包含 Redis 驱动已经接收/解码的 RESP、额外 Stream 字段、Go 容器/分配器开销、业务自行解码和保留的对象、发布和直接管理调用。驱动先接收响应，运行时随后才能拒绝超大正文，因此它不是网络输入、进程 RSS 或所有 Redis 能力的总内存硬限。回调不得保留输入，也不得派生脱离调用责任的任务。

## 停机与恢复

接管时每次最多收编 `BatchSize` 个历史 PEL ID，余下积压留在 Redis。当前页处理和确认结束后继续扫描；即使本页记录已由其它操作确认或删除，也须继续恢复。只有完整扫描明确没有历史记录，才允许读取 `>` 新消息。孤立消息扫描同样限制每页本地责任，发现历史页后进入恢复屏障；协议或网络错误不作为空 PEL 的证据。

历史页受同一来源预算约束，余下积压继续留在 Redis；该边界不替代驱动输入上限和业务持久去重。

`Shutdown(ctx)` 关闭新的消费批次准入，持续等待后台、历史 worker、恢复任务、分区锁释放确认和本节点心跳清理。超时后可再次调用；只有全部消费责任收敛才返回 nil。Redis 不可用或业务永久不返回时，等待也可能持续，宿主不能先关闭客户端。

直接 Publish 和管理调用的在途责任由调用方等待，不自动纳入消费排干。自动裁剪使用的普通选举锁在释放未知时仍依赖 TTL。

毒消息默认隔离，Resume/Drop/DLQ 必须通过当前 owner 与持久操作协议。缺少证据不能作为删除消息或确认业务成功的理由。持有列表为空不证明历史 worker、确认或释放责任已结束。

[Redis 入口](../README.md) · [运维](../../docs/operations.md)
