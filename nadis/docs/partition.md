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
| `InflightMax` | 批次额度，不是来源级记录或字节总预算 |
| `BatchSize` | 每个分区的新消息读取和 PEL 恢复批次数量上限，不能推导总正文内存上限 |
| `HandlerTimeoutMs` | 单桶协作期限 |
| `DrainTimeoutMs` | 每次停机等待上限，不是强杀期限 |
| `MinIdleMs`、`MaxRedeliver`、`Poison` | 接管空闲阈值、重投上限和隔离/丢弃/死信策略 |
| `AutoTrimRateMs`、`DataExpireMs` | 裁剪周期与保留窗；保留策略必须覆盖业务恢复需求 |

`ProfileRustV2` 在 ACK Lua 内核对 holder 和 fencing 任期。`ProfileJavaV1` 使用持锁复验与独立 XACK，不具有同一原子保护。协议名是实际 API，不能根据本地配置宣称另一端也遵守相同合同。

异步结果同时携带原始 holder 和批次代际，新任期不能接受旧结果。sweep 每页前复验票据，但这不是 XAUTOCLAIM 服务端原子 fencing。分区权威也不自动约束已经发出的 SQL 或 HTTP。

## 停机与恢复

接管时每次最多收编 `BatchSize` 个历史 PEL ID，余下积压留在 Redis。当前页处理和确认结束后继续扫描；即使本页记录已由其它操作确认或删除，也须继续恢复。只有完整扫描明确没有历史记录，才允许读取 `>` 新消息。孤立消息扫描同样限制每页本地责任，发现历史页后进入恢复屏障；协议或网络错误不作为空 PEL 的证据。

该上限限制每批记录数，不是全来源的内存硬限：不同分区和 coordinator 可并行持有批次，正文大小及 Redis 驱动解码分配仍需单独治理。当前没有跨 coordinator 共享的记录、正文字节或确认总预算。

`Shutdown(ctx)` 关闭新的消费批次准入，持续等待后台、历史 worker、恢复任务、分区锁释放确认和本节点心跳清理。超时后可再次调用；只有全部消费责任收敛才返回 nil。Redis 不可用或业务永久不返回时，等待也可能持续，宿主不能先关闭客户端。

直接 Publish 和管理调用的在途责任由调用方等待，不自动纳入消费排干。自动裁剪使用的普通选举锁在释放未知时仍依赖 TTL。

毒消息默认隔离，Resume/Drop/DLQ 必须通过当前 owner 与持久操作协议。缺少证据不能作为删除消息或确认业务成功的理由。持有列表为空不证明历史 worker、确认或释放责任已结束。

[Redis 入口](../README.md) · [运维](../../docs/operations.md)
