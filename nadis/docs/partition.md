# Redis 分区消费

`nasa/nadis/partition` 使用 Redis Stream 消费组、分区锁、PEL 与隔离状态组织接管和消费。一个 `PollCoordinator` 对应一个逻辑消费组。

## 装配与公开入口

宿主传入 Redis client、`PartitionCfg`、组名及 handler 表，调用 `New` 后以有期限 context 执行 `Start`。配置关闭、空组、零分区或不支持的 profile 在启动前拒绝。

当前 `New` 的 handler 表键 `handlerKey` 尚未导出，包外没有完整的类型化消费注册构造器；不能据此提供可直接复制的应用消费者装配示例。公开发布/管理方法不消除这一接入限制。源码接口见 [runtime.go](../partition/runtime.go)。

## 执行与确认架构

```text
独立 holder 抢占 → 当前任期 worker → 读取批次 → 按 topic/event 分桶
                                            → handler 真实退出
                                            → 成功 ID 的 ACK 持续确认
                                            → 失败 ID 的精确重投
```

Handler 返回本桶失败 ID；成功部分只执行 ACK 确认，确认未知不再重跑业务，也不增加业务投递次数。ACK 列表保存在内存；崩溃或失权后仍可能重投，需要业务 Inbox、幂等键或下游 fence。

按 topic/event 分桶会把 A/B/A 合成 A/A、B，不能承诺原始记录的逐条交错顺序。`HandlerTimeoutMs` 取消 context，实际正文及 defer 未退出前仍占批次容量；panic、Goexit 和非法失败 ID 均使本桶失败。

## 配置与权威

| 配置 | 当前语义 |
| --- | --- |
| `Count`、`DefaultGroup`、`Groups` | 固定分区与逻辑组布局，不自动在线迁移 |
| `InflightMax` | 批次额度，不是来源级记录或字节总预算 |
| `BatchSize` | 单次读取数量，不能推导总正文内存上限 |
| `HandlerTimeoutMs` | 单桶协作期限 |
| `DrainTimeoutMs` | 每次停机等待上限，不是强杀期限 |
| `MinIdleMs`、`MaxRedeliver`、`Poison` | 接管空闲阈值、重投上限和隔离/丢弃/死信策略 |
| `AutoTrimRateMs`、`DataExpireMs` | 裁剪周期与保留窗；保留策略必须覆盖业务恢复需求 |

`ProfileRustV2` 在 ACK Lua 内核对 holder 和 fencing 任期。`ProfileJavaV1` 使用持锁复验与独立 XACK，不具有同一原子保护。协议名是实际 API，不能根据本地配置宣称另一端也遵守相同合同。

异步结果同时携带原始 holder 和批次代际，新任期不能接受旧结果。sweep 每页前复验票据，但这不是 XAUTOCLAIM 服务端原子 fencing。分区权威也不自动约束已经发出的 SQL 或 HTTP。

## 停机与恢复

`Shutdown(ctx)` 关闭新的消费批次准入，持续等待后台、历史 worker、恢复任务、分区锁释放确认和本节点心跳清理。超时后可再次调用；只有全部消费责任收敛才返回 nil。Redis 不可用或业务永久不返回时，等待也可能持续，宿主不能先关闭客户端。

直接 Publish 和管理调用的在途责任由调用方等待，不自动纳入消费排干。自动裁剪使用的普通选举锁在释放未知时仍依赖 TTL。

毒消息默认隔离，Resume/Drop/DLQ 必须通过当前 owner 与持久操作协议。缺少证据不能作为删除消息或确认业务成功的理由。持有列表为空不证明历史 worker、确认或释放责任已结束。

[Redis 入口](../README.md) · [运维](../../docs/operations.md)
