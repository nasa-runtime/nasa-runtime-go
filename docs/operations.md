# 应用运维指南

## 观察当前事实

| 入口 | 应如何解释 |
| --- | --- |
| `Application.Snapshot()` | Ready/Closed/Pending/Err 描述生命周期；不等于全部外部健康 |
| `Runner.Snapshot()` | Pending 包括排队和执行，Running 是实际正文；Completed 包含失败 |
| `Scheduler.Snapshot()` | Accepted/Rejected/Active/Completed/Failed 为本 owner 内存计数 |
| `Budget.Snapshot()` | InUse 是尚未归还的实际容量，取消等待不归零 |
| `Source.InFlight()` | 包含事务、连接收尾和提交后通知 |
| `GroupedCache.Stats()` | 回填成功与失败/未知，不代表命中率或服务端未写入 |
| `ManagedGroupedCache.Snapshot()` | InFlight 为实际执行，Waiters 为读取等待；Closed 不等于 Wait 已完成 |
| `LocalCache.Snapshot()` | Active 计调用，Loading 计实际回源；Refresh 计数区分受理、完成与容量拒绝；UsedCostBytes 是策略成本 |
| `InvalidationPublisher.Snapshot()` | Pending 包括真实发送，Failed 可能已发布，Expired 表示发送前过期；Confirmed 不是远端失效回执 |
| `InvalidationSubscriber.Snapshot()` | Subscribed 仅是有时效的连接证据；Pending 包括实际回调，DroppedFull/Invalid/HandlerFailed 表示本地未完成失效 |
| `GlobalBroadcastSnapshot()` | Preparing/Ready/Stopped/Drained 区分装配、当前订阅和真实排干；无实例不表示全局 L1 已关闭 |
| `CacheLayer.Snapshot()` | 区分实际执行、等待者、命中、回源与写入失败；写入失败不证明远端未改变 |
| `CacheRuntime.Snapshot()` | Local 与 L2 分开观察，只有整体 Drained 证明两层真实责任都已结束 |
| `GlobalCacheSnapshot()` | 槽位覆盖运行和排干；CloseCache 超时继续保留，不能用新 Init 覆盖旧工作 |
| `LocalCache.Snapshot().Writing/WriteKeys` | 观察尚未退出的本地写入及其身份数；删除只撤销回填权，实际正文退出才归零 |
| `ClaimedPartitions()` | 当前持有集合；空集合不能证明历史责任退出 |
| `RuntimeNode.Snapshot()` | RedisJob 的 `Ready`、`Paused`、在途调用及待核对状态供宿主接入健康和告警 |
| 长连接报告 | 入队/丢弃/集群发布状态，不等于远端业务 ACK |

Go 没有统一指标端点、追踪 exporter 或固定进程退出码协议。宿主将这些事实投影到自己的观测系统，使用稳定且有界的标签，不把租户、payload、token 或完整 key 放入指标。

## 常见处理

准入关闭时先看依赖准备或关键 owner 失败；不绕过 Gate 强行接流。容量饱和时看真实未退出工作和下游时延，不通过增加等待 goroutine 掩盖过载。调度 Rejected 表示本次未受理，不是已经执行后失败。

COMMIT Unknown 保留业务身份，查证实际持久事实；不直接重复付款、退款或执行相反动作。回滚失败保留原业务原因和回滚结果，避免把“未调用 Commit”写成“回滚成功”。

分区 ACK 未知会继续占批次容量并只重试确认。失权或崩溃后的重复仍可能出现，业务须去重。分区锁释放等待未完成时保持 Redis 连接可用；普通锁释放未知仍可能依赖 TTL。

缓存写失败不覆盖 loader 的成功结果；观测后端 ACL、字段过期能力和回源压力。广播断连意味着可能漏失效，不以启动时订阅成功证明当前仍健康。

## RedisJob 节点

- 节点未就绪时，先查布局及运行参数标记，再查批量命令探测、主节点角色、Lua 策略、订阅 ACK 和首次心跳。将 `Snapshot().Ready` 接入业务就绪。`Paused` 表示正在等待恢复，独立来源故障通过 `Run` 交付监督。
- `ErrSourceBusy` 从持久变更的连接池前置等待返回时，后续扫描可接续。旧提示先到期只结束本条提示，持续出现的独立 socket 错误应观察连接池等待、实际读写期限和节点维护状态。 [提示期限与写入结果](../nadis/job/README.md#提示期限与写入结果)
- `Unsettled` 提示需要按原任务身份核对结果。结合 `AcceptPending`、`StartPending` 等对应入口和持久事实处理。`HeartbeatPending` 和 `CleanupPending` 分别跟踪心跳、订阅和注销层面的责任。正常停机先 `StopAdmission`，再等 `Run` 和 `Wait`，保持 Redis 客户端直至所有借用调用退出。 [运行观测](../nadis/job/README.md#运行观测)

## 停机与恢复

先停止新请求/触发，再等待实际任务、通知、确认、释放和连接借用。napp Pending 保留未结束组件，关闭失败后可再次 Shutdown；历史 Err 不被后续成功擦除。

等待期限耗尽时记录具体未结束责任，保持其依赖，按宿主策略再次等待或结束进程。不要在业务回调中同步等待包含自己的 owner 关闭。恢复以稳定身份和持久协议为依据，不通过清空 Redis 账本、重置编号或变更事件 ID 消除未知。

## 配置与诊断信息

当前没有统一配置热刷新，运行中的配置修改需宿主显式协调。诊断输出只包含必要分类；底层错误、panic、SQL 与路径可能带敏感内容，应在展示前脱敏。

[部署](deployment.md) · [组件边界](managed-capabilities.md)
