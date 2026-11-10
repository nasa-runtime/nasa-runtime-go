# 独立聚合根轮转

`PostgreSQLDispatcher.DispatchNextAggregate` 每轮至多尝试一个聚合根的最早待确认事件，按
`(aggregate_type, aggregate_id)` 的 C 字节顺序寻找后继，到末尾回绕。同根头事件失败、被锁或超出
正文预算时保留原行，下一轮可服务其它根；同根后继不能越过这个头事件。普通 global 批次仍按 id
升序保序，宿主须明确选择自己的调度策略。

```go
cursor := &naoutbox_pgsql.AggregateCursor{}
result, err := dispatcher.DispatchNextAggregate(ctx, publisher, cursor)
```

使用已经准备的 global dispatcher。正文上限沿用构造时的 `MaxPayloadBytes`，范围 0 至 1 MiB，
0 仅允许空正文；逻辑事件还受 `MaxBatchBytes` 约束。`MaxBatch` 不改变本入口每轮至多一个事件的合同。
正文超限先在 SQL 侧置 NULL，不把超限正文传到客户端；身份与正文分两次有界读取，不缓存聚合根集合。

`Schema` 已包含聚合根索引；已有表可显式执行 `AggregateDispatchIndexSchema`。每轮在原 owner
行锁内核对 `public.outbox_aggregate_dispatchable_idx` 是有效、就绪、存活的非唯一 BTREE，键序为
`aggregate_type, aggregate_id, id`，默认运算类、排序和列 collation 一致，谓词精确限定
`NOT dispatched AND NOT dead`。缺失或漂移拒绝，不隐式创建索引或退化为无界排序。

本入口与 global 批次竞争同一 `dispatch-global/global` owner，并共享实例的执行额度；拒绝 lane
模式和任何已有 SQL 作用域 context。独立游标不能代替数据库 fencing。候选身份和正文事务分别
锁定复验原 owner，头行使用 NOWAIT；只有目标头 SELECT 的原生 `55P03` 且实际回滚、驱动清理
均确认，才返回 `ErrAggregateHeadLocked` 的 Transient 报告。其它 SQL 或回滚失败保留后端错误。

身份和正文读取均明确完成后才推进游标，再续租并同步发布。成功发布按原事件、原 owner 与 token
精确确认，受限租户额度释放与事件派发事实同事务提交。`Report.Published` 记录下游明确接纳，
`Acknowledged` 只在本地 COMMIT 确认后为 1。COMMIT 未知不等于未执行，不自动重新发布或重执控制事务。
失败不累计死信预算；`ErrAggregateBudget` 也为 Transient 暂缓，原行保持待投。

`AggregateCursor` 零值可用，首次使用后不得复制。首次接管即绑定来源代际，切换来源须先 `Reset()`；
它只保存两个有界身份，不保留正文、租约或控制权。相同游标不能并发用于多个 dispatcher；执行及
最终日志尚未实际退出时，重置或另一使用者得到 `ErrDispatchBusy`。游标只在候选明确提交，或头锁
明确回滚后推进；这些阶段提交未知时保留原位置。发布、确认或释放阶段失败可能已推进本地位置，
剩余事件会在后续回绕时重新被发现。重启从头开始合法，下游仍须按 event_id 幂等。

单轮期限从入口收紧至最多 30 秒，与宿主更早期限共同生效。控制事务的 statement_timeout 至多 2 秒、
lock_timeout 至多 250 毫秒，保留宿主已有更严格值，配置仅在本事务生效。发布仍受最多 25 秒的
子期限约束。取消后继续等待实际同步发布、defer、SQL、驱动收尾及日志，不把超时当作已经退出。
网络发布不占用 SQL 事务；此时 Source.InFlight 可以为 0，而 dispatcher.InFlight 为 1。宿主须以
完整任务或资源借用监督整轮，Source.Close 不能代替发布任务排干。

只有正常轮次的全部控制结果明确后才按原 token 提前释放。中途取消、失权、未知提交或异常退出
保留租约到期门禁。未取得 owner 返回 `Claimed=false`；空集合返回空报告，不改变游标。宿主须对
空轮次和暂缓施加有界退避，维护数据库索引与空间，并为所有副本统一 global 或 lane 模式。

该接口提供根之间的轮转机会，不保证副本间公平、并行执行、跨根全局顺序或下游恰好一次副作用。
同根生产者必须串行提交；自增 id 不代表并发事务的提交顺序，也不能靠轮转恢复迟到提交顺序。
事件身份、归因和正文不可在运行期间原地改写，宿主迁移和触发器须遵守共享表合同。

日志借用 `nalog.For("naoutbox-pgsql")`，确认完成 INFO，头锁、容量或本地忙 WARN，未知与失权 ERROR，
固定六类门禁保留抑制数与恢复事件。日志不输出游标、聚合根、事件身份、租户、正文、SQL或原错误材料。
