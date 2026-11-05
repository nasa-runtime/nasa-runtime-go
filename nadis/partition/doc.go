// Package partition 基于 Redis Stream 消费者组提供分区持有、串行批次处理、PEL 恢复和毒消息处置。
//
// PollCoordinator 管理一个消费组的分区状态、读取额度与后台协调任务。每个持有任期由一个
// worker 处理批次；回调按 topic/event 分桶，因此输入 A/B/A 会合并为 A/A、B，不能据此承诺
// 原始记录的逐条交错顺序。不同消费组需要各自的 PollCoordinator。
//
// HandlerTimeoutMs 是协作期限。超时或取消不会强杀 goroutine；已进入的 handler 及其 defer
// 真正退出前，批次额度不释放，同一 worker 不进入下一批。panic、Goexit、超时和非法返回 ID
// 使本次调用的整桶进入失败结果。回调不得派生脱离调用责任的副作用任务。
//
// 业务成功的 ID 保留在本任期的批次确认列表中。ACK 超时或失败只触发确认重试，不再次调用
// handler，也不增加业务投递次数；确认责任继续占用原批次额度。确认完成后，只有明确失败
// 的 ID 进入业务重投。确认列表驻内存，进程崩溃或失权后无法替代业务 Inbox 的持久去重。
//
// RustV2 的 ACK 在同一 Lua 中校验锁持有者与 fencing 任期，再更新 PEL；JavaV1 使用兼容的
// 持锁复验与 XACK，二者之间的竞态不能获得同样强度的保护。分区权威不撤销已经发出的 HTTP
// 或 SQL 写入，跨任期重投仍需稳定业务幂等键、Inbox 或下游可验证的 fence。
//
// 协调器每次抢锁使用独立 holder。LockGuard 的复制句柄共享撤销和释放流程；Unlock 等待
// 取消后，续租退出与条件释放继续执行，后续 Unlock 可以再次等待。只有实际取得远端释放
// 确认才返回 nil，调用方须在全部 guard 收尾后关闭宿主 Redis client。
//
// Shutdown 永久关闭新消费批次准入，并启动同一个持续排干流程。DrainTimeoutMs 与调用 context
// 只限制本次等待，超时返回错误后可以再次调用；已受理业务和成功 ACK 继续收尾。nil 表示消费
// 后台、历史 worker、恢复任务、分区 guard 与本节点心跳清理已完成。运行时关闭后不可重启。
// 发布和直接管理调用由各自调用方负责等待，Shutdown 不关闭借用的 Redis client。自动裁剪的
// 普通选举锁在释放结果未知时仍以租约到期解除远端占用，不能据此声称其远端锁已确认释放。
//
// 毒消息可进入隔离状态，管理转换使用 owner 凭据。PEL 和持久操作意图用于接管恢复；
// 错误或缺失证据不应被解释为业务成功或可丢弃消息。
package partition
