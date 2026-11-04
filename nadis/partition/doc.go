// Package partition 实现分布式分区消费 PollCoordinator（对照 Rust nedis/src/partition）。
//
// 这是 nedis 里最复杂的子系统：对标 Java TimingWheel 的分布式分区消费，基于 Redis
// Stream + 消费者组。PollCoordinator 负责拉取（XREADGROUP）、处理（注入的回调）、
// ACK/XDEL，并在节点间通过分布式锁 + fencing token 保证「每分区单 owner」。
//
// 架构总览（与 Rust 逐层对齐，命名贴 Go）：
//
//   - PollCoordinator —— 单分区组的运行时（对照 Rust GroupRuntime）：一个调度协程
//     （coordinator goroutine）维护各分区 ClaimSlot 的状态机（Ready / Recovering /
//     InFlight / Backoff / RetryBackoff / Parked），并起后台协程做心跳/再平衡、
//     orphan sweep、管理命令 control、wake 订阅。每分区一个串行 worker goroutine
//     （mailbox 容量 1，保证同分区同时最多一个在途批次）。
//   - PartitionCfg —— 配置（含 Groups 隔离组：高频/低频隔离消费）。
//   - 多 group 隔离 —— 默认组 + 若干隔离组，各自独立 PollCoordinator；topic 路由到
//     所属组。关键坑：fencing 的全局 bootstrap marker 是 namespace 级，但每个组有自己
//     的 per-tag fence（{prefix}:fence）。新隔离组首次启动时全局 marker 可能已 Ready，
//     必须用既有 round/nonce **seed** 本组的 tag（seedTag）——否则本组 fence 永远不
//     Ready，acquire/ACK 全被拒。详见 fencing.go 的 Bootstrap / seedTag。
//   - disposition —— 毒消息处置状态机（Park / Resume / Drop / Dlq / ForceRepublish），
//     owner-fenced CAS 保证只有当前 owner 能推进；OwnershipChanged 留 PEL 交新 owner、
//     OperationConflict 在 producer 窗口内留 PEL，绝不 Rejected+ACK 永久丢弃。
//   - fencing —— V2 FencingStamp：单调 + 定宽零填充使字典序 == 数值序的 fencing token；
//     bootstrap 三态（Initializing → Activating → Ready）+ per-partition counter stamp +
//     原子 fenced ACK Lua（堵住「检查与 ACK 之间」的失锁窗口）。
//   - retryop —— ExactTargetRetry 的 retry-op marker（CAS 五规则，意图先落盘、重放幂等
//     不调低 delivery count）。
//   - command —— 管理命令 outbox + per-operation result key（跨节点路由：任意节点提交，
//     owner 执行，at-least-once + result 去重）。
//
// 【Rust → Go 并发原语映射】（无 Drop / 无强杀 goroutine，全部显式释放 + context 取消）：
//
//	tokio mpsc::channel        → 带缓冲的 chan
//	tokio oneshot              → 容量 1 的 chan（一次性信号）
//	tokio Semaphore            → golang.org/x/sync/semaphore.Weighted
//	tokio CancellationToken    → context.Context + context.CancelFunc
//	JoinHandle / abort         → goroutine + sync.WaitGroup；「abort」改为 context 取消 +
//	                             超时不等（goroutine 自行在下个 ctx 检查点退出），租约（lease）
//	                             + 周期再平衡兜底回收，不强杀 goroutine。
//	std::panic::catch_unwind   → defer recover()（worker 批处理外层兜底）。
//	Drop（RAII 释锁/归还 permit）→ 显式 unlock() / sem.Release()，配 defer 保证路径覆盖。
//
// 所有 Lua 脚本均逐字节照搬 Rust 为 Go 字符串常量（见各文件的 *LUA 常量），用
// client.Eval 执行——跨语言互通的硬约束，绝不改动脚本文本。
//
// 错误：父包 nedis 的 newErr/wrapRedis 未导出，本子包自定义本地 perr / 哨兵错误
// （见 errors.go），语义对齐 Rust（NotHolder / StaleStamp / OwnershipChanged /
// OperationConflict 等）。
package partition
