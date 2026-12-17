# napart

提供本地分区串行执行、有界受理和可等待的任务终态。导入 `nasa/napart`。需要明确容量和停机语义时使用 `Runner`。

## 运行架构

```text
TrySubmit → 共享 Gate → 总容量 → 本地固定分区队列 → worker → Outcome
                                    排队与执行均持有许可       → 归还许可
```

`NewRunner(RunnerConfig)` 创建固定 worker。`Partitions` 为 1..65536，`Capacity` 为 1..1048576；`Admission` 可绑定 `app.Gate()`。没有配置加载器，宿主在创建前投影自己的配置。

## 提交与结果

`TrySubmit(ctx, key, task)` 成功返回 `Submission`，表示已受理，不表示正文成功或远端已提交。满载、关闭或输入非法直接拒绝，不积累等待提交的内部队列。

同分区按成功受理顺序串行，不同 key 可能路由到同一个分区；并发调用的进入先后不是顺序合同。本地 hash 不作为跨进程持久消息协议。

`Submission.Wait(ctx)` 的 error 表示等待失败，`Outcome.Err` 表示正文结果。等待取消不移除任务、不释放额度。排队时取消的任务在出队时得到未执行终态。panic 成为 `PanicError`；worker 非正常退出会关闭准入并结束无人执行的队列责任。

## 生命周期与观测

`StopAdmission()` 停止新任务，`Wait(ctx)` 等待真实责任退出；`Shutdown(ctx)` 组合两者，超时后可再次等待。已受理任务仍使用原 context，停止接收不会强杀正文。

`Snapshot()` 暴露 OwnerID、Accepting、Capacity、Pending、Running、Accepted、Completed、Failed。Pending 包含排队与执行；Completed 包含失败终态。指标是当前 owner 的内存累计值。

Runner 通过 `nalog.For("napart")` 记录启动、关闭准入与真实排干的 INFO，容量拒绝及等待耗尽的 WARN，以及正文失败、panic、worker 异常退出的 ERROR。任务主动取消记为 INFO，期限耗尽记为 WARN。容量拒绝按固定类别限频，再次受理记录恢复与被抑制次数；每个失败任务的独立终态仍保留事件。

事件包含 `runtime=runner`、`owner_id` 和 `operation`；任务终态另有 `task_id`、`partition`、`started` 与有限 `reason`。`Submission.ID()` 配合 `Snapshot().OwnerID` 可关联这些事件，身份仅在当前进程内有效。不自动输出路由 key、原始错误或 panic 正文。保护态先于日志生效，日志不持准入锁；生命周期的 `state_sequence` 表示启动、停止准入、实际结束的逻辑顺序，并发输出可能先后不同。同步控制台可能延长调用返回，真实排干也等待 worker 的终态日志返回。

## 能力边界

普通 Runner 不在分区间分担任务。全部模式都不提供持久任务、跨进程唯一执行和动态改变分区数。周期触发由外部 [Scheduler](../nasched/README.md) 负责。业务回调不能派生无人接管的 goroutine 并把本次返回当作全部副作用完成。

旧 `Executor` 保留固定分区接口，每分区缓冲 64 个任务。`Submit` 没有受理回执，队列满时可能阻塞，channel 外的提交者没有总容量限制；分区健康检查与发送之间也可能失去 worker。新应用应显式选择入口。

`Executor.Shutdown(ctx)` 先停止准入，最多等待提交者两秒，再通知 worker 排空当前可见队列；`ctx` 与 `WithStopTimeout` 仅控制此后的 worker 等待。重复 Shutdown 直接返回，等待超时不强制终止正文或提交者。分区已失效或提交者超过等待期限时，不能保证所有发送的任务均被执行。

Executor 同样通过 `nalog.For("napart")` 输出事件，以 `runtime=executor`、进程内 `owner_id`、`operation` 关联。启动、等待配置、关闭准入与 worker 实际退出为 INFO；关闭或失效分区拒绝按两个固定类别限频，等待耗尽为 WARN；任务 panic、worker 异常退出和提交者未按期退出为 ERROR，不输出 key 或 panic 正文。`workers_complete` 只证明 worker 已退出，包含失效分区、尚存提交者和抑制计数，不能推导队列全部成功或滞留提交者已结束。保护状态先于日志变化，生命周期 `state_sequence` 表示逻辑顺序；同步输出也可能延长调用返回。

[完整运行示例](../docs/quickstart.md) · [受管资源](../napp/README.md)

## 命名执行域

使用 `NewRunnerRegistry(0)` 建立独立注册表，默认最多 64 个名字，可显式设为 1 至 4096。名称按 UTF-8 原文区分，限 128 字节，拒绝控制字符和首尾空白。`GetOrCreate(name, config)` 登记并冻结配置，同名配置冲突时拒绝，准入对象必须可比较。名称在注册表存活期内占用名额。

`NamedRunner.Start()` 返回固定代次的 `RunnerHandle`，业务可提交并读取 `Report()`。健康执行要求快照仍接收任务，代次和 OwnerID 对应预期实例。`Stop(ctx)` 关闭准入并排干。`ForceStop(ctx)` 还会跳过排队业务并通知在途任务取消，无法强行中断忽略取消的正文。超时可重复等待，只有真实退出后才可重启，旧句柄永不转投新代次。`StopAll(ctx)` 先关闭全部域再按名称共用期限收集报告。

## 类型化任务

在同一注册表用 `GetOrCreateTyped(name, config, limits)` 启用类型调度，再用 `Start()` 获取提交句柄。`TypedLimits` 的 QueuePerType、MaxTypeStates、EvidenceCapacity 都取 1 至 1048576，方向数上限至少为分区数。每代按原始分区和 TaskType 冻结顺序，已登记方向即使空闲也占用名额。最大 uint32 留给普通 TrySubmit。

`TrySubmitTyped(ctx, key, spec, task)` 立即争取许可。`SubmitTyped(ctx, RouteKey(key), spec, task)` 可以等待容量。Strict 在同一方向按入队顺序串行，Relaxed 允许并行和重排。就绪方向由所有 worker 轮流领取，严格方向在前一正文退出前不重新开放。工作协程数受 Partitions 限制。

`SubmitAfter(ctx, RouteKey(key), spec, delay, task)` 在正延迟期间只持有全局额度，到期再争取类型队列，满载、定义冲突或摘流通过票据返回失败。`Submission.Cancel()` 仅在领取前可取得一次撤销权，已经开始的正文由业务上下文或显式强制停机通知取消。等待超时不会取消任务。`TypedSnapshot()` 可查看方向、排队与延迟数量、跨分区分担次数、拒绝量及最近的失败记录和覆盖数。
