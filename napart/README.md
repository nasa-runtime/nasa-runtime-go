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

`Snapshot()` 暴露 Accepting、Capacity、Pending、Running、Accepted、Completed、Failed。Pending 包含排队与执行；Completed 包含失败终态。指标是当前 owner 的内存累计值。

## 能力边界

不提供持久任务、任务窃取、跨进程唯一执行、任务类型目录和动态分区迁移。延迟与周期触发由外部 [Scheduler](../nasched/README.md) 负责。业务回调不能派生无人接管的 goroutine 并把本次返回当作全部副作用完成。

旧 `Executor` 保留固定分区接口，没有 Runner 的受理凭据与同等关闭合同。新应用应显式选择入口。

[完整运行示例](../docs/quickstart.md) · [受管资源](../napp/README.md)
