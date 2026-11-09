# nabudget

为同步或异步业务提供固定执行容量与不可延长的请求期限。导入 `nasa/nabudget`；无外部连接，也不自动读取配置文件。

## 运行架构

容量许可绑定真实工作，请求预算绑定调用链时间。调用者不再等待时，正在执行的工作仍占容量；重试、退避和正文读取继续消耗同一个总期限。

## 初始化与使用

`New(capacity)` 接受正的总容量。`TryAcquire(amount)` 原子申请正数量许可，满载立即返回 `ErrFull`，没有内部等待队列。`Permit.Release()` 在真实工作结束后调用；复制 Permit 共享一次释放责任。

独立预算通过 `nalog.For("nabudget")` 记录创建/撤准入/真实排干 INFO、固定申请拒绝和等待耗尽 WARN、配置错误 ERROR，以及后续有效申请/等待完成 INFO。三类申请故障和等待分别限频，不按业务 key 建历史表；Snapshot.OwnerID 关联进程内实例。日志不持预算锁，但同步输出仍会延长本次调用，调用方不能在宿主控制锁内使用带日志的操作。

组合 owner 如果已经完整负责这些事件，可以使用 `NewDelegated(capacity)`：容量、许可、关闭和等待语义相同，预算自身不执行日志 I/O。宿主必须在自己的临界区外记录拒绝、恢复、停止和真实排干；这种模式在构造时冻结。Runner 使用该入口，让容量裁决安全地嵌入共享准入锁，并由 Runner 事件承担观测。

`NewRequest(parent, total)`创建总deadline，total必须为正，超过`MaxRequestDuration = 365*24*time.Hour`时收敛到365天；再与父deadline取较早者。`Context()`传给驱动、网络和等待操作；`Child(maximum)`只能缩短期限，取消子预算不取消父预算。`OperationTimeout(maximum)`给出一次操作最多还能使用的时间，不能据此重新创建更长的总预算。构造诊断也消耗原期限，输出结束时已经失效的预算不会交付。

```go
budget, err := nabudget.NewRequest(ctx, 3*time.Second)
if err != nil {
    return err
}
defer budget.Cancel()
requestCtx := budget.Context()
```

## 关闭与观测

容量 `Close()` 先停止新申请再输出事件，`Wait(ctx)` 等待全部许可释放以及关闭/排干日志返回；等待被取消后可再次等待，已经真实结束时优先返回成功。nil 等待 context 返回 `ErrInvalid`。`Snapshot().InUse` 表示未归还的许可数量，`PendingEvents` 表示尚未返回的关闭或排干日志，不是等待者数量。并发 Permit 副本的 Release 等待同一次归还及其终态日志，不能提前释放其它工作。重复 Close 直接返回，仍须用 Wait 观察完成。

申请拒绝和每位等待者自己的日志由各次调用负责，不包含在 PendingEvents 中。未先 Close 时，Wait 成功只表示该时刻容量与生命周期输出均为零，不授予之后持续空闲的保证。生命周期事件使用 state_sequence 表达逻辑阶段，并发物理输出可能交错。请求预算通过 `Remaining()`、`Deadline()` 和 `Check()` 观察。

请求预算的值副本共享同一取消节点和显式取消标记。Cancel先取消本节点及子节点，再输出一次DEBUG；重复Cancel不等待另一调用仍在执行的日志。context保留首先发生的终止原因，到期后再Cancel不会把DeadlineExceeded改为Canceled。OwnerID和ParentID关联当前进程内预算及Child派生来源，根ParentID为0，身份不授予执行资格。常规创建及取消为DEBUG，固定三类拒绝来源分别以ERROR记录无效参数、INFO记录观察到的取消、WARN记录期限耗尽，并保留抑制数；后续有效构造只报告参数恢复，不使旧预算恢复有效。

nil及零值RequestBudget保持失权：Context返回已永久取消的context，Deadline为零、Remaining为0、OwnerID和ParentID为0；Check、正上限OperationTimeout和Child返回ErrInvalid，Cancel为空操作。Context、Deadline和身份读取不执行日志；Check、Remaining及派生操作可能同步记录拒绝，宿主不要在控制锁中调用。构造日志panic或Goexit时取消尚未交付的计时器和父订阅，异常仍按Go语义传播。

## 配置与边界

容量使用业务计量单位；一个许可不自动等于一个字节。需要同时限制条数与字节时，宿主必须分别建模。context 取消是协作信号，不能强行终止不响应取消的函数或驱动。没有持久队列、跨进程配额和自动重试。

[应用装配](../napp/README.md) · [架构](../docs/architecture.md)
