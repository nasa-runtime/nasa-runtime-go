# nabudget

为同步或异步业务提供固定执行容量与不可延长的请求期限。导入 `nasa/nabudget`；无外部连接，也不自动读取配置文件。

## 运行架构

容量许可绑定真实工作，请求预算绑定调用链时间。调用者不再等待时，正在执行的工作仍占容量；重试、退避和正文读取继续消耗同一个总期限。

## 初始化与使用

`New(capacity)` 接受正的总容量。`TryAcquire(amount)` 原子申请正数量许可，满载立即返回 `ErrFull`，没有内部等待队列。`Permit.Release()` 在真实工作结束后调用；复制 Permit 共享一次释放责任。

`NewRequest(parent, total)` 创建总 deadline，取父 deadline 与指定正时长的较早者。`Context()` 传给驱动、网络和等待操作；`Child(maximum)` 只能缩短期限，取消子预算不取消父预算。`OperationTimeout(maximum)` 给出一次操作最多还能使用的时间，不能据此重新创建更长的总预算。

```go
budget, err := nabudget.NewRequest(ctx, 3*time.Second)
if err != nil {
    return err
}
defer budget.Cancel()
requestCtx := budget.Context()
```

## 关闭与观测

容量 `Close()` 停止新申请，`Wait(ctx)` 等待全部许可释放；等待被取消后可再次等待。`Snapshot().InUse` 表示未归还的许可数量，不是等待者数量。请求预算通过 `Remaining()`、`Deadline()` 和 `Check()` 观察。

## 配置与边界

容量使用业务计量单位；一个许可不自动等于一个字节。需要同时限制条数与字节时，宿主必须分别建模。context 取消是协作信号，不能强行终止不响应取消的函数或驱动。没有持久队列、跨进程配额和自动重试。

[应用装配](../napp/README.md) · [架构](../docs/architecture.md)
