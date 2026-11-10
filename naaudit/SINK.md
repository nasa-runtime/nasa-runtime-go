# 同步 Outbox 审计写入端

`OutboxAuditSink` 把不可变审计事实映射一次，并同步调用固定 `OutboxWriter.Append` 一次。
它保留原写入端的接纳、存储和投递边界；nil 只表示该 writer 已按自身合同接纳，不自动表示
数据库提交、业务成功或下游投递完成。

## 接入

```go
sink, err := naaudit.NewOutboxAuditSink(ctx, naaudit.OutboxAuditSinkConfig{
    Writer: writer,
    MaxOperations: 32,
})
if err != nil {
    return err
}
return sink.Record(ctx, event)
```

writer 必须非空且保留同步返回和真实收尾语义，MaxOperations 为 1 至 1024。构造冻结该能力，
不创建后台任务、数据库事务或替代 writer；受理过程不依据运行时名称重新绑定其它资源。

事件由 NewAuditEvent 建立，Record 拒绝空事件和零值。映射仍使用 Audit 聚合、actor 聚合标识、
action 事件类型、完整审计 JSON、新 UUID、system 租户及空 traceparent。Context 的 tenant
不被提升为写入权限，业务审计材料不进入普通日志。

需要业务写与审计共同提交时，使用遵守 TransactionalAuditSink 的同源实现及宿主最外层事务
边界。通用同步写入端不取得 SQL 作用域控制权，调用方须传播其错误，不能忽略写入失败后把
业务事务当作完整成功。

## 额度与原预算

所有值副本共享真实操作额度，满额立即 ErrCapacity，没有内部等待队列。额度在随机身份生成
之前预留，覆盖映射、原 writer、其 defer 和最终日志的全部实际责任。取消不会提前释放额度，
InFlight 在这些责任尚未退出时保留计数。

writer 收到原 context，任务标识、取消及截止保持原样，不逐步续期。如果身份生成期间耗尽
原预算，后续 Append 不开始。已经开始的 writer 必须真实返回后才结束 Record；writer 明确
返回 nil 后发生的取消保留其接纳事实，不把已接纳事件改称未执行。

writer 的错误、panic、Goexit 或日志异常都不触发自动重试。普通错误保留在安全的
AuditWriteError 中，显式 Unwrap 供宿主核对；记录端不遍历任意错误链、读取错误正文或猜测
提交阶段。panic 与 Goexit 保留原异常退出语义，真实 defer 及最终观察仍承担到退出为止。

每次 Record 都会生成新事件身份。若 writer 失败时可能已经接纳，重复 Record 可能形成另一条
审计事件；需要固定身份重投时，显式调用 IntoOutboxEvent 一次，并保留返回的 EventID 和正文
交给可核验的具体 writer，而不是重新构造同一业务事实的投递身份。

## 生命周期与观测

本记录端只借用 writer，不取得其关闭权。宿主先停止输入，等待全部真实 Record 调用退出，再
排干和关闭实际 writer。记录端 InFlight 为零只证明本层调用结束，底层 Outbox 队列、数据库
事务或下游确认可能仍有各自责任。

日志通过 nalog.For("naaudit")。准备和明确接纳、恢复为 INFO，操作容量拒绝为 WARN，开始
追加前的已知取消为 INFO，未确认写入为 ERROR。运行期固定三类门禁保留抑制数及恢复，
准备另有固定配置与取消门禁，不按 actor、resource 或其它任意键建立状态。输出在控制锁外，
不包含审计正文、主体、资源、writer 材料或任意错误文本。

日志使用原 context 的显式业务任务标识；有效标识显示任务栏，未设置、空值或 `unnamed`
省略整栏。日志写入阻塞时继续保留真实操作额度，不能把已经完成的 Append 自动再执行一次。
