# naaudit-pgsql

把关键结构化审计 Outbox 与本地 PostgreSQL 业务写放进同一个原事务：提交时共同可见，回滚时共同
撤销。审计拒绝即使被调用方忽略，也撤销原事务的提交资格，避免业务成功却缺少审计事实。

导入 `nasa/naaudit-pgsql`，包名 `naaudit_pgsql`。适配器复用已经准备的
`naoutbox_pgsql.PostgreSQLOutbox`，不另建表、连接池、dispatcher 或全局日志所有者。

## 准备与记录

宿主先显式迁移固定 public 的 Outbox Schema，用原生 `github.com/lib/pq` 或 `github.com/jackc/pgx/v5/stdlib` 配置来源，再在独立
context 中准备 Outbox 与审计端。受管应用的来源可使用保留原事务语义的 SQLTransactionBinding。

```go
audit, err := naaudit_pgsql.NewPostgreSQLOutboxAuditSink(ctx, naaudit_pgsql.Config{
    Outbox: outbox,
    MaxOperations: 32,
})
if err != nil {
    return err
}
event, err := naaudit.NewAuditEvent(naaudit.AuditEventConfig{
    Actor: "operator:42",
    Action: "user.role.grant",
    Resource: "user:7",
    Outcome: naaudit.Success,
    OccurredAtMillis: occurredAtMillis,
})
if err != nil {
    return err
}
err = source.Run(ctx, func(txCtx context.Context) error {
    if err := applyBusinessChange(txCtx); err != nil {
        return err
    }
    return audit.RecordTransactional(txCtx, event)
})
if err != nil {
    return err
}
return acknowledgeInput(ctx)
```

业务 DAO、Outbox 与审计端必须使用同一个固定 Source。构造拷贝原 Outbox 句柄并冻结原生来源
身份，后续不按同名资源重新绑定。SourceIdentity 提供这一只读描述，不能据此代替活跃事务
检查。已有 SQL 作用域中的准备拒绝并锁存失败。

RecordTransactional 在生成消息身份前通过原 Outbox.RequireTransaction 核对同源活跃事务；
缺失事务明确失败，不回退 autocommit，同名不同代际或跨来源也拒绝。随后只映射一次、调用
原 AppendTransactional 一次，原 Outbox 再次核对事务、冻结路由、正文预算、配额和必要的
提交后通知登记。

nil 只证明本事务内追加及通知登记完成，外层仍须提交。业务错误、被忽略的审计拒绝、原生
SQL 失败或异常退出会阻止不完整提交。映射期间的异常即使在外层业务回调内被恢复，也使
原事务 rollback-only。只有最外层 Source.Run 明确提交确认后，宿主才可按业务合同确认输入。

## 事件、租户与路由

事件沿用[审计核心](../naaudit/README.md)：完整不可变 JSON、Audit 聚合、actor 聚合标识、
action 事件类型、独立 UUID 与空 traceparent。主体验证、动作权限、事实核实和脱敏由业务
入口负责，适配器不从提交状态自动改写业务声明的 Success 或 Failure。

默认 Outbox 归因为 system，审计 Context 的 tenant 只属于事实。宿主已经认证租户时，可用
RecordTransactionalWithContext 显式传入 `naoutbox_core.OutboxWriteContext`；零值拒绝，
正文不能替代该受信归因。路由使用原 Outbox 中 Audit 聚合的冻结通道声明，租户配额及记账
也沿用原配置，不绕过限制或隐式开通通道。

每次记录生成新的事件身份，同一事实重复记录会产生不同 Outbox 事件。适配器不提供业务
语义去重。提交回包丢失时，服务端可能已经同时保存业务和审计；原 Source 保留 CommitUnknown
证据，适配器不自动重试、确认输入或丢弃原责任。来源重投去重可组合同事务 Inbox，下游仍
按 Outbox EventID 幂等处理。

PostgreSQL 的 COMMIT 也可能被延迟约束明确拒绝。即使事务内记录曾返回 nil，仍以原
Source 的 CommitRejected 证明本轮没有提交业务与审计；网络或驱动未确认时保持
CommitUnknown，不能把没有提交成功回包等同于已经回滚。


## 容量、退出与观测

MaxOperations 为 1 至 1024。审计端值副本共享真实额度，原 Outbox 另有自身容量。满额立即
ErrCapacity，没有内部等待队列；非法事件、零租户、容量、来源、取消或写入拒绝都会使原
SQL 作用域失败，不能通过忽略错误继续提交业务。

额度覆盖映射、原数据库动作、defer 与最终日志的实际退出。原 context 不逐步续期，身份
生成期间取消后不开始 INSERT。取消、错误、panic、Goexit 或日志异常都不自动重执 SQL。
AuditWriteError 默认摘要安全，显式 Unwrap 保留原 naoutbox、natx 和驱动证据供宿主核对，
不读取任意错误文本猜测事务结果。

InFlight 为零只表示本层追加已经返回，外层业务、COMMIT、驱动清理及提交后通知仍由原
Source 负责。等待关闭超时不代表这些责任已经结束；宿主先停止输入并等待全部真实根事务
退出，再关闭来源与借入池。审计端不取得这些资源的关闭权。

日志借用 nalog.For("naaudit-pgsql")，准备与事务内追加完成、恢复 INFO，审计容量 WARN，
追加前已知取消 INFO，未确认追加 ERROR。固定三类运行门禁及两类准备门禁保留抑制数，
输出不持控制锁，不写主体、资源、JSON、SQL、连接或原错误材料。原 context 中有效业务
任务标识进入日志栏，未设置、空或 `unnamed` 省略整栏；事务内完成日志不表示外层提交。
