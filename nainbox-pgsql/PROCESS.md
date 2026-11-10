# 提交确认后的消息处理

`Process[T]` 拥有一次独立根事务，统一完成 Inbox claim、首次业务与提交裁决。它只在原 Source.Run
明确确认提交并收束全部责任后交付 `InboxProcess[T]`，适用于需要确认输入的消费入口。

```go
result, err := nainbox_pgsql.Process(ctx, inbox, "order-projection", messageID,
    func(txCtx context.Context) (int64, error) {
        return applyBusinessChange(txCtx)
    },
)
if err != nil {
    return err
}
if result.CanAcknowledge() {
    return acknowledgeInput(ctx)
}
return nainbox_core.ErrInvalid
```

泛型参数通常由业务函数推导，返回值可以为类型零值；`Value()` 的第二项仅对 Applied 为 true，
Duplicate 不携带首次业务返回值。默认格式化不展开业务值。调用方必须同时要求 err 为 nil 与
CanAcknowledge 为 true；任何失败均交付未确认零结果，不能据回调曾经返回的业务值确认输入。

## 一个本地原子域

ctx 必须独立，不接受已有事务、Session 或 SessionTransaction context；拒绝会锁存原作用域错误，
即使业务忽略也不能提交部分意图。不能在外层事务中把 REQUIRED 的内层 nil 当作外层提交凭证。
需要手动组织同事务动作时使用 [Claim](README.md#接入原事务)，由调用方持有最外层提交责任。

首次标记写入后，handle 同步使用原来源的事务 context 完成本地业务 SQL；重复消息跳过 handle。
回调须同步等待全部派生工作退出，网络副作用仍需目标幂等键或同源 Outbox。回调 panic、Goexit 或
普通错误不使标记提前提交，原事务内核先排干已接流工作并执行实际回滚，再保留原异常或错误证据。

Process 与 Claim 及 store 值副本共享 MaxOperations，额度覆盖整个根事务、业务、提交后责任和
最终日志。满额立即 ErrCapacity；回调再进入同一 store 的 Claim 或 Process 仍须额外额度，
Process 递归进入已有 SQL 作用域会拒绝。Source 和应用资源所有者另有自己的容量与准入门禁。

Source 必须保留原 natx.Run/Conn 的同源、同步、单次动作与真实提交语义。若包装跳过或重复调用
事务动作，本入口拒绝交付已提交结果，业务函数最多调用一次；该保护不替代来源本身的正确实现。
不重试 SQL、COMMIT 或业务闭包，也不通过其它池补齐缺失证据。

## 失败阶段与持续重投

错误使用核心 InboxStoreError 的安全摘要，显式 errors.Is/As/Unwrap 保留原事务与业务证据。

| 原事务裁决 | Process 的核心阶段 |
| --- | --- |
| 业务要求回滚且回滚确认 | 保留原业务和 natx.RunError，不伪造提交成功 |
| 内层失败被忽略而 rollback-only | nainbox_core.RollbackOnly |
| COMMIT 明确被拒绝 | nainbox_core.CommitRejected |
| COMMIT 请求结果不确定 | nainbox_core.CommitUncertain |
| 回滚未确认 | nainbox_core.RollbackFailed |
| 开始、连接或来源基础设施失败 | nainbox_core.Infrastructure |

阶段只读取 Source 直接交付的结构化 natx.RunError，不解析或遍历任意业务错误链。原生 natx.Source
及 napp.SQLTransactionBinding 保留这个裁决。包装隐藏结构化结果时，已接流动作后的不透明失败保守
映射 CommitUncertain，未接流前为 Infrastructure；原证据仍保留供授权宿主核对。

CommitRejected、CommitUncertain 与 RollbackFailed 的 RequiresUnboundedRedelivery 为 true，
原消息不能按普通有限重试预算转入死信。PostgreSQL 仅在受信原生驱动与明确的结构化 COMMIT 拒绝证据同时成立时缩小为 Rejected；
取消、断连及无法确认的 SQLSTATE 保留 Unknown。提交未知可能已经让标记和业务共同持久化，后续仍使用同一 consumerName/messageID
重投并由 Inbox 吸收，不能声称业务未执行。错误分类自身不执行重试、ACK 或 DLT。

## 原预算与实际完成

整轮沿用入口 ctx，不为业务、SQL、提交后通知或收尾刷新期限。取消后继续等待真实同步回调、defer、
驱动回滚或提交及日志；Close 的观察超时不等于资源已退出。业务函数忽略取消并迟到返回 nil，不能
据此把尚未提交的业务结果发布为 Applied。

已确认 COMMIT 是持久事实。提交后内存通知或最终日志阻塞时，Process 仍保留本地额度；随后取消
不撤销已经落地的标记和业务。只有真实责任退出后才交付结果，日志异常不自动重执原业务。宿主须
以完整任务或资源借用监督整轮，不能仅观察 SQL 连接是否已经归还就关闭消费任务。

完成提交与恢复 INFO，容量 WARN，确认回滚的取消 INFO，未知、失权及其它失败 ERROR。Process
使用独立的三个固定日志门禁，保留抑制数与恢复事件，不按 consumer 或 messageID 建立日志状态。
诊断不输出业务值、消息、连接、SQL或原错误材料，也不调用业务错误的格式化或解包方法。
