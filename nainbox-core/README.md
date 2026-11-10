# nainbox-core

Inbox 将消费去重标记与业务 SQL 放在同一数据库事务，避免消息重投再次产生相同本地业务副作用。
本包提供后端中立的事务内 claim、已提交处理结果、事务失败合同和[冻结保留窗口](RETENTION.md)；具体适配器负责固定来源、唯一约束、
真实提交和回滚证据。导入 `nasa/nainbox-core`，包名 `nainbox_core`。

## 事务内裁决与输入确认

`InboxStore.Claim(ctx, consumerName, messageID)` 必须使用已有同源事务，缺失时拒绝，不能回退到
autocommit 或另一个连接池。消费命名空间跨副本和重启保持不变，messageID 由来源提供并跨重投保持
稳定；正文摘要或每次执行的新随机值不能代替稳定消息身份。

```go
claim, err := store.Claim(txCtx, "order-projection", messageID)
if err != nil {
    return err
}
if !claim.Valid() {
    return nainbox_core.ErrInvalid
}
if claim.ShouldProcess() {
    return applyBusinessChange(txCtx)
}
return nil
```

此代码须在适配器提供的原事务内执行。Claimed 允许在同一事务内执行业务；事务回滚后，重投可再次
取得标记。Duplicate 表示目标消息标记已经存在，必须跳过业务。只有目标消息唯一约束可产生
Duplicate，其它唯一约束、检查约束、连接和 SQL 错误均须保留失败。Go 零值和越界 InboxClaim
均为非法，不能当作 Duplicate。

claim 不是提交凭证。即使得到 Duplicate，本轮外层事务未确认提交也不能确认输入；首次业务和标记
只有共同提交后才能返回 Applied。`InboxProcess[T]` 的零值为 ProcessUnconfirmed，
`CanAcknowledge()` 为 false。适配器只在外层 COMMIT 明确成功后调用 `NewAppliedProcess(value)`
或 `NewDuplicateProcess[T]()`；这些构造器只表达适配器声明，本身不验证数据库。调用方必须同时
要求处理返回的 error 为 nil 且 CanAcknowledge 为 true，再确认输入。

`Kind()` 区分 ProcessApplied、ProcessDuplicate 与未确认；`Value()` 只为 Applied 交付原业务值
和 true，业务值本身可以是类型零值。Duplicate 不携带首次业务值。泛型值内部的可变对象由业务约定
所有权；默认格式化只显示固定处理状态，不展开返回值或调用其格式化方法。

## 身份与错误边界

`ValidateKey` 要求 consumerName 为 1 至 128 字节、messageID 为 1 至 190 字节的合法 UTF-8，
无 NUL、无首尾 Unicode 空白。校验不 trim、不改大小写、不做 Unicode 归一化；内部空白和其它
非 NUL 字节保留原样。适配器须保证数据库比较语义能无损区分这些原身份；合法身份不等于已经取得
任何消费或跨租户权限，认证与授权由宿主提供。

| InboxTransactionError | transport 责任 |
| --- | --- |
| RollbackOnly | 事务仅可回滚，不能返回已提交处理结果 |
| CommitRejected | 提交被明确拒绝，原消息须持续重投 |
| CommitUncertain | 提交可能已经落地，持续重投并依赖稳定消息标记收敛 |
| RollbackFailed | 回滚未确认，保留原输入和副作用责任 |
| Infrastructure | 开始、连接或来源基础设施失败，不能确认输入 |

`RequiresUnboundedRedelivery()` 对 CommitRejected、CommitUncertain、RollbackFailed 为 true，
禁止按普通有限重试预算转入死信。Go 非法枚举值同样保守返回 true。其余 false 仅表示这一类别没有
要求无限重投，不是自动死信许可。此合同不执行重试、ACK 或 DLT，具体 transport 须保留上述裁决。

`NewInboxStoreError(cause)` 为适配器保留原证据，默认摘要固定为 ErrStore；授权调用者可通过
errors.Is/As/Unwrap 显式检查。构造与默认格式化不调用原错误的方法，不解析错误文本猜测重复或提交。
ErrInvalid 为身份或裁决非法类别。纯合同构造不产生日志、连接、后台任务或持久完成事件，适配器须
按真实执行阶段记录确认、失败和恢复，并保护消息、SQL、连接与业务材料。

Inbox 保护同一数据库事务内的副作用。外部 HTTP 调用和消息发布须结合目标幂等键或同源 Outbox，
不能从本地标记推断外部恰好一次效果。清理标记会重新开放窗口外重投的首次处理资格，保留窗口与
来源重投视界须由业务明确声明，持久清理由具体后端承担。
