# 去重标记保留窗口

`InboxRetentionPolicy` 冻结业务声明的重投视界、最小保留年龄、单批行数和单轮预算，供持久适配器复验。
窗口没有默认值：标记删除后，同一 messageID 再次到达会重新被视为首次消费。业务须结合来源保留期、
消费重置和人工回放策略，声明最大重投视界，并维持 `ProcessedMinAgeMS >= RedeliveryHorizonMS`。

```go
policy, err := nainbox_core.NewInboxRetentionPolicy(nainbox_core.InboxRetentionPolicyConfig{
    RedeliveryHorizonMS: 86_400_000,
    ProcessedMinAgeMS: 172_800_000,
    BatchLimit: 500,
    RoundTimeBudgetMS: 2_000,
})
```

RedeliveryHorizonMS 必须为正，ProcessedMinAgeMS 不小于它，允许到 int64 最大值；BatchLimit 为
1 至 MaxRetentionBatch，即 10000；RoundTimeBudgetMS 为 1 至 MaxRetentionRoundBudgetMS，即
3600000 毫秒。预算采用有限的一小时上限；不会将巨大正毫秒转换为溢出的 time.Duration。
校验拒绝错误声明，不裁剪年龄、缩短重投视界或补默认值。

构造复制全部标量。`Snapshot()` 返回独立字段副本，`Equal()` 精确比较四项声明，
`RoundTimeBudget()` 提供已验证的时长；nil 或零策略无效。值副本共享不可变状态，调用方在适配器
准备或轮次接管后更换原包装不得改变已经核验的窗口；适配器须先复制句柄，再基于同一副本检查与执行。
策略构造只建立候选，不安装全局清理任务、取得锁、验证来源声明或授予删除权限。

## 持久执行合同

`DurableInboxRetention.RetentionRound(ctx, consumerName, policy)` 表达一次显式持久清理轮次。
实现必须以原生数据库互斥隔离数据库、schema 与消费命名空间，同一表同一 consumer 同时最多一个
清理者；竞争失败以 ClaimContended 报告，不能继续删除。consumer 使用与 Claim 相同的原身份规则。

轮次必须在已有 SQL 作用域外运行。会话锁与全部清理步骤使用同一物理连接，预算覆盖取池、取锁、
固定截止采样、全部删除、统计、解锁及实际收尾。会话锁解锁结果未知时必须实际退役连接，不能将
可能仍持锁的会话放回池。超时只限制观察或后续接流，不能把仍在运行的 SQL、驱动清理或日志当作完成。

截止基于整轮开始的同源数据库时钟，只删除已提交标记中 processed 时刻**严格早于**固定 cutoff 的行。
边界相等的标记保留；后续批次不能随时间推进扩大删除集合。标记与原消费业务同事务写入，持久可见性
须证明原事务已经提交；未提交标记不能进入清理集合。每批删除在原有限行数内独立确认，不能用一个
覆盖全部历史的大 DELETE 绕过批次或预算。年龄与截止换算须避免乘法、减法或数据库时间类型溢出。

## 报告与输入责任

`InboxRetentionRoundReport` 保留四项账目，适配器的真实轮次观测须全部记录：

- Deleted：只有确认提交的删除行数；失败时此前已提交批次不撤销，未知提交的当前批次不计。
- ClaimContended：原生 owner 已被其它执行者持有，本轮不执行删除。
- BudgetExhausted：原总预算耗尽，剩余标记留待后续显式轮次。
- OldestCandidateAgeMS：完成观察时该 consumer 最老剩余标记的年龄，可包含尚未过期的保留标记；
  nil 仅在无匹配或本轮未完成观察时出现，调用者须同时检查 error 与其它报告字段。

报告不是 ACK、配额或消费资格。清理不确认来源输入，也不能消除正在进行的业务责任；提交未知后
持续重投仍依赖持久 Inbox 标记收敛。超过业务声明视界的历史回放可能再次产生本地副作用，宿主须
先约定业务可接受的回放窗口及独立约束，再启用适配器清理。
