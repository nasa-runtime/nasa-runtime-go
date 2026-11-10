# 冻结保留策略候选

OutboxRetentionPolicy保存不可变的最小保留窗口、单批候选上限、单轮预算和死信处置声明。它只准备配置，不安装全局策略、验证外部审批、归档事件或执行SQL删除。当前MySQL与PostgreSQL适配器仍不提供保留清理；创建候选不会改变任何持久事件。

```go
deadAgeMS := int64(30 * 24 * 60 * 60 * 1000)
approval := "approved-disposition-123"
policy, err := naoutbox_core.NewOutboxRetentionPolicy(ctx, naoutbox_core.RetentionPolicyConfig{
    DispatchedMinAgeMS: 7 * 24 * 60 * 60 * 1000,
    BatchLimit: 1000,
    RoundTimeBudgetMS: 30000,
    ArchiveRequired: true,
    DeleteDead: true,
    DeadMinAgeMS: &deadAgeMS,
    DeadApproval: &approval,
})
if err != nil {
    return err
}
limits := policy.Snapshot()
budget, err := policy.RoundTimeBudget()
```

DispatchedMinAgeMS必须为正，保留完整int64正数范围，不自动缩短或换成默认窗口。BatchLimit为1至MaxRetentionBatch即10000，RoundTimeBudgetMS为1至MaxRetentionRoundBudgetMS即3600000毫秒。RoundTimeBudget返回1毫秒至1小时的精确时长，不创建context或续期；执行器必须继续受原总期限约束。

DeleteDead默认false。启用时DeadMinAgeMS必须存在且为正，DeadApproval必须存在、非空、最多MaxDeadApprovalBytes即128字节合法UTF-8，不含NUL和Unicode控制字符，首尾不能有Unicode空白；不trim、改大小写或归一化。批准标识只通过文本自洽检查，不证明调用方已获得外部审批权限。

ArchiveRequired描述已投递行是否要求归档收据。死信删除始终另需归档收据，与这个标志无关；DeleteDead和批准标识也不能替代真实收据。待投递且非死信的行在任何声明下都不得成为清理候选。最小窗口还须覆盖业务去重与来源重放要求，不能从开启Outbox推断安全保留期。

未启用死信处置时，可选死信年龄和批准内容不授予任何处置资格；DeadApproval方法返回空串与false，Snapshot.DeadMinAgeMS为0。为了限制冻结材料，即使字段停用，提供的批准字符串也必须为合法UTF-8且最多128字节；停用字段的空白、控制字符和非正年龄不作为活动配置检查。这比忽略停用字段且不限制其长度的共享校验更窄，超限明确拒绝，不截断或隐式启用。

构造器复制全部标量和可选值，不保留调用方指针；调用完成前不得并发修改这些值。之后修改原指针不影响候选，值副本共享不可变内容。Equal比较完整声明，包括可选字段是否存在及停用字段原值；nil和零值句柄无效，不能伪装成默认保留策略。

Snapshot只输出窗口、数量、标志和最多128的逻辑批准字节数，不输出批准标识，也不表示已获得删除权威。DeadApproval只向启用死信处置的显式流程交付冻结原标识；默认及详细格式化都使用固定类型摘要。

校验、复制及最终日志共用原context。准备前或最终交付前取消不交付候选；阻塞日志实际返回前调用仍未结束，等待超时不能伪造准备完成。诊断通过nalog.For("naoutbox-core")输出固定两类拒绝门禁及恢复，不按批准标识保留状态，不打印批准材料或原错误。
