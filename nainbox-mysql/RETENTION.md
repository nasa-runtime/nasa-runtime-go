# Inbox 标记保留清理

`MySQLInboxRetention` 在独占原生会话中按消费者逐批清理过期标记。保留窗口必须覆盖来源承诺的
最大重投视界：标记删除后，同一旧消息可以再次取得首次消费资格。清理只删除 Inbox 标记，
不撤销业务效果、不确认输入，也不提供永久去重。

## 显式接入

宿主先迁移标记表，再在独立 context 中准备执行器。Source 与 Sessions 必须属于同一原生
`natx.Source` 代际；受管资源可分别通过 `napp.BindSQLTransactions` 和 `napp.BindSQLSessions`
取得保留原语义的能力。宿主负责调度轮次、监督真实退出，并在排干后关闭来源与连接池。

```go
retention, err := nainbox_mysql.NewMySQLInboxRetention(ctx, nainbox_mysql.RetentionConfig{
    Source: source,
    Sessions: source,
})
if err != nil {
    return err
}
policy, err := nainbox_core.NewInboxRetentionPolicy(nainbox_core.InboxRetentionPolicyConfig{
    RedeliveryHorizonMS: 7 * 24 * 60 * 60 * 1000,
    ProcessedMinAgeMS: 14 * 24 * 60 * 60 * 1000,
    BatchLimit: 500,
    RoundTimeBudgetMS: 5000,
})
if err != nil {
    return err
}
report, err := retention.RetentionRound(ctx, "order-projection", policy)
if err != nil {
    return err
}
_ = report
```

重投视界为正，最小保留年龄不小于视界；批次为 1 至 10000，总预算为 1 至 3600000 毫秒。
轮次入口先复制策略句柄，之后使用同一冻结声明。已有事务或独占会话拒绝，被忽略的拒绝仍使
原 SQL 作用域失败，不能把清理混入外层业务事务。

## 控制权与删除顺序

准备阶段只读核对 Claim 所需的完整结构，以及可见的非唯一升序 BTREE 索引
`inbox_message_retention_idx(consumer_name,processed_at)`。要求 MySQL 8.0 或更新版本提供
`information_schema.STATISTICS.IS_VISIBLE`；缺失、隐藏、前缀、错序或额外索引列拒绝，
不隐式执行 DDL。运行中不得改动表结构、触发器、会话数据库、字符集或事务语义。

每轮只使用一个原物理连接，确认 autocommit 为 1 且 client/connection/results 都为 utf8mb4 后，
通过下面的非阻塞命令取得与同表其它清理者共享的控制权：

```sql
SELECT GET_LOCK(SHA2(CONCAT('nainbox:retention:', DATABASE(), ':', ?), 256), 0)
```

不同来源别名指向同一数据库与消费者时竞争同一把锁；不同消费者互不阻塞。锁竞争返回
ClaimContended，不删除。每批删除前复验原会话仍持有锁且 autocommit 未变。

锁内从数据库 CURRENT_TIMESTAMP(6) 取一次截止时刻，并冻结为同一会话时区内的字面时间。
所有批次只删除 `processed_at < cutoff`，等于截止的行保留；按 processed_at 排序并使用固定
LIMIT。全正 int64 的保留年龄不会溢出为较新的截止；年龄超出可表示日期下界时，只统计剩余
标记而不删除。

每批独立 autocommit，只有成功回包与合法行数均已确认才增加 Deleted。当前批次响应未知时
不计数、不重试，此前确认删除仍保留；当前批次可能已经生效，错误不能证明源行仍存在。
宿主可以在原轮次实际退出后显式发起后续轮次，按当前持久状态继续。

完成后用同一连接解除锁。失败、取消或未确认解除都停止后续 SQL；外层原独占会话始终实际
退役物理连接，不能把可能持锁的连接放回池。未确认物理关闭时，原 Source 保留首次失败并
停止新操作；宿主必须先处置来源状态。

## 预算、报告与观测

从轮次入口起，用策略预算收紧父 context，取池、取锁、全部批次、统计、解锁与实际关闭共用
这一截止，不为步骤续期。超时只停止新动作，方法仍等待驱动、defer、物理关闭及最终日志
真正退出；InFlight 在这些责任存在时为 1。值副本共享单轮额度，重叠调用立即 ErrRetentionBusy，
没有后台队列或按消费者增长的内存映射。

报告必须与错误共同检查：Deleted 只含确认批次；BudgetExhausted 表示原预算耗尽，不能证明
当前批次未生效；OldestCandidateAgeMS 是统计时该消费者**最老剩余标记**的年龄，包括尚未
到龄的行。未来时刻的标记可能得到负年龄；nil 也可能因为统计尚未完成，不能单独解释成空表。

日志借用 nalog.For("nainbox-mysql")：真实完成与恢复 INFO，容量或竞争等待 WARN，未确认
执行 ERROR，执行前取消 INFO。固定五个诊断来源保留抑制数，输出不持控制锁，不记录消费者、
锁键、SQL、连接材料或任意错误正文。使用带 context 的日志接口保留显式业务任务标识；
没有有效任务标识时不生成占位栏。
