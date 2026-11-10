# Inbox 标记保留清理

`PostgreSQLInboxRetention` 按消费者在独占原生会话中持锁，逐批删除超过声明窗口的持久标记。
保留年龄必须覆盖来源的最大重投视界。标记删除会重新开放旧消息的首次消费资格；清理不撤销
业务效果、不确认输入，也不提供永久去重。

## 显式接入

宿主先迁移 Schema，再在独立 context 中准备执行器。支持原生 pq 和 pgx stdlib；Source 与
Sessions 必须属于同一 `natx.Source` 代际。受管资源可分别通过 `napp.BindSQLTransactions`
及 `napp.BindSQLSessions` 取得保留原语义的能力。

```go
retention, err := nainbox_pgsql.NewPostgreSQLInboxRetention(ctx, nainbox_pgsql.RetentionConfig{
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
每轮入口先复制不可变策略句柄，之后使用同一声明。已有事务或独占会话拒绝，即使忽略错误
也使原 SQL 作用域失败。执行器不启动后台任务、保存消费者集合或取得来源、池的关闭权。

## 同表控制权与截止

准备只读核对 Claim 结构，以及 `public.inbox_message` 上有效、ready、live、非唯一、无谓词、
无表达式的完整双列默认升序 BTREE 索引
`inbox_message_retention_idx(consumer_name,processed_at_ms)`；拒绝额外 INCLUDE 列、错序、
其它 collation 或 opclass。缺表或不兼容结构拒绝，不执行 DDL。

固定表位于 public。准备和每轮原会话都要求 current_schema() 为 public、未限定 inbox_message
确实解析到 public 表，且客户端编码为 UTF8。其它 schema 或临时影子表拒绝，避免同一物理表
因 search_path 不同而进入不同的锁域。共享参与者须维持这一约束，运行中不能改变表结构、
触发器、数据库、search_path、字符集或事务语义。

全部动作使用同一物理连接，以非阻塞会话级锁竞争同一数据库、schema 和消费者：

```sql
SELECT pg_try_advisory_lock(hashtextextended(
 'nainbox:retention:' || current_database() || ':' || current_schema() || ':' || $1, 0))
```

不同来源别名指向同一物理表和消费者时竞争同一锁；不同消费者独立。竞争失败返回
ClaimContended，不删除。每批副作用前在 pg_locks 核对当前后端仍持有同一数据库与锁键的
已授予排他锁，不能改用其它连接继续。

持锁后仅从数据库 clock_timestamp() 读取一次非负 Unix 毫秒时刻，扣除冻结最小年龄作为整轮
截止。正 int64 年龄不会溢出为较新的截止；截止不大于零时不删除。所有批次严格要求
`processed_at_ms < cutoff`，等于截止的标记保留。ctid 子查询按 processed_at_ms 排序，LIMIT
限定每批数量；外层删除再次约束消费者和年龄，等待行锁期间被更新的标记仍受窗口保护。

每批独立 autocommit，只有原驱动成功完成命令和协议收尾、且行数合法才计入 Deleted。
当前批次回包未知时不计数、不重试，此前确认数保留。错误不能证明该批没有删除；原轮次
实际退出后，宿主可显式发起后续轮次，按当前持久状态继续。

## 收尾与观测

取池、取锁、全部批次、统计、解锁与实际收尾共用从轮次入口开始的固定截止，只收紧父预算，
不逐步续期。取消停止新 SQL，仍等待驱动、defer、物理连接关闭、pgx 底层清理和最终日志真正
退出。正常完成在原连接解除锁；任何失败或解锁未知都停止后续动作，原会话始终实际退役，
不会把可能持锁的连接归还池。未确认关闭时，Source 保留首次失败并停止新操作。

值副本共享一个真实轮次额度，重叠调用立即 ErrRetentionBusy，没有内部等待队列。InFlight
在真实会话、关闭或最终日志尚未结束时为 1。宿主负责调度和监督，排干后再关闭来源及连接池。

报告与错误必须共同检查：Deleted 仅包含确认批次；BudgetExhausted 不能证明当前批次未生效；
OldestCandidateAgeMS 是统计时该消费者**最老剩余标记**的年龄，包含未过期行，未来时刻可为
负年龄。nil 可能表示空表或尚未完成统计，不能脱离错误和标志解释。

日志借用 nalog.For("nainbox-pgsql")。真实完成及恢复 INFO，容量、争锁和预算等待 WARN，
未确认执行 ERROR，执行前取消 INFO；固定五类门禁保留抑制数。输出不持控制锁，不写消费者、
锁键、SQL、连接材料或原错误正文，并通过原 context 保留显式业务任务标识。
