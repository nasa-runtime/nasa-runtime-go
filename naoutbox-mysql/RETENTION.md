# 有界终态保留清理

MySQLRetention在独立原生会话中清理到龄终态，限制历史表规模，同时保留归档及死信处置证据。待投递的`dispatched=0 AND dead=0`行永不进入候选。它不拥有投递权威、不启动后台任务，也不实现死信回放；宿主决定调度、退避、归档存储和外部审批。

## 准备与生命周期

Source和Sessions必须绑定同一个原生MySQL来源代际，可使用natx.Source或napp的原事务及会话绑定。先统一全部参与者的冻结路由和租户配额，完成配额初始化与迁移，再构造执行器。Schema已有生命周期列及两条retention索引；清理入口明确核对索引完整列序。启用死信清理前，宿主另执行DeadDisposalSchema，要求InnoDB、完整event_id主键及approval、receipt_event_id、disposed_at字段。构造器不执行DDL。

```go
retention, err := naoutbox_mysql.NewMySQLRetention(ctx, naoutbox_mysql.RetentionConfig{
    Source: source,
    Sessions: source,
    Policy: frozenRetentionPolicy,
    Archive: durableArchive,
    MaxBatchBytes: 16 << 20,
    MaxPayloadBytes: 1 << 20,
})
if err != nil {
    return err
}
report, err := retention.RetentionRound(ctx, time.Now().UnixMilli())
```

Policy由[核心冻结策略](../naoutbox-core/RETENTION.md)构造，准备时先复制值句柄，检查与执行使用同一份声明；之后替换调用方包装不会重定向执行器，不在运行时替换。ArchiveRequired或DeleteDead任一开启都必须有非空归档端。BatchLimit为1至10000；MaxBatchBytes为1至256MiB，正文上限为0至1MiB。计入批字节的是固定逻辑开销、完整事件字段和通道，不是Go堆大小；SQL驱动、结果缓冲、归档副本及最多一条预读行另有开销。正文在SQL投影中先限幅，整个选中批次校验后才交付归档，头行过大明确失败，不跳行。

实例值副本共享唯一轮次位，繁忙立即ErrRetentionBusy；无内部等待队列。InFlight在取池、SQL、归档及defer、物理退役和最终日志全部结束前为1。来源MaxSessions另外限制真实会话。宿主必须用完整资源或任务借用覆盖整个RetentionRound，再关闭归档端、池和日志；SQL会话绑定只覆盖其自身调用，不能代替执行器最终观察的外层借用。

## 控制权、窗口与归档

每轮使用`GET_LOCK(SHA2(CONCAT('nasa-outbox-retention:',DATABASE()),256),0)`。锁域独立于global及lane投递锁，竞争为0立即返回ClaimContended，不等待另一清理者。NULL、失权和SQL失败不是正常竞争。归档前、删除事务内及最终DELETE均复验原会话锁；连接必须遵守[固定服务端会话合同](../natx/SESSION.md)。

nowMS必须为非负Unix毫秒，全轮统一使用同一时刻。已投递候选要求dispatched=1、dead=0、有dispatched_at且满足DispatchedMinAgeMS；死信要求dead=1、有dead_at且满足独立DeadMinAgeMS。历史NULL终态时刻不自动回填或清理。窗口依据实际保存的时间精度，dispatched_at为秒、dead_at为微秒。毫秒比较使用数据库精确数值，不把int64时钟转换为浮点或超范围日期。最小年龄大于时钟时没有候选；最老年龄按两个活动生命周期的MIN计算，与id顺序无关。

每批按id升序选有限前缀。需要归档时，在SQL事务外按稳定EventID先ReceiptOf、明确不存在才Archive一次，并核对精确收据。归档错误、未知回包或错误身份停止本轮，当前批次不删除；下一轮仍先重查，不盲目重写。死信无条件要求真实归档，即使ArchiveRequired=false。完整归因来自持久Tenant，不能从正文推导。

归档不持事件行锁。删除时在同一原会话的Session.Transaction中逐行锁定当前终态、年龄与完整快照，再执行一条仅含原主键集合的DELETE。身份、正文、租户、通道、生命周期或候选集合变化使整批回滚，不删除归档快照之外的事实。外部直接改写记录或schema不受支持；这些复验也不赋予外部管理SQL合法性。

## 死信处置与提交证据

DeleteDead默认关闭。开启时，宿主必须确认批准流程和保存窗口满足业务要求；DeadApproval只是受信配置中的批准身份，库不验证外部审批服务。删除事务先保存每条event_id对应的approval和receipt_event_id，再共同删除源行；任一步失败全部回滚。已有处置记录必须与本次批准及收据完全一致，不能覆盖另一批准或借用另一事件的收据。处置表自身的长期保留由宿主管理。

已投递或死信离流时已经释放租户名额，保留清理不再修改配额账本。清理同时覆盖全部合法通道，不按某个dispatcher的lane锁取得权限。所有参与者须采用共同表、路由、配额及retention锁协议。

RetentionRoundReport的Archived是本轮确认的归档或重查次数；DeletedDispatched和DeletedDead只在原COMMIT确认后增加。此前批次独立持久化，后续错误不会撤回；物理关闭失败同样不撤销已确认批次。当前COMMIT不确定返回ErrRetentionCommitUnknown，保留natx.RunError的CommitUnknown和原原因，当前批次不计数。不得把零计数当作未提交，应依据下一轮候选及持久处置事实收敛，不重执删除闭包。

ErrRetentionBackend为安全默认摘要，errors.Is/As/Unwrap供授权宿主读取原证据。MySQL明确1205或1213另保留ErrRetentionContention；客户端网络期限可能先于服务端锁超时到期，此时仍按实际基础设施或回滚证据处理，不冒充锁竞争。ErrRetentionChanged表示候选或既有处置事实不匹配，ErrRetentionAuthority表示控制权未确认；这些都停止本轮。

## 预算与观察

策略预算从轮次入口起算，只会收紧原context。取池、会话检查、争锁、候选、全部归档、事务和真实收尾共用该期限，不按事件或批次续期。步骤间耗尽可正常返回BudgetExhausted；进行中的SQL或归档取消仍可能返回错误并携带该标志。COMMIT一旦进入就等待真实驱动裁决；未知结果、回滚失败和未确认物理关闭不能仅凭期限归类为正常预算耗尽。

会话锁等待收紧为5秒，轮次结束始终弃置原物理连接，配置不会回到业务池。原SQL、归档、驱动、Close或日志忽略取消时，真实责任可能超过期限，观察超时不会提前释放；不得据此启动并行替代轮次。数据库聚合与候选筛选的扫描工作不因结果集有界而固定，宿主需维护索引、容量与合理窗口。

诊断借用nalog.For("naoutbox-mysql")，固定五类门禁记录失败、争锁、锁竞争和恢复；完成INFO只输出已确认计数及预算标志。不输出事件、租户、批准、SQL、归档端或原始错误。保护和持久结果先于锁外日志；日志异常可能使调用方拿不到报告，不能据此重执已确认提交。
