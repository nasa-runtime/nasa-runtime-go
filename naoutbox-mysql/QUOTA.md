# 租户在飞配额

租户配额限制同一受信租户尚未投递且未进入死信的事件数量。预留与事件INSERT共用原业务事务；确认投递或进入死信时，事件离流和名额释放在同一原子语句生效。它适用于global及独立lane投递，不限制已投递、死信、历史记录或磁盘规模。

在任何MySQL组件准备前调用InstallTenantQuotas(ctx, map[string]uint64)。最多1024个精确租户，每个身份1至256字节合法UTF-8，不含NUL及Unicode控制字符；不去空格、改大小写或归一化。0表示禁止新增，未列出的租户不限且不创建账本。上限支持完整uint64，包括18446744073709551615。输入完整校验后复制，调用期间不得并发修改；同值重放可接受，异值返回ErrQuotasFrozen。独立准备不接受事务或会话context，繁忙返回ErrQuotasBusy，不排队。首次组件准备固定默认空声明，运行中不能热启用配额。

TenantQuotaOf仅查询配置，不预留名额；TenantQuotaState中的Installed不是Ready或初始化证据。全部来源共享进程声明，不提供动态来源到策略的注册表。

## 迁移与初始化

配额模式要求MySQL支持utf8mb4_0900_bin。宿主显式执行TenantQuotaEventMigration和TenantQuotaSchema，分别确定outbox_event.tenant及outbox_tenant_quota.tenant_id的精确排序规则。旧utf8mb4_bin会合并尾空格，不能保证合法租户身份独立，准备会拒绝。迁移不会由构造器执行，DDL权限、维护窗口及并发迁移由宿主负责。

账本使用InnoDB、完整tenant_id主键、BIGINT UNSIGNED in_flight、initialized及updated_at。准备检查列、完整唯一键和最多1025条账本事实；陌生租户或异常状态拒绝。返回集合有界不代表数据库计数或锁等待的工作量固定。

部署顺序：先停止旧的不记账参与者，统一全部写者、global/lane消费者、租户声明与路由，再完成迁移和逐租户初始化，最后准备并开放业务组件。空表无法证明其它进程的配置；上限不保存在账本中，所有参与者必须采用完全一致声明。

```go
err := naoutbox_mysql.InstallTenantQuotas(ctx, map[string]uint64{
    "tenant-a": 1000,
    "tenant-b": 0,
})
if err != nil {
    return err
}
ledger, err := naoutbox_mysql.NewMySQLQuotaLedger(ctx, naoutbox_mysql.QuotaLedgerConfig{
    Source: source,
    MaxOperations: 2,
})
if err != nil {
    return err
}
err = source.Run(ctx, func(txCtx context.Context) error {
    _, err := ledger.ReconcileTransactional(txCtx, "tenant-a")
    return err
})
```

NewMySQLQuotaLedger允许尚未初始化或缺行，提供独立于追加store的引导入口；只借用固定来源，不接管池。对全部受限租户逐项初始化，包括零上限租户。ReconcileTransactional必须位于原活跃同源事务，先锁账本，再以锁定读统计dispatched=0 AND dead=0，最后写回数量及initialized=1；外层事务已经建立REPEATABLE READ快照时仍读取当前事实。返回成功只表示原事务内已完成，外层必须确认提交。不自动重试死锁、未知提交或失败；运维应在原预算内安排显式对账，不能把它放入请求路径。

NewMySQLOutbox及两种dispatcher要求每个受限租户已有initialized=1。存量数量可以高于上限或零上限，允许排干但拒绝新增。运行中删除账本、清除初始化或添加陌生租户不合法；dispatcher在发布前审计有限账本集合，预留及释放语句另有状态守卫。

## 原子预留与释放

Append及AppendTransactional固定system归因；如果配置system上限，同样预留，不能借兼容入口绕过。AppendTransactionalWithContext只采用受信OutboxWriteContext，不读取事件自报Tenant。受限租户执行initialized=1 AND in_flight<cap的原子加一，随后INSERT及通知登记仍在同一事务。重复身份、SQL失败、通知容量拒绝或回滚均撤销预留。上限不足返回可由errors.Is识别的ErrQuotaExceeded，稳定原因outbox_tenant_quota_exceeded；缺行或未初始化保留ErrQuotaLedger，不当作容量耗尽。

投递成功前缀仍逐行确认。配额模式复验原id、event_id、tenant、channel、待投状态和原会话锁，受限租户的事件更新及账本减一共用多表UPDATE，明确要求initialized=1且in_flight>0，防止欠账下静默离流。事件和账本都改变时RowsAffected必须为2，未受限事件为1，兼容ClientFoundRows的两种设置。回包丢失仍可能已提交，Acknowledged不增加，不补执行。

DispatchBatchWithDLT只有直接确定性拒绝才累计失败。未达阈值仅更新事件，不释放；达到阈值以原计数CAS原子写入attempts、dead、dead_at并释放名额。瞬态、未知及取消不消耗预算。欠账、漂移或未知回包不伪造FailedAttempts或DeadLettered。发布接纳与数据库确认仍有重复窗口，消费者必须幂等；原子记账不提供恰好一次发布。

共享Rust记账路径可使用同一表与锁协议，但所有受限租户写入必须使用其受信上下文记账入口；其它不记账写者会破坏初始化与额度不变量。外部直接改写事件、账本或终态同样不受支持。

## 观测与生命周期

MySQLQuotaLedger.Usage只查询冻结声明中的租户，按原来源REQUIRED事务读取精确uint64；缺行、未初始化及提交失败交付0和错误，不能作为成功的零额度。管理动作失败默认使用ErrQuotaUnavailable安全摘要，原错误链保留errors.Is/As/Unwrap证据。查询不具有预留或投递资格。QuotaRejectionsTotal是饱和的进程内累计拒绝数，不按租户扩张指标标签。

管理句柄副本共享MaxOperations，真实SQL、回滚、Close和最终日志结束前不归还额度；InFlight仅观察责任。构造器及所有动作沿用原context，不续期或回退到其它池。管理入口的实际Source借用、外层事务及日志应纳入宿主资源排干；等待超时只结束观察。日志使用固定有界故障来源，记录数量和类别，不输出租户、上限、SQL、正文或原始错误。
