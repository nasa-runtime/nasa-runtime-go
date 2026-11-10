# 租户在飞配额

租户配额限制同一受信租户尚未投递且未进入死信的事件数量。预留、业务变更与事件INSERT共用原事务；投递确认或进入死信时，事件离流及额度释放在同一owner fenced事务中提交。global与独立lane均支持配额，历史记录、死信总数和磁盘规模仍由宿主维护。

在任何PostgreSQL组件准备前调用InstallTenantQuotas(ctx, map[string]uint64)。最多1024个精确租户，每个身份1至256字节合法UTF-8且不含NUL或Unicode控制字符；不去空格、改大小写或归一化。每个上限必须为1至9223372036854775807，0和超过BIGINT的值明确拒绝，不截断或转换为不设限。未列出的租户不限且不创建账本。

输入完整校验后复制，调用期间不得并发修改。完整同值重放成功，异值返回ErrQuotasFrozen；没有清空或热更新入口。准备context必须独立于SQL事务和会话，繁忙返回ErrQuotasBusy，不排队。首次组件准备固定默认空声明，之后不能热启用记账。TenantQuotaOf只查询配置，TenantQuotaState.Installed不表示账本已初始化或组件Ready；进程全部来源共享同一声明。

## 账本与初始化

宿主显式执行TenantQuotaSchema创建固定public.outbox_tenant_quota；构造器不执行DDL。账本要求永久普通表，无RLS和继承；tenant_id为pg_catalog.C排序的TEXT完整立即主键，in_flight为非负BIGINT，initialized为BOOLEAN，updated_at_ms为BIGINT。准备检查列、唯一身份及有限账本集合，不审计全部CHECK、DEFAULT或触发器，schema与权限仍由宿主管理。

账本审计最多读取1025条，并在SQL投影中限制租户返回字节；超限、陌生租户、负额度或缺失初始化接流证据均拒绝。结果集有界不代表计数、锁等待或数据库工作量具有固定上限。计数可以高于上限，此时允许排干但拒绝新增。

部署方先停止不记账参与者，统一全部写者、global/lane消费者、租户声明和路由，再完成迁移、逐租户初始化及业务组件准备。上限不持久化在账本，空表无法证明其它进程的策略；全部参与者须使用一致声明。

```go
err := naoutbox_pgsql.InstallTenantQuotas(ctx, map[string]uint64{
    "tenant-a": 1000,
    "tenant-b": 50,
})
if err != nil {
    return err
}
ledger, err := naoutbox_pgsql.NewPostgreSQLQuotaLedger(ctx, naoutbox_pgsql.QuotaLedgerConfig{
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

NewPostgreSQLQuotaLedger允许账本缺行或尚未初始化，提供独立于追加store的引导入口。ReconcileTransactional必须位于原活跃同源READ COMMITTED事务，先取得账本行锁，再以当前语句快照统计NOT dispatched AND NOT dead，最后写回数量与initialized。REPEATABLE READ及SERIALIZABLE在任何初始化副作用前拒绝；锁定读不能替换这些级别的旧事务快照。返回成功是事务内已完成，外层仍须明确提交。操作不自动重试死锁、序列化失败或未知提交，不应置于请求路径。

追加store及两种dispatcher接流前要求全部受限租户initialized。管理句柄仅借用固定来源，没有池关闭权或后台任务。初始化不替代统一部署，也不能补偿任意外部直接改写事件、终态或账本。

## 预留与精确重复

Append和AppendTransactional固定system归因，配置system上限后同样预留。AppendTransactionalWithContext只采用宿主认证的OutboxWriteContext，忽略事件自报Tenant。受限租户以initialized AND in_flight>=0 AND in_flight<cap原子加一，随后事件写入和通知登记仍在原事务；SQL失败、参数冲突、通知容量拒绝或回滚均撤销预留。

精确相同的既有事件不占新名额，包括配额已满或事件已离流的情况。预留前及等待账本后发生的拒绝都核对重复身份的完整正文、归因、路由和持久状态；相同event_id但不同内容返回ErrConflict，不凭ID静默接纳。若预留后INSERT因并发写入成为重复，完整核验成功后在同事务撤回本轮名额，不登记新提交提示。全部步骤共享原期限和真实操作额度。

额度不足可用errors.Is识别ErrQuotaExceeded，稳定原因outbox_tenant_quota_exceeded；缺行、未初始化、负值或异常回执保留ErrQuotaLedger，不伪装成正常容量耗尽。QuotaRejectionsTotal为饱和的进程累计拒绝数，不按租户扩张指标标签。

## 离流与失败语义

成功前缀在原owner行锁、角色、lane、owner_id与fencing token权威下确认。受限租户先锁定并减少一个正余额，随后精确核对原id、event_id、tenant、channel及待投状态。整前缀与全部账本变更共用一个短事务，任意后缀漂移、欠账或SQL失败都回滚整个前缀；COMMIT确认后才增加Acknowledged。

DispatchBatchWithDLT在原owner权威下先取得受限租户账本锁，再核对原事件及旧attempts。未达阈值不释放；达到阈值时attempts、dead、dead_at_ms及名额释放同事务提交。只有直接确定性拒绝消耗预算，瞬态、未知和取消不累计。欠账或未知COMMIT不伪造FailedAttempts或DeadLettered。

未知提交可能已经在服务端完成，保留CommitUnknown且不重跑；提示也不会发出。发布接纳与本地确认之间仍有重复窗口，消费者须按稳定事件身份幂等。配额不提供恰好一次发布、死信回放、归档或保留清理。共享Rust表与权威协议时，受限租户写者必须使用其受信上下文记账入口；未记账写者会破坏额度不变量。

## 观测与排干

PostgreSQLQuotaLedger.Usage只查询冻结声明中的精确租户，按原来源REQUIRED事务读取数量，不提供预留或投递权威。缺行、未初始化、来源或提交失败返回0及错误，不能当作成功的零值。管理动作默认使用ErrQuotaUnavailable安全摘要，errors.Is/As/Unwrap保留原证据。

句柄值副本共享MaxOperations，真实SQL、回滚、Close及最终日志结束前不释放额度；InFlight只观察当前责任。所有动作使用原context，不续期或借其它池。宿主必须用完整管理调用及原外层事务的资源借用覆盖排干，关闭等待超时只结束观察。日志使用固定有界来源，记录类别和数量，不打印租户、上限、事件、SQL或原始错误。
