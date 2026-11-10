# fencing 终态保留清理

PostgreSQLRetention在独立retention角色下清理到龄终态，控制历史记录规模并保留归档及死信处置证据。待投递的`dispatched=FALSE AND dead=FALSE`行永不进入候选。它不取得dispatcher权威，不启动后台任务，不提供死信回放；宿主负责调度、退避、归档持久性和外部批准流程。

## 准备与配置

先完成Schema、DispatchOwnerSchema及全部参与者一致的冻结路由和租户配额，初始化受限租户，再准备执行器。启用死信清理前另执行DeadDisposalSchema，要求永久普通表、精确C排序文本、完整即时event_id主键和非负BIGINT处置时刻。RLS、继承、非永久表、延迟唯一性或不兼容的两条生命周期索引均拒绝。构造器不执行DDL，不审计全部CHECK、默认值、触发器或权限；宿主维护完整迁移合同。

```go
retention, err := naoutbox_pgsql.NewPostgreSQLRetention(ctx, naoutbox_pgsql.RetentionConfig{
    Source: source,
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

Source是原生pq、pgx来源或保留原natx语义的SQL事务绑定，不按名称动态换池。Policy由[核心保留声明](../naoutbox-core/RETENTION.md)构造，准备时复制原不可变值句柄；检查与执行使用同一份声明，后续替换调用方包装不会重定向执行器。ArchiveRequired或DeleteDead开启都需要非空归档端，归档端寿命及关闭权由宿主持有。调用结束前不得并发修改配置材料。

自定义来源包装必须保留原Run、Conn、context归属及提交和回滚责任；单凭相同Identity不能制造事务原子性或提交确认。

BatchLimit为1至10000，MaxBatchBytes为1至256MiB，正文上限为0至1MiB。TEXT元数据和BYTEA正文先在数据库按字节投影限幅，完整选中批次校验后才交付归档。计入批预算的是完整事件、通道及固定逻辑开销，不是Go堆大小；驱动、结果缓冲、归档副本和预读行有额外开销。数据库扫描、排序和索引维护的工作不因结果有界而固定。

## 独立权威与生命周期窗口

权威固定使用outbox_dispatch_owner中的owner_role=retention、lane=global，与dispatch-global及dispatch-lane分离，覆盖全部合法通道。claim使用数据库clock_timestamp、随机owner_id和递增fencing_token；租约时长为策略轮次预算加60秒。只有原claim事务COMMIT确认才交付权威，有效竞争返回ClaimContended，不进行归档或删除。token耗尽返回ErrRetentionExhausted，不回绕；身份生成失败返回ErrRetentionEntropy。

每个候选、最老年龄观察、归档前门禁和删除事务，都先锁定原owner行并核对身份、token和未到期租约。最终DELETE再次带原token和数据库时钟条件。claim、候选或归档门禁的提交不确定会停止后续动作，不能凭本地生成的owner或查询到的token继续推进。过期或已经被接管的旧实例不能复活权威。

nowMS是本轮统一的非负Unix毫秒。已投递行要求dispatched、非dead、存在dispatched_at_ms且满足最小年龄；死信要求dead、非dispatched、存在dead_at_ms且满足独立最小年龄。NULL终态时刻不自动回填或清理。年龄大于时钟时该类没有候选，完整int64范围不转为浮点或溢出。最老年龄取两个活动生命周期的真实MIN，与主键或lane派发顺序无关。

候选在短事务中按生命周期、id稳定排序，以FOR UPDATE SKIP LOCKED领取有界前缀。被锁终态留给后续轮次，不等待其释放。该规则只用于终态治理，不改变待投递消息的保序合同。领取事务真实提交并释放全部行锁后才调用归档，网络I/O不占用SQL事务或数据库连接。

## 收据、批准与原子删除

需要归档时，每条先在短事务中复验原权威，再通过[核心收据确认](../naoutbox-core/ARCHIVE.md)先ReceiptOf、明确不存在才Archive一次，必须匹配完整EventID。未知回包、归档错误或错误收据停止本轮，当前批次不删除；后续轮次仍先重查，不能盲目重写。死信无条件要求真实收据，与ArchiveRequired无关。完整Tenant来自持久事实，不从正文推断。

归档后，原来源的另一个fenced事务重新锁定全部候选，核对主键、事件身份、租户、通道、正文、trace、终态类别及原生命周期时刻。缺行、内容变化、超出窗口或失权使整批回滚，不删除归档快照之外的事实。外部直接改写事件、schema或owner不受支持，这些复验也不授予外部管理SQL权限。

DeleteDead默认关闭。开启需要独立最小年龄及受信DeadApproval，宿主负责验证真实审批权限。每条死信的approval、receipt_event_id及统一disposed_at_ms与源行删除在同一事务持久化。已有处置事实必须与批准和收据完全一致，不覆盖另一批准或事件。任一回执不足一行、SQL错误或提交拒绝会回滚整个批次，包括此前写入的处置记录。处置表自身的长期保留由宿主管理。

终态离流时已经释放租户名额，保留清理不再修改配额账本。全部共享表参与者须采用同一路由、租户声明、owner角色和fencing协议。保留窗口还须覆盖业务去重、源端重放与审计要求，不能从启用Outbox推断一个安全的默认保留期。

## 结果与未知提交

本组件实现核心DurableOutboxRetention。RetentionRoundReport中的Archived包含匹配收据重查；DeletedDispatched和DeletedDead只在对应删除事务COMMIT确认后增加。此前批次独立持久化，后续取消、失权、释放失败或日志异常不撤回这些计数。OldestCandidateAgeMS是实际确认的候选观察，不表示数据库已经清空。

任一内部COMMIT回包不确定保留ErrRetentionCommitUnknown及原natx.RunError的CommitUnknown。必须结合阶段和计数理解：claim或候选未知时不继续归档，删除未知不计当前批次，释放未知仍保留此前已确认删除。明确PostgreSQL提交拒绝保留CommitRejected及原证据。不自动重执SQL闭包或补偿删除，应依据持久候选、处置事实和下轮共同权威收敛。

ErrRetentionBackend是安全默认摘要，errors.Is/As/Unwrap只供授权宿主检查原原因。真实受支持驱动的55P03、40P01和57014另标记ErrRetentionContention；语句取消不单独证明存在行锁竞争。回滚或SDK清理未确认仍按ERROR观察。ErrRetentionAuthority表示原权威未确认，ErrRetentionChanged表示候选、精确回执或既有处置不匹配，均停止本轮。

## 预算、真实责任与关闭

策略期限从轮次入口起算，只会收紧原context，不按事务、事件、批次或释放续期。内部SQL用事务局部lock_timeout和statement_timeout约束，锁等待最多5秒，语句不超过原剩余预算，并保留宿主已有更严格设置；配置随提交或回滚解除，不污染业务池。原context没有期限的准备动作仍使用有限的内部SQL等待。

步骤间deadline耗尽可返回BudgetExhausted；进行中的取消或失败仍可能返回错误并携带该标志。显式context取消不是时间预算耗尽。COMMIT、驱动清理、归档或其defer忽略取消时，必须等真实退出，不能靠等待超时结束责任。只有原剩余预算有效时才按旧token尝试提前释放；否则租约到期收口，释放错误不会覆盖原失败或缩短新owner租约。

业务或归档panic、Goexit不再启动新的SQL释放，原异常继续传播，原租约到期封闭旧权威；不能把异常退出当作立即重新取得清理资格。

实例副本共享唯一轮次位，繁忙立即ErrRetentionBusy，无内部队列。InFlight在真实归档、全部SQL、SDK清理、释放与最终日志结束前为1。归档期间SQL来源的InFlight可以为0；Source.Close只排干该来源的SQL责任，不能替代整个保留轮次退出。宿主须用完整资源或任务借用覆盖RetentionRound，先保护入口并排干实际轮次，再关闭归档端、池与日志。SQL绑定只覆盖每次内部事务，不能代替外层责任。

诊断通过nalog.For("naoutbox-pgsql")输出固定五类拒绝门禁、抑制数量与恢复。完成INFO只记录确认计数和预算标志；不打印owner、事件、租户、批准、归档端、SQL或原错误，不按任意材料扩张日志状态。持久结果和保护先于锁外观察；日志异常可能使调用方拿不到报告，不能据此重执已确认批次。
