# RedisJob 持久任务运行时

[中文](README.md) | [English](README.en.md)

`nasa/nadis/job` 为 Go 应用提供普通持久任务和定向 Fanout。多个节点通过同一 Redis 来源共享任务状态、执行租约和恢复索引。普通任务经 Worker Stream 投递，Fanout 为兼容执行器快照中的成员建立分片。节点在订阅、登记和心跳确认后接单。Pub/Sub 提示遗失时，运行节点可沿持久回执、Ready、租约和根等待索引接续工作。

## Java、Rust 和 Go 的 RedisJob 与计数互通

三端连接相同 Redis，使用来源 `primary`、命名空间 `billing`、手工任务 `wallet-sweep` 和同名 JSON schema。在去重记录有效期内，用原参数重试请求 `settle-42` 会得到同一个 Run ID。

| 端 | 提交手工任务 | Hash 字段减零 |
| --- | --- | --- |
| Java | `scheduler.triggerJson("wallet-sweep", "settle-42", params)` | `proxy.hDecrByIdempotent(key, field, 0L, nonce)` |
| Rust | `control.trigger(&definition, "settle-42", &payload).await?` | `client.h_decr_by_idempotent(key, field, 0, nonce).await?` |
| Go | `profile.ManualFire(ctx, definition, "settle-42", payload)` | `counter.HDecrBy(ctx, key, field, nonce, 0)` |

共享计数器时选择 Java 兼容协议，统一布局标识，默认来源 `primary` 对应 `redisProxy`。重复请求返回首次值。同一来源和命名空间内的 Fanout 取消与回收应交给一种兼容的协调器实现。详见[三端初始化、处理器、权限和失败语义](../redis-interop.md)。 [English guide](../redis-interop.en.md)

## 运行架构与适用边界

```text
宿主声明来源、布局、定义与 Handler → 布局和运行参数确认 → 订阅 ACK、登记、首轮心跳
普通任务 → 调度分片 → Worker Stream → 领取租约 → Handler → 持久结果
Fanout 根 → 兼容执行器快照 → 分片与定向 inbox → 持久接收 → 容量与领取 → Handler
持久回执、Ready、根等待、租约索引 → 有界扫描 → 复验当前状态后推进
```

通知只携带定位提示。Redis 持久记录保存分派、接收和租约事实。目标先确认接收，再申请本地容量并核对当前分派、owner 和 attempt token。容量等待、订阅换代和根等待截止都沿各自的原窗口处理。Handler 在副作用前调用 `Execution.Checkpoint()`，下游写入仍需要业务幂等及由下游验证的 fencing。

宿主显式提交新 Fanout，准备共享定义及来源，保留未决操作的原意图。`RuntimeNode` 负责节点的消费、运行中租约和已有根的持久协调。共享源上的跨语言部署须固定协议、键与槽、Worker 合同、Schema 和编码。Go 的 `CLEANING`、`CLEANED` 与显式重入属于扩展阶段，回收和重入须由同一协调所有者负责。 [跨语言部署](../../docs/migration.md#持久布局与身份)

### 接入与运行

1. 宿主创建带有限 I/O 期限、启用 `ContextTimeoutEnabled` 并关闭命令重试的直接客户端或 Cluster 客户端。冻结 `NewSources`、`NewLayout` 和 `NewRuntimeProfile`。 [来源与客户端配置](#来源登记与共同布局确认)
2. 用 `Layout.Confirm` 和 `RuntimeProfile.Confirm` 确认布局及运行参数，再调用 `ProbeCapabilities` 核对后端。按原布局登记定义，使用稳定节点身份和每次启动唯一的 `StartupID` 绑定 Handler。 [英文接入示例](README.en.md#prepare-and-run-a-node)
3. 普通角色可以运行 `OrdinaryNode` 或普通 `RuntimeNode`。Fanout 节点用 `NewRuntimeNode` 借用已确认订阅，或用 `NewRuntimeNodeWithSubscriptionPlan` 自行管理会话。宿主用 `Run` 驱动节点，用 `Snapshot` 观测状态，用 `StopAdmission` 和 `Wait` 排干。 [统一运行节点](#普通与fanout统一运行节点)

- 后端与部署约束见[命令能力探测](#只读命令元数据探测)和 [Dragonfly Lua 执行策略](#dragonfly-lua-执行策略)。
- 到期与未决责任见[提示期限与写入结果](#提示期限与写入结果)和[运行观测](#运行观测)。
- 分片创建、投递、执行、取消、清理和重入使用下方逐入口说明。

## API 能力索引

导入`nasa/nadis/job`，冻结显式Redis来源、确认共同持久布局、只读核对所需命令元数据、核对任务声明并派生稳定身份与共享索引键。
普通协议线名与Java、Rust共同协议一致，JSON使用名称字符串，Go常量的数值序号不参与消息或持久身份。
载荷回收阶段CLEANING和CLEANED属于当前Go增强合同；当前不支持与现有Rust/Java Fanout协调器在同来源并行推进回收，共同线名和控制投影不能替代混合运行资格。
构造器准备内存协议值、不可变定义、严格载荷及来源绑定，Layout.Confirm显式执行原子布局确认。
RuntimeProfile还提供有界Fanout能力快照选择，复验当前存活与合同后冻结成员、摘要和共同JSON字节。
RuntimeProfile.NewRunStartRequest冻结普通Run领取数据，StartParallelRun与StartSerialRun分别提供并行及串行原子持久领取与完整回执。
RuntimeProfile.NewRunRenewRequest冻结普通Run单次续租数据，RenewRun提供仍有效普通租约的单次持久续期。
RuntimeProfile.NewRunFinishRequest冻结普通Run的结果、摘要与重试预算，FinishRun在仍有效的普通attempt内提交一次持久完成；构造请求本身不提交。
RuntimeProfile.NewRunRecoverRequest冻结普通Run过期恢复的共同材料，不依赖旧owner或token；RecoverRun按服务端到期证据撤销旧owner并推进持久状态，构造请求本身不裁决过期或恢复执行权。
RuntimeProfile.NewRunDeferRequest冻结原普通Worker消息的延后材料，DeferRun在同槽内恢复QUEUED可见性并确认消息，删除fence内的Run直接终态化。
RuntimeProfile.PromoteVisible显式提升一个原分片内到期普通Run，复验任务分片与Worker摘要后重建派发入口，暂停延后及删除fence在提交时重新裁决。
RuntimeProfile.RequestCancel显式请求普通Run取消，向运行者发布协作信号，并接续已建立的同一原生Fanout桶。未开始的普通Run可直接结束并按串行槽资格推进队首。
RuntimeProfile.ReapMarkedJob从原分片持久reaping标记推进删除存量与串行交接余量，保留活租约；到期Fanout根仅交付待跨槽处理坐标。
Layout.ScanLeasesDue及ScanWaitingDue只读交付原分片内有界到期Run坐标和同次Redis时刻，供宿主安排后续租约恢复或创建等待收敛。
RuntimeProfile.NewRunRecoveryScanner将普通租约到期观察、原Run核对与单次持久恢复连接为有界轮次，未知恢复保留前序确认结果并关闭新准入。
RuntimeProfile.NewMaintenanceLoop持续连接普通分片的调度、可见提升和到期租约恢复，使安全延后、业务重试与孤儿租约能够继续进入原派发流程。
RuntimeProfile.NewOrdinaryNode显式装配普通任务的私有登记、心跳、维护与消费；完整登记和首次心跳后才开业务，共同停止准入并保持DRAINING心跳，真实排干后才注销。
RuntimeProfile.NewRuntimeNode把普通、Fanout或两角色计划装配为统一运行节点，共用全量登记、心跳与业务总容量；订阅失联共同暂停新读取，恢复采用后继续，真实排干后最后注销。
RuntimeProfile.NewRunAttempt提供显式普通attempt本地租约门禁：从调用前单调时刻扣除安全余量，只在旧窗口仍有效时采用续租；取消、失权和过期不能被迟到成功重新开放。
RunAttempt.LoadExecution在原owner窗口内原子复验完整执行合同并冻结有界载荷，Execution继续共享原checkpoint及取消门禁，不执行Handler。
NewOutcome冻结Handler的明确结果及有界摘要，NewRunFinishRequestFromOutcome按原任务声明及配置形成普通完成请求；结果构造不代表业务已经退出或终态提交成功。
NewHandlerCatalog整批冻结普通任务、原登记声明与本地函数引用，精确解析及同计划Registry交付不调用Handler或启动运行循环。
NewRuntimeHandlerCatalog允许普通与Fanout声明组成同一运行时计划，两种角色视图共用全量Registry；角色路由与执行容量边界保持明确。
FanoutNotificationConsumer.NewSignalLoop使用固定worker处理监督器已采用代次的真实信号，暂停与恢复不取消合法旧业务，停止及等待保留实际控制与日志责任。
HandlerCatalog.NewHandlerExecutor提供有界普通Handler同步调用：领取前取得总容量、Worker容量及物理Run唯一责任，初始节点与租约窗口内监督取消、真实退出及一次持久完成。
HandlerCatalog.NewRenewingHandlerExecutor显式启用普通Handler自动续租，独立监督旧窗口与节点确认，业务返回后等待在途续租真实退出再完成。
HandlerCatalog.NewDispatchConsumer提供显式单条非阻塞消费：闲置PEL优先于新消息，读取、受管业务或延后及最终日志共用有界责任，宿主显式安排轮询与节点心跳。
DispatchConsumer.NewDispatchLoop提供普通冻结Worker集合的受管并发轮询，固定worker、原容量、节点窗口与真实排干共同限制消费，正常停止保留在跑业务及续租。
DispatchConsumer.NewSupervisedDispatchLoop将普通新读取显式绑定同Registry的订阅恢复监督，临时失联暂停，正式ACTIVE采用后继续，原窗口失权和永久排干不能复活。
Layout.ReadFanoutRoot及ReadFanoutShard提供根控制与分片执行材料的有界原子观察，供宿主核对持久状态、assignment和对账事实。
RuntimeProfile.NewFanoutRootPrepareRequest冻结普通根attempt及非空原Fanout快照的基础准备材料，构造不提交intent或移交本地完成权威。
RuntimeProfile.PrepareFanoutRoot显式持久准备普通根；RunAttempt及Execution入口连接本地完成权威移交，防止普通续租或Finish覆盖创建等待。
RuntimeProfile.NewFanoutBeginRequest从原已确认准备回执冻结Fanout桶创建请求，保留原目标快照字节、根通知参数与显式失败策略，构造不创建批次。
RuntimeProfile.BeginFanout先只读复验普通根创建等待，再沿原截止建立完整桶意图及watch；后续分片写入、提交、投递与聚合仍须分别接线。
RuntimeProfile.NewFanoutAddShardsRequest从已确认桶创建冻结完整参数及有序批次，先校验数量、合同和原始字节预算，构造不写入分片。
RuntimeProfile.AddFanoutShards在原创建窗口内发布固定批次，以完整计划、全部分片字段及根批次证据确认新增，不自动补账或开放投递。
RuntimeProfile.NewFanoutCommitRequest从整个冻结分片计划保留原提交坐标及创建截止，构造不确认持久分片齐全或执行Commit。
RuntimeProfile.CommitFanout复验全部原分片与批次账本，在完成事件和watch发布后最后开放COMMITTED；普通根完成与业务投递仍须显式接线。
RuntimeProfile.NewFanoutRootWaitingRequest只从真实提交确认冻结普通根等待转换的原六键十一参数及固定截止，构造不转换状态或释放串行槽。
RuntimeProfile.MarkFanoutRootWaiting复验当前桶提交证据及普通根控制门禁，先保存等待证据和索引、最后开放WAITING_CHILDREN，等待截止始终沿原提交时刻。
RuntimeProfile.NewFanoutDeliveryPlan从真实普通根等待确认冻结首次分片目标与连续批次，只形成纯内存材料，不执行持久投递。
RuntimeProfile.DeliverFanoutBatch接入同一原Add参数与已知连续前批，完整当前复验后先随pending保存有界普通根证明，再持久建立inbox和receipt、发布游标与通知；部分状态不补齐。
RuntimeProfile.ParseFanoutNotification把匹配本地Fanout声明与定向频道的有界四字段信封冻结为定位材料，构造不接收或执行分片。
RuntimeProfile.NewFanoutAcceptRequest将原通知与同私有来源的待接收分片观察绑定为原请求，只保留有界元数据和参数摘要。
RuntimeProfile.ReadFanoutDeliveryRootProof沿原接收请求有界读取已发布普通根合同，重新核对来源、配置及全部路由，读取不授予当前接收权。
RuntimeProfile.VerifyFanoutAcceptRoot重新核对当前桶证明后只读复验普通根完整等待责任，不接收、转换或执行业务。
RuntimeProfile.VerifyFanoutAcceptTarget只读检查当前唯一目标、完整Worker登记及有限存活截止，声明和验证均不代替本地Handler或业务permit。
RuntimeProfile.NewFanoutHandlerCatalog整批冻结原Fanout声明与本地Handler函数，按精确Worker建立通知和接收请求路由，不自动接收或执行业务。
FanoutHandlerCatalog.Accept在同次当前根、目标、完整快照、参数和原消息门禁后持久接收，提供严格只读采用、不可逆本地关闭与独立待核对身份。
FanoutHandlerCatalog.Start显式领取首次分片租约或确认同owner原租约，保留共享原消息；Unknown先关闭准入并保留独立领取未决。
FanoutHandlerCatalog.NewFanoutAttempt为原领取链建立单次本地窗口，取原租约、当前根和目标截止的最小值并扣除全部调用耗时；LoadExecution只读复验当前材料，冻结共享原owner门禁的业务上下文，失权后不恢复。
FanoutHandlerCatalog.NewHandlerExecutor在领取前预约总容量、Worker容量及物理分片唯一责任，同步监督初始窗口内业务与单次完成，真实控制及日志退出后才归还责任。
FanoutHandlerCatalog.NewRenewingHandlerExecutor沿原Registry和owner已确认的动态窗口串行续租，等待真实回调、续租及日志退出后再提交完成；原初始执行入口保持固定窗口。
RuntimeProfile.RequestFanoutCancel先持久将桶转入CANCELLING以关闭新执行权，再建立取消watch；保护确认不代表运行中分片已退出或普通根已完成。
RuntimeProfile.ReadFanoutCancelBatch只读冻结当前取消游标范围的路由及租约元数据，保留原共同键参数，不读取业务正文，也不推进取消或声明物理完成。
RuntimeProfile.NewFanoutCancelBatchRequest保留原完整观察并固定请求意图摘要，构造不重新选择目标或访问Redis；后续执行仍须当前权威门禁。
RuntimeProfile.CancelFanoutBatch沿原精确动作修订取消完整现有分片，运行中业务只接收协作信号；部分动作不补写，根继续CANCELLING。
RuntimeProfile.ReadFanoutCancelFinalization只读核对全部现有持久终态、实际分类计数和执行索引退出，保留全量历史证据，不发布根终态或宣称所有旧Handler已经退出。
RuntimeProfile.NewFanoutCancelFinalizationRequest固定原全量证据、完整配置和最终坐标，构造不重新计时或发布最终状态，执行仍须当前完整复验。
RuntimeProfile.FinalizeFanoutCancel在同次全量当前门禁内先发布事件与GC，最后收敛取消根；部分不补，严格采用保持原保留时刻，不完成普通根或清未知。
RuntimeProfile.NewFanoutRootCancelRequest固定同私有来源的真实最终确认与普通根坐标，显式业务分类及有界摘要进入完整意图，构造不执行回填或对账。
RuntimeProfile.FinishFanoutRootCancel以原私有等待权威及当前取消桶后置完成普通等待根，根终态先于旧槽释放及有界队首交接，余量持久委托reaper，部分不补且不标记reconciled。
RuntimeProfile.FinishFanoutCreatingRootCancel以原私有Begin/Prepare权威完成创建态普通根，保留历史owner/token及原创建截止，拒绝部分等待转换，不推断缺席成员已经终止。
RuntimeProfile.ReadFanoutCreatingPublication在取消保护内按原Add计划核对全量物理控制和逐批发布账本，区分已确认发布与未确认且当前缺席，不授予缺席成员的取消或终态权限。
RuntimeProfile.NewFanoutCreatingCancelBatchRequest固定原创建发布观察的全量预检坐标与有界作用范围，物理成员、当前缺席及已有取消终态分开计数，构造不执行持久取消或缺席记账。
RuntimeProfile.ReadFanoutCreatingCancelFinalization以独立类型只读核对原计划的全部完整取消批次、真实物理取消与逐批独立缺席覆盖，不凭声明计数授予最终发布权。
RuntimeProfile.NewFanoutCreatingCancelFinalizationRequest纯内存冻结独立创建取消最终证据、全部动作、最终坐标及业务保留期，不发布桶终态或完成普通根。
RuntimeProfile.FinalizeFanoutCreatingCancel复验原全部物理和缺席责任后先发布完成事件与GC、最后收敛CANCELLED，部分不补、采用保原事件与期限，不完成普通根或清除旧未知。
RuntimeProfile.NewFanoutCreatingCancelRootRequest从独立创建取消的真实最终确认冻结普通根结果、六键十一参数与完整意图，纯内存构造不执行收尾、槽释放或对账。
RuntimeProfile.FinishFanoutCreatingCancelRoot只读复验独立创建取消的完整桶后置及原确认历史，再沿原Begin权威完成普通创建根和最多100项串行交接，余量持久委托reaper。
RuntimeProfile.NewFanoutAbsentCreationCancelRequest及CancelAbsentFanoutCreation为原Prepare已移交而整桶缺席的创建意图建立独立取消屏障，关闭迟到创建并保留原普通根和未知责任。
RuntimeProfile.NewFanoutAbsentCreationCancelFinalizationRequest从真实独立屏障冻结原完整意图、确认历史及7+N最终坐标，纯构造不发布终态或完成普通根。
RuntimeProfile.FinalizeFanoutAbsentCreationCancel复验原独立屏障及全部当前缺席，先发布完成事件与GC、最后收敛取消桶；独立缺席数与物理取消计数分开，普通根收尾仍须显式执行。
RuntimeProfile.NewFanoutAbsentCreationCancelRootRequest从真实整桶缺席取消最终确认冻结普通创建根结果与完整原意图，纯构造不完成普通根或释放串行槽。
RuntimeProfile.FinishFanoutAbsentCreationCancelRoot只读复验原独立最终桶及确认历史，再沿原Begin权威完成普通创建根和有界串行交接，成功不清除旧未知或标记对账。
RuntimeProfile.CancelFanoutCreatingBatch在同次全量当前门禁内有界取消真实成员并独立登记缺席，不生成Shard stub；任何批次的部分意图阻止后续批次，完整采用保留原计数和时刻。
本包不启动未显式Run的节点、循环或Fanout任务；共享定义与能力探测由宿主显式管理。

## 来源登记与共同布局确认

`NewSources([]SourceConfig)`一次冻结1至64项Qualifier到借用客户端的映射，规范化后重复的来源整体拒绝。
`NewSources` 和 `NewKeyspace` 只去掉来源名两侧的普通 ASCII 空格。制表符、换行、NUL、DEL 等控制字符在任何位置都不合法。
原文上限为 1,024 字节，规范名上限为 128 字节。默认来源用 `primary`，禁止以它的其它大小写拼写、以 `RedisProxy` 结尾的名称（忽略后缀大小写）或小写 `default` 建立独立来源。遇到保留名会拒绝登记，不自动改变旧键的归属。
请直接传入原始来源名，避免先用通用名称函数裁掉控制字符。与 Java 和 Rust 共享任务时统一使用 `primary`、`archive` 等规范名称。
`Sources.Source(qualifier)`只按原规范身份精确查找，不使用默认来源或回退客户端；改写配置切片或句柄头不改原登记。
只接纳非空的直接*redis.Client或满足下列前提的*redis.ClusterClient；Ring及自定义UniversalClient不接纳。
客户端须关闭命令重试，启用ContextTimeoutEnabled，且DialTimeout、ReadTimeout、WriteTimeout和PoolTimeout都为正。
go-redis创建客户端时须用MaxRetries=-1关闭重试，其归一化选项为0。
每来源MaxInFlight为0时使用32，可显式设为1至1024；同来源的所有布局引用共享该容量。
登记不连接Redis，也不拥有或关闭客户端。宿主须从创建客户端起保持原Options、节点工厂与Hooks稳定，
关闭客户端前先关闭应用准入，再等全部借用调用真实返回；本包不推断source身份与物理地址的对应关系。

ClusterClient还须显式设置MaxRedirects=-1和DisableRoutingPolicies=true，保持ReadOnly、RouteByLatency和RouteRandomly为false，
并保留驱动标准NewClient节点工厂。创建时MaxRetries=-1关闭节点命令重试；归一化Cluster选项的MaxRetries为-1、MaxRedirects为0，
其节点客户端的归一化MaxRetries为0。连接、读、写及池等待期限都须显式为正，ContextTimeoutEnabled须启用。
脚本按原registry键的slot路由到主节点；一次调用遇到MOVED、ASK、只读角色或网络错误时返回Unknown，
不会在该请求内改投另一个节点或再次发送脚本。连接拓扑元数据的刷新不代表脚本已确认；
宿主可在拓扑恢复后再次明确执行同一固定指纹的原子比对，不能从未知结果推断marker不存在。
ClusterSlots、Dialer和Hooks属于宿主接线，须稳定且协作期限；调用容量不覆盖驱动自身的后台拓扑维护，
这些后台资源仍随宿主ClusterClient生命周期管理。

`Source.NewLayout(LayoutConfig)`只从该来源派生布局，调用时不再接收另一个Qualifier或客户端。
须显式提供namespace、两种数量、ProtocolVersion=1、已规范的DispatchGroup及已知PubSubMode。
DispatchGroup采用有界ASCII规范名称，不裁剪、不接分隔符|；不接原实现可能允许的任意消费组文本。
`Layout.Keyspace()`返回原布局身份的独立句柄头，可继续构造定义和地址；`Layout.Description()`显式返回配置与指纹副本。

`Layout.Confirm(ctx)`使用共享job_layout.lua，在registry的layout键上原子建立或逐字节比较以下指纹：
protocolVersion|qualifier|namespace|shardCount|fanoutBucketCount|dispatchGroup|pubsubMode。
首个节点以SETNX建立不带过期时间的marker，后续只有完全一致才收到OK；不一致返回ErrLayoutMismatch，
保持原marker。确认每次实际调用Redis，不缓存成功，不改写既有指纹或自动迁移数量。
ctx须存活且有期限，剩余时间最多MaxLayoutCallTimeout，即30秒；发命令前的期限或容量拒绝没有脚本副作用。
只有完整单项OK视为成功；未知代码、畸形回复、命令失败或异常返回ErrLayoutUnknown，marker可能已经建立。
相同固定指纹可以再次执行同一原子比对来确认事实，不能把响应丢失解释为尚未执行。

调用同步承担命令、解析和终态日志，容量直到实际退出才归还；等待取消不能代替原调用退出。
客户端Hooks属于宿主代码，期限不强制终止不协作的Hooks；真实收到OK时保留确认事实。
INFO记录实际确认与恢复，WARN记录有界容量拒绝，ERROR记录布局冲突和未知结局；
使用nalog固定来源限频，带抑制数与恢复事件，不输出来源、marker、指纹、凭据或底层错误正文。

此入口只确认Java与Rust共同的基础布局marker，定义登记使用下面单独的Register入口。
运行参数另由RuntimeProfile显式确认，命令元数据另由ProbeCapabilities读取；节点tzdb协商与执行资格尚未接入；
基础确认不开放业务路由、不授予租约或允许混合运行。

## 显式载荷与严格JSON

`NewPayload(PayloadConfig)`冻结SchemaID、WireCodec及原始Bytes，每次读取Bytes都取得独立副本。
MaxBytes为0时使用DefaultPayloadBytes，即65536字节；可显式设为正值，最多MaxPayloadBytes，即16MiB。
容量在复制或解析前核对，输入字节在构造期间不能并发修改。
SchemaID必须是非空规范文本，遵守定义Schema的UTF8、1024字节及控制字符限制，
载荷入口不会裁剪或以任务名补齐Schema，以免把另一份合同静默视为相同。
JSON自动通过严格结构检查；RAW与Protobuf保留包括零字节、非UTF8和空正文在内的全部原始字节，不推断消息类型。

`Payload.Description()`显式返回Schema、编码和大小，默认格式化及结构日志只显示固定类型摘要。
`Payload.Base64()`使用标准Base64字母表和填充，与原始字节逐一对应；不重排JSON或重新序列化业务值。
载荷不提供自动JSON信封编码，调用方须使用对应持久协议要求的字段，不能依赖Go对[]byte的默认JSON表示。

`ValidateJSONPayload(body)`检查单个完整JSON值，不要求对象根，也不绑定静态业务类型。
要求合法UTF8、完整Unicode代理对、有限数值，禁止BOM和尾随值；根深度为0，最大深度64。
容器、标量和对象键共同计入100000节点上限，正文最多16MiB；相同对象内解码后重名的键拒绝，
任意层级的精确@class和@type字段拒绝。空键、合法转义控制字符键、带点或方括号的键保持普通业务名称。
错误固定为ErrPayload，不包含原文、Schema、键名或底层解析错误。
此结构门禁与Rust严格载荷合同一致；Java当前JSON入口对重复键、尾随值和部分Unicode、预算输入有更宽接受范围，
不能从正常载荷相同推导所有非法输入的三端裁决相同。

`Definition.ValidatePayload(payload)`精确比较原定义Schema及允许的编码集合；
大小写、外围空白和Schema正文都不转换，正文可解析不能替代精确合同。
此检查只覆盖已冻结的本地声明，不验证业务字段、远端登记、能力存活或当前提交权限；
后续提交仍须核对运行时参数预算和持久状态。当前不调用业务序列化器、解码器或Handler。

## 运行参数声明与companion确认

`job.DefaultRuntimeConfig()`提供独立的42项容量、时间、保留与Fanout参数，`RuntimeConfig.Validate()`可在建立连接前纯校验。
零值不隐式变成默认值；计数使用共同有符号32位范围，时间使用毫秒且不得超过MaxRuntimeDurationMillis，
确保转换为Go计时器或TTL时可表示。MaxParameterBytes不超过MaxPayloadBytes，CompletionMaxLen不超过MaxPersistentInteger，
JSONDefaultTyping必须为false；枚举只接纳已有SerialOverflowPolicy线名。

校验包含下列安全关系：

- HandlerCapacity不超过ExecutorCapacity，MaxScanIntervalMillis不小于MinScanIntervalMillis，批量和重算上限为正。
- LeaseMillis严格大于两次LeaseRenewMillis加MaxToleratedGCPauseMillis；续期RTT加漂移预算严格小于LeaseMillis整除3。
- VisibilityTimeoutMillis不小于两倍LeaseMillis，ExecutorExpireMillis不小于两倍HeartbeatMillis。
- MinScanIntervalMillis严格小于XAutoClaimMinIdleMillis，后者严格小于VisibilityTimeoutMillis。
- Fanout投递批量不超过成员上限，累计参数不小于单参数上限，失联证据数大于1。
- Fanout创建超时严格小于根等待期，根等待期严格小于注册表回收宽限；Completion保留覆盖根等待期。

原Layout准备后，调用`layout.NewRuntimeProfile(config)`冻结完整声明，再以`profile.Confirm(ctx)`明确确认。
来源、namespace、分片、协议、DispatchGroup和PubSubMode继承原私有Layout，不能通过运行配置改绑。
`Description()`交付独立Layout、Config和Fingerprint值；默认格式化与结构日志不展开来源或完整指纹。

companion使用RegistryKeys.RuntimeLayout，末段为layout-runtime，与基础registry marker同slot。
按原Rust顺序使用以下35个字段，逐字段十进制或精确线名以竖线连接：

| 位置 | 字段 |
| --- | --- |
| 1 | protocol_version |
| 2 | lease_ms |
| 3 | visibility_timeout_ms |
| 4 | max_run_duration_ms |
| 5 | max_result_summary_bytes |
| 6 | max_dispatch_attempts |
| 7 | max_serial_backlog |
| 8 | serial_overflow_policy |
| 9 | run_retention_ms |
| 10 | completion_retention_ms |
| 11 | completion_max_len |
| 12 | completion_trim_batch_size |
| 13 | tombstone_retention_ms |
| 14 | max_parameter_bytes |
| 15 | max_catch_up_runs |
| 16 | max_catch_up_window_ms |
| 17 | executor_expire_ms |
| 18 | registry_gc_grace_ms |
| 19 | ready_max_wakeups |
| 20 | fanout_capacity_wait_ms |
| 21 | fanout_max_assignments |
| 22 | node_unready_evidence_count |
| 23 | fanout_max_members |
| 24 | fanout_delivery_batch_size |
| 25 | fanout_create_timeout_ms |
| 26 | fanout_max_wait_ms |
| 27 | fanout_retention_ms |
| 28 | fanout_cleanup_batch_size |
| 29 | fanout_max_total_parameter_bytes |
| 30 | json_default_typing，固定false |
| 31 | dispatch_group |
| 32 | pubsub_mode |
| 33 | qualifier |
| 34 | CronSemanticsID |
| 35 | CronTZDBVersion |

本地扫描、执行器与Handler容量、续期间隔、RTT与漂移、GC停顿、心跳及PEL空闲阈值不在35字段内，
仍分别满足完整本地校验；相同companion不表示全部本地配置相同。
这是Rust companion参数合同，Java基础布局确认不读取该额外marker，不能将其当成三端运行条件已全部一致。

Confirm先独立确认基础七字段，再用同一个job_layout.lua对companion执行单key SETNX或精确比较。
两步不是全局事务，基础已确认后companion仍可能失败；不撤销已建立marker、不缓存成功、不自动重发。
companion冲突返回ErrRuntimeProfileMismatch，命令、异常或畸形回复返回ErrRuntimeProfileUnknown，可能已经建立marker。
后次明确比对只证明当前回执，不撤销历史Unknown或授予节点资格。源容量保留到真实命令、解析和日志退出，取消不代替完成。
nalog记录实际参数确认及有界冲突、Unknown和回执恢复，不输出参数、原来源或任意错误正文。
声明与marker比较不执行配置对应的调度、租约、Handler或Fanout责任；命令元数据读取、能力登记、实际时间预算与准入须分别成立。

## 只读命令元数据探测

`profile.ProbeCapabilities(ctx)`继承原来源和冻结的PubSubMode，只发送读取命令，不调用Confirm、不创建marker或业务记录。
ctx须存活且有期限，剩余最多30秒；同一来源容量覆盖所有节点读取、解释和终态日志的真实退出。
取消不能提前归还仍在执行的调用；客户端的连接、Hook和后台资源继续由宿主管理。

一次批量`COMMAND INFO`读取TIME、EVALSHA、EVAL、XAUTOCLAIM、XREADGROUP、XGROUP、HSET、ZADD和SADD，
SHARDED再读取SPUBLISH、SSUBSCRIBE和SUNSUBSCRIBE，BROADCAST再读取PUBLISH、SUBSCRIBE和UNSUBSCRIBE。
服务端须接纳多命令批量INFO；单独读取各命令成功不能替代这个响应，不自动拆分或降级为其它模式。
每项按请求顺序精确核对 ASCII 命令名、非零整数arity和前三个整数key位置字段，命令名允许大小写差异，接纳6、7、10字段的定义形状。
flags须为最多64个非空且各不超过64字节的字符串。其余扩展字段不解释；不要求各后端的flags相同。
这是对完整定义的结构约束；原Rust的非nil定义判定更宽，不能从正常响应一致推导全部非法响应裁决相同。

单端点的 `ROLE` 须明确返回 `master` 和最多 64 个副本条目的数组。Redis 的三项回复须包含非负整数复制偏移，Dragonfly 的两项回复可省略复制偏移。
Cluster按以下顺序建立本次证据：

1. 真实读取CLUSTER SLOTS，要求16384个slot各被覆盖一次，目录最多16384段、最多MaxCapabilityMasters即64个主节点。
2. 从原ClusterClient为每个主节点的代表slot定位借用客户端，顺序读取CLUSTER MYID、完整三项ROLE和完整COMMAND INFO。
3. 再次真实读取CLUSTER SLOTS，要求所有slot的主节点ID及每个主节点地址与探测前完全相同。

主节点ID须为40位小写hex，地址须为不超过512字节的完整非通配host:port；同一ID在各段的地址必须相同。
每段最多65个节点条目，ROLE副本条目最多64个。缺段、重叠、身份或角色变化、节点缺席及目录变化均拒绝，无部分成功或自动重跑。
宿主ClusterSlots回调只负责驱动路由，不代替真实目录或节点身份。组件不另建节点工厂、不关闭借用节点，也不并发扇出节点命令。
代表slot通过固定最多65536次的二字节CRC16枚举定位，选择值仅供驱动路由，不作为数据命令key发送或持久化。

成功返回不可变CommandCapabilities；Description显式复制Commands和排序MasterIDs，单端点MasterCount为1且无Cluster ID。
零快照返回ErrCapabilitiesSnapshot，默认格式化和结构日志不展开来源、namespace或节点目录。
元数据缺项或结构不成立为ErrCapabilitiesUnsupported，读取失败或异常为ErrCapabilitiesUnavailable，目录或角色证据不成立为ErrCapabilitiesTopology。
正常取消沿用ErrLayoutContext；容量不足为ErrSourceBusy。失败不交付部分快照，也不会缓存上一次成功。
INFO记录本次元数据确认及恢复，WARN记录拓扑和容量拒绝，ERROR记录读取或命令表拒绝；固定来源限频，不输出底层错误正文、连接材料或节点目录。

快照只描述本次读取窗口，不是持续拓扑锁或节点执行资格。COMMAND INFO可读和命令存在不证明这些命令的执行ACL、
Lua内部命令权限、Pub/Sub订阅接线、实际时钟与GC预算、租约、worker能力登记或其它节点tzdb一致。
探测后拓扑仍可能变化；参数marker与命令证据分别核对，成功不会启动调度器、开放业务路由或授予执行权。

### Dragonfly Lua 执行策略

RedisJob 的 Fanout 快照按当前执行者索引读取同槽执行者键，串行领取在同一 Lua 原子步骤中读取同槽回收索引。Dragonfly 部署须允许 Lua 访问脚本运行时选择的同槽键。可在承载 RedisJob 的实例统一设置 `--default_lua_flags=allow-undeclared-keys`。执行阶段依赖脚本原子性，保持 `disable-atomicity` 关闭。部署多个主节点时在所有承载 RedisJob 槽的实例使用同一策略。 [Dragonfly Lua 文档](https://www.dragonflydb.io/docs/managing-dragonfly/scripting)

Fanout 改派与清理通过同一 Lua 事务中的 `XINFO GROUPS` 确认外部消费者组，再决定是否删除旧消息。相关流程需要 Dragonfly 2.1.0 或更新版本，也可使用包含等价事务支持的构建。缺少该支持的实例可能在执行脚本时阻塞分片。 [Dragonfly 的事务实现](https://github.com/dragonflydb/dragonfly/pull/8648)

`RuntimeNode` 与 `OrdinaryNode` 在登记执行者前运行只读检查。显式装配可先调用 `RuntimeProfile.ProbeLuaKeyAccess(ctx)`。它通过原来源在注册目录槽上执行实际 Lua 读请求，无需读取服务器配置，也不创建 Redis 键。默认严格策略返回 `ErrLuaKeyPolicy`，受管节点保持未就绪，诊断原因为 `lua_key_policy`。传输或回执故障返回 `ErrLuaKeyProbe`，诊断原因为 `lua_key_probe`。拓扑或策略变更后重新检查。低层写入一旦提交，仍按原回执合同处理未知结果。

## 普通Run只读原子投影

`layout.ReadRun(ctx, shard, runID)`按原来源、明确分片与32位小写hex身份读取普通Run，不搜索其它分片。
先GET核对已有基础布局marker，再执行单key只读脚本；marker缺席为ErrLayoutUnconfirmed，不一致为ErrLayoutMismatch，
均不创建marker或继续读取Run。marker与Run跨slot分别读取，不能将两次读取当成全局事务或布局迁移锁。
ctx须存活且剩余期限最多30秒；原来源额度覆盖命令、字段解释与终态日志的真实退出，取消不释放未退出调用。

脚本保持共同read_run的21字段顺序：runId、jobName、workerName、state、logicalFireAt、triggeredAt、attempt、
attemptToken、owner、leaseUntil、resultCode、resultSummary、errorType、errorSummary、parameterPayload、schemaId、
wireCodec、fanoutId、snapshotId、rootAttempt、createDeadlineAt。
在同一Lua原子边界中先对这些字段执行HSTRLEN，累计原始字节不得超过MaxRunRecordBytes，即24MiB，再HMGET。
因此并发写者不能在预算检查与取值之间扩大响应；脚本增加该预算前置，与原脚本字节和参数不同。
此上限覆盖这21个字段，不限制HASH的其它字段、服务端总存储、驱动开销或进程RSS；同来源容量仍需由宿主合理配置。

记录确实缺席返回nil、nil，存在但残缺不能当成未命中。成功返回不可变RunRecord；Description显式返回包含参数、
结果与执行身份的独立描述，默认String、GoString和结构日志只显示固定类型摘要。
jobName与workerName须为共同规范名称，runId须与查询一致，jobName按原布局计算的调度分片须等于明确分片。
这只核对记录内身份与寻址的一致性，不能从分片相同证明runId的全部派生输入或业务归属。

Go只接纳完整UTF8的文本或nil，不进行有损字符替换。缺失或空数值保留为零；非空数值须是规范十进制非负整数，
且不超过MaxPersistentInteger。attempt和rootAttempt另受有符号32位上限约束，attemptToken保留原文本，空不转换为字符串0。
state须是已知线名；非空wireCodec须为已知编码，空保持为空，不推断RAW。
parameterPayload保留原Base64文本，要求标准字母表、规范填充、无换行且填充位为零；用流式解码验证，解码正文最多16MiB，
不构造第二份完整正文，不重编码或解释业务JSON。schema、结果码、摘要、owner及Fanout关联材料保持原值，不据此认证或执行。

原Rust投影允许更宽的文本转换与整数范围，Java还把空token投影为数值0、空codec投影为RAW，且可接纳部分未填充Base64。
这些宽接受范围不由Go静默沿用；正常字段一致不代表全部非法或边界输入的裁决相同。
读取或异常失败为ErrRunRead，字段或预算不成立为ErrRunRecord，查询身份或分片不符为ErrRunRecordSource，不交付部分记录。
正常取消沿用ErrLayoutContext，容量不足为ErrSourceBusy；只读失败不改写、补齐或删除持久状态。
固定分类限频记录不可用、记录违例、身份及布局冲突，布局缺席和容量为WARN，其余读取拒绝为ERROR，正常未命中与取消不升级故障。
后续可解释回执产生INFO恢复事件，日志不含runId、任务名、owner/token、参数、摘要或任意错误正文。

所有字段只代表该单Run读取瞬间，不能凭owner、attemptToken、leaseUntil或终态值提交副作用、推进状态、证明Handler已退出或接管任务。
当前入口只观察普通Run，不启动消费、续租、恢复、回收或Fanout协调。

## requestId幂等手工触发

`profile.ManualFire(ctx, definition, requestID, payload)`继承原RuntimeProfile的来源、布局、VisibilityTimeoutMillis和MaxParameterBytes，
不重新接收客户端或Qualifier。definition必须来自同一私有Keyspace，描述值相同的另一份布局声明不能代替原身份。
requestID须为共同规范名称，不裁剪；同来源、namespace、任务与requestID按原ManualRunID合同得到稳定的32位runId。
payload须来自NewPayload，Schema逐字相同且codec在定义集合内，原始字节还须满足冻结运行参数的上限。
本地声明不成立返回ErrManualFireInput，在任何Redis调用和大载荷编码前拒绝。

调用先明确确认基础布局与35字段companion，确认失败不发送手工创建脚本；确认可能已经建立marker，不能把此阶段当成全局事务。
随后复验剩余期限、获取原来源共享额度，再编码Base64，避免容量拒绝前并发分配完整编码正文。
ctx须存活且剩余期限最多30秒，所有步骤共用同一原期限；编码后再次复验，取消时不新开发送。
一旦发送，命令失败或回执不可解释均可能已有写入；真实完整回执保留，即使调用方已取消，也不丢弃已确认的事实。
容量持续保留到真实命令、解释及终态日志退出，等待超时不替代原操作完成。

创建脚本使用原六键顺序：definition、run、visible、dispatch、completion、control，全部位于同一原调度slot。
前九参数保持原runId、requestId、Base64载荷、schema、codec、visibility、protocol、shard、jobName，后续增加当前合同门禁参数。
写入前按以下顺序复验：

1. 当前定义必须存在且为HASH，schedulerQualifier须与原来源相同。
2. 当前定义修订、完整摘要、任务与分片、Worker名及摘要路由、合同修订、schema、wireCodecs、trigger和scheduleType须与冻结声明一致。
3. 定义与命名空间都须为ENABLED，FANOUT_ONLY不能独立触发；Control确实缺席才使用默认开放，已有残缺或未知Control拒绝。
4. 相关键须为预期HASH、ZSET或Stream。若已有Run，还须核对其source、runId、requestId与jobName，不能采用其它身份或错误类型的记录。

采用已有Run返回ADOPTED，保留首次参数和全部运行事实，不替换成当前传入的新参数、不重发消息、不补齐可见索引。
当前定义或命名空间暂停后，同requestID仍先受准入门禁约束；幂等身份不绕过暂停、删除或当前定义合同。
采用只核对这里列出的幂等身份，不证明已有Run的全部字段、索引、参数或消息完整；需要观测时另用ReadRun及相关持久事实核对。

首次创建以同一次Redis TIME计算now与now+visibility，二者必须处于共同精确正整数域，并以规范十进制存储。
先HSET建立QUEUED Run，再XADD建立Dispatch消息，最后ZADD建立visible成员；同slot Lua串行执行，不允许并发调用插入中间步骤，
但Lua运行时错误不回滚已完成的命令。Dispatch信封继承原source、runId、jobName、workerName、protocolVersion与definitionRevision，
使用原近似MAXLEN 100000的Stream策略，不改变现有消息字段或另建通道。completion键保留原六键位置，创建不写Completion事件。
创建后attempt为0、无owner/token或租约；消息只是待消费事实，当前入口不调用Handler或分配执行权。

ManualFireResult只在完整回执中提供事实：

| Code | 字段与含义 |
| --- | --- |
| ManualFireCreated / OK | RunID、RedisNow和MessageID全部成立，消息ID须为完整规范Redis Stream ID |
| ManualFireAdopted / ADOPTED | 只提供原RunID，RedisNow为0、MessageID为空，不伪造首次发布证据 |
| ManualFireNotFound / NOT_FOUND | 定义缺席 |
| ManualFireStateMismatch / STATE_MISMATCH | 定义或命名空间未开放，或FANOUT_ONLY不允许独立触发 |
| ManualFireSourceMismatch / SOURCE_MISMATCH | 当前定义或已有Run的来源与原声明不符 |
| ManualFireDefinitionMismatch / DEFINITION_MISMATCH | 当前定义合同已不同于本次冻结声明 |
| ManualFireStorageMismatch / STORAGE_MISMATCH | 类型、Control或已有Run幂等身份不完整或不一致 |
| ManualFireClockMismatch / CLOCK_MISMATCH | 权威时刻或可见截止不能处于共同精确整数域 |

后六种返回完整类别及ErrManualFireRejected，不提供RunID、时刻或消息ID；布局与参数确认失败沿用对应固定错误。
命令、异常、未知类别、畸形结构或身份/时刻/消息字段不成立返回零结果与ErrManualFireUnknown。
Unknown不能当成未创建或安全采用新requestID；应保留原稳定身份并读取事实，明确继续也可能只收到ADOPTED。
例如HSET已完成而XADD失败后，重放会采用已有Run，并不补发消息或建立缺失索引，当前入口不执行后台恢复。

Go增加了当前定义CAS、存储及同次TIME整数门禁，并严格解释全部回执字段，与原Lua字节、参数及宽接受范围不同。
参数marker、命令元数据与创建分别确认，均不构成Worker能力登记、执行ACL、时钟预算已执行或混合语言节点资格。
INFO记录实际创建/采用回执及回执恢复，WARN记录未命中、准入及容量拒绝，ERROR记录来源/合同/存储/时钟或Unknown，
固定来源限频并保留抑制数。常规日志采用固定字段，保留 requestID、消息ID、任务名、schema、载荷及原始错误的私密边界。
创建或采用回执携带有效 W3C 链路时，日志附带 `trace_id` 及已确认的派生 `run_id`。原 Redis Run 与 Dispatch 信封沿用原字段。
回执默认格式化及结构日志为固定摘要，只有显式字段读取交付运行身份。

## 有界只读到期扫描

`layout.ScanScheduleDue(ctx, shard, limit)`在原来源与明确调度分片读取有限候选，不搜索其它分片。
limit须为1至MaxScheduleScanItems，即4096，越界返回ErrScheduleScanInput，不隐式截断或把0解释为不限量。
这是单次读取上限；RuntimeConfig.ScanBatchSize的声明不会自动启动扫描循环或改变此入口的界限。
ctx须存活且剩余期限最多30秒，同来源容量保留到真实命令、解释和日志退出；正常取消不交付迟到快照或释放未退出额度。

先GET复验既有基础marker，缺席或不一致沿用ErrLayoutUnconfirmed、ErrLayoutMismatch，不创建marker。
随后在原schedule和control同slot的一个Lua调用内读取TIME、ZRANGEBYSCORE的有限到期项、ZRANGE的全索引最小score，
以及namespaceState和每个本批候选的definitionRevision。快照不会移除、重排或推进索引，也不写入Run或消息。
基础marker和分片读取分别执行，不能当作跨slot全局事务或持续布局锁。

候选按score升序、同score按成员原始ASCII字节顺序交付，不能重复，数量不得超过本次limit。
任务名须为共同规范名称并按原布局映射到该分片；所选定义的source和jobName须匹配，修订须为规范正整数。
只检查本批候选和最小score，不扫描所有未来成员、重建完整定义、过滤定义状态或验证其完整语义摘要。
例如暂停定义仍残留在schedule时，扫描继续报告它；真正触发必须重新复验定义状态、修订、score、合同与命名空间门禁。

Redis时刻和返回的score须为共同精确正整数，修订不得超过MaxPersistentInteger。
文本数值要求规范十进制；后端Lua返回原生数值score时，先确认其为精确正整数再转为规范文本，
小数和越界值在RESP交付前拒绝，避免Lua数值序列化截断后看似合法。
脚本在返回前限制名称最多128字节、数值最多16字节，并限制所选定义的来源和名称字段读取。
这些门禁限制返回材料，不限制Redis已存储的其它内容、ZSET检索内部工作内存或进程RSS。
脚本增加了来源、字节和数值约束，参数也增加原source，与原scan_due的字节和宽接受范围不同。

ScheduleDueSnapshot的Description显式返回来源、namespace、shard、RedisNow、HasNext、NextFireAt、NamespaceState及独立Entries副本。
空索引仍返回完整快照：HasNext=false、NextFireAt=0、Entries为空；正常空批次不作为故障。
HasNext=true表示索引存在最小score，它可能已经到期，不能把NextFireAt当成所有到期项处理完后的未来时刻。
有到期候选时首项score必须等于最小值，每项不晚于同次RedisNow；空批次不能同时声称最小值已到期。

Control确实缺席才按ENABLED解释，已有残缺或未知状态拒绝；支持ENABLED和PAUSED两种观测状态。
PAUSED时仍返回原候选和最小score，调用方须保留调度事实，不能因读到候选而绕过暂停。
原Rust和Java解析器将未知namespace状态映射为关闭，Java还可忽略不完整尾部三元组并把部分缺数值视为零，
Go对此返回ErrScheduleScanRecord，不能从正常字段一致推导非法响应也完全一致。

命令或异常失败返回ErrScheduleScanRead；所选定义来源缺席或不符为ErrScheduleScanSource；字段、顺序、预算或时刻关系不成立为ErrScheduleScanRecord。
任何失败都不交付部分候选，不改写、跳过或删除异常成员。零快照拒绝，默认格式化及结构日志不展开任务列表或时刻材料。
固定分类限频观察读取、来源与协议拒绝，布局缺席和容量为WARN，其它读取拒绝为ERROR；空批次及正常取消不升级错误。
后续可解释快照产生INFO回执恢复，不代表获得调度领导权、执行租约或完整节点资格；日志不含任务名、时刻、修订或底层错误正文。

## 本地误触发计划

`profile.PlanDue(ctx, definition, logicalFireAt, redisNow)`按原私有Keyspace定义与冻结运行参数，
把一个逻辑score展开为不可变DuePlan。只计算，不发送Redis命令、不确认marker、不创建Run或更改索引。
两个时刻都须为共同精确正整数，Cron锚点须匹配冻结计划；手工、FANOUT_ONLY及其它来源的定义拒绝。
redisNow必须由调用方明确提供，本入口不证明其来自Redis、不证明新鲜度，也不读取本地时钟。

当`redisNow-logicalFireAt > ScheduleRTTAllowanceMillis`时视为错过，等于容忍值仍按正常一格处理。
Go、Rust 和 Java 对 `FIXED_DELAY` 使用相同的时间锚点。执行项的后继为 0，等待任务完成后再计算下一次触发时间。
错过且策略为 `DO_NOTHING` 时跳过本次执行，下一次触发时间为 `redisNow` 加固定延迟，即使原计划的下一拍仍在未来也按观测时刻重新起算。
其它自动计划未错过时推进一格；错过后DO_NOTHING跳过、FIRE_ONCE_NOW执行一次，后继都跨至观察时间之后。

CATCH_UP只执行MaxCatchUpWindowMillis窗口内最近的MaxCatchUpRuns个刻度，窗口下界包含在内。
更早积压由前置SkipRun项跨过；之后每项的LogicalFireAt与前一项ProposedNextFireAt连续。
DuePlan.Description交付独立Items切片，各DuePlanItem包含Request与MustEndInFuture。
只有最后执行项要求未来后继；前置跳过及历史中间执行项保留false，不能用单项FireDue循环代替批量CAS。
完整追赶链可交给FireDueBatch显式分段提交；单项FireDue继续要求未来后继，不能代替历史中间项。

ctx须存活且剩余期限最多30秒，共享原来源容量直到计算及终态日志真实退出；取消不交付部分计划。
固定速率用精确算术跨越网格，Cron窗口定位与窗口枚举共享MaxDuePlanAdvances一百万次后继推进预算，逐次检查取消。
MaxDuePlanItems为4096，包含前置跳过；配置允许的实际链超量时整体返回ErrDuePlanLimit，不静默少执行Run或按DO_NOTHING降级。
这比Rust分别限制两段枚举更严格；Java窗口内枚举超十万次会降级跳过，Go拒绝该类预算耗尽。
巨大MaxCatchUpRuns不产生同等大小预分配，只有实际请求链超量才拒绝。
私有来源或输入不符返回ErrDuePlanInput；无后继、计算越界或超出共同精确整数域为ErrDuePlanTime；异常计算为ErrDuePlanUnknown。
默认格式化和结构日志不展开定义、配置、请求或时刻。计算失败按固定类别限频，取消不升级ERROR，成功INFO只说明本地计划形成。

## 单项到期CAS触发

`profile.FireDue(ctx, definition, request)`在原来源和调度分片内处理一个明确的自动调度请求。
definition必须来自原私有Keyspace，支持FIXED_RATE、FIXED_DELAY和已冻结的共同Cron域；手工或FANOUT_ONLY声明拒绝。
DueFireRequest包含LogicalFireAt、ProposedNextFireAt、SkipRun和Misfire。调用方须按冻结定义与运行参数选择策略，
本入口不从本地时钟推断误触发，不自动执行DO_NOTHING、FIRE_ONCE_NOW或构造CATCH_UP请求链。

LogicalFireAt须为共同精确正整数，所有持久数值不得超过MaxPersistentInteger。
普通非误触发请求恰好推进定义的一格；误触发的固定频率后继可跨多格，但须保持原网格，Cron后继须是同一冻结计划中的后续匹配整秒。
固定延迟执行项只接纳ProposedNextFireAt=0，等待实际完成时再建立延迟锚点；固定延迟跳过项允许明确的正向后继，随后由Redis复验其仍在未来。
SkipRun须同时明确Misfire=true。误触发决定使用MISFIRE作为稳定运行身份的触发类型，与同逻辑时刻的常规触发身份不同。
未通过来源、数值、网格、Cron或标志门禁返回ErrDueFireInput，在任何Redis副作用前拒绝。

先分别确认基础布局与35字段companion，确认失败不发送触发脚本；真正发送前复验原期限并获取同来源额度。
ctx须存活且剩余期限最多30秒，确认、发送、解释和日志共用原期限，容量到真实退出才归还。
写入前取消不新开发送；一旦发送，命令失败可能已有全部或部分写入，完整真实回执保留，即使调用方已经取消。

脚本沿用原六键顺序：schedule、definition、run、visible、dispatch、control，全部同slot。
原十三个参数保持位置，另附完整冻结登记声明用于语义门禁；字节和参数与原fire_due不同。
先核对当前定义source、开放状态与命名空间，再比较修订及完整冻结语义字段，包括Cron、zone、间隔、并发、误触发、执行和Fanout合同。
随后核对相关存储类型和当前schedule score。source不符、声明变化、保护态、存储异常或score已变都不能推进调度。
schedule score是本次逻辑时刻的CAS权威，定义HASH中的nextFireAt不是这一门禁的替代。

同一次Redis TIME决定是否到期、是否需要重算、创建时刻和可见截止；时刻与截止须处于共同精确正整数域。
单项非固定延迟请求的后继必须晚于该时刻，固定延迟跳过项同样要求未来后继；否则返回NEED_RECOMPUTE并保留原score。
本入口不提交具有历史中间后继的追赶链，不能把单项请求循环当成批量追赶事务。

SkipRun只更新lastFireAt、nextFireAt和schedule成员，不创建Run或消息。
执行项先建立QUEUED Run，再XADD原Dispatch信封、ZADD可见性，最后推进schedule；固定延迟执行项移除schedule成员，等待后续完成流程重挂。
固定延迟移除成员时保留定义原有lastFireAt/nextFireAt字段，不能把这些历史字段误当成已建立完成锚点。

补跑的触发类型保留为 MISFIRE。若当前定义仍启用、修订一致且调度类型为 FIXED_DELAY，补跑终态同样重挂后继。进入 RETRY_WAIT 时仍等待本次 Run 结束，手工触发不重挂。
自动Run使用冻结定义的首个编码，继承schema与合同，不提供新的手工参数正文；创建后无owner、attempt token或执行租约。
Lua串行执行不等于运行时错误回滚：前面的Run或消息可能已经存在，而后面的索引尚未完成。

DueFireResult按以下类别交付本次完整事实：

| Code | 回执边界 |
| --- | --- |
| DueFireCreated / OK | 提供RunID、RedisNow、MessageID及已应用的NextFireAt；固定延迟执行项NextFireAt为0 |
| DueFireSkipped / SKIPPED | 提供RedisNow和已应用NextFireAt，不提供RunID或MessageID |
| DueFireAdopted / ADOPTED | 只提供原RunID，不提供时刻、消息或后继已完成的证据 |
| DueFireStateMismatch / STATE_MISMATCH | 当前定义或命名空间未开放，或定义缺席 |
| DueFireStale / STALE | 当前修订或score不再匹配请求 |
| DueFireNotDue / NOT_DUE | 逻辑时刻仍晚于RedisNow，提供该权威时刻，不写Run |
| DueFireNeedRecompute / NEED_RECOMPUTE | 后继已不在未来，提供RedisNow，不推进原score |
| DueFireSourceMismatch / SOURCE_MISMATCH | 当前定义或已有Run来源不符 |
| DueFireDefinitionMismatch / DEFINITION_MISMATCH | 同修订下的冻结语义或路由字段已不一致 |
| DueFireStorageMismatch / STORAGE_MISMATCH | 类型、Control或已有Run逻辑身份不成立 |
| DueFireClockMismatch / CLOCK_MISMATCH | 权威时刻或可见截止不能处于共同精确整数域 |

后八种提供类别与ErrDueFireRejected；只有NOT_DUE和NEED_RECOMPUTE带RedisNow，其余不附时刻或身份。
未知类别、畸形回复、错误身份或不成立的时刻因果关系，以及命令或异常失败，返回全零结果和ErrDueFireUnknown。
回执默认格式化及结构日志不展开运行或时刻材料，显式读取字段才交付这些事实。

普通成功会推进或移除原score，因此相同请求重放通常先返回STALE，不能把STALE解释为此前未创建。
若先前HSET已完成而XADD失败，原score仍在，同请求可能ADOPTED；采用保留首次Run，不重发消息、不补visible，也不推进原score。
采用仅核对source、runId、jobName、逻辑时刻和triggerType，不证明既有Run全部字段或索引完整。
Unknown不能当成未写入或安全换新身份重试，须保留原稳定身份并另行读取事实；当前入口不执行后台补偿。

INFO记录实际创建、采用、跳过与回执恢复；WARN记录状态、STALE、未到期、重算及容量拒绝，ERROR记录来源、声明、存储、时钟及Unknown。
使用固定有界分类保留抑制数，不记录任务名、runId、逻辑时刻、schema、消息身份或任意错误正文。
创建或推进只建立持久事实，不建立Worker能力登记、调度领导权、Handler执行或跨语言节点资格。

## 调度扫描轮次

`profile.NewScheduleScanner(definitions)`冻结本profile原私有Keyspace的本地定义，同名拒绝，数量为1至MaxScheduleScannerDefinitions（256）。ScanBatchSize不得超过256，NeedRecomputeMaxRetries不得超过MaxScheduleScannerRounds（64），不静默缩小已有配置。构造不访问Redis、不登记节点、不需要Handler或ExecutorIdentity，也不启动后台循环。

`scanner.ScanOnce(ctx, shard)`在原分片执行显式轮次，ctx须存活且剩余期限最多30秒，覆盖全部读取、计算、分批CAS和日志。每个owner同时只受理一个调用，其它调用返回ErrScheduleScannerBusy；不同owner仍通过服务端score CAS与稳定RunID保持持久唯一性。本入口不取得分片领导权或Handler执行权。

每轮先读取到期候选与同刻命名空间状态。暂停时不计算或推进score；缺少本地声明、本地修订不同、手工或Fanout能力定义只忽略，候选留给具备自动合同的节点。使用同一Redis观察时刻逐项PlanDue，全部计划完成且累计不超过MaxScheduleRoundItems（4096）后才允许本轮第一次发布；任何计算或预算失败都停止本轮，不能交付部分计划后继续其它任务。单个计划仍受自身数量、Cron推进及整次ctx预算约束。

完整计划按候选顺序和冻结ScanBatchSize拆成FireDuePlansBatch对应的同槽批次。只有明确NEED_RECOMPUTE才停止旧余量、重新读取权威score与时刻并计算下一轮；重算次数耗尽后返回RecomputePending，保留完整已确认计数。正常状态、STALE或NOT_DUE属于完整观察；来源、定义合同、存储或时刻的持久门禁拒绝停止后续批次并关闭该owner，完整同批事实仍保留。

ScheduleScanResult通过Description显式交付Rounds、Candidates、Ignored、Submitted、Created、Adopted、Skipped、ScheduleLagMillis、NamespacePaused、RecomputePending、Uncertain及封闭Results分布。候选数与结果数是累计观察，不保证跨轮次唯一；Submitted只统计完整已知批次的项，包含明确拒绝，不能当作实际写入数或Handler完成数。后批失败保留前批已确认计数；未知批次整体不加入局部计数。

未知发布在低层终态日志之前关闭扫描准入并保留Unsettled，畸形回复、响应丢失、异常退出都不能触发自动重发。Snapshot中的Active持续覆盖整轮及所有最终日志，日志阻塞时也不能提前释放；Unsettled不因真实idle自动清除。纯读取失败不会伪造未知发布，但异常退出可以关闭owner。结果默认格式化不展开材料，日志只记录本地身份、固定原因与已确认计数。

`StopAdmission()`幂等关闭后续轮次、计算与批次，不强杀当前调用或接管来源关闭。`Wait(ctx)`等待真实退出；等待超时返回ctx错误并继续保留Active，真实排干但仍有未知事实时返回ErrScheduleScannerUnsettled。未关闭准入的Wait不阻止此后受理新轮次。本入口没有自动清账或重新开放；节点心跳、promote、消费、恢复、Fanout与循环调度仍由宿主显式接线。

## 批量到期CAS触发

`profile.FireDueBatch(ctx, plan, offset, count)`只提交原PlanDue形成的不可变计划片段。
offset为零基起点，count为1至MaxDueBatchItems（256），必须完整落在计划内；过大、空、越界或另一私有Keyspace的计划返回ErrDueBatchInput。
原RuntimeConfig全部字段必须相同，不能用不同追赶窗口或容忍参数重绑计划。相同描述的另一个Keyspace也不能替代原绑定。
FireDueBatch每次只处理一个定义的连续片段，调用方可显式分段处理更长计划；没有自动拆批、重算、补偿或命令重试。

`profile.FireDuePlansBatch(ctx, slices)`可把同一分片多个原计划的连续片段按显式顺序合为一批。每个DuePlanSlice包含Plan、Offset、Count；片段数量及所有Count之和均为1至256，每个片段都须完整落在原计划内。所有计划必须来自本profile原私有Keyspace和完整相同的RuntimeConfig，三个共同索引键必须一致；跨分片、跨来源、配置差异、空片段或超总预算在任何Redis调用前整体拒绝。调用期间不得并发改写输入，发送前已固定的键、参数和同序解释条件不受随后调整公开描述影响。

合批保持调用方给出的片段顺序及片段内顺序，不排序、去重、补接缺失项或自动拆批。同一任务的后续片段仍受当前schedule score的逐项CAS约束，未提交前段或重复逻辑项可能得到已知拒绝；不能把本地计划组合当成持久授权。所有项与单计划入口共享以下同一脚本、时刻、回执和Unknown边界。

先确认原基础布局和35字段companion，再使用一次EVAL；ctx须存活且剩余期限最多30秒。
取消不放弃仍在执行的写入与日志责任，发送后完整真实回执保留，发送前最后复验期限。
键顺序为共同schedule、visible、control，然后每项definition、run、dispatch；均在同一slot。
参数保持原批量十三项的顺序，每项另附完整冻结登记二十五项；字节、参数与原批量脚本不同。

整批只读取一次Redis TIME，每项仍独立复验当前source、开放状态、修订、完整语义、存储类型和schedule score。
历史中间项可以推进到仍已到期的后继，MustEndInFuture只在原计划要求的尾项生效；固定延迟执行项保持后继0。
固定延迟DO_NOTHING跳过项也须保持未来后继，这是Go比原批量Lua更严格的时间门禁。
每项副作用顺序和单项入口一致；前置跳过、已建Run、消息与索引不会因后项拒绝而撤销。
采用既有Run不补消息、visible或score，因此后续链项可以返回STALE；先前拒绝也不停止解释其它项。

DueBatchResult包含RedisNow和与所选片段等长的Items，各项使用DueFireResult的封闭类别。
全部已知成功时err为nil；任何已知拒绝返回ErrDueBatchRejected，同时保留完整同序回执，包括其它已完成项。
共享时刻在全局门禁不成立时，所有项为CLOCK_MISMATCH，RedisNow为0；逐项可见截止越界则保留有效共享时刻及各项结局。
采用项仍只交付RunID，不把批次的共同时间伪装成该Run创建时间或score已推进的证明。
某项未知、项数不符、消息不合法或因果关系不成立，整个回执返回零结果及ErrDueBatchUnknown，不交付局部可解释项。
命令、异常或响应丢失也为Unknown，可能已有部分或全部写入；脚本串行不意味着运行时错误回滚。

默认格式化与结构日志不展开身份、时刻或消息。每次调用每种拒绝最多更新一个固定gate，保留抑制数和恢复事件；
完整回执的INFO计数只说明创建、采用、跳过和拒绝事实，不证明Handler执行、Worker资格或租约。

## 执行器身份

`NewExecutorIdentity(applicationName, instanceIdentity, startupID)`显式冻结稳定节点与本次启动的两层身份。
每个组成字段最多1024输入字节，只去除共同首尾ASCII空白，规范后为1至128字节的ASCII名称；三段均禁止冒号。
NodeIdentity为`application:instance`，ExecutorID为`application:instance:startup`，完整上限分别为257和386字节，不按普通名称上限截断。
应用和实例应跨启动稳定，实例须在应用内唯一；startupID须由调用方为每次启动提供唯一值，重启不得复用。
构造器只保证本地形状和字段边界，不证明这些外部唯一性条件已经成立。

原Rust和Java名称规则允许组件含冒号，因此`a:b`加`c`与`a`加`b:c`可能形成同一节点身份。
Go在该入口明确采用更窄的组件域以保留三段边界；这不改变原NormalizeName或已存完整身份的只读、键派生规则。
共同域内组合字节与原实现一致；原实现对部分非ASCII首尾空白或更大原始输入的接受范围不扩展到本入口。
Java注册表自行生成32位启动UUID，Rust独立配置入口可以使用主机环境作为实例降级；Go要求显式三段，不读取主机或环境、不生成启动标识。

ExecutorIdentity不可变，Description显式交付ApplicationName、InstanceIdentity、NodeIdentity、ExecutorID和StartupID的值描述。
空或非法身份返回ErrExecutorIdentity且无部分状态；默认格式化、结构日志及直接JSON序列化不展开身份字段。
身份可用于原registry键和能力快照摘要，构造成功不表示能力已经登记、心跳有效、获得租约或允许执行Handler。

## 执行器登记声明

`profile.NewExecutorDeclaration(identity, definition)`在原私有Keyspace冻结后续登记与注销所需的完整坐标、身份、Worker合同和预算。
只形成数据，不发送Redis命令、不确认marker，也不建立存活、心跳或能力记录。
identity必须由显式身份入口形成，definition必须来自原私有Keyspace；空句柄、来源重绑及超出共同精确整数域的持久数值整体拒绝。
自动定义无需提供首个schedule score，因为本入口不安排调度；手工、自动和FANOUT_ONLY声明均可形成描述。

ExecutorDeclaration.Description显式交付原身份、定义名、WorkerName、WorkerKey、ContractRevision、SchemaID、WireCodecs、
Runtime、ImplementationDigest、CapabilityDigest、CanonicalDigest、FanoutCapable、Capacity和ExpireMillis。
Runtime固定为`go`；ImplementationDigest按原worker_key算法处理`application:go:job`，只用于观测，不决定跨语言兼容。
CapabilityDigest与CanonicalDigest相同，按原算法处理`worker:contractRevision:schemaId:wireCodecs`。
这些复合材料均作为一个UTF-8字段添加四字节长度前缀，再取完整SHA256；不能改成多字段framing，也不能按普通名称长度截断Schema。
摘要不能替代原Worker和合同字段复验，运行时标记或实现摘要不同也不能单独构成合同冲突。

FanoutCapable只表示冻结定义的FANOUT_ONLY角色，不证明本地具有Handler；普通定义不应因此进入Fanout能力快照。
Capacity与ExpireMillis来自原冻结RuntimeConfig，不读取后续可变配置；声明不保存客户端或承担后台心跳。
默认格式化、结构日志及直接JSON序列化不展开身份、Schema或原始键，显式描述是独立值。
失败返回ErrExecutorDeclaration，不形成部分声明或持久副作用；实际登记、续期、失权和注销责任仍须由注册表入口执行。

ExecutorState只接受精确ACTIVE与DRAINING，ParseExecutorState及Text/JSON解码拒绝未知值、数字、null和外围空白，失败保持接收者原值。
状态值表达登记协议中的开放或排干状态，读取或构造该值不执行任何准入转换或授予续期权。

## 有界执行器注册表

`profile.NewExecutorRegistry(declarations)`冻结1至MaxExecutorDeclarations（256）份原登记声明，随后通过Register、StopAdmission、Unregister显式维护持久存活和能力事实。
所有声明必须属于同一原私有Keyspace、完整相同RuntimeConfig及同一执行器身份；每个Worker只能有一份代表声明。
复用同一Worker合同的多个定义由宿主明确选择一份代表，不能把同一成员元数据按本地调用顺序轮流覆盖。
构造时复制并排序集合，提前保存全部注销坐标；未收到登记OK的Worker也保留坐标，不能在不确定写入后遗忘它们。
同一进程身份须由一个注册表负责其完整Worker集合，宿主不能把同一身份拆给多个独立生命周期所有者。

注册表借用原客户端，不修改连接、Options、节点工厂或Hooks，不关闭客户端。
不安装Handler、不启动心跳、GC或后台补偿。登记前宿主必须已安装相应Handler，并自行保障实例及启动身份唯一。
FANOUT_ONLY声明才发布Fanout能力和合同；普通定义只发布执行器存活及Worker路由绑定，不因同名Worker进入能力快照。

### 显式登记

`registry.Register(ctx, declaration, state)`只接受固定集合内的同一私有声明及合法ACTIVE或DRAINING。
ctx须存活且剩余期限最多30秒，确认基础布局与35字段companion后，只发送一次原六键、十六参数顺序的登记脚本。
同一注册表最多一个真实操作，拒忙不排队；来源额度及本地操作责任覆盖确认、命令、解释和终态日志。
发送前再次检查期限和本地准入，取消不释放仍在执行的命令；完整真实回执保留，即使调用方已经取消。

脚本先核对相关存储类型、同一次Redis TIME与精确未来截止。
既有执行器必须完整匹配executorId、nodeIdentity、startupId和applicationName，心跳修订须为共同精确正整数且仍可加一。
已有DRAINING记录不接受ACTIVE登记；已冲突合同继续返回CONTRACT_MISMATCH，不因后来字段相同而清除保护。
已有Fanout合同还须具有正确Worker、合同修订、schema、wireCodecs和规范摘要，残缺或未知状态拒绝。
普通定义不访问Fanout合同和成员存储，因此无关能力存储类型不改变其职责。

Worker绑定先固定，合同不一致时持久化CONFLICT后拒绝；登记拒绝不等于完全没有副作用。
成功依次推进heartbeatRevision、写执行器主记录与存活索引，再发布明确的Fanout成员和元数据。
这些保护门禁及原四身份复验使脚本字节与原实现不同，参数顺序保持一致；Lua运行时错误仍不回滚前序写入。
运行时`go`及实现摘要只用于观测，不代替Worker合同比较。

| ExecutorRegisterCode | 回执边界 |
| --- | --- |
| ExecutorRegisterOK | 完整RedisNow、ExpireAt和HeartbeatRevision；截止必须恰为权威时刻加冻结ExpireMillis |
| ExecutorRegisterWorkerConflict | Worker摘要绑定已属于其它Worker |
| ExecutorRegisterContractMismatch | 合同不相容或已有CONFLICT，保护标志可能已经写入 |
| ExecutorRegisterStorageMismatch | 存储类型或合同、状态材料残缺 |
| ExecutorRegisterStaleExecutor | 既有进程身份不符，或试图重新开放已排干记录 |
| ExecutorRegisterClockMismatch | 权威时间或存活截止不能在共同精确整数域内表示 |
| ExecutorRegisterRevisionMismatch | 既有心跳修订非法或无法再精确加一 |

已知拒绝返回类别与ErrExecutorRegistryRejected，不交付存活数字；命令失败、异常或不成立的回执因果关系返回零结果与ErrExecutorRegistryUnknown。
某次OK只证明该次存活写入，不证明响应被使用时仍有效、Handler执行或获得租约；单次Register不启动续期，显式请求心跳和普通节点HeartbeatLoop见下文。

### 撤权与全量注销

StopAdmission永久关闭本地新登记，状态先于日志生效，日志不持控制锁。
此前已经取得发送许可的命令仍可完成发布；本地撤权不把它们解释为已取消或已退出。
`registry.Unregister(ctx)`先执行本地撤权，再尝试唯一清理操作；如果登记或其终态日志仍活动，返回ErrExecutorRegistryBusy，不越过它发出注销。
宿主须保留原注册表和借用客户端，等真实操作退出后显式再次调用；没有隐藏重试或后台注销。

注销使用原executors、executor、GC与全部已知Worker的members/metadata坐标，另加完整四身份参数。
不再次要求布局或companion一致，因为marker变化不能阻止清理先前已经发布的本进程能力。
首次撤销前复验所有存储类型、主记录身份及已存在成员的节点、启动和应用字段。
存在主记录时先写DRAINING及fanoutReady=false，再移除全部已知成员与本执行器元数据、存活和GC索引，最后删除主记录。
主记录缺席时仍清理全部已知能力残留后返回NOT_FOUND；原脚本的该分支会提前返回，Go在此明确执行更完整的清理。
只删除本执行器的精确字段，不删除其它执行器，不删除共享Worker绑定或合同。

ExecutorUnregisterOK和ExecutorUnregisterNotFound为已确认清理；身份覆盖或存储异常分别返回ExecutorUnregisterStaleExecutor或ExecutorUnregisterStorageMismatch及ErrExecutorRegistryRejected。
未知响应或执行失败为零类别及ErrExecutorRegistryUnknown，保留全部坐标和待清理责任，不能当作回滚或注销完成。
清理已经确认且该操作与日志真实退出后，重复Unregister读取本地完成事实，不再次发送命令；登记入口始终不再开放。

Status显式提供KnownWorkers、Withdrawn、OperationActive、CleanupPending及Unregistered，以及HeartbeatPending、ConfirmedRevision、ConfirmedFanoutWorkers、RegistrationUncertain、AuthorityExpired和RetiredCapabilities。
Unregistered可以在终态日志输出前成立，此时OperationActive仍为true；不能只看CleanupPending便提前关闭借用客户端。
异常确认链退出时也保守保留CleanupPending，取消不代替真实完成；固定坐标须一直保留到清理结局明确。
状态快照只描述这个本地注册表，不证明整个应用Handler已排干或其它节点已经停止投递。

INFO记录实际登记、注销、本地撤权及回执恢复，WARN记录容量、已撤权入口与确认拒绝，ERROR记录未知副作用、合同、身份、存储、时钟及修订保护。
所有类别使用固定有界gate保留抑制数；日志不展开身份、Worker、Schema、权威时间或底层错误正文，默认格式化与结构日志也不展开注册表和存活回执。

## Fanout 执行器不可用证据

监视器确认当前分配无法接收或启动后，可用同一布局的开放根和已投递分片调用`profile.RecordFanoutEvidence(ctx, root, shard)`。登记槽内复验原目标启动身份、心跳修订和当前存活，按不同 Fanout 根累计不可用证据。同一根的重复报告保留原证据及保留期。严格快照继续依照原目标退避，仍在线的容量等待由容量控制处理。

达到`NodeUnreadyEvidenceCount`后，原目标进入`FANOUT_UNREADY`并退出新 Fanout 快照。保护时长使用`ExecutorExpireMillis`，证据保留用`RegistryGCGraceMillis`。后续心跳在 Redis 时钟到达保护截止前继续维护存活；到期后的新心跳可清除不可用证据并恢复就绪。已换启动、不同心跳修订及已离开活跃登记的报告交付确定结果。已授权写入后无法确认时返回`ErrFanoutEvidenceUnknown`，由监视器核对实际持久状态。

## 单Worker能力撤销

`registry.RemoveCapability(ctx, declaration)`先永久停止本注册表对一个Fanout Worker的登记及续期，
再显式清理原成员索引、八项成员元数据及执行器主记录的对应反向字段。
declaration必须是原固定集合中的同一私有Fanout声明；普通声明、相同描述的新对象及其它来源均在本地拒绝。
宿主负责确认该Worker已无需要它的本地定义或Handler；本入口不计算引用计数，不等待Handler退出。

本地先移出已确认心跳集合并使旧未发快照失效，即使ctx不成立、来源拒忙、命令未知或服务端拒绝，
该Worker也不会重新进入后续心跳。重复Register返回ErrExecutorCapabilityWithdrawn；
同一注册表不恢复已退役Worker，需要重新发布时由宿主以新的启动身份建立完整登记生命周期。
其它正常Worker及整个执行器存活窗口仍保留，RetiredCapabilities只记录固定集合中已退役的数量。

撤销与登记、心跳、全量注销共用唯一真实操作责任，活动操作未退出时拒忙，不提前删除远端记录。
已经取得许可的登记仍可能完成写入，但其迟到确认不会重新加入本地续期集合；原始OK事实保留并返回ErrExecutorCapabilityWithdrawn。
旧心跳若已经发送仍保留真实执行责任；若结局未知且冻结载荷包含已退役Worker，则禁止原样重发，
PendingHeartbeat继续保留该事实，宿主须显式全量Unregister结束该进程生命周期。
单Worker撤销不清除唯一未决心跳，也不把未知结局解释为已取消。

ctx须存活且剩余期限最多30秒；清理不依赖原运行参数marker仍相同，StopAdmission或本地存活过期后仍可调用。
Lua在首次删除前检查三项存储类型、既有主记录四项完整身份，以及非空成员身份字段。
主记录缺席时仍清理已知成员残留；不删除其它执行器、其它Worker、共享合同、摘要绑定、存活索引或GC索引。

ExecutorCapabilityCode使用封闭线名与原子Text/JSON转换：OK确认单成员撤销；STALE_EXECUTOR与STORAGE_MISMATCH
保留类别并返回ErrExecutorRegistryRejected。命令、异常或响应不能完整解释时返回零值与ErrExecutorRegistryUnknown。
运行时错误可能已经删除部分字段，不提供回滚；调用方可对原声明显式重试，不能把Unknown当作未执行。
单成员OK也始终保留全量注销坐标和进程清理责任；全量注销已确认后再调用只读取该完成事实。

正常本地能力退役与实际清理完成使用INFO，容量及再次发布拒绝使用限频WARN，未知、身份及存储拒绝使用限频ERROR。
真实操作与来源额度保留到回执解释和终态日志退出，日志不持控制锁，也不输出Worker、身份、原始键或错误正文。

## 普通节点受管心跳循环

`registry.NewHeartbeatLoop()`只为原普通Worker集合建立循环句柄，含Fanout能力时拒绝；构造不登记或启动后台，不接管来源客户端。`loop.Run(ctx)`显式开始单生命期循环，可由宿主的受管任务调用，ctx可无deadline。启动时必须有原Registry的完整ACTIVE确认、有效单调窗口、全部未退役Worker已登记且无未决请求或真实操作；同一Registry最多一个循环owner，失败竞争者不能撤销健康owner，本句柄不能重启。

`Report(state, inflight)`保存ACTIVE或DRAINING及非负int32在途观测。每次逻辑心跳开始时冻结报告；报告变化不替换已经准备或发送的请求。状态变化可唤醒下一周期，单纯计数更新不制造额外并发或任意频率心跳。本句柄请求DRAINING后不能再报告ACTIVE，不能凭后来的意图撤销可能已发布的排干状态；Run启动时仍须先有完整ACTIVE登记。

主控按HeartbeatMillis安排周期，并独立于请求准备、随机标识生成、RPC和日志复验最后保守单调截止。最多一个实际周期在途，每次调用受30秒和原节点剩余窗口共同约束；往返与日志已消耗窗口时可提前安排下一周期。旧窗口耗尽或停止时先关闭原节点准入，再取消和真实等待调用。迟到完整ACK可保留为持久确认，但不能恢复已过期或撤销的本地授权。

首次Unknown停止循环并保留原请求与清理责任，不自动重发或换新requestId、预期修订、状态、计数或Worker集合。终止会撤销本Registry，保留请求用于核对和显式注销，不提供原实例重发后重新开放。Snapshot交付Started、Active、Calling、Stopped、Unsettled、当前报告及Attempts、Acknowledged、LastAcknowledgedRevision；Attempts统计受理周期及准备阶段，不能当作EVAL次数，Acknowledged只计完整持久ACK，不证明当前仍有本地资格。调用和所有日志真实返回前，Calling与Active持续保留相应责任。Registry可能为已知拒绝保留清理坐标，Loop不会仅凭该pending坐标把完整拒绝改称Unknown。

`StopAdmission()`关闭本owner的节点与后续周期，不伪造DRAINING确认、Handler排干或远端注销；尚未取得Registry控制权的句柄只停止自身。`Wait(ctx)`超时不释放实际责任，真实idle但仍有未知事实时返回ErrHeartbeatLoopUnsettled，等待成功不证明已经注销。Run期间不得并发操作同Registry的登记、能力退役或注销；底层互斥和binding仍会保护冲突，循环遇故障保守停止。

优雅排干应先停止消费者新准入，报告DRAINING并继续心跳，等待Handler真实退出，再停止循环、等待所有实际操作与日志，最后显式Registry.Unregister。来源容量、确认或传输失败不会被无限重试掩盖。本入口不装配消费者、调度和恢复循环，不提供Fanout ready或跨槽协调执行，也不关闭借用客户端。

## 冻结请求与显式心跳

成功登记后调用`registry.NewHeartbeat(state, inflight)`形成不可变逻辑请求，再显式调用`registry.Heartbeat(ctx, request)`。
NewHeartbeat生成一次32位随机请求标识，冻结最后确认的修订、ACTIVE或DRAINING、非负int32在途观测值及已确认的Fanout Worker集合。
随机读取在控制锁外；构造不发送Redis命令，也不预留执行槽或证明Handler存在。
普通定义及结局未知的Fanout登记不进入续期集合；所有已知Worker仍保留完整注销坐标。
若登记曾返回Unknown，必须先取得明确的重新登记OK，或注销；后次已知拒绝不能抹去此前不确定事实。

ctx须存活且剩余期限最多30秒，原布局和运行参数确认后只发送一次心跳EVAL。
同一注册表的登记、心跳和注销共用唯一真实操作责任，来源额度保留到解释与终态日志结束。
发送前再次检查期限与本地撤权，取消不放弃仍可能写入的命令；已经发送后的完整回执保留。
本地撤权后不再发送新的或待重发心跳，宿主可在真实操作退出后继续全量注销。

### 未决请求与状态转换

一旦发送，结局Unknown会保留唯一原请求。PendingHeartbeat显式交付同一不可变请求句柄，只能原样重发或继续注销。
未决期间不能生成新请求、发送另一载荷或通过新登记推进修订；这些操作返回ErrExecutorHeartbeatPending且不发命令。
Description返回独立Workers切片，改写观察值不能改变请求。确认后采用新修订并使所有旧请求快照失效，不能把一个已完成请求当成下一周期心跳。

如果目标状态已从ACTIVE变为DRAINING，先明确解决旧请求，再生成新ID的DRAINING请求并确认。
本入口不自动追加第二次RPC；不能把恢复旧ACTIVE请求的回执解释为新的DRAINING已经发布。
多个尚未发送的请求可以观察同一确认，但第一个请求取得完整结局后，其它旧快照也会失效。
这些私有绑定只防止本地快照混用，不是认证凭据或整个集群的节点唯一性证明。

### 持久门禁与重放

键顺序沿用原live、executor、nodeEvidence与已确认Worker成员键，最多259键，均在原registry slot。
原七项参数保留顺序，另附完整节点、启动、应用身份、Worker集合摘要、capacity及各Worker名；脚本字节和参数与原实现不同。
同一次Redis TIME决定过期与新截止，完整四身份、规范心跳修订、容量、已有存活窗口、状态及全部相关存储类型先于首次写入复验。
已过期或缺席主记录不复活；DRAINING不会由普通ACTIVE心跳重新开放。
每个待续期成员必须仍有反向能力标记和有效索引，不通过盲目ZADD恢复已经撤销或过期的能力。

成功必须使修订恰好从ExpectedRevision推进到下一整数，所有数字处于共同精确正整数域。
新请求按冻结ExpireMillis形成完整新窗口；原样重放不推进修订、不延长截止，只返回新的观察时刻及仍有效的原截止。
因此重放剩余窗口可能短于ExpireMillis，不能把回执时间加完整窗口当成新的权威截止。

主记录额外保存heartbeatRequestState、heartbeatRequestInflight、heartbeatRequestExpectedRevision、heartbeatRequestExpireMillis和heartbeatRequestWorkersDigest。
同ID重放必须完整匹配这五项冻结载荷，且live及全部所选成员索引已精确发布到主记录截止，才接受原确认。
原Lua会直接采用同ID而不比较新状态、在途数或预期修订；Go明确拒绝这种变参重放，也不把主记录已写而索引未完整发布的部分脚本执行解释为成功。
这些附加字段不取代原身份与合同门禁，原节点可以忽略它们，但不能据此宣称所有非法输入或恢复路径完全相同。

FANOUT_UNREADY的冷却截止未到时保留保护态与fanoutReady=false。
只有新的逻辑请求在服务端时间越过冷却截止后才清除节点证据并发布请求状态；重放不执行该恢复动作。
证据按原稳定NodeIdentity共享，这一操作仍依赖宿主实例身份唯一及原协作合同，不建立额外节点领导权。
写入先推进修订、处理已经到期的保护证据，再固定主记录与整份去重载荷，最后发布存活及能力索引。
运行时错误不回滚；部分索引会使后次重放明确拒绝，而不是隐式补发或补索引。

### 心跳回执与保护

ExecutorHeartbeatResult默认格式化及结构日志保持不透明，显式字段只交付本次持久事实。

| ExecutorHeartbeatCode | 回执边界 |
| --- | --- |
| ExecutorHeartbeatOK | RedisNow、仍晚于该观察时刻且剩余不超过冻结窗口的ExpireAt、恰好加一的HeartbeatRevision |
| ExecutorHeartbeatNotFound | 记录缺席或已过期，不提供存活数字 |
| ExecutorHeartbeatStaleAuthority | 提供不同于原预期的当前HeartbeatRevision，不续期 |
| ExecutorHeartbeatStorageMismatch / ExecutorHeartbeatCapabilityMismatch | 存储、索引、容量或已确认能力不再满足门禁 |
| ExecutorHeartbeatStaleExecutor / ExecutorHeartbeatStateMismatch | 当前完整身份或保护状态不允许续期 |
| ExecutorHeartbeatClockMismatch / ExecutorHeartbeatRevisionMismatch | 时钟、截止或修订不能精确成立 |
| ExecutorHeartbeatReplayMismatch | 同ID的冻结载荷或连续修订证据不成立 |

任何完整服务端拒绝返回类别与ErrExecutorHeartbeatRejected，先永久关闭本注册表的新登记和心跳，再输出日志；保留请求与清理责任供显式注销。
命令、异常、未知类别或不成立的形状和因果关系返回零结果及ErrExecutorHeartbeatUnknown，保留唯一未决请求，允许调用方在原窗口内显式原样重发。
成功或后次拒绝都不能证明此前未知调用没有执行；本入口不自动重发或更换身份。
正常过期、STALE_AUTHORITY、容量及已撤权入口为WARN，其它协议与保护拒绝为ERROR，完整回执及可解释恢复为INFO；均使用固定有界gate，无原始载荷或错误正文。

ConfirmedRevision及ConfirmedFanoutWorkers只是最后确认的历史事实，Unregistered确认后清空；OperationActive仍包含终态日志责任。
完整确认同时参与下述本地保守存活门禁；迟到的成功事实不能单独开放本地执行路由，宿主仍须具备相应时钟预算、续租监督和执行权门禁。

## 普通Run领取请求

`profile.NewRunStartRequest(declaration, runID, messageID)`从原私有执行器声明形成不可变RunStartRequest。
声明须来自同一Layout的原Keyspace且完整运行参数相同，角色须为普通任务；Fanout-only声明使用另一套领取合同。
runID须为32位小写hex，messageID须为规范Stream ID，两个组成部分保留完整无符号64位域，并拒绝0-0。
消息ID只定位已见Dispatch消息，构造请求不证明消息归属、Run存在或已安装兼容Handler。

请求冻结原定义的任务名、Worker、合同、schema、编码和并发策略，以及完整执行器startup身份与运行参数。
Description显式交付来源、namespace、分片、任务/Worker、Run、执行器和消息身份，并交付按值复制的两个固定数组。
Keys按共同普通领取脚本顺序包含Run HASH、leases、visible、running、任务waitq、fences、Worker Dispatch、completion、定义HASH、schedule及control。
全部键由原定义任务名选择的分片派生，Worker派发键使用完整共同WorkerKey；不会按分片总数分配数组。
Arguments的二十个文本保持以下顺序；所有数字使用规范十进制，不按通知内容覆盖冻结值：

| 序号 | 内容 |
| --- | --- |
| 1至4 | 任务名、Run身份、执行器身份、消息ID |
| 5至8 | LeaseMillis、Concurrency、MaxSerialBacklog、VisibilityTimeoutMillis |
| 9至12 | DispatchGroup、RunRetentionMillis、NORMAL、SerialOverflowPolicy |
| 13至16 | ProtocolVersion、DefinitionRevision、ContractRevision、SchemaID |
| 17至20 | WireCodecs、原分片前缀、原source qualifier、MaxScanIntervalMillis |

VisibilityTimeoutMillis用于协议或合同异常的退避；MaxScanIntervalMillis保留为暂停再扫描延迟，两者分别冻结。
编码集合来自原定义的排序去重线文本，消费组来自原布局；不以修改Description副本改变请求。
私有声明与完整配置的校验不被公开指纹或描述相同所替代，数据请求不持有Redis客户端。
默认格式化、结构日志及JSON保持不透明；空句柄或来源、角色、身份非法返回固定错误。
本入口只准备数据，不确认marker、登记能力、借用本地执行槽、发送EVAL、ACK消息或授予attempt/token/租约。
宿主仍须在真实副作用前核对当前来源、Handler容量、持久门禁及执行权，并保留未知结局与真实退出责任。

## 普通并行Run持久领取

`profile.StartParallelRun(ctx, request)`显式执行一次普通PARALLEL任务的持久领取。
request须来自原私有Keyspace和完整运行参数，串行策略请求在任何I/O前拒绝；本入口不承担串行槽交接。
先确认基础布局和运行参数，再借用同一来源额度执行单次Lua。ctx须存活且剩余期限最多30秒，额度覆盖真实命令、完整解释及终态日志。
命令沿用请求的11键和20参数，并增加冻结Worker的独立记录校验；不读取或解码参数正文。

RunStartResult默认格式化、结构日志和JSON保持不透明，Description显式交付Code、Attempt、AttemptToken、RedisNow及LeaseUntil的独立副本。
STARTED表示新持久attempt，ADOPTED表示同owner仍在窗口内的原attempt；两者保留原服务端时刻，LeaseUntil精确等于RedisNow加冻结LeaseMillis。
Attempt采用共同正int32范围，token及时刻采用共同正精确整数域；数字不会窄化为本地计时器。
完整ACK在调用取消后仍保留原事实；发送后收到错误、异常退出或畸形回复返回ErrRunStartUnknown，可能已经发生全部或部分写入。

Run键干净缺席返回NOT_FOUND并确认及删除当前消息。终态或他人持有等STALE情形仅ACK，保留Stream条目、Run和索引。
同owner采用要求原租约严格晚于Redis TIME，过期返回LEASE_EXPIRED且只ACK，不复活旧token。
尚未开始的QUEUED Run依次复验两端来源、永久删除fence、任务及命名空间暂停、协议与合同、取消请求。
来源错误确定终态为FAILED；删除或取消进入对应终态，并在同一脚本完成索引、Completion、保留期和必要的固定延迟重排。
固定延迟重排仅作用于仍ENABLED、仍FIXED_DELAY且修订与原Run相等的当前定义；旧Run不能覆盖新定义的调度时刻。
暂停按MaxScanIntervalMillis延后；未来协议或合同不匹配按VisibilityTimeoutMillis延后。

新领取先递增任务fence，只有严格高于历史token时才增加attempt并保存RUNNING、owner和租约，再发布索引、ACK及删除消息。
fence回退返回FENCING_REGRESSION；该分支可以消耗一次fence计数和更新退避，不能据此开放业务副作用。
成功领取清除已经解除的推进归因，并将dispatchAttempts归零；并行入口不会占用running中的串行槽。
所有固定坐标先检查类型，控制字段先检查有界长度及共同整数域，所有可能的新截止先检查时刻加法范围。
恢复或完成后的空leaseUntil按未持租约的零值处理，保留历史attempt与token；RUNNING同owner采用仍须有正租约，空串不能开放执行窗口。
残缺HASH不按Run缺席处理，矛盾的本Run串行槽拒绝；确定终态需要的固定延迟快照须在发布前完整。

记录runId、jobName和workerName须精确匹配请求；同owner采用还复验两端来源、协议、定义修订、合同、schema和codec，且当前fence不得低于历史token。
这些采用门禁不成立时保留原Run及消息，不延长租约；它们是明确的保护边界，不能把同owner身份单独作为继续执行的依据。
STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT及上述身份拒绝均作为已知类别交付；已知不领取返回完整类别及ErrRunStartRejected。
共享RunStartCode解释领取协议的封闭类别，本并行入口不接受串行或Fanout专属分支回执，额外字段或不可能的类别整体Unknown。

Lua运行时错误不回滚先前写入。失败可能留下RUNNING及fence但尚未发布lease索引，或已经发布索引但尚未ACK。
本入口不隐式重试，也不保存宿主的未知账本；宿主须保留原身份并核对持久事实，不能把Unknown当成未发送。
后续显式同owner调用可能得到ADOPTED，它只更新原租约、lease索引及当前消息，不补齐先前部分写入的可见性索引，也不解除先前未知责任。

固定事件域有界记录拒绝及回执恢复，不输出Run、执行器、消息、token或原始错误；正常未命中、STALE和取消意图不产生ERROR。
这些回执只报告持久领取及控制事实。本入口不登记或证明Handler、借用业务执行槽、启动回调、建立本地保守租约窗口、续租监督或完成回收流程。
宿主在执行任何业务副作用前仍须核对调用取消、本地容量、完整往返与日志耗时、时钟和GC预算、当前owner/token以及业务幂等和fencing。
并发重复调用可得到同一个attempt的多个ADOPTED回执，不能把回执数量作为可并行启动Handler的数量。

## 普通串行Run持久领取

`profile.StartSerialRun(ctx, request)`接受SERIAL_QUEUE或DISCARD_IF_RUNNING的冻结请求。
私有来源、完整运行参数、ctx、单次命令、来源额度、回执精确整数域和Unknown责任与并行领取相同。
本入口使用running中以jobName为字段的串行槽；无占槽者或本Run占槽时，先推进fence及attempt、保存RUNNING，再发布串行槽、租约索引并确认及删除消息。
同owner重复领取仍须通过来源及合同等采用门禁，且串行槽必须仍指向本Run；缺槽或换主返回STORAGE_MISMATCH，不能用ADOPTED补造排他证据。

其它Run占槽时，DISCARD_IF_RUNNING将当前Run终态化为SKIPPED，resultCode为RUNNING_EXISTS。
SERIAL_QUEUE将当前Run改为BLOCKED并按自身logicalFireAt进入任务waitq，返回BLOCKED；这两个结果均带ErrRunStartRejected，不授予attempt。
队列达到MaxSerialBacklog时，SKIP_NEWEST终态化当前Run；SKIP_OLDEST弹出一个最旧坐标，若其主记录为BLOCKED，则保存SKIPPED、Completion及保留期，再将当前Run入队。
溢出的resultCode为SERIAL_BACKLOG_OVERFLOW。被淘汰的固定延迟Run按自己的逻辑时刻和修订收尾，只有当前定义仍ENABLED、仍FIXED_DELAY且修订相等时才重新排程。

当前Run因来源、删除、取消或丢弃而确定终态时，只有它实际持有串行槽才释放并交接。
交接单次最多弹出100个其它队首：缺席主记录或已有非BLOCKED状态仅移除队列坐标；删除fence内的BLOCKED成员进入CANCELLED、Completion及保留期。
第一个删除fence外的BLOCKED成员改为QUEUED并进入visible，随后停止；即使命名空间暂停，也不在此直接投递Dispatch消息。
处理满100个后仍有队列时，将jobName加入分片reaping集合，由宿主后续收敛；本入口不启动该收敛循环。

所有固定坐标及reaping集合先核对类型，排队、淘汰及交接可能使用的控制快照在写入前有界核对。
QUEUED请求读取至多101个waitq坐标，排除当前Run自身后只解释至多100个其它主记录，以覆盖先移除自身再交接的边界；不读取第101个其它主记录正文。
候选身份须为32位小写hex，且主记录的runId、jobName和来源归属一致；Worker可随定义修订改变，必须保留其原身份。
队列分数须为非负共同精确整数，BLOCKED成员须有完整逻辑时刻；残缺主记录、未知状态、非法数值、长度超限或必要固定延迟快照缺席均先拒绝。
这一预检覆盖有界候选前缀，即使最终业务分支只访问其中一个成员，也可能因该前缀中的损坏记录而拒绝。

Lua运行时异常不回滚先前写入，可能留下无串行槽的RUNNING、尚未入队的BLOCKED、尚未保存Completion的旧成员终态，或已释放槽但未完成交接。
本入口不重试、不补偿或自动重建这些事实；后续STALE或ADOPTED也不表示此前部分写入已经收敛，宿主仍须保留原Unknown责任。
固定事件域独立记录串行操作，正常未命中和STALE不产生ERROR；BLOCKED为等待拒绝，SKIPPED为确定终态。
持久串行槽及领取回执不替代本地Handler容量、单调租约安全窗口、业务幂等和fencing；本入口不执行Handler、续租、完成或接管。

## 普通Run续租请求

`profile.NewRunRenewRequest(declaration, runID, attemptToken)`冻结普通任务单次续租的共同命令数据。
声明须来自原私有Keyspace及完整运行参数；相同公开描述或相同持久指纹不能代替来源归属，Fanout角色拒绝。
runID须为32位小写hex，attemptToken须为共同正精确整数，最大为9007199254740991；它不按本地计时器或int32窄化。

RunRenewRequest默认格式化、结构日志与JSON保持不透明；Description显式交付来源、任务、执行器、Run与token的独立值副本。
Keys按共同续租顺序为Run HASH、leases ZSET、waiting ZSET；Arguments依次为runID、executorID、attemptToken与冻结LeaseMillis，全部使用规范文本。
三个键保留相同分片前缀，数组按值复制，宿主修改描述副本或重新赋值原句柄不会改变请求。
waiting坐标保留共同协议位置，本请求只允许普通任务，不能据此延长Fanout创建intent。

构造过程不访问Redis、不确认布局、不证明Run存在或owner/token仍有效，不读取取消信号，不执行续租。
宿主不能从请求构造成功推断可以开始或继续Handler；本地保守租约窗口、未知响应账本及续租监督仍需独立维护。

## 普通Run持久续租

`profile.RenewRun(ctx, request)`对原私有来源及完整运行参数的冻结普通续租请求执行一次Lua。
它先确认基础布局及运行参数，再借来源额度；ctx须存活且剩余期限最多30秒，额度覆盖真实命令、完整解释与终态日志。
请求描述保持共同3键4参数；发送时额外附加running、fences、定义HASH及冻结任务、Worker、来源、协议、修订、schema、codec和并发类别，形成6键13参数的保护裁决。
入口只续期RUNNING，不延长FANOUT_CREATING的创建intent；缺席Run或非运行态返回STATE_MISMATCH，残缺HASH拒绝。

RunRenewResult默认格式化、结构日志和JSON保持不透明，Description显式交付Code、RedisNow、LeaseUntil及CancellationRequested的独立副本。
OK回执恰好包含4个字段，LeaseUntil严格等于RedisNow加冻结LeaseMillis；时刻使用共同正精确整数，不窄化为本地计时器。
取消字段为空表示未收到信号，规范非负整数文本非空即表示已收到，包括文本0；取消信号不证明Handler已经退出。
STATE_MISMATCH、STALE_OWNER、LEASE_EXPIRED、IDENTITY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT和FENCING_REGRESSION均带完整拒绝回执及ErrRunRenewRejected。
额外字段、未知类别、类型、非规范数字或不一致截止整体返回ErrRunRenewUnknown，无部分成功材料。

续租先核对所有固定坐标类型及控制字段预算，Run的稳定身份、任务、Worker、两端来源与冻结合同须一致。
owner与token必须仍匹配；attempt须为正int32，当前fence不得低于token，续租不递增attempt或fence。
串行槽须仍指向本Run；并行Run不能携带矛盾的自身串行槽。
Run的正leaseUntil须与leases中原分数相同；缺席或错位索引不能靠再次续租补造完整发布事实。
这些保护边界比仅核对owner/token更严格，不把相同执行器身份单独当成有效权威。

单次Redis TIME与新截止须处于共同精确域。原leaseUntil不晚于当前时刻时返回LEASE_EXPIRED，旧token不得复活；新截止早于已确认截止时返回CLOCK_MISMATCH，原截止保持。
并发续租也不能假定各次服务端时刻样本单调，时刻回退的调用可能被拒绝；宿主不能用拒绝回执延长本地窗口。
正常续租只更新Run租约与leases分数，不改waiting、attempt、fence、串行槽、可见性、Dispatch或Completion。

Lua异常不回滚已经更新的HASH，新截止可能已保存但索引仍旧；后续Storage拒绝也不表示这条Unknown责任已收敛。
本入口不自动重发、不保存宿主未知账本、不补偿索引。完整ACK在随后取消时仍保留持久事实；其余命令错误、异常退出和畸形响应为Unknown。
固定有界事件记录执行失败、保护拒绝、容量与回执恢复，不展开来源正文、身份、token、时刻或原始错误，正常STATE_MISMATCH不产生ERROR。
单次持久续期不替代本地保守单调租约窗口、已耗尽预算的永久撤权、业务fencing与幂等、Handler真实退出或自动续租监督。

## 普通Run完成请求

`profile.NewRunFinishRequest(declaration, runID, attemptToken, resultCode, summary)`冻结普通任务当前attempt的完成意图。
声明须来自原私有Keyspace及完整运行参数，Fanout角色拒绝；Run身份采用32位小写hex，token采用共同正精确整数域。
结果使用既有SUCCESS、RETRY、FAIL_PERMANENT、CANCELLED或TIMEOUT，不根据摘要正文推断业务结果。

RunFinishRequest默认格式化、结构日志和JSON保持不透明；Description显式交付来源、任务、Worker、Run、执行器、token、结果、已截断摘要、重试延迟及独立命令数组副本。
Keys沿普通完成顺序为Run、leases、visible、waiting、running、任务waitq、completion、Worker Dispatch、定义HASH及schedule，共10键且保持同一分片前缀。
Arguments依次为runID、owner、token、jobName、结果码、摘要、MaxAttempts、重试延迟、RunRetentionMillis、NORMAL、VisibilityTimeoutMillis、0、0及分片前缀，共14项规范文本。

原始summary须为合法UTF-8，最多MaxRunFinishInputBytes，即16MiB；超限或任意位置有非法编码时整体拒绝，即使该部分本来会被截断。
保留摘要再按冻结MaxResultSummaryBytes在完整UTF-8字符边界截断，允许得到空串；不做Unicode归一化，不保证字素簇完整。
请求只克隆保留的有界前缀，避免短结果持有原始大字符串；较大的配置保留上限不会按配置预分配内存。

重试延迟由定义基数base、稳定Run身份与冻结MaxRunDurationMillis确定：`min(base + floorMod(hash(runID), max(1, base/5)), MaxRunDurationMillis)`。
hash沿共享有符号32位字符串哈希及溢出规则，Run的ASCII身份保持跨语言一致；负哈希采用floorMod，基数与抖动先用整数求和再钳制，不引入进程随机值或指数退避。

构造过程不访问Redis、不确认布局，不证明owner/token或租约仍有效，也不证明Handler、日志及defer已经退出。
它不释放串行槽或租约、不推进重试、不写Completion或固定延迟下一触发时刻；提交须显式调用下述FinishRun，未知响应收敛监督仍由宿主管理。

## 普通Run持久完成

`profile.FinishRun(ctx, request)`提交本profile原私有来源及完整运行参数的冻结普通完成请求。先确认布局和运行合同，再在原来源真实额度内执行一次Lua；前10键14参数保留普通完成合同，另附fences键及Worker、来源、协议、定义/合同、schema、codec和并发类别门禁。不接受Fanout角色，不从公开描述重建提交权限。ctx须存活且剩余期限最多30秒。

Run须仍为RUNNING，稳定身份、Worker、Run和定义两端来源、冻结定义/合同修订、schema及codec均须一致；owner与token同时匹配，attempt为正int32，持久fence不低于token。正leaseUntil与leases分数须相同且严格晚于服务端当前时刻，过期旧token拒绝并交给恢复状态机。串行Run须仍持有本任务槽，并行Run不能冒领串行槽；固定坐标类型、控制文本预算和所有可能产生的截止先在写前验证。

结果沿共享普通完成状态机推进：SUCCESS为SUCCEEDED，CANCELLED为CANCELLED，RETRY未达MaxAttempts进入RETRY_WAIT，否则为DEAD，FAIL_PERMANENT或TIMEOUT为FAILED。完成移除原租约、等待和可见坐标并清空owner及lease；成功清除errorType，其他结局保留原归因。重试写下一可见时刻；终态写Completion并设置RunRetentionMillis。删除fence使新重试及协作取消以JOB_DELETED收敛，已完成的成功、失败或超时保留本attempt真实结果。

固定延迟只在当前Run触发为FIXED_DELAY、当前定义仍ENABLED及FIXED_DELAY、两端definitionRevision相等时重排；旧修订不能覆盖新定义的调度时刻。确实释放当前串行槽后，最多处理100个其他队首：删除fence内成员终态取消，首个有效BLOCKED成员转QUEUED并进入统一visible索引，后续由promoter复验暂停和派发。未处理余量登记reaping，本入口不启动该收敛循环。队首动态键、同任务/来源、状态、Worker、修订与有限数值在本Run写入前预检；BLOCKED不能同时持有活动owner或租约。

`RunFinishResult.Description()`交付Code、State、RedisNow和WakeDelayMillis。OK必须是完整四字段回执，只接受普通完成可能的五种状态和共同精确正时刻；终态唤醒为-1或0，RETRY_WAIT唤醒为0或本请求冻结重试延迟。-1表示本回执没有唤醒，0表示立即检查visible，正值表示重试延迟；宿主显式接入唤醒机制，不由本入口隐式通知。默认格式化、结构日志和JSON不展开完成事实。

固定拒绝包括STATE_MISMATCH、STALE_OWNER、LEASE_EXPIRED、IDENTITY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT及FENCING_REGRESSION，以完整回执及ErrRunFinishRejected交付。Java/Rust原普通完成可接受已过期但尚未恢复的RUNNING owner/token；本入口要求仍有效租约，保护门禁及严格回复接受域更窄，不能将正常共享状态推进扩大为所有异常输入裁决相同。

命令、解码或回复结构异常返回ErrRunFinishUnknown，不自动重发。Lua运行时错误不回滚：可能已移除租约/串行槽而Run仍RUNNING，也可能已写终态却尚无Completion或保留期。再次调用的STATE_MISMATCH不是解除原Unknown的证据，不会自动补写部分发布。宿主须保留原attempt和持久对账责任，源额度直到真实命令、完整解释及日志结束才归还；取消不把已完整收到的ACK改成未知。

本入口不执行或证明Handler及其子任务、defer、业务日志已经退出，不授予本地安全窗口，不提供自动续租、恢复、业务幂等或未知完成监督。完成结果应在宿主已确认实际业务退出后提交，持久OK不能倒推这一事实。事件使用固定有限来源记录容量、拒绝、Unknown及回执恢复，不输出Run、执行器、token、摘要或原始错误正文。

## 普通Run过期恢复请求

`profile.NewRunRecoverRequest(declaration, runID)`从原私有Keyspace及完整运行参数的普通任务声明冻结一次恢复意图。Fanout角色拒绝，Run身份须为32字符小写hex。请求不要求调用方持有旧owner或attemptToken；声明只绑定来源和策略，不证明本地执行器或旧Handler已退出。

`RunRecoverRequest.Description()`显式交付来源、命名空间、分片、任务、Worker、Run、重试延迟和独立数组副本。Keys依次为Run、leases、visible、running、任务waitq、waiting、completion、定义HASH及schedule，共9项。Arguments依次为runID、jobName、MaxAttempts、稳定重试延迟、RunRetentionMillis、NORMAL、VisibilityTimeoutMillis、0、0及分片前缀，共10项。

重试延迟沿普通完成的共同有符号字符串哈希、floorMod抖动及MaxRunDurationMillis钳制，不使用本地时间或进程随机数。默认格式化、结构日志和JSON不展开命令，Description数组按值复制；改写描述不能改变原请求或取得恢复权。

构造过程不持有客户端、不访问Redis、不确认布局，不证明Run存在、两份租约一致或服务端租约已经过期。它不清理leases、不撤销owner、不推进重试、终态或串行队首，也不启动恢复循环、Handler或本地租约窗口。

## 普通Run持久过期恢复

`profile.RecoverRun(ctx, request)`先确认原来源的布局及完整运行合同，再在来源额度内执行一次Lua。ctx须存活且剩余期限最多30秒。原9键10参数之外附加fences及来源、协议、当前定义修订/摘要、重试基数、调度类型、间隔、分片和触发类别；不从公开描述重建提交权限，不接受Fanout角色。

记录须属于原任务及来源并具有已知普通状态。Run缺席或已不是RUNNING时，只清理它自己的leases坐标并返回STALE，不补写完成事实。RUNNING须具备正attempt、token、定义修订和leaseUntil；持久fence不低于token，两份租约截止必须完全一致。服务端TIME早于截止时返回NOT_DUE及本次LeaseUntil，不修改记录。缺席或错位的租约索引为STORAGE_MISMATCH，不能当成到期证据。

当前定义的恢复策略必须与请求冻结声明一致；定义改变后应从当前定义重新构造请求。旧Run可携带更早定义修订、Worker、schema、codec及合同，恢复保留这些执行材料，不将它们改写成新合同。它不要求恢复者持有旧owner或token，也不要求当前并发模式与旧槽形态相同；只释放实际指向本Run的串行槽，不能清除其他Run占用。未来定义修订及不同来源拒绝，删除fence覆盖的旧Run以CANCELLED及JOB_DELETED收敛，包括更高修订重建后的旧记录。

已到期普通Run未耗尽当前MaxAttempts时进入RETRY_WAIT，清空owner与lease并将稳定重试时刻写入visible；否则进入DEAD。终态写Completion并设置RunRetentionMillis，errorType为LEASE_EXPIRED，历史attemptToken保留。固定延迟只在终态、当前定义仍ENABLED及FIXED_DELAY、Run触发为FIXED_DELAY且两端定义修订一致时重排。重试不取得新定义的Handler执行权，后续promoter和领取仍须各自复验。

确实释放旧槽后最多弹出100个waitq队首，删除fence内成员终态取消，首个有效BLOCKED成员转QUEUED并进入统一visible，剩余积压登记reaping。重试保留的本Run队列坐标占一次弹出；终态先移除本Run再处理其他队首。所有可能触及的有限候选在撤权前检查类型、身份、来源、状态、修订和数值，不读取参数载荷。本入口不启动promoter或reaper循环，不隐式唤醒。

`RunRecoverResult.Description()`交付Code、State、RedisNow、WakeDelayMillis和LeaseUntil。OK只接受完整四字段回执，State为RETRY_WAIT、DEAD或CANCELLED；唤醒为-1、0或本请求冻结的正重试延迟，宿主显式消费。NOT_DUE仅交付正LeaseUntil，其余事实为零；STALE及固定保护拒绝不虚构新状态，以完整回执及ErrRunRecoverRejected交付。默认格式化、结构日志和JSON不展开持久事实。IDENTITY_MISMATCH、POLICY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT和FENCING_REGRESSION分别保留边界原因；这些保护及严格回执接受域比原共同Lua更窄。

命令或解码异常返回ErrRunRecoverUnknown，不自动重发。Lua运行时错误不回滚：可能已经移除租约及串行槽但Run仍RUNNING，或已写终态却尚无Completion及保留期。随后得到STALE也不能解除原Unknown，入口不自动补偿部分发布。宿主保留持久对账责任，来源额度直到真实命令、完整解释及终态日志结束才归还；取消不丢弃已经完整收到的ACK。

恢复只撤销持久执行权，不停止或证明旧Handler、子任务、defer及日志已经退出，不建立本地租约安全窗口，也不提供业务幂等或自动监督。事件通过固定有限来源记录拒绝、Unknown和恢复，不输出Run、执行器、token、摘要或原始错误正文；NOT_DUE为正常未到期观察，STALE为索引检查事实。

## 普通Run持久延后

`profile.NewRunDeferRequest(declaration, runID, messageID)`冻结原普通声明对应的任务、Worker Stream、Run及消息。声明须来自原私有Keyspace及完整运行配置；同名描述不能替换来源，Fanout声明拒绝。runID使用32字符小写hex，messageID使用两个规范无符号64位整数且不能为0-0。构造无Redis调用，不证明Run或PEL存在。

Description交付独立值副本：Keys依次为Run HASH、visible ZSET、原Worker Dispatch Stream、定义HASH及completion Stream；Arguments依次为runID、messageID、MinScanIntervalMillis、DispatchGroup及RunRetentionMillis。请求与结果默认格式化、结构日志和JSON均保持不透明。

`profile.DeferRun(ctx, request)`先确认共同布局与运行参数，再借用来源额度执行一次同槽Lua。ctx须存活且剩余期限最多30秒；真实命令、解释、defer和最终日志退出前持续保留额度，取消不表示ACK或可见性没有写入。操作不执行Handler、取得owner、投递唤醒或启动消费循环。

所有固定坐标先核对类型，控制字段有独立字节预算。存在的Run必须保持原runId、任务、Worker、来源及受支持协议，且属于普通状态；Fanout创建和聚合记录拒绝。Run缺席或已经不处QUEUED时返回STALE，只ACK当前PEL，保留Stream正文及原Run、租约、可见索引，迟到消息不能把已运行或终态Run写回队列。明确声明另一来源的定义同样拒绝ACK。

QUEUED继续核对当前定义身份、来源、规范修订及删除fence，当前修订不得早于Run。首次领取前缺席attemptToken表示零；已有attempt/token须规范，带owner或租约的矛盾QUEUED记录拒绝。当前定义的Worker、schema或合同可以更新，延后保持旧Run原合同及原消息Stream，不把新定义参数覆盖到旧Run。定义删除或Run修订落入deletedRevision时，提交CANCELLED/JOB_DELETED、完成通知和保留期，移除可见项并ACK/删除当前消息，重建定义不能绕过删除fence。

其它QUEUED按同一次服务端TIME设置nextVisibleAt与visible，随后ACK/删除当前消息；延迟固定为MinScanIntervalMillis。服务端时刻、延后时刻与保留截止都须处于共同精确整数范围。完成Stream沿共同延后合同使用近似MAXLEN 100000；普通延后保留现有Run TTL，删除终态设置RunRetentionMillis。

RunDeferResult.Description交付Code及WakeDelayMillis。DEFERRED恰有两个字段且延迟等于原冻结值；JOB_DELETED恰为两个字段且唤醒值为-1；STALE仅一个字段且本地描述的唤醒值为零，均为已知正常事实。IDENTITY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH和LIMIT带回执及ErrRunDeferRejected。未知类别、额外或缺失字段、错误类型和非规范或不一致延迟整体返回ErrRunDeferUnknown，不交付部分成功材料。

Lua运行时错误不会回滚先前写入，Unknown可能已经更新HASH、可见性、完成通知或PEL。入口不自动重发；宿主应保留原消息及持久责任并显式核对，不能把未知当成未执行。所有固定类型与字段检查先于首次写入；损坏记录即使在某个分支不会触及其全部坐标，也会被保守拒绝。本入口仅定位原声明的Worker Stream，实际Dispatch读取、接管、消息校验与后续重新派发仍须显式接线。

## 普通与Fanout运行时绑定

`profile.NewRuntimeHandlerCatalog(bindings)`把一个执行器的普通与Fanout声明、Handler和登记owner一起冻结。接受1至MaxExecutorDeclarations（256）项普通、Fanout或混合绑定，须来自原私有Keyspace及完整运行参数，完整执行器身份相同，Handler非nil；任务名和Worker名跨角色唯一，整批不成立则不交付计划。构造与取视图均只操作内存，不登记、订阅、读时钟或调用业务函数。

`catalog.Registry()`返回全部原声明共用的ExecutorRegistry。`catalog.OrdinaryCatalog()`按普通任务名路由，`catalog.FanoutCatalog()`按Fanout Worker名路由；所求角色为空时返回ErrHandlerNotFound。角色视图的Registry也指向这同一个全量owner，不能将它理解为只管理该角色的子注册表。一个视图观察到的确认修订、未决心跳、登记不确定、能力退役、撤权和注销事实会在其它视图中可见。

全部状态在首次交付前装配完成。之后替换输入项、原声明wrapper或返回的视图wrapper都不替换原绑定；函数闭包状态仍由业务侧同步。Description按普通任务名及Fanout Worker名分别排序，返回独立切片；默认格式化、结构日志和JSON保持私有状态不透明。原NewHandlerCatalog与NewFanoutHandlerCatalog继续分别只接受自己的角色，不能借混合计划把通知送入普通领取入口。

含Fanout声明时，宿主先用同profile及完整身份取得订阅的全部真实ACK，再通过共享Registry逐项登记，完整登记后启动NewFanoutHeartbeatLoop或NewFanoutHeartbeatSupervisor。从普通视图取得的Registry仍包含Fanout声明，不能用NewHeartbeatLoop绕过订阅门禁。登记中途失败也保留整份声明的清理坐标；Unknown不能当作未写入，宿主须沿原owner显式核对或注销。普通登记只更新节点与Worker路由，Fanout登记另发布能力成员；两者共享节点修订和本地租约窗口。

该计划统一绑定及登记事实。从两个角色视图分别派生的HandlerExecutor仍各自管理容量及真实责任；需要共同总容量时，使用下面的运行时执行域入口。心跳inflight是宿主上报的观测，不能代替容量控制。维护、消费、订阅恢复和停止顺序仍须宿主装配；停止两类新工作并等待原业务及控制调用实际退出后，再沿共享owner完成排干和全量注销。计划不拥有客户端，不自动Open、Close、Register或Unregister。

## 普通与Fanout共同执行域

`runtimeCatalog.NewHandlerExecutor()`返回`RuntimeHandlerExecutor`，为同一完整绑定计划建立普通与Fanout共用的总容量及永久停止保护。`NewRenewingHandlerExecutor()`显式启用两角色的原自动续租；前者只监督初始窗口。构造只操作内存，接受普通、Fanout及混合计划；总容量为RuntimeConfig.ExecutorCapacity，最多MaxHandlerExecutorCapacity（65536），每Worker仍受原HandlerCapacity限制。

通过`OrdinaryExecutor()`、`FanoutExecutor()`取得原角色执行器，通过`Registry()`取得同一全量登记owner。所求角色为空返回ErrHandlerNotFound；反复取句柄或复制wrapper共用同一状态。节点完整ACTIVE登记、原声明、私有来源、配置、当前节点与任务窗口、物理Run或FanoutID/seq唯一责任仍须全部成立。在发送领取之前，局部Worker、物理任务与共同总容量一起取得或整体拒绝；总容量不足返回该角色原Capacity错误，不排队或先领取再等待。

同一共同域中，一个普通任务占用的总容量不能同时分配给Fanout，反之亦然。容量持续到回调及全部defer、真实Redis调用、续租监督和最后诊断退出。完整持久完成回执、业务取消或Wait超时均不提前归还容量。各角色原物理任务账、Raw未知账和已知回执分别保留；共同预算不更改任务token或把心跳inflight当作执行授权。

`StopAdmission()`先关闭共同门禁，再完成两角色停止诊断。从任一子执行器停止也会关闭同一共同域的两侧新入口，合法旧业务继续沿各自原窗口续租与完成。真正失权、异常退出或未知结局同样先关门；可能改变持久状态的Unknown在底层日志之前发布共同Unsettled，保留原节点保护与原角色账。只读异常不虚构Raw Unknown，已经领取但未完成仍保留真实物理责任。停止保护不可逆，不通过后来的成功、注销或复制句柄重新开放。

`Status()`分别交付Capacity、WorkerCapacity、Active、OrdinaryActive、FanoutActive、ControlActive、AutomaticRenewal、Accepting、Unsettled及两角色原Unsettled数量。共同Active与角色Active来自同一预算快照，原未决数量分别观察；Accepting只表示本地共同门禁，实际领取仍须完整原权威。有效子Execute和Stop包含可能阻塞的拒绝或停止诊断，本域Stop还保留自己的控制责任；ControlActive不占业务permit。`Wait(ctx)`等待当前全部业务、控制及日志真实结束，允许没有deadline；等待取消返回ctx错误，真实未决返回ErrRuntimeHandlerUnsettled。尚无调用时的idle不是未来启动屏障，完整停机须先停止上游并关闭准入。

宿主须为同一执行域复用一个实例。另造共同域、原单角色构造器及直接Raw调用继续有各自边界，不提供全局容量或跨进程物理去重；业务外部副作用仍须fencing与幂等。此入口借用Registry、Source及客户端，不登记、运行心跳、订阅、消费通知或Dispatch，不自动装配混合节点、维护、ready重驱或聚合。各catalog原有消费者构造器仍使用独立执行器；需要复用本域时，通过域的NewDispatchConsumer和NewNotificationConsumer[显式共同装配](#普通与fanout消费者共同装配)。

## 普通与Fanout消费者共同装配

在同一`RuntimeHandlerCatalog`上调用`NewRenewingHandlerExecutor()`，再通过返回域的`NewDispatchConsumer()`与`NewNotificationConsumer()`装配两类消费者。两个入口直接复用本域原有子执行器、全量Registry和共同业务容量；反复调用或复制返回句柄共用同一消费者的读取游标、物理任务责任及唯一loop占用。构造不访问Redis、登记、订阅或建立后台任务。空域及初始窗口域返回ErrRuntimeHandlerExecutor，缺少所求角色返回ErrHandlerNotFound。

普通消费者继续使用`ConsumeOnce`或原`NewDispatchLoop`，Fanout消费者继续使用`Process`、`ProcessSignal`或原`NewSignalLoop`。完整ACTIVE登记、原来源与声明、当前节点和任务窗口、Worker限制及物理任务去重仍须成立。两个消费者不会各自创建第二份业务总容量；发送领取前仍须取得共同ExecutorCapacity与原HandlerCapacity。各catalog原有的消费者构造器继续建立独立执行域，另造共同域也不形成全局预算，宿主须为本地运行时复用一致的装配。

普通读取与Fanout通知各自保留原有界控制许可，业务permit只由共同子执行器管理。普通消息实际读入后遇到共同业务满载，会沿原`DeferRun`确认原PEL并发布持久可见性，由宿主通过`PromoteVisible`及后续消费重新交付；Fanout已接收分片沿原`DeferForCapacity`交付持久延后，由宿主按ready或等待时刻重驱。两条路径都不先领取再等待，不增加消息队列或隐式重发。原普通读取接受精确单Stream的规范空消息列表，无消息不会创建业务或未决；外来键、额外行字段、多Stream及畸形条目仍拒绝，读取Unknown仍保留可能已变更PEL的责任。

共同域、任一消费者或已经取得消费者控制权的loop停止时，先关闭两侧新准入，再交付停止诊断或必要取消；竞争失败的loop只停止自身。正常停止不取消合法旧业务，其续租和完成继续沿原窗口；已受理普通读取的必要延后收口也保留。域不停止借用的心跳、不关闭订阅、Source或客户端，不代替宿主注销完整Registry。

共同`Status().Active`仅计两角色原Handler permit；消费者自己的Active覆盖其实际读取或通知流程，不能与共同Active再次相加作为业务数量。ControlActive另计有效消费、信号寻址及父子交接、两类loop的Run/Stop和拒绝诊断，一个流程可同时持有多层控制责任。即使当前没有Handler，仍在运行的已装配loop也保留Run控制。宿主先停止上游并关闭共同准入，再调用域的`Wait(ctx)`；只有真实I/O、worker、业务defer、续租和最终日志全部退出才排干，等待取消不释放责任。仍有未决返回ErrRuntimeHandlerUnsettled；纯等待及快照不会计入自身屏障。

实际读取、接收、普通延后、容量延后或子执行Unknown在慢诊断之前关闭共同新入口。原消费者、Raw及Handler物理账分别保留，域的Unsettled可在两角色Handler未决数量均为零时为true，表示消息或接收流程尚待核对。原节点工作链的保护继续保留。纯布局或寻址失败不虚构任务Raw Unknown；完整迟到回执仍交付实际事实，停止后不能据此开始新的业务。后来成功、日志恢复、复制句柄或元数据注销均不清除旧账，不自动重放。

宿主为并发读取、接收、续租及心跳保留足够Source额度，SourceBusy不能被当作排队或自动重试许可。普通读取需跟随订阅恢复时，显式使用[NewSupervisedDispatchLoop](#普通消费的订阅恢复监督)；原NewDispatchLoop对DRAINING仍执行永久排干。共同装配不自动提供完整混合节点、receipt/watch轮询、持久ready重驱、重分配或普通等待根聚合。

## 普通消费的订阅恢复监督

`consumer.NewSupervisedDispatchLoop(supervisor, workers)`返回原`DispatchLoop`，将本循环的新读取绑定到同一私有完整Registry的`FanoutHeartbeatSupervisor`。可从同一自动续租共同执行域取得普通和Fanout消费者，再以其Registry及原订阅创建监督器。宿主先完成全部ACTIVE登记并运行监督器；循环启动仍须已有真实心跳确认与有效原节点窗口。worker沿原1至min(MaxDispatchLoopWorkers, ExecutorCapacity)边界，构造不登记、订阅、访问Redis或建立后台任务。

订阅失效、恢复调用在途或连续心跳尚未确认时，本循环暂时停止授权新读取；`Snapshot().Paused`为真且循环仍Active。候选订阅的完整ACK及服务端ACTIVE回执都不足以继续消费，只有原监督器完成连续确认并正式采用当前订阅后才恢复。显式DRAINING、永久Stop、父取消、真实节点失权或Unknown保持原保护，后来会话及迟到成功不能重新开放已经停止的消费者。Paused是当前等候观察，不授予业务权威。

来源和运行参数确认可能经过网络，真正读取前还会复验同一监督。只有确定未读取的临时暂停进入有界等候；已经授权的旧读取保留实际Source及消息责任，不能通过取消假释放。若旧消息返回时原节点已DRAINING，按原`DeferRun`保留可见性，后续由宿主显式`PromoteVisible`及消费重驱；真实读取Unknown仍保留可能已改变PEL的原账，不重放。普通消费者的公开`ConsumeOnce`及原`NewDispatchLoop`保持各自独立合同，宿主应选择与其生命周期一致的入口。

临时暂停保留消费者唯一占用、共同业务容量及合法旧业务的续租与完成。已经受理的Handler、defer、Raw调用和最终日志真正退出后才交还责任。共同执行域会持续计入本循环的Run、Stop和拒绝控制，暂停期间没有Handler也不代表已经idle。复制句柄或竞争失败的loop不能更换健康owner或停止其共同域。

`loop.StopAdmission()`先永久关闭本owner的新准入再输出停止诊断，正常停止保留旧业务及续租；父取消或真实失权继续沿原协作取消。`loop.Wait(ctx)`等待本循环全部实际worker及日志退出，共同域的Wait还覆盖同域两角色业务和控制。借用监督器的心跳I/O及日志须由宿主另行Wait，域idle不能证明它们已退出；节点心跳未决继续保留在Registry及监督器，不转记为没有发生的任务领取。

循环不自动重建订阅、调用RecoverSubscription、报告inflight、停止借用心跳、关闭Source或注销节点。宿主显式完成旧订阅关闭、候选Open、正式恢复及完整停机顺序。原`NewDispatchLoop`看到DRAINING仍永久排干；需要临时恢复时须在构造阶段选择本入口。本入口不装配完整混合节点、维护、receipt/watch、持久ready重驱、重分配或普通等待根聚合。

## 普通Handler冻结绑定

`profile.NewHandlerCatalog(bindings)`接受1至MaxExecutorDeclarations项HandlerBinding，每项包含原ExecutorDeclaration及非nil Handler函数。声明须属于本profile原私有Keyspace及完整运行参数，执行器身份相同；普通计划不接受FANOUT_ONLY角色。任务名或Worker重复整体拒绝，不按输入顺序覆盖。验证通过前不调用Handler、不访问Redis，也不创建执行协程。

`Handler`的签名为`func(context.Context, *Execution) (*Outcome, error)`。业务结果须显式构造，空结果不表示默认成功；错误正文不自动进入日志或摘要。调用者保留同步回调、defer、子任务及业务资源的真实退出责任，协作取消不等于代码已经退出。

构造复制绑定切片、声明的私有状态引用及函数值，之后替换输入项、改写原声明wrapper或修改返回描述都不能替换原计划。函数闭包捕获的业务状态继续由调用方持有并同步，不承诺复制这些状态。Description显式交付来源、命名空间、执行器及按任务名排序的独立绑定描述；默认格式化、结构日志和JSON不展开任务或函数材料。

`catalog.Resolve(jobName)`按规范精确任务名返回新的声明wrapper和原函数引用，不裁剪或变换大小写；未知名称返回ErrHandlerNotFound，不回退。直接调用返回函数时，真实执行责任属于调用方。`catalog.NewRunStartRequest(jobName, runID, messageID)`仅从原绑定冻结领取材料，复用原输入及来源门禁，不证明消息、容量、Run唯一责任或租约成立。

`catalog.Registry()`反复交付同一ExecutorRegistry状态的独立句柄，登记、心跳、撤权及注销继续使用原接口和语义。一个句柄撤权后，其它句柄不能重新开放；改写句柄头不会改变catalog内部注册状态。构造及取句柄不自动发布能力，宿主须保留catalog和注册owner的生命周期，并明确执行注销。

宿主可显式取得绑定与注册owner，完成Register后从catalog生成请求，再使用RunAttempt领取及加载Execution。业务函数真实返回后，宿主按原token和Outcome构造普通完成请求并提交FinishRun，最终撤权、注销并等待相应责任真实退出。也可将原绑定交给下述HandlerExecutor统一调用。绑定表本身不实施Handler调用、续租、容量分配或Run去重；这些责任不能由能力已登记或函数引用已存在推断。

### 有界普通Handler调用

`catalog.NewHandlerExecutor()`建立独立执行域，使用原RuntimeConfig.ExecutorCapacity及HandlerCapacity作为总容量和每Worker容量。总容量最多MaxHandlerExecutorCapacity（65536），超过此值整体拒绝。构造不访问Redis或启动后台循环，借用原catalog的来源与Registry，不管理它们的关闭。

宿主先通过同一catalog.Registry()为每个原声明完成ACTIVE登记，再调用`executor.Execute(ctx, request)`。请求必须来自原冻结绑定；相同公开字段的新声明不能改绑函数。未确认、未决或已撤权节点、未登记Worker及DRAINING节点拒绝新调用。停止新调用应先执行`executor.StopAdmission()`；已受理调用继续保留责任，可以随后由宿主发布DRAINING并排干，不要求强停回调。

Execute同步执行领取、LoadExecution、原Handler、defer和一次FinishRun。总容量、Worker容量及`(shard, RunID)`唯一责任在领取前一起取得；本执行域内不同任务名也不能绕过同一物理Run去重。多个独立执行域之间不共享该表，宿主须为同一消费责任复用一个实例。容量不足返回ErrHandlerCapacity，重复物理Run返回ErrHandlerDuplicate，不发起领取，也不隐式延后、重放或ACK消息。

`NewHandlerExecutor()`调用使用首次节点存活窗口和首次attempt租约，不自动续租或启动心跳。业务context取宿主取消、冻结节点截止、初始租约截止及`min(定义timeout, MaxRunDuration)`的最早边界；后来的心跳不会延长本次调用窗口。ctx允许没有deadline，每次Redis调用另受30秒及原权威截止限制。节点撤权在checkpoint及完成前继续复验，不轮询远端取消或节点变化。

长业务可显式使用`catalog.NewRenewingHandlerExecutor()`，其Execute、容量、物理Run唯一责任、StopAdmission及Wait合同相同，Status.AutomaticRenewal为真。该模式按LeaseRenewMillis串行调用原RunAttempt.Renew，完整命令及最终日志返回后才安排下一次；不补发积压刻度、不重试未知命令、同一Run至多一个续租在途。调用前单调起点及RTT/漂移余量继续由原attempt控制，迟到ACK不能复活已过期或撤权窗口。

自动模式将定义时限与业务取消保留在context上，另外用独立监督责任观察已确认的节点、attempt截止和本地控制状态。有效控制复验间隔最多`min(LeaseRenewMillis, 100ms)`，原截止本身始终限制下一次等待；RPC或日志堵塞不会阻止先关闭checkpoint及取消业务。固定一次读取的快照不延长窗口，宿主在原节点窗口内取得的新完整心跳确认才可供正在运行的业务继续使用；本入口仍不自动启动节点心跳。正在执行的心跳可沿已确认旧窗口继续，命令真实返回后仍未确认则关闭业务，旧窗口耗尽也不会等待它恢复。

业务取消、定义超时或回调返回后停止发起新续租；已取得许可的命令保留独立有界预算，不因业务ctx关闭就伪装成已退出。业务checkpoint先关闭，真正的Finish必须等待在途续租的I/O、defer和日志全部结束。续租失败、结局Unknown或节点/旧窗口失权时，先关闭执行器新准入与本attempt，再输出固定事件；仍不退出的业务继续占用原容量与Run责任。

完整续租回执携带持久取消时立即保持取消粘性并停止新续租，不采用该回执延长业务窗口。只有业务真实返回且原旧窗口仍有效时才允许提交CANCELLED；超过旧窗口则保留Unsettled，不能用取消回执重新授予业务权威。完成后的已保存Execution持续拒绝checkpoint。

业务须协作处理ctx取消、执行checkpoint，并在回调返回前等待自己创建的子任务及资源退出。取消、超时、StopAdmission或Wait超时均不等于业务已经退出。执行器持续保留容量和唯一责任，直到回调、defer、在途Redis和全部自身日志真实返回；已经保存的Execution在回调返回后不能继续通过checkpoint。

正常结果须显式NewOutcome。业务error、panic或空结果以固定摘要转为RETRY，返回ErrHandlerInvocation并同时保留可能已经成功的Finish回执；不调用任意错误或panic对象的格式化方法。业务取消或定义时限到达后，只有回调真实返回且节点与执行租约仍可用时才提交CANCELLED或TIMEOUT，晚到SUCCESS不能覆盖已观察到的取消。完成使用独立有界预算，宿主取消不会把已提交结果误报成未执行。Goexit继续退出原调用协程，保护守卫先关闭入口并保留待核对责任。

领取之后载荷读取失败、节点或租约失权、完成被拒绝或结局Unknown，均不自动再次调用业务或重发完成。新准入永久关闭，原Run保留在有界待核对集合；完整已知回执仍由HandlerExecutionResult.Start/Finish交付。Status区分Active和Unsettled：Active为真实在途，Unsettled为未收口的持久责任。`Wait(ctx)`须有最多30秒的存活预算，等待全部受理调用真实退出；有待核对责任时返回ErrHandlerUnsettled，不能据此注销或关闭仍供外部核对与恢复使用的来源。宿主需使用原身份和持久记录显式收敛该责任，本执行域不重新开放入口。

两种入口都不自动读取Dispatch、不接管PEL、不调度恢复或投递完成唤醒。业务可显式调用Execution.PrepareFanoutRoot准备根移交；跨槽批次创建、分片投递和聚合仍须另行接线。日志只包含固定原因和来源/布局本地标识，不展开任务名、Run、token、载荷、结果摘要或错误正文。

## Handler业务结果

`job.NewOutcome(code, summary)`冻结SUCCESS、RETRY、FAIL_PERMANENT、CANCELLED或TIMEOUT结果。零值及未知码拒绝，summary必须是最多MaxRunFinishInputBytes的合法UTF-8文本，构造时完整保留，不提前按某份运行配置截断。结果码表达当前业务判定；RETRY仍由持久次数与删除策略裁决，不保证一定再执行。

`Outcome.Description()`显式交付Code和Summary的独立值副本，默认格式化、结构日志和JSON不展开业务结果。空或零句柄不能作为默认成功使用。调用方负责排除摘要中的凭据或敏感载荷；组件不把任意error、panic或动态类型声明隐式转换为摘要。

`profile.NewRunFinishRequestFromOutcome(declaration, runID, attemptToken, outcome)`复用普通完成请求的来源、角色、Run、token及完整运行参数检查。摘要按该profile的MaxResultSummaryBytes在UTF-8字符边界截断，形成原10键14参数的冻结请求；同一Outcome可由不同明确配置各自生成请求，不能通过改写Description改变原结果。

以上构造均无Redis调用，不执行Handler、不证明业务真实退出，也不建立执行权或完成远端CAS。宿主须在真实业务及资源退出后，使用对应attempt的原声明与token提交FinishRun；完整持久回执、Unknown及本地关闭各自保留原语义。

## 普通attempt本地租约门禁

`profile.NewRunAttempt(request)`绑定本profile原私有Keyspace及完整运行参数的普通领取请求，创建尚无执行权的owner。构造没有Redis调用，不接受公开Description、任意服务端时刻或调用方指定的本地起点来重建权威。复制RunAttempt句柄仍共享同一状态，默认格式化、结构日志及JSON不展开材料。

`attempt.Start(ctx)`按冻结并发类别调用一次StartParallelRun或StartSerialRun。只有完整STARTED或ADOPTED回执才可建立窗口；起点在布局确认、网络等待、回复解释及日志之前。可用预算为同次LeaseUntil减RedisNow，再减RuntimeConfig的RenewRTTAllowanceMillis及ClockDriftAllowanceMillis，实际等待从这一预算持续扣除。没有可用窗口则永久关闭；墙钟变化不重新授予预算。

`attempt.Renew(ctx)`只在当前本地窗口仍有效且本owner没有在途调用时，使用原任务声明、Run和已确认token执行一次普通续租。只有旧窗口与新回执窗口均仍有效时采用新预算。命令、确认或解码失败永久撤权；持久取消信号保持粘性。旧窗口耗尽后，即使新的服务端租约仍在未来，迟到成功也不能开放本地权限。等待或日志阻塞消耗窗口，调用上下文取消在安全点立即封闭本地门禁，完整持久回执仍保留。

Start及Renew的ctx须存活且剩余期限最多30秒。并发调用返回ErrRunAttemptBusy且不重发；第一次有效Start消耗本owner的唯一领取机会，重复调用返回ErrRunAttemptStarted或已关闭原因。原持久回执可与ErrRunAttemptExpired、ErrRunAttemptStopped或ErrRunAttemptCancelled同时返回，不能因本地不可执行而把已发生的远端领取或续租当成未执行。原Unknown及持久拒绝继续交付，不自动重试、补偿或完成Run。

`attempt.Checkpoint()`在当前安全点复验窗口；未建立、永久撤权、过期和取消分别返回ErrRunAttemptInactive、ErrRunAttemptStopped、ErrRunAttemptExpired和ErrRunAttemptCancelled。它不锁住后续外部操作，业务仍须携带attemptToken执行下游fencing及幂等。`attempt.Status()`显式交付Started、InFlight、Revoked、Expired、CancellationRequested、Remaining、Attempt及AttemptToken的独立快照；失权时Remaining为零，快照不提供持续授权。

`attempt.Revoke(cancelled)`先永久关门再输出事件，为真时还永久记录协作取消。它不修改远端Run、不取消或等待正在运行的Redis命令，也不强停业务代码。`attempt.Wait(ctx)`只等待当前在途调用及最终日志真实退出，采用最多30秒的等待预算；超时返回ErrLayoutContext并保留责任。停止流程应先Revoke再Wait，防止观察空闲后又受理新续租。Wait不等待Handler、子任务或外部业务资源，不关闭借用客户端。

本入口不创建全进程Run去重表、不取得Handler并发槽、不安装自动续租、到期计时器或执行监督。不同owner可以对同一持久attempt取得各自局部门禁；宿主必须在Start前建立唯一Run责任并取得真实容量，不能据此并发调用同一Run的Handler。失权只约束配合Checkpoint的本地新动作，不能证明旧业务已经退出。组件按固定事件域记录激活、续期、过期、取消、异常及等待责任，保护先于锁外日志，不输出Run、执行器、token或原始错误正文。

## 普通Handler执行上下文

`attempt.LoadExecution(ctx)`只接受已经通过Start建立且仍有效的原attempt。ctx须存活且剩余期限最多30秒；输入、未领取、已关闭或在途冲突在网络调用前拒绝。调用不会从公开Run快照、任意owner/token或调用方提供的时刻重建执行权，也不会延长本地预算。

首次加载先用有界单key只读Lua分别核对既有基础布局和运行参数marker，缺席、错误类型、指纹不同或超过2048字节整体拒绝，不补建或替换marker。两个marker与Run处于各自的读取步骤，不能将它们当成跨槽事务。随后在原同槽的Run、leases、running、fences及定义键内，用一次Lua取得控制字段和载荷。

主读取要求Run仍为RUNNING，Run、任务、Worker和来源符合原领取声明，owner、attempt和token未被替换；Run携带的定义修订、合同修订、SchemaID及codec须仍对应原冻结合同，协议不高于原布局。fence不得低于token，HASH租约与leases分数须一致且严格晚于服务端TIME；串行槽仍指向本Run，并行Run不能冒领自己的串行槽。Fanout材料拒绝，持久取消及删除fence覆盖的旧Run不交付业务载荷。

当前定义可以已经更新，旧RUNNING attempt继续使用原Run和原声明的Worker、schema及编码，不把新定义的合同写回旧Run。当前定义须属于原任务及来源，修订不得早于Run；删除重建后保留的删除fence仍使旧记录取消。暂停、停用或冲突不由本读取接口改写为已运行attempt的远端取消。

载荷在HMGET同一原子段先经过字段长度、总预算及本profile的MaxParameterBytes限制，解码后再次核对精确字节数，最多MaxPayloadBytes。Base64使用标准字母表、填充及规范尾位，不接受CR/LF；编码长度相同也不能绕过解码后的上限。JSON继续使用Payload的重复键、动态类型元数据、Unicode、数值、深度和节点预算；RAW与Protobuf保留原始字节。SchemaID按冻结字符串匹配，不执行业务schema验证或业务反序列化回调，不读取结果摘要及未声明的载荷字段。

定时 Run 缺少 `parameterPayload` 时，Handler 取得原 Schema、原编码和长度为零的原始字节。手工 Run 需要持久参数字段，已提供的参数继续经过对应编码的完整校验。

全部解析、终态日志和本地窗口复验完成后，首次成功才发布冻结Execution。重复LoadExecution只复验原本地门禁并交付该对象，不重新读取可变化的载荷；原owner仍有真实调用或日志在途时返回ErrRunAttemptBusy。缓存不轮询远端取消或owner变化，宿主显式续租、撤权和安全点继续承担持权观察。

`Execution.Description()`显式交付来源、命名空间、分片、Run/任务/Worker、逻辑与实际触发时刻、attempt/token、定义及合同修订、schema、codec、协议及载荷大小的独立值。`Execution.Payload()`返回不可变Payload句柄，Bytes仍交付独立副本；`Execution.Checkpoint()`共享原owner的单调门禁，`CancellationRequested()`读取已经观察到的粘性取消。关闭后的既有对象仍可读取冻结数据，数据访问不授予副作用权限。默认格式化、结构日志和JSON不展开执行材料。

已受理的读取遇到来源容量、marker、存储、身份、合同、时钟、fence、载荷或响应错误时永久关闭本owner并整体拒绝，不交付部分上下文，不自动重发或补偿。服务端到期及持久取消分别沿ErrRunAttemptExpired和ErrRunAttemptCancelled交付；其它固定错误由ErrExecutionRead、ErrExecutionRecord及相应身份、合同、状态、owner、存储、时钟、fencing和限额错误区分。命令、解析及终态日志真实退出前，owner在途责任与来源额度持续保留；取消和等待超时不提前释放。日志等待耗尽窗口时，完整材料也不能成为可执行上下文。

本入口不取得Handler容量、不创建全进程Run去重表、不调用业务或安装自动续租与执行监督。宿主仍须在Start之前取得唯一Run责任及真实容量，在外部写入前执行checkpoint、fencing和业务幂等。读取拒绝及恢复按profile固定有限事件域观测，恢复事件不重新开放已关闭的旧owner，也不记录身份、token、schema、载荷或原始错误正文。

## 普通Dispatch单条消费

`catalog.NewDispatchConsumer()`冻结原普通Worker Stream集合，内部使用自动续租HandlerExecutor并共享同一Registry。构造不访问Redis或启动轮询循环，借用原来源客户端；宿主为每个原声明完成ACTIVE登记并保持节点心跳后，调用`consumer.ConsumeOnce(ctx, jobName)`。任务名必须精确匹配本catalog，用于选择原Worker Stream，未知名称不回退。

每次调用在读取之前取得总容量和该Worker容量，均沿RuntimeConfig.ExecutorCapacity与HandlerCapacity。最多读取或接管一条消息，无BLOCK，宿主决定下一轮时刻及Worker轮询顺序。每个Worker同时最多一个真实读取操作，仍有读取时返回ErrDispatchBusy；总量或Worker容量满额返回ErrHandlerCapacity，均不先拉取消息。读取、解析、内部执行或延后以及最终日志都占用同一外层责任，内部执行容量只是它的子集。

消费组从起始位置0以MKSTREAM建立；已存在组通过后续实际操作确认可用。按XAutoClaimMinIdleMillis先执行普通XAUTOCLAIM，沿共享PEL投递计数语义接管旧消费者待办；没有合格项再执行XREADGROUP读取新消息。每Worker保留固定游标并继续扫描，近期PEL前缀不会把后方已闲置项永久挡住。消费组及Stream为持久共享状态，停止不会删除它们。

Dispatch仅携带定位元数据，业务载荷仍由原Run HASH及LoadExecution核对。每条元数据最多MaxDispatchFields（16）对字段，字段名最多64字节、单值最多MaxDispatchFieldBytes（1024）字节、名称与值累计最多MaxDispatchMetadataBytes（4096）字节，重复字段拒绝。服务器读取既有Stream条目时仍会处理原字段，生产者须保持该元数据合同；应用侧只接收固定数量的定位字段。

jobName、runId及schedulerQualifier必须存在并满足规范身份及原来源。workerName若提供须等于实际Worker，protocolVersion若提供须为受支持规范正整数。任务派生分片必须等于实际Stream分片，客户端也会独立复验回复形状、预算与来源。消息中的定义提示不能替代真实Run合同、owner、token及租约验证。

有原本地兼容绑定时用其原声明领取、加载并同步执行Handler，自动续租及真实完成沿原执行器合同。没有本地Handler但消息仍属于同一实际Worker及分片时，使用该原读取责任构造受控延后，恢复visible并ACK/删除当前消息。停止或业务取消发生在消息读取之后、业务开始之前时，同样保留独立有界清理预算进行延后。不会从消息的任意Worker字段重新拼接其它Stream。

`DispatchResult.Description()`显式交付Received、Reclaimed、实际Shard/Worker、JobName、RunID、MessageID、DeletedPending及HandlerInvoked的独立副本。`Execution()`交付原领取、业务和完成回执，`Deferral()`交付实际延后回执；没有发生的阶段为空。默认格式化、结构日志及JSON保持不透明。Received为真只确认消息读取，不证明业务成功；空轮询为已知正常事实。

损坏、超限、跨源或跨分片消息保留PEL及正文，不调用业务、ACK或删除，消费器关闭新准入并保留待核对责任。读取Unknown可能已经建组、接管或拉取PEL，不自动重放；延后或内部完成Unknown也不能被解释为没有持久副作用。Status.Unsettled合并消费侧与内部执行侧事实，同一内部Run责任不重复计数；有界物理Run集合持续保留到最终日志退出，未收口项保持关闭。

`StopAdmission()`先关闭消费与内部执行器新准入，再记录事件。已经受理的业务继续保留续租、defer及资源退出责任；已接管但未开始业务的消息执行延后。`Wait(ctx)`要求存活且最多30秒的预算，等待真实读取、业务、续租、延后和最终日志结束，超时不减少Active；真实排干后仍有未收口持久事实时返回ErrHandlerUnsettled。节点注销、来源关闭及持久核对由宿主继续承担。

一个消费责任应复用同一DispatchConsumer，多个独立实例不共享本地Run去重表。完整命令元数据与拓扑启动检查由宿主通过ProbeCapabilities显式完成，单条消费按实际脚本及精确回执裁决。该入口不自动轮询所有Worker、不提升visible、不调度过期恢复、不发送完成唤醒，也不消费Fanout投递。

## 普通受管消费轮询

`consumer.NewDispatchLoop(workers)`为原冻结普通Handler集合建立显式轮询句柄，构造不访问Redis或启动任务。workers必须为1至`min(MaxDispatchLoopWorkers, ExecutorCapacity)`，MaxDispatchLoopWorkers为256；固定数量worker同步调用原ConsumeOnce，总容量和单Worker容量仍沿原配置，不建立额外消息队列。同一消费者同时只有一个loop owner，活动单次消费也阻止loop取得初始占用。Run期间应由该loop统一安排消费，避免宿主另行调用ConsumeOnce改变轮询顺序。

完成全部原声明的ACTIVE登记后显式调用`loop.Run(ctx)`，ctx可以不带deadline。Loop使用有界共享游标轮询原bindings，单binding空轮及预读压力按MinScanIntervalMillis等待，完整收到消息后可继续下一条；长业务占用一个worker，其它可用worker继续其它binding。只有明确尚未读取的来源忙、容量或读取冲突可以等待；完整Finish确认的业务失败可以继续轮询，Finish回执不代表业务成功。已受理消息的Unknown及未收口事实不会按空轮重发。

主控独立于worker的I/O和日志监督原节点单调窗口。真实心跳在途且旧窗口有效时暂停新读取；心跳真实退出后仍未确认、登记不确定、缺失确认或永久失权时停止。读取之后才出现心跳未确认等情况时，底层仍可按原合同安全延后该消息；后续visible提升须由宿主安排，轮询不会自动重建投递。

`loop.StopAdmission()`先关闭本owner的消费与内部执行新准入，不取消当前合法Handler。外部consumer.StopAdmission或节点确认DRAINING也按相同方式排干。轮询判断之后、实际消费准入之前发生的停止，只有明确尚未读取消息的准入拒绝按正常排干；已接管消息或未知结局仍保留错误与未决责任。父ctx取消、节点失权或worker异常先关门再协作取消；即使已进入正常排干，主控仍监督父取消和节点窗口。节点心跳须持续到业务和续租真实退出，随后宿主停止心跳并显式注销节点。未取得控制权的竞争句柄只停止自身，不关闭健康owner。

Run和`loop.Wait(ctx)`保留全部真实读取、业务defer、续租、Finish/Defer及最终日志责任，等待超时不会减少Calling或释放唯一owner。Loop单生命期，已结束后不能重新Run；未Run时Wait观察当前idle，不是后续启动屏障。消息未知时Unsettled保持，真实idle的Wait仍返回ErrDispatchLoopUnsettled，不能以取消、停止或迟到日志清账。

`loop.Snapshot()`返回独立标量：Started、Active、Stopped、Unsettled、Workers、Calling及Polls、Received、Invoked、Finished。Polls包含本loop发起的原单次调用及预读拒绝；Received和Invoked只在完整已知返回后增加，Finished统计完整Finish回执，包含业务失败或已知拒绝，不解释为成功数量。Calling直到低层全部日志返回才减少，Active直到loop最终日志退出才解除。默认格式化、JSON和结构日志不展开节点、任务或消息坐标。

本入口不自动登记、启动HeartbeatLoop、提升visible、扫描调度、恢复到期Run、发送完成唤醒或消费Fanout，也不关闭借用客户端。宿主应组合相应原入口，并继续承担未知事实的持久核对。

## 分片收敛标记

`profile.ReapMarkedJob(ctx, shard)`从原分片reaping SET只读选择一个任务，按本地共同路由算法复验任务确实属于该分片，再在同槽Lua中推进。操作依赖持久定义或tombstone，宿主不必仍保留该任务的本地Handler或冻结Definition。删除最后一个本地任务后，原分片的存量仍可通过本入口继续收敛。

本入口使用冻结的ScanBatchSize，要求不超过MaxMarkedReapBatch（256），不静默改变共享运行参数。ctx须存活且剩余期限最多30秒；来源额度覆盖选择、派生复验、原子推进、回复解释及最终日志。提交前再次核对原标记仍存在，不改选尚未验证的另一个任务。原四键顺序为reaping、visible、leases、completion，前三参数沿共同合同为batch、RunRetentionMillis及原分片前缀。

推进脚本先冻结有限waitq队首和三类共享索引页，并完成类型、来源、任务、状态、协议、修订、数字、时钟及控制权预检，随后才发布。每索引最多预读8页，ZSCAN COUNT为500；它是页提示，解释成员总数另受MaxMarkedReapScanMembers（8192）硬限，超限整批拒绝。该硬限约束脚本解释的成员，不改变Redis自身取页行为。业务推进只使用同一原子段内已预检的页，每个成员使用前复验当前分数仍存在且相等，前序删除不会被旧页重复记账。业务载荷不参与读取。

waitq、visible、leases及waiting按当前删除fence收敛。未开始且没有活动owner或租约的旧Run可以终态为CANCELLED并记录JOB_DELETED；真正过期的普通执行还保留LEASE_EXPIRED归因。RUNNING必须有完整owner、attempt、token和fence证据，HASH租约与leases分数共同证明当前截止；活租约不取消，错位旧索引不能撤销已延长的新窗口。已持久终态的残余索引只清坐标，保留原业务结果；可确认的终态遗留串行槽复验同一Run后释放，再开放一个有效队首。

终态化与唯一Fanout待办共用本轮batch预算，串行交接单次最多检查100个队首，余量保留后续责任。持久游标、周期dirty及clean标志按任务保存在原定义HASH；其它任务的共享索引成员不会成为永久前缀屏障。游标保持Redis原uint64十进制文本，不经Lua number舍入。页内到达预算不代表整页或整个周期已处理，未完成页会保持dirty与reaping；只有旧waitq存量和三类索引都经过完整无待办周期后，才撤销标记。删除fence内尚有非终态串行持有者时继续保留周期，控制记录或租约证据缺席不能被当作已退出。

waitq中已经终态或确实缺席的队首只移除坐标，不改写原结果或重复追加Completion；即使其修订高于删除fence，也继续检查后继。仍有活串行持有者时，合法后继保持BLOCKED，不因清除陈旧坐标而取得执行机会。

当前任务仍ENABLED时，reaping也可承接普通完成、取消或恢复留下的串行交接余量；首个fence外BLOCKED成员只回到QUEUED及visible，暂停检查和派发仍由promoter承担。收敛不重排固定延迟，不直接调用Handler，不取得分片领导权或启动后台循环。

FANOUT_CREATING或WAITING_CHILDREN的当前等待截止必须仍与waiting分数一致。到期且有规范fanoutId与rootAttempt时，仅形成FanoutPending，按Run去重，并保留waiting与reaping。本入口不关闭跨槽桶、不改变assignment、不回填普通根，不把回传坐标解释为Fanout已经停止。

`MarkedReapResult.Description()`交付Selected、JobName、Reaped、Active及FanoutPending的独立副本。Reaped只统计本轮新终态Run；终态残余清理和队首开放可以发生在Reaped为零时。Active表达本任务或本轮仍有推进活动，Selected为假只表示本次未提交任务；两者都不能证明整个分片已经没有其它标记。默认格式化、结构日志及JSON不展开任务、Run或Fanout坐标。

选择失败返回ErrMarkedReapRead；已知身份、类型、数值、时钟或限额保护返回ErrMarkedReapRejected。命令异常、I/O、部分推进或畸形回复返回ErrMarkedReapUnknown，可能已经发布部分或全部事实，不自动重放或补偿。取消及等待超时不减少真实在途责任。组件按固定有限事件域记录推进、拒绝、未知及可用性恢复，不记录业务坐标、原始key、载荷或底层错误正文。

## 普通Run显式取消

`profile.RequestCancel(ctx, definition, runID)`使用本profile原私有Keyspace的冻结普通Definition定位目标任务和调度分片，不要求管理调用方构造执行器身份、持有旧owner或提供attemptToken。runID须为32字符小写hex；异源定义、重建的私有来源或FANOUT_ONLY角色拒绝。ctx须存活且剩余期限最多30秒，真实命令、解释及最终日志退出前持续保留来源额度。

脚本沿共同九键顺序使用Run、visible、leases、waiting、running、任务waitq、completion、当前定义及schedule；前四参数沿共同合同为runID、jobName、RunRetentionMillis及原分片前缀。全部同槽，额外核对原来源及最大协议。Run不存在返回NOT_FOUND，普通终态返回ALREADY_COMPLETED，均为已知正常结果，不重写状态或追加完成事件。

RUNNING、FANOUT_CREATING及WAITING_CHILDREN只在尚无正取消信号时写入同次服务端TIME的cancelRequestedAt，重复受理保留首次时刻；已有信号损坏或晚于当前服务端时刻则拒绝。state、owner、attempt、token及历史租约保持，不伪造业务已经退出。普通自动续租执行器通过完整续租回执观察信号并关闭业务checkpoint；真实回调、defer、在途续租及日志退出后，才可能按仍有效的原窗口完成CANCELLED。超过窗口或结果Unknown仍沿原Unsettled责任处理。未安装自动续租的宿主须显式续租并协作检查，取消入口本身不强停业务代码。

共同原生合同建立的 `FANOUT_CREATING` 和 `WAITING_CHILDREN` 接受协作取消。入口先核对派生的 `fanoutId`、原尝试、等待索引与 fence，为同一普通根写入或确认首次信号。原并发角色可核实时同时核对单活记录。桶已建立时，入口复验同一快照与原范围，原子关闭新分片执行并推进首个有界取消批次。已有取消沿首个原因和当前游标继续，剩余分片、普通根结果及对账由后续根看门处理。缺桶时普通信号仍获受理。

使用独立签名合同的 Fanout 创建根须有完整准备身份、原 attempt、创建截止、准备意图及对应 waiting 坐标，普通 lease、visible 和 waitq 坐标必须已撤，等待转换证据须缺席。等待根须保持完整提交意图、完成消息、固定等待截止与对应 waiting 坐标，owner 已经清空。签名合同的桶取消由相应私有入口处理。原截止、历史租约已过或定义已删除时，仍可按有效当前材料发布普通协作信号。

CREATED、QUEUED、BLOCKED及RETRY_WAIT在没有活动owner或租约时直接进入CANCELLED，resultCode为CANCELLED，移除原visible、leases、waiting及waitq坐标，追加完成事件并设置RunRetentionMillis。Dispatch原消息和PEL不在本入口删除；后续普通领取按终态陈旧语义只确认消息，不再次调用Handler。固定延迟只在Run触发为FIXED_DELAY、当前定义仍ENABLED及FIXED_DELAY、两端定义修订相同时重排，旧Run不能覆盖已变更定义的调度时刻。

取消Run确实占有原串行槽，或QUEUED队首尚无running记录时，才负责交接。一次最多处理100个其它队首；删除fence内BLOCKED成员终态为JOB_DELETED，首个有效fence外成员转QUEUED并进入visible，派发仍由promoter复验暂停控制。余量登记reaping供后续收敛。目标类型、当前来源、普通状态、有限数字、时钟、固定延迟及可能触达的队首均在第一项写入前预检；损坏或仍持有活动租约的BLOCKED成员不能被交接暗中复活。

当前定义可以已经改变Worker或schema；取消延续旧Run合同，当前定义仍须属于原任务及来源，修订不得早于Run。普通状态夹带Fanout材料时拒绝，带Fanout材料的普通终态沿对应收尾入口确认。

`RunCancelResult.Description()`显式交付Code、HasWake及WakeDelayMillis的独立值副本。Code使用封闭字符串协议；OK单字段表示协作信号受理，没有唤醒语义。OK带-1表示没有新队首唤醒，带0表示应检查visible；宿主显式接入唤醒。受理取消不等于业务已经退出，默认格式化、结构日志及JSON不展开控制事实。

普通槽的身份、存储、时钟及限额保护拒绝返回固定回执及ErrRunCancelRejected。原生桶推进失败时同时返回已确认的普通受理回执和协调错误。命令异常或畸形回执产生ErrRunCancelUnknown，可能已经发布部分事实，由原控制责任继续核对。组件只记录有限来源事件、受理及恢复。

## Fanout取消完成对账请求

普通根取消收尾完整确认后，可冻结`FanoutCancelReconciliationRequest`。全物理取消的等待或创建根使用`profile.NewFanoutCancelReconciliationRequest(completed)`；原Add计划下的独立创建取消使用`profile.NewFanoutCreatingCancelReconciliationRequest(completed)`；整桶缺席取消使用`profile.NewFanoutAbsentCreationCancelReconciliationRequest(completed)`。三个入口分别接受对应真实普通根结果，仅同私有Keyspace及完整RuntimeConfig的OK或ADOPTED可用，公开描述、JSON或裸终态不能替代。

请求保持原具体私有证据链，并冻结桶root/watch二键、fanoutID一个原参数、完整普通根确认、原普通收尾动作意图与桶最终发布意图和历史。`Description()`返回独立值及数组副本；RootOrigin为原FANOUT_CREATING或WAITING_CHILDREN，FinalizationKind空文本表示全物理取消，其它两类沿原CREATING或ABSENT_CREATION。完整请求摘要同时绑定来源布局、完整参数、原Begin合同及全部确认历史；同一组公开根结果不抹去不同原动作的区别。

构造纯内存，不访问Redis或读取时钟，不重设保留期。桶与普通根的原完成时刻及已知观察时刻沿原ClockDriftAllowanceMillis保留跨槽容差，不要求两端时钟严格递增，也不重写历史时刻。三类取消通过各自原私有链显式持久标记对账。请求本身不发布reconciledAt、不移动watch、不开放回收或清除旧Unknown，也不证明当前普通根和桶后置仍成立。默认格式化、结构日志及JSON保持对账材料私有。

## 取消对账前的普通根复验

`profile.ReadFanoutCancelReconciliationRoot(ctx, request)`从原冻结对账请求的具体私有完成链派生普通根坐标，只读取已有运行参数marker和同槽普通根事实。marker缺席返回ErrLayoutUnconfirmed，不补建；来源或完整运行参数不同在读取前拒绝。ctx须存活且剩余期限最多30秒，Source持续覆盖真实读取、完整解释、defer及最终日志。

复验要求原普通根终态、完整身份与准备或等待合同、历史owner/token、永久fence、原结果及摘要、原动作开始与完成标记、完成事件和固定绝对保留期仍成立，原waiting、visible、waitq、leases坐标已退出且串行槽不再归原根。普通根缺席、裸终态、部分完成标记、事件或索引缺损、时钟回退和过期均不能形成证据。根控制累计读取最多4MiB，交接见证最多262144字节和100项，不读取分片或任意后继正文。

后继和reaper可在普通根完成后继续推进，当前定义也可合法删除。复验核对父根保存的完整交接见证、其摘要及原确认中的处理数、删除数、后继身份、委托和唤醒摘要，不重新要求后继仍为QUEUED，也不重新执行交接。原普通根回执没有逐项见证摘要；本次证据只保留当前实际见证摘要，不能据此声称逐项图像已经与原回执作过字节比较。

成功的`FanoutCancelReconciliationRootProof.Description()`交付Code、RequestIntentDigest、RedisNow及HandoffDigest的独立值；固定拒绝只有Code并返回ErrFanoutCancelReconciliationRejected，读取或畸形回复返回ErrFanoutCancelReconciliationRead。读取异常不产生持久Unknown或清除已有未知责任。当前观察不访问Fanout桶、不写reconciledAt或开放GC，也不证明旧Handler真实退出；实际桶对账仍须独立当前复验。默认格式化、结构日志和JSON不展开证据。

## 整桶缺席取消持久对账

`profile.MarkFanoutAbsentCreationCancelReconciled(ctx, request)`显式连接普通根当前完成和整桶缺席取消的持久对账。request须来自同私有来源、完整配置的`NewFanoutAbsentCreationCancelReconciliationRequest`；其它两类私有取消请求在读取前拒绝。ctx须存活且剩余期限最多30秒，已有运行参数marker只读核对；同一Source额度覆盖真实全部阶段、完整解释、defer和最终日志。

首次调用先识别桶阶段，尚未标记时只读复验原普通根当前持久完成，再由同次桶Lua核对原完整47字段、全部原成员物理缺席及其receipt、ready、lease坐标缺席、原最终事件和GC。普通证明使用原调用剩余预算及ClockDriftAllowanceMillis限定新鲜度；确认后先写意图与原证明，再保存reconciledAt、把watch移到原expireAt，最后保存完整结束摘要。root.nextWatchAt保留原保护历史，原完成时刻、事件及保留期不重设；共享索引中其它批次保持。

完整对账阶段增加八项固定字段，保存原请求意图、首次时刻、普通观察及交接摘要、首次证明预算和完整结束标记；SHA1摘要绑定这些材料及原普通动作和最终历史。重复调用须全部原47字段、八项完整标记、原事件、GC、已移动watch及全量当前缺席共同成立，才只读ADOPTED并保留首次历史。首次普通观察必须发生在普通Run原有效保留期内；完整标记采用允许该Run后来按原保留期消失。裸终态、单独reconciledAt或部分标记均不能取得这份确认，重复调用不补齐。

`FanoutCancelReconciliationResult.Description()`返回完整Code、首次ReconciledAt、RootObservedAt、RootHandoffDigest、ProofWindowMillis、原ExpireAt、当前RedisNow及EvidenceDigest。普通根确定拒绝为ROOT_REJECTED并带RootRefusalCode，其它确定拒绝仅Code，均返回ErrFanoutCancelReconciliationRejected。读取阶段异常为ErrFanoutCancelReconciliationVerification，APPLY已发后的异常或畸形回复为ErrFanoutCancelReconciliationUnknown，并在日志前保护Node；完整采用不清除旧Unknown。取消及等待超时不抹去真实I/O责任。

原最终化入口保留最终阶段的严格门禁，完成对账后沿对账结果确认该持久阶段。当前尚无GC执行入口；GC仍须独立复验完整对账、原保留期和精确目标，不凭对账回执直接删除记录。默认格式化、结构日志及JSON不展开对账材料。

## 原Add计划创建取消持久对账

`profile.MarkFanoutCreatingCancelReconciled(ctx, request)`只接受同私有来源及完整配置、由`NewFanoutCreatingCancelReconciliationRequest`冻结的独立创建取消完成链。全物理与整桶缺席请求在读取前拒绝；已有运行参数marker只读核对，ctx原总预算最多30秒，Source保留至全部真实I/O、完整解释、defer和日志退出。

首次调用先只读识别桶阶段，核对原Add计划、完整创建批次账、全量物理取消及独立缺席覆盖、每批取消动作与原最终确认的事件、固定时刻和GC。未标记时再取得原普通根当前完成证明，随后桶APPLY同次复验全部事实及原调用剩余证明窗口，按意图与证明、reconciledAt、watch原expireAt、完整结束标记的顺序发布。物理片、原批次账、事件、GC及root.nextWatchAt历史保持，原保留期不重设。

完整标记采用复验全部原计划、物理与缺席账、原最终历史、八项完整对账材料与摘要及已移动watch，只读返回ADOPTED并保留首次证明和时刻；允许普通Run后来按原保留期自然消失。部分标记、遗失物理片、迟到发布、损坏批次或事件、自己的恢复索引残留均不能获得采用权，重复调用不补齐。普通观察及原最终化仍沿其原阶段门禁，不因新入口而接受已对账根。

结果、固定拒绝与错误语义沿`FanoutCancelReconciliationResult`：读取阶段异常为ErrFanoutCancelReconciliationVerification；APPLY已发送后的异常或畸形回复为ErrFanoutCancelReconciliationUnknown，先保护Node再记录有限诊断。完整迟到回执按真实结果解释，明确采用、元数据注销及普通Run过期均不清旧Unknown，也不证明旧业务已真实退出。当前不执行GC，清理仍须独立核对完整对账、原保留期和精确目标；默认格式化、结构日志及JSON不展开控制材料。

## 全物理取消持久对账

`profile.MarkFanoutCancelReconciled(ctx, request)`接受同私有来源及完整配置、由`NewFanoutCancelReconciliationRequest`冻结的真实全物理取消普通根完成链，保持原WAITING_CHILDREN或FANOUT_CREATING权威。原Add计划创建取消和整桶缺席请求在读取前拒绝；已有运行参数marker只读核对。ctx须存活且剩余期限最多30秒，Source覆盖全量证明编码、真实各阶段I/O、完整解释、defer及最终日志；控制证明JSON最多32MiB、全量成员最多1024。

首次调用先识别完整桶最终阶段，未标记时读取原普通根当前持久完成，再由同次桶APPLY复验全量真实物理终态、逐类计数、原Action及其watch历史、原最终意图、固定时刻、完成事件与GC和自己的receipt、ready、lease索引退出。证明新鲜度沿原调用剩余预算与ClockDriftAllowanceMillis限定；按意图与证明、reconciledAt、watch原expireAt、完整结束标记的顺序发布，分片及原动作不改写，root.nextWatchAt保留历史，原保留期不重设。

完整标记采用重新核对全部原物理与动作事实、原最终确认和事件、固定GC、八项对账材料及摘要和已移watch，只读返回ADOPTED并保留首次时刻与证明，允许普通Run后来按原保留期自然消失。单独reconciledAt、部分标记、物理记录遗失或改变、残留恢复索引及另一份自洽最终历史均不能代替原完成确认；重复调用不补齐，旧最终化仍保持其原阶段门禁。

结果与错误沿`FanoutCancelReconciliationResult`，普通根确定拒绝为ROOT_REJECTED并保留RootRefusalCode；读取阶段异常为ErrFanoutCancelReconciliationVerification，APPLY已发送后的异常或畸形回复为ErrFanoutCancelReconciliationUnknown，先保护Node再输出有限诊断。明确采用、注销和普通Run过期不清除旧Unknown，也不证明旧Handler、I/O或defer已真实退出。当前不执行GC，回收仍须独立复验完整标记、原保留期和精确有界目标；默认格式化、结构日志及JSON不展开控制材料。

## 取消完成清理请求

`profile.NewFanoutCancelCleanupRequest(completed)`从真实`FanoutCancelReconciliationResult`的OK或ADOPTED确认冻结`FanoutCancelCleanupRequest`。原全物理等待或创建、原Add计划创建、整桶缺席的具体私有链继续保留；仅同私有Keyspace和完整RuntimeConfig可用，公开Description、JSON或裸终态不能代替完整标记。

`Description()`交付来源、原普通根角色与最终种类、成员总数、原FanoutCleanupBatchSize及固定批次数、原对账意图、完整标记确认、七个共同控制坐标和fanoutID参数。键顺序为root、watch、completion、GC、receipts、ready、leases；意图同时绑定完整运行参数与全部冻结材料。描述中的标量和数组按值复制，覆盖原结果或公开wrapper不改变既有请求，默认格式化、JSON和结构日志不展开控制材料。

构造和Description均纯内存，不访问Redis或读取时钟，不重新取得证明窗口、不修改原保留期。原合法晚对账的ReconciledAt可以晚于ExpireAt，历史采用的RedisNow可以达到MaxPersistentInteger；请求保存这些纪元整数，不转换为本地计时期限。

请求不删除数据、移动游标、开放回收或清除旧Unknown，也不证明旧Handler、I/O及defer已经退出。实际清理仍须当前完整标记、原到期、精确有界目标及游标、共享inbox归属和终态控制门禁；请求存在不替代这些当前条件，也不提供自动崩溃恢复闭环。三类取消来源可显式调用各自独立回收入口，不能通过共同请求转换原责任链。

## 全物理取消的分批清理计划

`profile.NewFanoutPhysicalCancelCleanupPlan(request)`只接受同私有Keyspace与完整RuntimeConfig下真实全物理取消的`FanoutCancelCleanupRequest`，保留原WAITING_CHILDREN或FANOUT_CREATING普通根责任。原Add计划和独立整桶缺席来源不能通过共同描述转成全物理计划。原完整最终证明中的Root、Action、全部终态成员、有序shard/inbox坐标，与完整已知对账确认、原保留期和清理批量共同绑定到计划意图；公开Description或JSON不能恢复私有链。

`plan.Description()`交付完整Cleanup与Finalization副本。`plan.Batch(index)`按原FanoutCleanupBatchSize划分连续Start/Count，返回`FanoutPhysicalCancelCleanupBatchRequest`，保留父计划与原清理意图、RootOrigin、原七控制坐标和本批shard/inbox对、全部本批终态元数据；最后一批可小于配置批量。批次编号从零开始且严格小于原BatchCount，不截断非法编号或以最大int绕过范围。当前原准备不接受零成员，不通过伪造空物理链制造批次。

计划控制材料最多32MiB，本批描述最多4MiB，成员最多1024；超限整体拒绝。构造、Description和Batch均纯内存，不读取时钟、访问Redis、占Source、推进游标、重新计时、删除记录或清除旧Unknown。历史确认中的MaxPersistentInteger保持纪元整数；原Run自然过期不改变已知标记材料。全部嵌套数组及切片副本独立，替换原公开wrapper不改变既有计划与批次；默认格式化、JSON和结构日志保持不透明。

本批Keys描述原控制与成员坐标，可交给独立的`CleanupFanoutPhysicalCancelBatch`执行。历史终态不能证明Handler、I/O或defer已经实际退出，也不能替代执行时对完整当前标记、固定到期和精确持久游标的复验。共享inbox为空或仅本消费组无PEL不代表其它消费组没有未决责任，不授予整stream删除权。现有整桶缺席GC和显式重入仍只接受各自独立来源；现有Rust/Java协调器同source并行仍不支持，不提供自动崩溃恢复或未知事实自动清账。

## 原Add计划创建取消的分批清理计划

`profile.NewFanoutCreatingCancelCleanupPlan(request)`只接受同私有Keyspace与完整RuntimeConfig下真实原Add计划创建取消的清理请求，要求原FANOUT_CREATING完成链与独立缺席覆盖。全物理等待或创建、独立整桶缺席来源不能通过共同Description转换为该计划；全部成员已发布时仍沿原全物理合同，不生成独立缺席责任。

`plan.Description()`保留完整Cleanup和`FanoutCreatingCancelFinalizationProofDescription`，包括原Root/Action、逐批发布标记、原计划与LedgerDigest、全部创建取消Actions、物理终态与独立缺席、真实对账确认和原固定到期。Members逐项保存Original元数据以及显式的PlannedTargetNodeIdentity、PlannedTargetStartupID、PlannedTargetHeartbeatRevision和PlannedOriginExecutorID。缺席成员的Original保持不存在及空当前目标，计划目标从原私有Add材料取得；它不证明目标当前仍存活或消息当前属于本批。

Keys按原七控制坐标及全成员规范shard/inbox对排列，缺席成员也使用原计划目标。Finalization中的观察坐标保持原样，其中缺席成员的共同取消占位inbox不能当作业务原目标；调用方应使用计划或本批Keys识别冻结目标。`plan.Batch(index)`按原FanoutCleanupBatchSize派生连续Start/Count及物理PhysicalCount、独立缺席AbsentCount，交付独立Members和本批坐标，不省略缺席成员或重新划分原创建取消Actions。

完整计划最多32MiB、单批描述最多4MiB、成员最多1024，非法范围或超限整体拒绝。构造、Description和Batch均纯内存，不读时钟、访问Redis、占Source、推进持久游标、删除记录或消息、重设计时或清旧Unknown；历史MaxPersistentInteger保持原整数，普通Run自然过期不重建证明窗口。全部嵌套切片独立，公开wrapper、JSON、默认格式化和结构日志不恢复或泄露私有权威。

该计划的本批请求可交给独立`CleanupFanoutCreatingCancelBatch`执行；实际回收仍须复验原发布与取消账、完整当前标记、固定原到期、真实已知前批和精确当前范围。历史缺席与计划目标不授予共享消息、消费组PEL或整stream删除权。现有全物理清理和整桶缺席清理保持各自来源，现有Rust/Java协调器同source并行不受支持，也不提供自动崩溃恢复。

## 全物理取消的分批载荷回收

`profile.CleanupFanoutPhysicalCancelBatch(ctx, batch, previous)`消费上述私有计划的连续批次。首批首次调用传nil；后批必须提供同一计划的真实已知前批结果，前批的NextCursor必须恰为本批Start，不能由公开Description、另一份计划或裸持久游标接管进度。同一已知批次可只读采用；最终完整CLEANED仅由原计划的最后一批采用。

首批同次桶Lua严格复验原完整对账确认、最终事件、固定原ExpireAt、全量物理终态及执行索引退出，未到期返回NOT_DUE；后批绑定前批真实确认中的完整根控制摘要和字段长度、原全量证明帧摘要及精确连续检查点。所有已删前缀必须仍缺席，全部余项必须保持原终态、目标合同、空owner、零租约、类型与永久寿命；晚到重建、未知字段或残留自身索引均拒绝。只按长度核对参数与结果摘要预算，不读取分片业务正文。当前桶时刻须不低于原确认和前批观察，首写前再次检查时钟。

每批先发布CLEANING保护及完整待执行意图，再仅删除本批规范shard，最后发布完整批次确认和连续cursor。最后一批才释放旧根载荷和不再需要的证明材料、退出本批watch/GC并发布固定44字段CLEANED投影；规范根始终存在、不设置TTL且可通过`ReadFanoutRoot`读取。首次StartedAt、最终BatchCompletedAt和原ExpireAt不会被采用重新计时。共享inbox键、消息、全部消费组和PEL保持原样，完成流、普通根及其它批次索引不被修改；本入口不执行消息级回收或整stream删除。

`FanoutPhysicalCancelCleanupBatchResult.Description()`交付Code、RefusalCode、父计划与本批意图、Index/Start/Count/NextCursor/ShardTotal、StartedAt/BatchCompletedAt/ExpireAt/RedisNow及Completed。确定材料拒绝返回`ErrFanoutCancelCleanupRejected`，发送前读取异常为`ErrFanoutCancelCleanupRead`；命令已发后的I/O、panic、Goexit或畸形整体回包为`ErrFanoutPhysicalCancelCleanupUnknown`，Node先保护再输出有限日志。部分删除或部分检查点拒绝且不补齐；缺少真实已知前批时不能继续中间进度，完整已应用的最后一批可以严格只读采用。采用、成功和注销均不清旧Unknown，不提供自动重发或崩溃恢复。

ctx须存活且剩余期限最多30秒，同一Source额度覆盖全量规划、已有运行合同读取、真实桶动作、整体解释、defer及日志。每批的全量控制复验仍与原成员总数有关，调用方须按后端、成员数和业务预算配置客户端I/O期限；调用超时不证明服务端没有发生删除或Source已经退出。当前增强合同不支持现有Rust/Java协调器同source并行，全物理与整桶缺席来源的持久显式重入各自只接受独立私有请求。

## 全物理回收后的显式重入材料

`profile.NewFanoutPhysicalCancelReentryRequest(beginning, completed)`将真实全物理回收的完整末批确认与同身份更高token的新准备冻结为独立`FanoutPhysicalCancelReentryRequest`。只接受同私有Keyspace及完整RuntimeConfig下的最终OK或ADOPTED，Completed必须为true，末批范围和NextCursor完整覆盖全部原成员。原WAITING_CHILDREN与FANOUT_CREATING责任分别保留，部分、拒绝、未知、公开描述、JSON和其它取消来源不能替代真实确认。

材料绑定原完整计划、已知最终根内容摘要及全部字段长度、原首次开始和最终完成时刻、固定ExpireAt、RedisNow下界和完整新Begin合同。新RunID、FanoutID、RootAttempt、JobName、调度分片、桶与创建二键须一致，真实新attemptToken严格大于旧token且保持共同精确整数域。新Worker、Schema、快照、成员数和失败策略可独立选择，不把旧目标合同当作新代限制。

构造和Description纯内存，不读时钟、访问Redis或占Source，完整材料最多32MiB。新准备保持原截止，历史最大纪元不转为本地duration；公开描述的标量和嵌套数组均为独立副本，默认JSON、格式化与结构日志不展开私有材料。PreviousCleanupIntentDigest表示原完整分批清理计划意图，PreviousConfirmation保留完整末批确认；Keys只描述创建坐标，不是完整传输包或当前替换授权。

该材料可交给独立`BeginFanoutAfterPhysicalCancelCleanup`执行；构造和描述本身不替换规范根、开放创建、重设窗口或清除旧Unknown，也不证明Handler、I/O或defer已经退出。`BeginFanoutAfterCleanup`仍仅接受独立整桶缺席请求，不能用共同描述转换来源；现有Rust/Java协调器同source并行仍不受支持。

## 全物理回收后的持久显式重入

`profile.BeginFanoutAfterPhysicalCancelCleanup(ctx, request)`只消费上述`FanoutPhysicalCancelReentryRequest`，保留原WAITING_CHILDREN或FANOUT_CREATING全物理责任。入口读取已有运行合同，重新验证新Prepare对应的当前普通根和真实更高token，沿原创建截止以单调计时扣除RTT及漂移余量；新准备可以早于旧GC完成，构造或执行均不重新授予窗口。

首次替换时同次桶动作严格复验真实末批完整确认、旧CLEANED全部44字段、已知根内容摘要和字段长度、原首次开始与最终完成时刻、固定ExpireAt及当前观察下界、全部旧成员和索引缺席、共享控制键及末批inbox类型和永久寿命。外层先限定完整CLEANED，再调用原物理清理的同已知最终批只读采用分支，不能进入删除路径；晚到旧成员不属于可顺带删除的目标。完整复验之后再次检查当前桶时刻和新原截止，所有可预测拒绝均在首写前。

规范根始终存在且不设置TTL。固定同槽暂存键必须不存在，先保存与普通Begin相同的完整新合同，再用RENAME原子替换旧栅栏，watch最后开放。暂存已存在、只有暂存或新根缺watch均拒绝且不自动补写。新CREATING只在同一新Begin合同、合法进度、原截止及watch完整，且无旧回收或对账残留和未知字段时只读ADOPTED；类型或寿命异常不因采用被掩盖。旧计划的分片和GC不能覆盖新代，完整结果可继续`NewFanoutAddShardsRequest`、`AddFanoutShards`和`CommitFanout`。

同一Source额度自全量编码、原快照摘要和规划开始，覆盖已有运行合同读取、当前普通根证明、真实桶动作、整体解释、defer和最终日志。ctx须存活且剩余期限最多30秒；复验成本与原成员总数相关，即使新目标只有一个成员也要完整检查旧范围，客户端I/O期限须符合业务预算。取消或等待超时不表示实际I/O或日志已退出。

读取或根证明异常为`ErrFanoutBeginVerification`，未确认运行合同、上下文与容量错误保持各自固定类别；桶动作发出后的I/O、panic、Goexit或畸形整体回包为`ErrFanoutBeginUnknown`，Node先停止准入并保留未决，再输出可能阻塞的有限日志。完整应用后可严格只读采用同一新Begin；成功、采用或元数据注销均不清除旧Unknown，也不证明旧Handler或外部I/O已经退出。共享inbox、消息、全部消费组和PEL、旧完成流及其它成员索引保持原样，不提供自动重发、部分状态补齐或崩溃恢复，现有Rust/Java完整协调器同source并行仍不受支持。

## 原Add计划创建取消的分批载荷回收

`profile.CleanupFanoutCreatingCancelBatch(ctx, batch, previous)`只接受上述原Add计划创建取消的私有批次。首批首次调用传nil；后批必须提供同一计划的真实已知前批，索引与NextCursor必须精确连续。同一已知批次只读采用，最终完整CLEANED只由原计划最后一批采用；公开Description、JSON、另一份计划或持久游标不能接管中间进度。

首批同次桶Lua重新严格核对原完整创建发布与取消账、全部物理终态和独立缺席、原最终事件、完整已知对账确认及固定原ExpireAt。未到期为NOT_DUE，确定门禁失败为REFUSED和封闭RefusalCode，两者均无写入。后批还要匹配真实前批的完整根控制摘要、字段长度和原证明帧；原已删前缀与独立缺席必须继续缺席，全部余下物理片保持原合同、终态、空owner、零租约、类型及永久寿命。晚到重建不属于可顺带删除的目标。

原Cancelled与AlreadyCancelled可能具有相同毫秒时刻，不能按FinishedAt推断动作归属。首批在完整旧账复验后按当前`creatingCancelIntentDigest`冻结逐成员归属，后批通过真实私有确认和根上的`cleanupOwnershipDigest`保持同一分布；前缀删除不会丢失原动作责任。只读取固定控制和业务字段长度，不读取参数、结果摘要或共享消息正文。每次首写前再检查桶时钟，当前观察不得低于原确认或前批观察。

每批先发布CLEANING保护与本批pending，只删除原本批真实物理shard，完整批次和连续cursor最后发布；原独立缺席不生成stub。最后一批才释放旧根载荷和不再需要的原动作、证明与归属材料，退出自身watch/GC，并发布49字段CLEANED控制根。根始终存在且不设置TTL，可通过`ReadFanoutRoot`读取；原创建取消种类、账本、批量和独立缺席计数继续保留，cancelledCount只计真实物理终态，cleanupCursor覆盖全部原成员。共享inbox、消息、全部消费组和PEL、完成流、普通根及其它批次索引保持原样。

`FanoutCreatingCancelCleanupBatchResult.Description()`交付Code、RefusalCode、父计划与本批意图、Index/Start/Count/NextCursor/ShardTotal、PhysicalCount/AbsentCount、StartedAt/BatchCompletedAt/ExpireAt/RedisNow及Completed。PhysicalCount和AbsentCount表示原本批分类，ADOPTED不表示再次删除。首次开始、最终完成和原到期保持固定；默认JSON、格式化及结构日志不展开控制材料和逐成员归属。

已有运行合同读取、全量规划、真实桶动作、整体解释、defer和日志共用同一Source额度，ctx须存活且剩余期限最多30秒。原创建账候选最多6144字段、字段内容合计最多32MiB，附加控制包最多1MiB；全物理来源保持其独立1280字段额度。每批仍完整复验原成员与原账，客户端I/O期限应符合后端和业务预算，超时不证明服务端无副作用或调用已经真实退出。

发送前读取异常为`ErrFanoutCancelCleanupRead`，命令已发送后的I/O、panic、Goexit或畸形整体回包为`ErrFanoutCreatingCancelCleanupUnknown`，Node先停止准入并保留未决，再输出有限日志。部分写入拒绝且不补齐；首次中间批虽已持久完成但调用方未取得真实确认时，也不能凭远端cursor继续。已有真实前批时，可严格采用完整应用的最后一批。成功、采用和注销均不清除旧Unknown，不证明旧Handler及外部I/O已经退出，不提供自动重发或崩溃恢复。共享消息级回收仍须独立合同，现有Rust/Java协调器同source并行仍不受支持。

## 原Add计划创建取消回收后的显式重入材料

`profile.NewFanoutCreatingCancelReentryRequest(beginning, completed)`将原Add计划创建取消的完整末批确认与同身份更高token的新准备冻结为独立`FanoutCreatingCancelReentryRequest`。仅接受同私有Keyspace及完整RuntimeConfig下真实最终OK或ADOPTED；Completed为true，末批与NextCursor覆盖全部原成员，原FANOUT_CREATING及CREATING来源必须保持。部分、拒绝、未知、公开描述、JSON及其它取消来源不能代替真实确认。

意图绑定原完整计划、原Add与取消Actions、物理和独立缺席责任、完整末批确认、已知49字段根摘要与长度，以及新RuntimeConfig和Begin。最终归属向量及摘要必须为空，不把已结束批次的归属材料转换为未来推进权。保留原StartedAt、BatchCompletedAt、ExpireAt和RedisNow；PhysicalCount与AbsentCount仍表示原末批分类，不表示新目标数量。完整编码最多32MiB。

新准备的RunID、FID、RootAttempt、JobName、调度分片、Fanout桶及创建二键必须与原身份一致，实际attemptToken严格更高且不超过精确整数上限。新Worker、Schema、快照、成员数量和失败策略属于新合同，可独立变化。新准备可以早于旧回收完成；构造不会重新授予原创建截止窗口。

构造及`Description()`纯内存，不读取时钟、占Source、访问Redis、替换控制根、开放创建或清除旧Unknown。描述提供独立标量与数组副本，默认JSON、格式化和结构日志不展开私有材料。持久重入须交给`BeginFanoutAfterCreatingCancelCleanup`重新复验当前普通根与完整旧栅栏；不能以此手工删除49字段控制根，也不证明旧Handler、I/O或defer已实际退出。共享消息级回收和现有Rust/Java完整协调器同source并行仍不受支持。

## 原Add计划创建取消回收后的持久显式重入

`profile.BeginFanoutAfterCreatingCancelCleanup(ctx, request)`仅接受上述独立`FanoutCreatingCancelReentryRequest`。入口读取已有运行合同，重新验证新Prepare对应的当前普通根、同身份真实更高token与原创建截止；以单调计时扣除RTT和漂移余量，新准备早于旧GC时仍保持原窗口。

桶内首写前完整复验原最终末批确认、原开始和完成时刻、固定到期、已知当前观察下界、完整49字段控制及其已知内容摘要和长度，以及全部原成员与索引缺席。原Add、取消账和物理、独立缺席分类保持；最终逐成员归属向量及摘要必须为空。仅在外层已经确定CLEANED后复用原GC同一真实末批的严格只读采用分支，CANCELLED和CLEANING不能进入该分支。迟到原成员重建、类型或永久寿命不同、旧控制不完整均拒绝。

规范根始终存在且不设置TTL。固定同槽暂存坐标必须不存在，完整旧栅栏复验后再次检查桶时钟，再写完整标准新CREATING合同、RENAME替换规范根，最后发布watch。暂存已有或部分watch不自动补齐。已完整替换的新根只可沿同一新Begin合同与合法Add进度只读采用；旧creatingCancel*账、清理、取消或对账残留及未知字段均不能被采用掩盖。成功返回原`FanoutBeginResult`，沿原`NewFanoutAddShardsRequest`和`NewFanoutCommitRequest`继续。

ctx须存活且剩余期限最多30秒。Source自原快照摘要与全量编码起覆盖运行合同GET、当前普通根证明、桶动作、整体解释、defer及日志实际退出；取消或超时不表示服务端无副作用或调用已退出。已发送后的异常为`ErrFanoutBeginUnknown`，Node先停止准入并保留未决再输出日志。完整应用但回包丢失时，可由业务侧显式重试当前复验并严格采用；不会自动重放、补写、延长窗口或清除旧Unknown。

共享inbox、消息、全部消费组和PEL、完成流保持原样；旧Handler和外部I/O仍由原调用方承担真实退出责任。全物理与整桶缺席持久入口继续仅消费各自独立来源，不从共同终态描述转换权威。现有Rust/Java完整协调器同source并行仍不受支持，不提供自动崩溃恢复。

## 取消完成清理材料的当前观察

`profile.ReadFanoutCancelCleanup(ctx, request)`接受原`FanoutCancelCleanupRequest`，按其具体取消来源只读复验当前完整最终材料、持久标记、原证明及摘要。ctx须存活且剩余期限最多30秒；同一Source额度覆盖全量规划、已有运行合同读取、实际桶PEEK、完整解释与最终日志。入口不调用标记发布、不读取新的普通根证明，已经按原保留期自然消失的普通Run无需重新出现。

成功的`FanoutCancelCleanupProof.Description()`包含ADOPTED、原清理意图和当前完整Confirmation。除当前Code和RedisNow外，所有首次标记事实必须等于冻结确认，当前时刻还不能低于冻结时刻。`RetentionElapsed`仅比较当前桶时刻与原固定ExpireAt；它不证明精确清理目标、游标、共享inbox归属或终态控制门禁成立，也不授予删除权。

确定拒绝返回`ErrFanoutCancelCleanupRejected`和仅Code的证据；完整标记缺席时为INCOMPLETE，不补齐或进入APPLY。畸形回执、确认变化、时刻回退及读取异常返回`ErrFanoutCancelCleanupRead`，上下文、Source容量和运行合同错误保留各自固定错误。只读失败不产生持久Unknown，成功观察不清除旧Unknown。证据按值复制，默认格式化、JSON和结构日志不展开控制材料；该入口不执行清理或提供自动恢复，回收后的控制根属于独立阶段，不再通过本入口采用旧标记。

## 整桶缺席取消的载荷回收

`profile.CleanupFanoutAbsentCreationCancel(ctx, request)`仅接受真实整桶缺席取消链的`FanoutCancelCleanupRequest`。全物理取消或原Add计划取消来源拒绝，不把当前记录缺席推断为从未发布。ctx须存活且剩余期限最多30秒，Source额度覆盖全部规划、已有运行合同读取、实际桶命令、整体解释、defer与最终日志。

同来源的Fanout写入者必须共同遵守对应状态、完整意图和fencing门禁。当前不支持与现有Rust/Java Fanout协调器在同来源并行推进回收：旧聚合、watch和能力游标等入口未共同实施回收态门禁，可能改写已回收控制材料。旧Begin、Add、Commit、标记和清理入口的局部状态拒绝不能替代整套协调器的混合准入；基础布局与运行参数相同也不能解除这一边界。

首写前，同次桶Lua严格PEEK原完整终态、首次标记与冻结确认、原完成事件与GC、全部最多1024个成员及其执行索引缺席；当前时刻不得低于冻结观察，且必须达到固定原ExpireAt。未到期返回NOT_DUE和原到期/当前时刻，固定材料拒绝返回REFUSED和RefusalCode，两种结果均不写入。不读取新的普通根证明，也不延长保留期。

回收先将根置为CLEANING并保存原清理意图、实际开始时刻、原attemptToken及运行合同摘要，使旧创建、标记和清理入口先失去准入；随后释放snapshotPayload、snapshotId及不再需要的最终化材料，只移除本批watch与GC，最后同时发布完整结束标记和CLEANED。成员自始至终独立缺席，本入口不删除Shard、共享inbox、消费组或消息。普通根、完成流及其它批次索引保持不变。

CLEANED保留原身份与目标合同的固定控制投影、原到期和完整对账事实、已覆盖全部缺席范围的cleanupCursor及原token。根不设置TTL、不删除，避免已经取得普通证明但延迟到达的旧Begin在空窗内重建CREATING。公开`ReadFanoutRoot`可读取CLEANING/CLEANED；它们不授予业务执行或旧阶段采用权。通用Begin仍拒绝这些状态，显式重入须经`BeginFanoutAfterCleanup`重新复验当前普通根与已知完整旧栅栏；不能通过手工删除控制根绕过该边界。

完整CLEANED采用复验固定控制字段、原清理意图与合同、首次时刻和结束标记、当前全部物理及执行索引缺席、已退出的本批watch/GC及共享控制类型和寿命，保持首次CleanedAt与原ExpireAt。完成流沿原保留/裁剪策略存续，采用不要求原完成事件永久保留；首次回收已经严格复验原事件。部分CLEANING或残缺结束标记拒绝，不补齐或自动重发。

`FanoutCancelCleanupResult.Description()`显式交付Code、RefusalCode、RequestIntentDigest、CleanedAt、ExpireAt、RedisNow和ShardTotal。命令已发送后的I/O、panic、Goexit或畸形整体回执返回`ErrFanoutCancelCleanupUnknown`，先保护Node再输出有限诊断；完整迟到回执仍按真实结果解释。成功、严格采用和元数据注销不清旧Unknown，也不证明旧Handler、I/O及defer已退出。其它取消域须使用各自独立入口，当前不提供自动崩溃恢复或回收循环。

## 回收后显式重入请求

`profile.NewFanoutReentryRequest(beginning, completed)`将同身份的已知回收和更高真实token的新准备冻结为`FanoutReentryRequest`。当前completed只接受真实整桶缺席取消回收的完整OK或ADOPTED私有结果；beginning必须来自同私有Keyspace及完整RuntimeConfig的真实新Prepare确认。原FanoutID、RunID、RootAttempt、JobName和两个创建坐标必须一致，NextAttemptToken严格大于PreviousAttemptToken。旧Prepare、公开Description、JSON、拒绝或未知结果不能替代任一端的私有责任链。

新代次可以选择不同Worker、Schema、成员总数、快照或失败策略；旧目标合同只用于绑定旧回收事实。`Description()`保存完整PreviousConfirmation、新Beginning、原回收意图、新旧token及两个创建Keys，IntentDigest同时绑定完整配置与全部材料。描述中的标量及嵌套数组按值复制，替换原公开wrapper不改变请求，默认格式化、JSON和结构日志不展开控制材料。

构造和Description均纯内存，不访问Redis、读取时钟、借用Source额度、删除根、清旧Unknown或开放路由。历史确认可以包含MaxPersistentInteger，原创建截止和旧回收时刻保持纪元整数，不转换为本地计时期限或重设窗口；新Prepare可以早于旧GC完成，实际执行仍须位于它原有的有效窗口内。

两个Keys只描述创建坐标，不是完整传输包。`profile.BeginFanoutAfterCleanup(ctx, request)`执行前重新取得当前普通根证明，并复验更高实际token、旧完整控制栅栏、类型与寿命及原单调窗口，保证旧保护根不出现DEL空窗。同来源写入者的增强合同及现有Rust/Java协调器不支持同源并行的边界保持，也不提供自动崩溃恢复。


## 显式执行回收后的新创建

`profile.BeginFanoutAfterCleanup(ctx, request)`只接受上述私有重入请求。入口读取已有运行合同，重新只读验证新Prepare对应的当前普通根、fencing token与原创建截止；证明窗口使用单调计时扣除RTT和时钟余量，不能借请求构造、重试或旧GC完成时刻重新计时。首次替换时桶内再次核对旧回收根全部44个控制字段、原清理意图、首次CleanedAt、已知GC当前观察下界、全部旧成员与本批索引缺席、共享控制键类型和持久寿命。不同目标Worker、Schema、成员总数与失败策略可以属于新代次，不能以新目标相同替代上述权威。

执行只使用同FanoutID的一个固定同槽暂存键（规范根键加`:reentry`）。当前旧根仍完整CLEANED时，先在暂存键保存完整正常Begin合同，再用`RENAME`原子替换规范根，最后发布watch。需要后端支持并允许Lua执行`RENAME`以及正常创建与读取命令；基础命令能力探测不能替代此增强入口的命令与ACL配置。暂存不进入业务路由、不设置TTL；已有暂存一律拒绝，不覆盖、删除或自动恢复。RENAME前异常保留完整旧控制根和可能的暂存，RENAME后watch发布前异常保留完整新CREATING根；没有DEL空窗或只剩部分控制字段的规范根。

完整成功返回真实`FanoutBeginResult`，可继续原`NewFanoutAddShardsRequest`、`AddFanoutShards`与`CommitFanout`。重复调用仅在当前新根与原新Begin合同、进度、截止及watch完全一致且无旧回收残留时只读ADOPTED；新根缺watch或暂存未退出都拒绝，不借采用补写。旧GC、旧创建意图和其它新意图不能覆盖当前代次。此入口仅接受整桶缺席来源；全物理来源使用独立`BeginFanoutAfterPhysicalCancelCleanup`，共享inbox清理不在这两个入口范围。

桶动作发出后EOF、异常或无法解释的回包整体为`ErrFanoutBeginUnknown`，Node先进入保护并保留未决责任，Source持有至真实I/O、解析、defer及日志退出。当前证明失败不发送桶动作。已知迟到完整回包保留真实结局；后续完整采用不清除旧Unknown。没有自动补写、自动重发、暂存恢复循环或完整崩溃恢复能力。所有同来源写入者仍须遵守增强合同，现有Rust/Java协调器同source并行仍不支持。


## Fanout回执重发请求

`profile.NewFanoutReceiptRetryRequest(root, shard)`从同一原Layout读取的`FanoutRootRecord`和`FanoutShardRecord`冻结回执重发定位材料。根须为COMMITTED或WAITING_CHILDREN，分片须为AWAITING_RECEIPT、无owner或租约并带有原inbox消息；批次、普通根、成员数量、Worker、合同修订、Schema与Codec必须相容。相同公开描述或同名来源不能替代原记录的私有关联。

结果`FanoutReceiptRetryRequest.Description()`包含原根attempt、RootJobName及RootScheduleShard、完整分片寻址、目标Node与Startup、assignment、原消息、根冻结回执策略及确定IntentDigest。固定三键为原shard、receipts和目标notify频道，八参数依次为FanoutID、Seq、AssignmentEpoch、根ReceiptMaxRetries、根ReceiptTimeoutMillis、原PubSub发布命令、根FailurePolicy与当前运行参数的MaxScanIntervalMillis。请求保留完整运行配置和布局指纹形成的意图；目标消息、Startup、根策略或配置变化不会混为同一意图。

构造纯本地执行，不读取时钟、借用Source、检查marker、访问Redis、发送通知或启动后台任务。控制材料最多MaxFanoutReceiptRetryRequestBytes（32KiB），仅复制有界控制字符串，不保留原分片业务正文。Description固定数组按值复制，默认JSON、格式化与结构日志不展开原坐标；反序列化不能恢复请求。无效材料返回ErrFanoutReceiptRetryRequest，空profile返回ErrRuntimeProfile。

原记录只代表历史读取瞬间，构造不证明当前仍未接收、已经到期、目标仍兼容或允许发送。持久动作由独立FanoutReceiptRetrier再次核对当前证据，监视循环由宿主显式装配。

## Fanout已接收唤醒历史

同一初始assignment（epoch为0、assignmentCount为1）的RECEIVED分片可以带有普通Ready唤醒的正`readyWakeupCount`，无需`capacityDeferredAt`。计数保持规范非负int32，初次接收无容量字段时，零计数的`startVisibleAt`必须精确等于原`receivedAt + MinScanIntervalMillis`，正计数则须严格晚于初次可见点；当前ready索引分数须等于该可见时刻。只改计数、只推进可见点、倒退时刻、残留receipt或lease、错配fence和额外持权字段均不能成为执行材料。未接收片及未投递片仍须零唤醒历史。

fresh `NewReceivedStartRequest`、`Start`、当前执行载荷加载、`Renew`及`Finish`沿原消息、目标和合同继续。Go新领取没有容量字段时保留普通Ready计数，有真实容量字段时按容量合同清除归因并重设计数；`DeferForCapacity`建立或延续独立容量窗口，成功CONTINUE仍将计数设为零，不把节点忙碌归为目标失联。后续批次投递、只读采用、其它片完成和完整取消交接可以保留未执行兄弟的合法Ready历史，不从计数推导执行权、取消权或整根终态。

`FanoutNotificationConsumer.Process`重新读取当前RECEIVED观察，等待当前可见点后沿同一受管域取得容量、调用原Handler、自动续租并完成。普通Ready计数和业务RETRY历史不被领取、续租或完成擦除，原定义重试间隔保持。根等待截止、当前目标进程、原消息、owner、token、fence、索引及保留期仍按各自当前证据复验；历史计数不扩大通知发送额度或授权其它目标。

原执行器已经XDEL的消息不会被投递或完成审计重建；这些历史可被只读采用，但Go再次领取仍要求原inbox消息存在。重新观察、停止、排干和元数据注销均不清除原领取或完成Unknown账，部分提交不能通过自动重放补齐。本组件的Ready纯请求仍只冻结定位，不执行持久唤醒发布。

## Fanout已接收分片唤醒纯请求

`profile.NewFanoutReadyPromotionRequest(root, shard)`从同一原Layout的根与分片观察冻结已接收分片的唤醒定位。根须为COMMITTED或WAITING_CHILDREN，分片须为RECEIVED、无owner和租约、有当前inbox消息坐标及正startVisibleAt，批次、普通根、成员数量、Worker、合同修订、Schema与Codec须一致。容量等待、已有Ready唤醒及业务RETRY的规范历史可以保留。已做过本代次执行的重试保留规范正整数token，改派首次待领保留旧attempt且当前token为空。历史定位只用于复验。

`FanoutReadyPromotionRequest.Description()`显式交付原普通根定位、分片、目标Node与Startup、assignment、原消息、接收重发及Ready计数、业务attempt与token、当前可见点和确定IntentDigest。固定三键为shard、ready和原目标notify频道，八参数依次为FanoutID、Seq、AssignmentEpoch、当前ReadyMaxWakeups、MinScanIntervalMillis、原PubSub发布命令、根FailurePolicy及MaxScanIntervalMillis。Ready预算来自完整RuntimeConfig，独立于根冻结的回执重发预算；ReadyMaxWakeups为零时仍可构造，不在本地提前裁决耗尽或到期。

构造不读取时钟、检查marker、借用Source、访问Redis、记录日志、发送通知或启动后台。控制材料最多MaxFanoutReadyPromotionRequestBytes（32KiB），只复制有界控制字符串，不保留原观察或业务正文。Description固定数组按值复制，默认JSON、格式化与结构日志不展开控制定位，反序列化不能恢复私有请求。完整布局、运行配置、根策略和当前历史共同形成意图，改写副本或后续重新观察不改变旧请求。材料不相容返回ErrFanoutReadyPromotionRequest，空profile返回ErrRuntimeProfile。

该入口只提供纯请求，不执行Ready持久推进、清理陈旧索引、重开容量窗口、改派目标或恢复租约。历史读取不证明当前状态、目标、时钟、索引或保留期限仍然有效，不能直接作为发布通知或开始业务的许可。

## Fanout持久Ready唤醒

`profile.NewFanoutReadyPromoter()`建立独立执行域。宿主可用`ScanFanoutDue`找出Ready候选，重新读取当前根和分片，构造`FanoutReadyPromotionRequest`，再调用`promoter.Promote(ctx, request)`。调用共用最多30秒的存活预算。当前分配、原根等待窗口、接收历史、inbox消息和Ready索引齐备时，原子推进唤醒计数、可见时刻与Ready分数，然后通知当前目标。改派代次的已执行重试如由原生运行时确认并删除消息，须持有完整重试历史及现存原消费组。业务重试结果和接收身份保留，领取方仍须验证当前执行权。唤醒方不创建消息、改变分配或授予租约。

`FanoutReadyPromotionResult.Description()`交付`Code`、`Count`与`NextVisibleAt`。`OK`交付新计数和可见点，`NOT_DUE`交付当前可见点。普通策略达到唤醒上限后，已有容量证据返回`CAPACITY_EXHAUSTED`，其它返回`WAKEUP_EXHAUSTED`，两类结果均保留原状态。严格快照保留原目标，超限后按`MinScanIntervalMillis × 2^min(计数－ReadyMaxWakeups, 16)`退避，并受`MaxScanIntervalMillis`约束。宿主负责后续耗尽裁决、watch和普通等待根聚合。

监视器确认没有可切换的兼容目标，或容量改派额度受限后，可用同一容量耗尽观察调用`promoter.ReopenCapacity(ctx, request)`。动作再次核对当前分配、消息、无持权状态和准确Ready，按Redis时刻开始下一段容量等待，并在`DEFERRED`结果中交付计数归零后的新可见时刻。保留原目标、分配和消息，Ready到期后仍由普通唤醒交付。并发重开只允许一个请求推进同一观察。严格快照继续使用既有退避。重开未知在相同执行域留账，`Pending()`的`CapacityReopen`标记对应动作及其独立意图。

合法的新分配返回`STALE_ASSIGNMENT`并保留其索引。已进入同一分片的合法后继状态时，`STALE`仅移除请求实际观察过的旧Ready坐标。到期时若观察已改变，`STALE_OBSERVATION`要求宿主重新读取并构造请求。标记、状态、消息、时钟或保留期限不完整时已知拒绝，保持原数据。

`StopAdmission()`与发送授权串行化，已授权的Redis调用及诊断由原执行域保留到真实退出，完整的迟到回执继续交付。发送后的EOF、部分写或畸形回执产生`ErrFanoutReadyPromotionUnknown`。执行域先停止新准入并保留原意图，再记录诊断。`Status()`、`Pending()`和`Wait(ctx)`分别观察状态、取得有界未决信息和等待实际排干。后续成功或元数据注销不清除旧未决，宿主保留原责任并按权威证据另行处置。

## Fanout持久回执重发

`profile.NewFanoutMonitor(catalog)` 使用同一运行实例的 Worker 声明冻结回执看门责任。`monitor.SweepReceipts(ctx, bucket)` 在一次有界调用内扫描原桶的到期回执，并逐片复验当前消息和截止。严格快照继续退避，尽力策略在耗尽后跳过，故障改派策略选择其它兼容目标后投递当前新代次，或让原片进入能力等待。

`monitor.SweepReady(ctx, bucket)` 扫描同一桶的 Ready 可见时刻，重新唤醒当前代次。普通唤醒耗尽后按根策略跳过、换目标或进入能力等待。容量耗尽且原启动仍在线时使用独立容量配额换目标，无替代或配额受限时重开等待并计入 `CapacityReopened`。原稳定节点离开兼容集时，`REASSIGN_ON_FAILURE` 使用失联出口改派或转入能力等待，`BEST_EFFORT` 以 `CAPACITY_TARGET_LOST` 跳过分片并参与原根聚合。两种裁决均在提交前复验原节点仍缺席。同一稳定节点已有不同启动时保留分配，并计入 `CapacityPending`。

`monitor.SweepLeases(ctx, bucket)` 使用同一次扫描所得的到期租约，复验原执行权并按本地 Worker 合同安排同目标重试、等待能力或聚合终态。开放根缺少对应 Worker 时交付 `MissingWorker` 并保留原责任。取消中的根可以清退已到期的执行者以推进取消。

`monitor.SweepRoots(ctx, bucket, roots)` 观察原桶到期根，移除确认缺席的索引成员，并为仍在进行的根安排下一次检查。环形窗口会为已持久改派的正代次补齐尚未建立的收件。采用故障改派策略的根也在该窗口检查等待能力的分片，为当前兼容执行器建立并投递新代次。缺少兼容候选时保留等待，缺少同合同的本地 Worker 时保留原轮询位置。已终态的根依赖本地普通任务目录中的原定义回填普通 Run，确认持久完成后再标记桶已对账，保留原回收时刻。缺少对应定义时继续看门，需要专用协调的根计入 `AdvanceRequired`。

原生执行器退权后只更新 watch 索引时，根看门从已经投递的范围查找当前退权分片。原 fence、当前索引分数和全部退出条件成立后，同步根看门字段。通知触发的执行可以早于 Ready 重驱时刻。租约到期前缀核对配对看门及原收件记录后，仍待首次投递的兄弟分片可以继续。

`profile.ReadFanoutInitialDeliveryWindow(ctx, root)` 读取原提交、已投递前缀及下一批仍待首次投递的原目标。普通根须仍处于原等待期限内。观察可以用于检查中断位置，不发布收件或移动游标。

`profile.ReadNativeFanoutInitialDeliveryWindow(ctx, root)` 读取以共同原生合同建立的开放根。它核对真实提交事件、冻结快照、已发前缀的持久收件和普通根原等待截止，交付下一待发范围。原执行器领取并移除收件后，核对原 Stream 历史、接收与 fence，以及当前活动租约、退权后的 Ready 或已聚合终态。采用故障改派策略的原分片撤销目标并进入能力等待后，原 Stream 历史与已退出的索引可以证明原首投，分片仍由能力入口协调。原生窗口的 `ShardPlanDigest` 为空。

原生首投在发送前检查剩余等待窗口，桶脚本在首写前按 Redis 时间复验。已发送操作沿调用方的原期限等候回执。普通等待到期后仍可确认窗口内完成的首投，传输中断或调用方期限耗尽而未取得回执时保留未决责任。

同一稳定节点以新的 Startup 或更高心跳建立新分配代次后，原首投删除记录与已撤索引仍可证明该分片已经首投。若原 inbox 已发送一次新代次消息，还须核对当前信封及待收件回执，或核对已收件时的当前接收者与 Ready。兄弟分片继续沿原窗口处理，新分配保留自己的执行责任。

首次换代的当前消息已被执行器领取并删除时，核对同一 inbox 的两次实际加入、最后生成和删除 ID，以及当前 owner、活动租约与 fence。原首投继续处理其余分片，当前执行权保持在已有执行器上。

该次执行已经退出时，旧收件历史与原执行 fence 保持可核对，重试须有匹配的 Ready，终态须与根的相应结果计数相符。兄弟首投推进时保留重试索引和已提交结果。

分片首次改派到原快照之外的节点时，读取当前目标后按同一桶声明新 inbox，原槽再复验目标和原收件删除。已经发送的当前收件须匹配新 inbox 的实际信封和当前代次，并与 receipt 或已确认收件者及 Ready 相符。新目标变化或发现不完整收件时保留该代次的投递责任。

跨节点目标已领取并卸载当前消息时，原 inbox 的撤销与新 inbox 的当前生成、删除分别核对。当前执行由其 owner、fence 与活跃租约证明；已退出的重试或终态分别由 Ready 或原根的结果计数证明。

首次改派到原快照中的另一成员且新代次仍待发送时，当前 inbox 可保留该成员承接的原分片收件或删除历史。其原分片尚未首投时，当前 inbox 应为空。原批和改派各自保留自己的待发责任。

共享 inbox 已有一项改派收件时，按分片分别核对原信封、当前改派信封及各自索引。原兄弟尚未首投时，只在共享 inbox 的现有消息已归属另一个受检分片的情况下继续写入原兄弟。

共享 inbox 中的改派或原兄弟已领取并卸载后，按各自消息定位核对删除历史，再分别确认活动租约、退权 Ready 或终态。独立执行和已确认结果由原责任入口处理。

`profile.ResumeNativeFanoutInitialDelivery(ctx, root)` 以同一原生合同接续一批，先复验普通根当前等待，再在原桶内确认当前游标和完整待发范围。实际消息与回执索引全部写入后才推进游标，随后发送通知。检测到原批不完整或写入结果未知时保留责任。并发已经推进的游标必须从新观察读取。共同运行的投递器须为同一原生根确定首投责任，仍使用直接累加游标的投递器须由其宿主避免并行投递同一批次。

到期根看门也会接续已经进入普通等待的原生首投，每轮至多确认一个批次，再读当前根以处理能力窗口。普通等待退出后保留原根的后续协调责任。原生批次写入结果未知或发现不完整写入时停止该监视实例的新操作。

原生桶已提交时，到期根看门可接续仍处于 `FANOUT_CREATING` 的同一普通尝试。它复验原桶提交、已有首投前缀、普通根原执行器及索引，并保留串行槽、游标和现存分片状态。分片已全部首投时先识别普通槽是否仍有创建责任。等待从实际首次转换为 `WAITING_CHILDREN` 的时刻起算，采用并发写者的完整转换时沿用其截止。普通根删除、取消或失权后保留后续协调责任。确认等待的当轮结束交接，下一轮才接续分片。等待转换未决时，该监视实例停止接受新操作。

原生桶仍处于 `CREATING` 且原创建截止确已到期时，根看门先关闭原桶的提交和分片执行入口，再发布 `FAILED`、`FANOUT_CREATE_TIMEOUT`、完成事件和固定回收截止。`CreationsExpired` 统计本轮完整确认的超时发布。已验证唯一完成事件的超时根通过原普通根 `FANOUT_CREATING` 回填失败结果，并在普通完成持久后按原截止标记对账。`CreationTimedOut` 表示该桶从未开放执行，分片计数仍为零。对账和保留期都满足后，`SweepGC` 按当前游标回收已核对的初始分片，允许经过未建的空位置。`RemovedShards` 只累计实际删除的分片。末批确认原分片全部退出后才移除根及其索引。超时发布、对账或回收结果未决时，该监视实例停止接受新操作。

`monitor.SweepWaiting(ctx, shard, roots)` 从普通等待索引接续到期且原生分桶仍缺席的创建尝试。本节点须拥有原普通任务定义。普通超时扫描在普通槽读取定义状态和删除修订。定义已删除或尝试的定义修订落在删除范围内时，由删除流程处理该尝试。重新登记后的较新修订仍按自己的等待期限处理。先封闭真正为空的创建桶，阻断迟到的创建和提交。此时桶没有业务终态。普通槽在同一 Lua 调用中复验删除修订、原 owner、token、截止和索引，写入唯一完成事件后才交接串行队首。删除若在这次回填前生效，普通扫描保留等待索引，删除扫描可接管同一保护并写入 `JOB_DELETED`。普通创建超时完成后，才把已确认的超时原因公布给原生看门。普通槽在提交终态时同步登记待公布凭据。替代监视器可在普通运行记录过期、完成流裁剪或任务目录缺席后继续公布，桶确认采用后才逐条移除凭据。

接手已有数据时，每个普通分片交替向前读取新完成事件、向后复查保留的前缀，每次最多处理 16 条。完成流重建后即使重用或越过旧流尾 ID，运行中的监视器仍能找到保留的旧超时。带完成摘要的事件须匹配普通运行的完成标记和首次封桶摘要。旧原生超时事件须与同槽的运行身份、明确失败原因、完成时刻和原始结果摘要吻合，再按首次封桶时刻核对同一次尝试。缺席保护按尝试持久保留，兼容只检查桶键的原生创建者，`ReadFanoutRoot` 对该保护返回空物理根。已经存在真实桶时仍由该桶协调。执行索引、分片或保护结果未决时停止监视实例接受新操作。

原生已提交根处于 `CANCELLING` 时，根看门按当前取消游标接续一个批次。未运行分片的当前消息按原物理归属撤销，运行中的分片只接收首次协作信号并保留 owner 和租约。全部分片真实退出后，根看门确认终态、完成事件和回收期限。`NativeCancellationBatches` 和 `NativeCancellationsCompleted` 分别统计本轮确认批次和结束的根。

原生根在提交前进入 `CANCELLING` 时，根看门核对无投递、无执行租约的原创建范围。已经建立的分片保存真实取消结果，旧运行时的最小终态占位保持原样，未建位置只计入逻辑取消进度。末批发布根取消结果及固定保留期限。`CreationCancelled` 标识这个终态，`CancelledCount` 包含原声明中的未建位置。普通根核对同一原生创建、快照及完成事件后，沿原取消原因结束，持久完成后才标记对账。原保留期限到达后，`SweepGC` 在当前游标内回收已核实的分片及旧占位。`RemovedShards` 统计本批实际删除的记录，未建位置仅推进游标。末批删除根和索引，保留普通根结果、完成流和共享收件流。

普通 `WAITING_CHILDREN` 到达固定截止时，`SweepWaiting` 核对原等待 Run、索引和真实原生桶提交，在桶内开启 `CANCELLING` 并记录 `WAIT_TIMEOUT`。`CancellationsProtected` 统计本次关闭，`CancellationsAdopted` 统计此前已经关闭且沿用原取消原因的根。根看门在后续轮次推进分片，实际结束后才把普通根回填为失败。终态与缺桶继续由当前原协调流程处理。

`monitor.SweepDeleted(ctx, shard)` 接续普通删除收敛的一轮原生 Fanout 候选。它复验当前删除 fence、reaping 与原等待截止，再为已建立的同一桶发布 `JOB_DELETED` 并推进首个有界取消批次。根看门接续剩余范围。已持久的桶终态沿其原结果回填普通根，对账成功后开放原固定回收期限。删除收敛使用持久任务定义，本地 Handler 可以已经注销。

普通根已持久完成并离开等待索引后，根看门仍可只读采用当前删除 fence 内的同一原生普通结果，核对原完成事件和普通索引退出后标记桶对账。这一步无需本地 Handler，普通结果、完成事件与串行队首不再写入。

桶缺席且原分片和执行索引均已退出时，`SweepDeleted` 先持久封闭该尝试的原桶键，阻止迟到的原生创建。普通槽再按当前删除 fence 完成 `JOB_DELETED`，然后按串行资格交接队首。`AbsencesProtected` 统计已确认的缺席保护。`ReadFanoutRoot` 将该保护视为没有物理根，保护键固定保留。

`profile.ResumeFanoutInitialDelivery(ctx, root)` 在原桶已完整提交且普通根仍处于原等待期限内时，沿原计划投递一批。首批恢复核对原准备与等待证据，已有完整前缀时复用持久计划和证明。发布前复验原分片正文和普通根当前等待，使用同一批次摘要与持久账。并发已经完整发布的同一批次可只读采用。持久阶段未决时保留原批次责任。到期根看门会恢复一个待发批次，然后按当前游标处理能力等待。若桶已完整提交而普通根仍停在创建态，看门先按原提交和 fence 完成等待交接。原等待截止从首次提交时刻起算，后续看门再发布首批。

`monitor.SweepGC(ctx, bucket)` 对账完成且原保留期到达后，每轮为每个到期根回收一个有界批次，末批清除根及其索引。各入口共享串行准入，持久写入未确认或发现不完整的撤权与清理时停止本实例的后续处理。

来自同一监视器的各轮串行。结果交付已经确认的观察、重发、跳过、改派和能力等待计数。发生未知持久写入时，本监视实例关闭新准入。宿主从持久状态核对原动作后可创建新的实例。新分配已经建立而投递失败时，该分配仍保留待收件责任。

`profile.NewFanoutReceiptRetrier()`纯构造独立协调域，`retrier.Retry(ctx, request)`使用同一私有Layout及完整运行配置形成的原FanoutReceiptRetryRequest。复制wrapper共享停止状态和未决账，不同实例各自保存责任；构造不访问Redis或启动后台。ctx须存活且剩余预算最多30秒。入口先只读复验已有布局和运行marker，不补建确认；最终同槽Lua核对当前原根、普通根路由、快照、投递计划与批次、目标进程、assignment、原消息、索引和根等待窗口。

当前动作处理最多1024成员批次的初始及改派分配。AWAITING_RECEIPT分片须保留完整投递材料、合法计数与有效当前截止，执行者、租期及活动执行索引须已退出。初始分配还要求无fence，改派可保留原根的历史fence。控制包沿原三键八参数前缀，正代次另带当前inbox与物理分片RunID；总量最多32KiB。改派重发前核对当前消息确实存在并且计数与截止仍等于冻结观察，随后只发布当前原消息。发布前核对整数运算及键保留期限，时刻溢出或TTL不足在首写前拒绝。

到期后按根冻结ReceiptTimeoutMillis推进截止，依次更新receiptRetryCount、receiptDeadlineAt和原receipts成员，最后按PubSubMode发布`FID|seq|assignmentEpoch|原inboxMessageId`。BEST_EFFORT及REASSIGN_ON_FAILURE达到根ReceiptMaxRetries后交付RETRY_EXHAUSTED；STRICT_SNAPSHOT保持原目标，超过普通上限后按最多16的指数退避并由MaxScanIntervalMillis封顶。原根等待截止保持不变。动作不创建或消费Stream消息，不取得执行权、不调用Handler，也不完成普通根。

`FanoutReceiptRetryResult.Description()`显式交付Code、Count、NextDeadlineAt：OK表示完整重发，NOT_DUE交付当前截止，RETRY_EXHAUSTED交付当前计数；这些都是正常业务事实。合法当前assignment变化返回STALE_ASSIGNMENT且不改新索引；同原根、目标和消息已进入封闭后继状态时，STALE只移除该陈旧receipt成员。缺席根或分片、污染控制、关闭根和不完整投递整体拒绝，不借清理重建材料。同一初始分配的完整接收重发历史可沿下述接收与执行入口继续，不改变原目标或消息。

对于 `REASSIGN_ON_FAILURE`，监视器收到 `RETRY_EXHAUSTED` 后可用 `NewFanoutReceiptFailureRequest` 和 `ReassignFanoutShard` 处理当前分配。持久提交要求原消息、心跳修订、精确重发计数及截止仍成立且已经到期。有故障配额且存在其它兼容节点时建立新代次。缺席候选或配额已用尽时，同一物理片进入能力等待。撤销只确认自有消费组的原消息，外部组仍可读取原正文。容量迁移历史和失联配额独立保留。

对于 `BEST_EFFORT`，`profile.SkipFanoutReceipt(ctx, request)` 使用初始分配或已证实的容量改派分配的同一耗尽观察，将原分片一次性计为 `SKIPPED`，结果摘要为 `RECEIPT_TIMEOUT`。已接收、未到期或已离开原分配的观察失效。其它分片可继续投递和完成。最后一个分片计入后，同桶发布一次根完成事件并设置保留期限。含跳过且无失败或死亡时，根结果为 `PARTIAL_FAILED`。普通根仍由 `FinishFanoutRoot` 沿已核对的桶结果完成。

输入或marker复验失败不形成写入Pending；确定服务端拒绝返回ErrFanoutReceiptRetryRejected和封闭Code。发送授权后EOF、异常或无法完整解释的回包返回ErrFanoutReceiptRetryUnknown：诊断前永久停止本域新准入、保存有界原定位及意图，并保护同原工作上下文的共同任务域。部分写不能通过自动重发探测；其它成功、重新观察、停止或元数据注销均不清旧账。完整迟到回包保留实际结局，不因ctx取消或停止改写为Unknown。

`Status()`交付Accepting、Active和Unsettled，`Pending()`交付按原坐标排序的独立值副本，不保留正文或完整请求。`StopAdmission()`与发送授权串行化，停止后新授权返回ErrFanoutReceiptRetryClosed；已授权I/O继续保留实际结果。宿主先停止新准入，再以`Wait(ctx)`等待全部调用、拒绝和停止日志真实退出。等待取消不释放底层责任，Source许可覆盖实际I/O、解释、defer及诊断退出；借用Source和client由宿主关闭。正常结局使用INFO，故障及恢复原因固定有限，不输出任务身份、消息、截止或底层异常正文。

## Fanout接收重发历史

同一初始assignment（epoch为0、assignmentCount为1）的`receiptRetryCount`和`receiptDeadlineAt`随真实重发保留，后续`Accept`、`Start`、`NewReceivedStartRequest`、`DeferForCapacity`、`DeliverFanoutBatch`、`Renew`及`Finish`共同遵守原消息、目标与冻结根策略。计数为规范非负int32：零次时截止必须等于原投递批次的初次截止，正数时当前截止必须严格晚于初次截止；普通策略不得超过根ReceiptMaxRetries，STRICT_SNAPSHOT可沿有界计数继续。只增加计数、只推进截止、倒退截止或错配索引不能成为完整接续材料。

改派代次保留当前消息与当前接收截止。接续核对本根的重发限额、当前接收索引和足够容纳各次接收窗口的时间，首次投递账仍用于绑定原物理片。当前目标接收后，Ready、领取、续租、同批投递和完成按本代次历史继续。重发只用于唤醒，重新接收仍需完整验证当前声明及持久消息。

AWAITING_RECEIPT的receipt索引分数须等于当前截止；持久接收之后移除receipt成员，接收、容量等待、业务RETRY、再次领取和终态均不清零原回执历史。原投递批次仍绑定最初消息及初次截止，已经重发的兄弟分片可与后续批次投递、只读采用及其它分片完成并存。未投递片必须保持零次且无inbox消息或回执截止；完成仍逐片核对实际状态、计数、fence、owner和token，不以合法兄弟代替当前片的证明。

通知只提供原定位。`FanoutNotificationConsumer.Process`重新读取当前记录，从AWAITING_RECEIPT持久接收，或从当前RECEIVED形成领取请求；可见后由同一受管执行域取得容量、运行Handler、自动续租并提交完成。手工保留的旧请求若与当前计数或截止不符会拒绝，宿主须重新观察并构造新请求；原请求本身不被改写。纯RECEIVED定位保留历史，不授予执行权，最终桶仍复验同次当前材料及原等待和目标窗口。

历史接续保留各阶段独立责任：完整重发之后接收或执行成功，不会清除既有FanoutReceiptRetrier Pending。停止、排干或注销元数据也不重开原重发域，不把曾经无法确认的发布改写为确定未发生。业务重试延迟、原根等待截止、目标进程、消息和稳定executionKey保持各自原语义；重分配及其它assignment的恢复仍由对应动作独立裁决。

## Fanout桶到期索引

`layout.ScanFanoutDue(ctx, bucket, limit)`在同一次Redis TIME观察下读取原桶的receipt、ready、lease和GC四类到期索引。bucket须属于冻结布局，limit为1至MaxFanoutDueScanItems（4096），分别约束每组；ctx须存活且剩余期限最多30秒。入口先只读复验已有布局marker，缺席或不符分别返回ErrLayoutUnconfirmed、ErrLayoutMismatch，不补建marker；两次读取不构成跨槽事务。

`FanoutDueSnapshot.Description()`返回Qualifier、Namespace、Bucket、RedisNow、RootCount及四组独立切片。RootCount是roots/watch索引的总成员数，既不是到期根列表，也不保证每个根仍在运行。Receipts、Ready、Leases使用`FanoutDueIndex`，每项包含FanoutID、完整非负int64 Seq与DueAt；原成员为`fanoutID:seq`。GC使用`FanoutDueRootIndex`，每项只有FanoutID和DueAt，原成员是纯根身份。候选定位不证明当前根或分片存在。

`layout.ScanFanoutWatchDue(ctx, bucket, limit)`按相同的预算、布局确认和候选上限独立扫描 roots/watch。`FanoutWatchDueSnapshot.Description()`交付原服务端时刻、根索引总数和 `Roots` 的独立副本。协调器可用 `Roots.NextDueAt` 安排下一次检查，并按 `Roots.Entries` 的顺序复验当前根。陈旧索引中的根身份仍可作为定位候选，实际处理需要确认根记录及当前索引分数。

提交采用、普通根进入等待、分片投递和接收均支持其它节点推进看门点。根的 `nextWatchAt` 须不早于原 `committedAt` 且与 roots/watch 分数相同。普通根的等待截止与各分片的执行许可仍沿原提交、派发和租约证据确定。

每组HasNext区分空索引与合法零分数，NextDueAt是该组当前最小score，可能仍已到期；Entries只包含不晚于RedisNow的有界候选，按score与同分成员的Redis字典序排序。重复调用可返回同一未推进候选，没有消费游标。身份必须规范且属于原桶，期限必须是0至MaxPersistentInteger的精确整数。数量超限、结构残缺、错桶、重复、污染或最小score矛盾时整体返回ErrFanoutDueScanRecord，不交部分快照；缺席索引是正常空组。

读取不改变索引、TTL、消息或持久状态，不取得领导权、租约、清理权或执行权，也不自动调用Handler。后续推进必须重新读取并核对当前根、分片及相应动作权威。默认格式化、JSON和结构日志不展开候选。I/O或异常返回ErrFanoutDueScanRead，取消返回ErrLayoutContext；Source额度保留至真实读取、完整解释、defer和最终日志全部退出。只读失败不产生写入Unknown或关闭其它业务准入，故障与恢复使用固定有限日志，不披露索引坐标或原始错误。

## Fanout 根看门观察

从 `ScanFanoutWatchDue` 取得快照和候选后，调用 `profile.WatchFanoutRoot(ctx, snapshot, entry)`。入口采用同一私有布局，复验运行参数和根身份。Redis 在同槽核对当前索引分数与根记录。期间分数或根身份被其它节点改变时返回 `STALE`，宿主可从最新一轮候选继续。根缺席时返回 `NOT_FOUND` 并移除仍与候选一致的孤儿坐标。

进行中根以 `MaxScanIntervalMillis` 推进成对看门点。可观察的终态只重排索引，已对账的终态按保留期限安排。`ADVANCE_REQUIRED` 交付需要沿已有创建、取消或清理凭据处理的根，保留原动作分数。`OK` 和 `ADVANCE_REQUIRED` 均交付普通根定位、桶内状态及服务端时刻，便于宿主选择后续操作。

调用使用最多30秒的存活预算。`ErrFanoutRootWatchUnknown` 表示需要复验根字段和索引后决定如何继续。受管上下文在该状态下先关闭新工作准入，已进入真实调用的责任持续到回执和诊断退出。普通根结果回填和对账各使用独立持久证据。

## Fanout 桶内终态观察

`profile.ReadFanoutTerminal(ctx, fanoutID)`复验运行声明和原根定位，在同一个桶内读取全部原序分片的终态。根状态、五类结果计数、分片身份、实际完成时刻和 GC 期限须相互一致，每个分片的租约、回执和 Ready 索引均须退出。读取范围由原分片总数和冻结运行参数共同约束。

根缺席或未终态时返回空结果。`ErrFanoutTerminalCoordination`提示已有独立控制流程应先处理。`FanoutTerminalRecord.Description()`可显式取得普通根定位、已核对的终态、取消及错误归因、计数和保留期限。观察只读取控制字段，普通根回填与桶内对账仍需分别复验并执行。

## Fanout 普通根终态回填

`profile.FinishFanoutRoot(ctx, terminal)`先重新核验同一桶内终态，再在原普通调度槽回填根结果。桶成功映射普通成功，桶失败和部分失败映射普通失败。取消按原归因收口，`WAIT_TIMEOUT`形成普通失败，`JOB_DELETED`保留删除结果码。

由当前 Run 持有且 fencing 一致的串行槽在普通根终态持久后才释放。入口最多检查100条原队首，按删除围栏结束已删除的任务，并把首个可交接任务放进可见索引。超出本批的余量交给已有 reaping 流程。

重复调用可只读采用完整的原结果，保留原保留期限、完成事件和队首交接。`ErrFanoutRootFinishUnknown`表示需要核对原普通槽，部分写入保持原意图，受管上下文关闭新工作准入。普通根完成后的桶内对账由独立流程执行。

## Fanout 根对账

拿到 `FinishFanoutRoot` 的完整回执后，调用 `profile.MarkFanoutRootReconciled(ctx, finished)`。入口只读核对原普通槽的完成与交接结果，并在原桶同槽重验终态分片和原 GC 截止。随后写入 `reconciledAt`，将根看门索引指向原 `expireAt`。迟于原保留期的成功对账可立即进入到期回收。

已完成的对账可只读采用，交付原对账时间。`ErrFanoutRootReconcileUnknown`表示需要核对原桶意图、索引和对账标记。入口保留半写证据，回收仍由独立动作复验。

## Fanout 到期回收批次

`profile.ReadFanoutCleanupBatch(ctx, root)`从同一布局的 `ReadFanoutRoot` 投影取得当前清理批次。根必须已对账、超过原保留期限，且根索引和 GC 分数一致。`FanoutCleanupBatchSize`约束本次读出的原序分片，其游标、执行身份、终态及 inbox 定位须可核实。若游标已推进，重新读取原根后选取下一批。

`FanoutCleanupBatch.Description()`可显式取得独立的成员坐标副本。用 `profile.CleanupFanoutBatch(ctx, batch)` 执行当前批，入口在同一个桶内复验原游标、分片终态及消息正文。清理只移除本批分片及其回执、Ready 和租约索引成员。Stream 的其它消息及其它消费组的原消息和待确认项保持可用。最后一批结束后移除本 Fanout 桶根与对应的 GC 和看门索引成员。

成功时 `OK` 交付下一游标，`COMPLETED` 表示此根回收结束。`ErrFanoutCleanupStale` 后需要重新观察原根。`ErrFanoutCleanupUnknown` 表示本批需要核对持久结果。部分写入保留 `CLEANING` 和原批次意图并返回 `ErrFanoutCleanupUnsettled`，防止半成清理被重放为新批次。

## Fanout 到期租约观察

从同一布局的 `ScanFanoutDue` 快照选择 `Leases` 成员，再调用 `profile.ReadFanoutRecoveryLease(ctx, due, entry)`。入口在原桶用 Redis 时间核对租约 HASH 和索引分数，同时验证运行中分片、根的当前状态、稳定分片身份和当前 fencing。已续租、退出运行或缺席的候选返回 `ErrFanoutRecoveryLeaseStale`。租约或 fencing 冲突返回 `ErrFanoutRecoveryLeaseRecord`。

`FanoutRecoveryLease.Description()`交付原租约时刻、任务与 Worker 合同。业务载荷、旧 owner 和 token 不会进入公开结果。读取保持原执行状态与索引，任何后续恢复还需复验当前租约。

`profile.RecoverFanoutShard(ctx, lease, definition)`在原桶复验同一次租约后撤销旧执行权。正常恢复使用匹配原合同的 `FANOUT_ONLY` 定义。取消中的根可省略定义，只将到期分片收敛为 `CANCELLED`。

还有尝试次数时，`REASSIGN_ON_FAILURE` 转 `AWAITING_CAPABILITY` 并唤醒原根。其它策略转 `RECEIVED`，在原 Ready 索引安排退避后唤醒。耗尽次数的分片进入 `DEAD`。最后一片完成时，回执可交付桶终态和保留期限。已有独立保护意图的取消根继续由原取消流程发布桶终态，普通根回填由独立入口执行。`ErrFanoutRecoveryUnknown` 表示需要核对持久结果，`ErrFanoutRecoveryUnsettled` 表示同一分片还保留部分迁移的意图。

容量改派的当前分配退回 `RECEIVED` 后可沿同一目标重试。接续核对已退出的 owner 和租约、原 fence、当前接收与开始时刻及 Ready 截止。持久记录允许完整的 `RETRY`，也允许 `LEASE_EXPIRED` 携带更早的 `RETRY` 历史或缺席业务结果。重新领取才推进 fence 并重新建立租约。

故障改派策略下，正代次分片到期进入 `AWAITING_CAPABILITY` 时保留该代次的收件和已撤销的 fence。其兄弟可继续投递和完成。复验要求原 owner 及三个活动索引均已退出，后继分配仍从原能力快照和当前桶取得新权威。

到期处理只更新 watch 索引时，可在继续投递或改派前调用 `profile.AdoptFanoutLeaseExpiryWatch(ctx, root, shard)`。同槽复验原收件、退权 fence、活动索引及实际到期后的 watch 分数，随后只同步根上的 `nextWatchAt`。已同步时返回同一时刻。

其它分片的投递和完成可采用已撤权分片的 `LEASE_EXPIRED` 重试记录。该记录须有原执行尝试、原 fencing、接收历史和匹配的 Ready 分数，且原租约和回执索引已经退出。

待重试分片可继续 Ready 唤醒、容量等待和重新领取。重新领取复验原 inbox 消息，并在新执行权成立时清除 `LEASE_EXPIRED`，保留原业务重试结果及已确认的执行历史。

原领取已删除 inbox 条目时，完整的 `LEASE_EXPIRED` 记录可沿原投递、接收历史和现存消费组继续唤醒与重新领取。此路径使用既有消息标识和原分片身份，缺席的条目不重建。首次接收和领取仍须核验消息正文。

## Fanout 能力等待轮询

`profile.ScanFanoutCapabilityBatch(ctx, root)`从原根的 `capabilityCursor` 开始环形扫描，最多检查冻结的 `FanoutDeliveryBatchSize` 个原序分片。只交付处于 `AWAITING_CAPABILITY` 且无执行租约的成员，以及本批覆盖范围和下一游标。`FanoutCapabilityBatch.Description()`可读取独立候选副本。

处理候选后，调用 `profile.AdvanceFanoutCapabilityCursor(ctx, batch)`。只有原根仍活跃且当前游标等于本批观察，才推进同一个根的游标。候选的改派与投递由各自入口复验。收到 `ErrFanoutCapabilityStale` 或 `ErrFanoutCapabilityUnknown` 后，通过当前原根重新读取持久位置。

`profile.NewFanoutReassignmentRequest(batch, seq, compatible)`从同一 Worker 合同的兼容快照为等待分片冻结一次失败改派。还有换节点配额时优先选择不同的兼容节点；原节点须有新启动身份或递增心跳才可重新采用。请求保留原分片、旧代次和原 inbox 定位。返回的下一代次与目标是待复验计划，构造时不写入 assignment 或投递消息。

`profile.VerifyFanoutReassignmentTarget(ctx, request)` 在 registry 槽重新确认冻结目标仍是唯一的当前活跃兼容进程。核对原启动身份、心跳下限、Worker 登记、账面存活窗口和实际键保留期限。成功返回当前成员、`RedisNow`、心跳时刻及排他的 `ValidUntil`。目标进入排干、被新启动替换或有效期不足时，按当前登记拒绝。该读取没有 assignment 写入，其有效期仅用于本次观测。

原分片已改派时，首次投递账仍保留原消息定位。同批其它分片可以继续首次投递和完成。原片等待接收时核对当前消息与接收期限，完成接收后核对本代次接收者和 Ready。Ready 唤醒可以沿已接收历史向后推进可见时刻，领取仍须等待新时刻到期。业务重试退回 Ready 时保留本代次已退出的 token 与完整 RETRY 结果，兄弟操作可以继续且不占用这次重试。开始运行后核对该片的 owner、fence 和当前租约，已执行终态按当前 fence、结果和活动索引退出逐类计入原根。最后一片完成时以全批实际结果确定根终态。

已经改派并接收的分片可以保留本代次的容量等待。等待起点、接收历史、当前 Ready 与已退出的执行权威必须一致。兄弟分片仍可继续，取得当前执行权时结束容量等待；原生运行时已移除容量等待记录的活跃执行按实际开始时刻、当前 fence 和租约接续。

容量改派后的待投递、待接收和已接收分片可保留本轮路由次数及封锁时刻。累计路由量不能超过实际分配代次，本轮次数受累计量约束，封锁时刻必须随本轮次数及当前 Redis 时刻成立。成功领取会清除本轮次数、封锁时刻和容量等待起点，并保留累计路由量与原物理分片身份。

`profile.ReassignFanoutShard(ctx, request)` 再次读取当前登记，然后在分片所在桶内核对原根与旧代次。成功时先撤销旧收件与截止索引，再发布同一物理分片的新 `AWAITING_RECEIPT` 代次。只有通过正文核对的旧消息可确认，自有组与其它组共享的正文保留。登记与分片位于不同槽时，写入受本次登记有效期和时钟漂移预算约束。返回 `ErrFanoutReassignmentUnknown` 时，从原分片重新观察持久代次。新代次的收件投递由独立操作推进。

容量耗尽后，`REASSIGN_ON_FAILURE` 和 `BEST_EFFORT` 可用 `profile.NewFanoutCapacityReassignmentRequest(root, ready, compatible)` 从兼容快照选择不同稳定节点。原目标仍须具有同一当前启动身份。`ReassignFanoutShard` 提交前在同一份登记观察中复验两端，取两端权威的最早有效截止，随后在原桶复验代次、容量和精确 Ready。成功仅增加分配代次、当前容量路由次数与累计迁移量，故障分配次数保持。容量路由最多连续执行 `FanoutMaxAssignments - 1` 次，经过 `FanoutCapacityWaitMillis × FanoutMaxAssignments` 静默后可再次路由。额度耗尽返回 `ErrFanoutReassignmentCapacityExhausted`，监视器可沿 `ReopenCapacity` 保留当前目标并重开等待。

原稳定节点退出兼容快照时，监视器可用`NewFanoutCapacityTargetLostRequest`形成独立故障裁决。存在替代时，同一次登记观察确认原节点仍缺席，并复验新目标的有效期。达到故障分配上限后，已有容量证据的分片可使用一次持久出口，原故障计数保持。没有替代或出口已用完时，提交会撤销旧收件和截止责任并返回`AwaitingCapability`，当前物理代次和故障计数保持。没有替代的裁决在提交前重新核验完整空快照。故障裁决重置当前容量窗口，保留累计迁移量及已使用的出口。

已撤销旧目标的`AWAITING_CAPABILITY`分片可保留原分配代次、历史接收重发和唤醒次数。旧消息、收件截止、Ready、租约和本轮容量路由均须退出。兄弟分片的投递和完成会将它保留为未结算的责任。后续能力扫描仍可为同一物理片选择新的兼容目标。

监视器确认普通`WAKEUP_EXHAUSTED`代表当前分片启动失败后，可用`NewFanoutReadyFailureRequest`与`ReassignFanoutShard`按故障改派策略收敛。持久提交要求同一已到期 Ready 观察、原目标和当前消息，存在容量证据时须走容量处置。仍有故障配额和不同兼容节点时增加一次分配，缺少候选或配额用尽时进入能力等待。已有容量迁移量和容量失联出口保持原值。

对于 `BEST_EFFORT`，监视器可将初始分配或容量改派分配的普通启动超时交给 `profile.SkipFanoutReady(ctx, request)`。同槽裁决要求当前 Ready 已耗尽、无容量证据、无当前执行权。上一分配保留的执行起点以当前接收时刻为上限，当前分配已退租的尝试须匹配同一 fence。结果为 `SKIPPED`，摘要为 `START_TIMEOUT`，继续沿同一物理批次聚合。

重读当前根和分片后，调用 `profile.DeliverReassignedFanoutShard(ctx, root, shard)`。同桶脚本为当前目标写入 inbox 消息和回执期限，完成后发送通知。已有消息可凭实际正文和回执索引只读采用。首次投递游标与原批次投递账保持原定位。发布结局不明时按当前持久记录核对，部分发布状态会阻止再次发送。

`BEST_EFFORT` 的容量改派可沿同一入口继续投递、接收、唤醒和执行。每次核对当前分配时，原物理代次必须与累计容量迁移量一致，故障分配次数保持为一。存在普通故障迁移、失联出口或能力等待证据时拒绝将其作为当前容量分配接续。

## 租约与创建等待的到期索引

`layout.ScanLeasesDue(ctx, shard, limit)`扫描原leases索引，`layout.ScanWaitingDue(ctx, shard, limit)`扫描原waiting索引。两种入口封闭选择原Keyspace的分片索引，不接受自由Redis key；limit须在1至MaxRunDueScanItems（4096）之间，不静默截断配置。ctx须存活且剩余期限最多30秒，来源额度持续覆盖布局核对、实际只读脚本、完整解释及最终日志。

读取先通过有界只读Lua核对既有基础布局marker；缺席返回ErrLayoutUnconfirmed，类型、指纹或长度不符返回ErrLayoutMismatch，不补建或替换marker。marker核对与索引读取是分别执行的操作，不构成跨槽事务。索引读取按同次Redis TIME选择score不晚于当前时刻的候选，并返回当前最小score；命名空间暂停不遮蔽已经到期的恢复坐标。

候选身份须为32位小写hex，score和服务端时刻须处于共同精确整数范围。结果按score及同分RunID字节序严格有序，重复、数量超额、残缺、未来候选或与最小score矛盾的回复整体拒绝。缺席索引是正常空快照，非ZSET、损坏成员及非法分数返回ErrRunDueScanRecord。读取不移除已到期成员，不清理孤儿Run，也不读取业务载荷或任意Run HASH。

`RunDueSnapshot.Description()`显式交付Qualifier、Namespace、Shard、Index、RedisNow、HasNext、NextDueAt及Entries的独立副本；每个Entry包含RunID和DueAt。Index区分RunDueLeases及RunDueWaiting。HasNext区分确实没有剩余坐标与合法零分数，NextDueAt是当前索引最小分数，可能仍为到期成员。重复调用会再次观察尚未迁移的同一项，不提供消费游标。默认格式化、结构日志及JSON保持不透明。

## 普通到期租约恢复扫描

`profile.NewRunRecoveryScanner(declarations)`冻结1至MaxRunRecoveryScannerDeclarations（256）个原普通任务声明，必须属于同一私有Keyspace及完整RuntimeConfig，同名、Fanout能力或FanoutOnly声明拒绝。构造不访问Redis、不登记节点或启动后台任务。恢复无需旧owner、token或本地节点登记，声明只选择冻结恢复策略；它不授予业务执行权。

来源和布局由宿主显式准备后，调用`scanner.ScanOnce(ctx, shard, limit)`。整轮使用同一存活且最多30秒的预算，limit为1至MaxRunDueScanItems（4096）。同一scanner只允许一个真实轮次，先ScanLeasesDue，再按原序ReadRun；记录不存在、非RUNNING、带FanoutID或没有本地声明时只计Ignored，保留原索引，不猜测清理或跨槽处置。

每个本地普通运行中候选通过原NewRunRecoverRequest和RecoverRun提交一次，恢复脚本重新核对来源、协议、定义修订与摘要、双份租约、fencing及串行槽。初始到期观察不会替代提交时的当前证据；完整STALE与NOT_DUE按正常并发结果计数，不能据此重试同一命令。其它完整保护拒绝停止新扫描及后续候选，但不伪造Unknown。

恢复Unknown或异常退出可能已撤销远端旧owner。组件在原恢复最终日志之前关闭准入并保留Unsettled，不自动重发；已经完整确认的前序计数仍可交付，未知候选不计为Recovered。错误可通过errors.Is识别原恢复原因及ErrRunRecoveryScannerUnsettled。读取失败不产生恢复未知账本，未受理恢复的候选也不会被当成已撤权。

`StopAdmission()`永久关闭新轮次与后续候选，不丢弃已受理命令。`Wait(ctx)`要求存活且最多30秒预算，真实读取、恢复与全部日志退出后才解除Active；超时不释放来源额度或轮次责任，idle仍未解决时返回ErrRunRecoveryScannerUnsettled。Snapshot只交付Accepting、Active、Unsettled，不能清账、恢复权威或证明旧Handler退出。

`RunRecoveryScanResult.Description()`返回独立计数与封闭Code计数列表。Candidates来自初始索引，Inspected为完整ReadRun次数，Ignored为范围外候选，Confirmed只包含完整恢复回执，Recovered只统计OK；Stale、NotDue及Rejected分别统计完整并发拒绝和保护拒绝。RedisNow、HasNext及NextDueAt沿初始只读快照，不承诺轮次结束时仍有相同索引内容。结果不保留原Run、owner、token或载荷列表，默认格式化、JSON及结构日志不展开业务材料。

本入口只处理普通leases索引，不处理Fanout创建等待或分片重分配，不启动调度、visible提升、节点心跳、消费和后台恢复循环。普通恢复只改变持久状态；旧Handler的本地窗口与真实退出仍由其原owner监督，新的派发及执行须另经原入口取得资格。

## 普通持久维护循环

`profile.NewMaintenanceLoop(declarations)`冻结1至256个原普通声明，来源、完整RuntimeConfig和任务名约束沿原恢复与调度scanner，同名和Fanout拒绝。它按声明原顺序派生并去重调度分片，不接受外部索引键或Worker路由替换。配置沿RuntimeConfig的完整时间与容量校验，ScanBatchSize最多256，NeedRecomputeMaxRetries最多64。构造不访问Redis、不登记节点或启动后台责任，声明身份不授予执行权或分片领导权。

`loop.Run(ctx)`在每个原分片依次执行ScheduleScanner、PromoteVisible和RunRecoveryScanner。固定一次实际周期同步承担全部阶段，不建立消息队列或并行重叠周期；每个分片周期共享最多30秒总预算，不为阶段重置。主控独立观察父取消、周期截止及子阶段保护，RPC或日志堵塞不能延迟关闭后续准入；已受理的真实调用仍须退出后才能交还Calling与容量。

每个分片保留一个本地等待时刻，原Redis快照提示只选择MinScanIntervalMillis至MaxScanIntervalMillis之间的下一次等待。已有完整工作、明确仍到期或需要重算时使用较短间隔，空闲时使用MaxScanIntervalMillis。提示不是租约或提交权限，所有发布及恢复仍通过原脚本重新核对当前持久事实。

只有完整ErrSourceBusy且全部子owner仍开放、没有未知时，才按原持久事实重新读取下一轮；它不会重发旧命令或旧计划。连续来源压力预算为MaxMaintenanceSourceBusyRounds（3），前两次按MinScanIntervalMillis倍增且不超过MaxScanIntervalMillis等待，第三次关闭并返回ErrMaintenanceSourceBudget。只有三阶段完整成功才归零并记录恢复。其它读取、存储、合同、Unknown或保护失败默认停止。

调度或恢复子owner在低层日志前发布的Stopped、Unsettled会立即反映到本loop的Snapshot；可见提升Unknown也在其最终日志前直接关闭本loop与两个子owner。未知不会自动重发、重新开放或清账。后一阶段失败不抹掉前序完整回执的计数，未知阶段不伪装成已提升或已恢复；迟到的完整已知回执继续作为持久事实交付，取消和周期超时不把它改写成未执行。

同一profile同时只有一个活动维护loop，唯一占用持续到所有周期与最终loop日志退出。失败竞争者的StopAdmission只停止自己的私有子owner。Loop单生命期，结束后不能重新Run；未Run时Wait观察当前idle，不是未来启动屏障。

`StopAdmission()`先关闭本loop、调度scanner和恢复scanner的后续准入，正常停止保留当前已受理阶段，结束后不进入下一阶段。父ctx取消、周期截止或异常先关门再协作取消；排干期间仍观察父取消。`Wait(ctx)`可以使用无deadline的预算，等待真实I/O和全部日志，超时不释放Calling、Active或profile唯一占用；idle仍未决时返回ErrMaintenanceLoopUnsettled。执行失败由Run返回，Wait成功只确认排干且没有未决发布事实。

`Snapshot()`交付Started、Active、Stopped、Unsettled、Calling、Shards、SourceBusyRounds及饱和计数Attempts、Cycles、Created、Adopted、Promoted、Recovered。Attempts包含真实受理周期及已知来源压力，Cycles只包含三阶段均完整完成的轮次；其余计数沿各阶段完整回执，不能解释为Handler成功、旧业务退出或未知清账。默认格式化、JSON和结构日志不展开声明、Run、token或载荷。

维护循环可以独立于执行节点运行，不自动注册、启动HeartbeatLoop或DispatchLoop，不推进Fanout、删除回收标记、tombstone或注册表GC，也不关闭借用来源。宿主可使用OrdinaryNode装配普通节点，或显式组合各owner；节点停机时先停止维护及消费新准入，保持心跳直到在跑业务和续租真实退出，随后停止心跳并显式注销。持久未知核对仍由宿主承担。

## 普通节点受管装配

`profile.NewOrdinaryNode(bindings, workers)`冻结1至256项原普通声明和非nil同步Handler，全部声明须使用同一私有Keyspace、完整RuntimeConfig和执行器身份，任务名及Worker名唯一。Fanout声明拒绝，维护的NeedRecomputeMaxRetries最多64；workers为1至min(MaxDispatchLoopWorkers, ExecutorCapacity)，不扩大HandlerCapacity。构造纯内存，内部拥有独立Catalog、Registry、HeartbeatLoop、DispatchLoop与MaintenanceLoop，不暴露可被外部替换的子owner。

`OrdinaryNode` 和 `RuntimeNode` 的受管普通维护对明确的调度索引、可见计划传输、租约索引及 Run 读取故障按分片退避。60 秒窗口允许五次重读，从 100 毫秒起指数等待，单次最多 5 秒。完整轮次重置连续退避，窗口内失败继续计数，其余分片仍按各自时刻推进。预算用尽返回原失败，发布结果未知时立即关闭准入并保留原责任。

两个节点的普通消费者在接管 PEL 或读取新消息前，只读核对已建立的布局和运行合同。读失败按 Worker Stream 使用同样的退避预算，其它 Stream 继续轮询。完整读取重置当前 Stream 的连续退避。静态布局拒绝关闭节点准入，读预算用尽时交付 `ErrDispatchRead`。已发送消费命令却未取得结果时，节点保留 `ErrDispatchUnknown` 和原 PEL 责任。

宿主先准备Layout、RuntimeProfile、显式执行器身份、共享任务定义和所需能力探测，再构造节点。节点不创建、升级或删除共享定义，不生成新StartupID、不隐式执行ProbeCapabilities。不同进程须由宿主提供独立启动身份；同一个profile句柄最多一个活动OrdinaryNode，独立MaintenanceLoop也不能与该节点重叠运行，节点自己的维护循环属于同一装配。

`node.Run(ctx)`运行一次生命期。启动日志、全部原声明的ACTIVE登记、首次心跳完整确认及生效日志共用最多30秒启动预算；每次RPC返回后重新检查不可逆停止与原单调窗口。全部登记及首次心跳确认前不会启动维护或消费。启动预算及节点窗口由不执行I/O的主控独立监督，登记或日志堵塞不能延后保护；迟到成功只保留持久事实，不能重新开放停止节点。Run本身可以使用无deadline的生命期。

节点把消费、内部执行器、维护及其私有scanner连接到同一不可逆准入。未知领取、续租、完成、延后、读取或维护发布在相应底层诊断前关闭整个节点的新工作入口；实际业务链的未知任务写入另保留节点未决标记。已受理的调用仍按原owner合同完成或收口，不绕过PEL、原容量、checkpoint、租约和fencing。Source额度由所有实际命令共享，包含低层日志；容量须覆盖心跳、维护及所选并发消费，来源压力不提供无界重试保证。

`node.StopAdmission()` 先永久关闭共同准入。正常停止继续运行已受理的合法 Handler 与续租，并发布 DRAINING 意图和真实在途数。启动、维护及消费全部实际退出，排干心跳取得回执后，节点才执行一次独立最多 30 秒的全量注销。父 ctx 取消在关门后才传给实际业务，忽略取消的业务继续由原节点等待真实退出。客户端由宿主管理。

`node.Wait(ctx)`等待本节点与最终日志真实idle，取消只终止本次等待，不能归还profile占用、跳过注销或清除未决。尚未Run时Wait只观察当前idle，不构成未来启动屏障。Run保留启动或子owner的固定失败，即使后续元数据完整清理也不会把失败改成成功；Wait成功只证明真实排干且没有未决责任。

元数据登记或心跳未知与任务未知分别处理。完整注销OK或NOT_FOUND能证明本节点固定坐标已撤销，保留共享定义、Worker绑定与合同。注销未知或拒绝后保留CleanupPending，真实idle后宿主可以用`node.CleanupMetadata(ctx)`显式补充一次最多30秒的原身份注销；活动节点、其它节点占用或并行清理时拒绝，不自动重发。任务未知在完整注销后仍保留Unsettled，Wait和CleanupMetadata仍返回ErrOrdinaryNodeUnsettled，宿主须继续按持久事实核对，不能用元数据清理清账。

`node.Snapshot()`交付独立标量：Started、Active、Ready、Stopped、Starting、Cleaning、Calling、Workers、Inflight、Registered、CleanupPending、Unregistered和Unsettled。Workers是固定消费worker数，Inflight包含读取至最终日志的真实消费责任；Registered是当前已确认声明数，不是历史累计。CleanupPending表示曾进入登记流程且尚无完整注销确认，正常活动期间也可以为真。Ready动态合取完整启动、原窗口与完整ACTIVE确认，心跳pending期间可能为假，快照不提供持续授权。Calling和Active保留到实际责任及最终日志退出；默认格式化、JSON和结构日志不展开身份、函数、声明或消息。

OrdinaryNode只装配普通任务，不提供Fanout订阅、跨槽根协调、分片领导权、完成或注册表GC、共享定义生命周期和未知任务自动核对。独立低层入口仍可由宿主自行组合；不得同时修改节点的共享定义合同或用相同身份建立竞争运行实例。

快照只证明读取时刻的索引事实。宿主仍须按原分片读取Run、选择原兼容声明并调用相应状态迁移入口。普通RecoverRun必须再次复验当前HASH租约、leases、owner、fence、定义及服务端时间；快照之后已有续租不能被旧候选撤销。waiting属于创建等待路径，不能按普通Run租约恢复处理，也不证明Fanout根或分片已经失权。

I/O或异常返回ErrRunDueScanRead，不交付部分快照，不自动重发。取消或等待超时不代表底层读取与日志已退出，真实责任继续占用来源容量。两种索引各使用固定有限故障及恢复事件域，不记录Run、索引key、候选时刻或原始错误正文。本入口不取得扫描领导权、不创建恢复循环、不执行Handler、不推进assignment或自动关闭借用客户端。

## 普通Run可见提升

`profile.PromoteVisible(ctx, shard)`显式处理一个原调度分片的到期visible候选，不取得Handler执行权。ctx须存活且剩余期限最多30秒，来源额度覆盖只读计划、派生身份校验、一次原子提交、回复解释及最终日志。每次最多处理冻结的ScanBatchSize项；本入口要求该配置不超过MaxVisiblePromotionCandidates（256），超过时明确拒绝，不静默改写共享运行参数。

计划脚本只读取有界控制字段，不读取业务载荷。本地核对规范Run、任务、Worker、来源、协议及普通状态，并按原任务分片算法和完整Worker摘要复验写入目标；损坏、跨分片或Fanout材料使整批拒绝。计划不构成跨步骤快照，提交脚本重新比对原ZSET score、Run类型及完整控制快照。期间Run被领取、截止点更新或索引移除时跳过该项，不能覆盖新owner或新截止点。

只有QUEUED或RETRY_WAIT且HASH.nextVisibleAt与原索引分数相等的Run可以重建消息。其它普通状态及确实缺席的Run只移除仍匹配的陈旧可见坐标。当前定义须属于同一任务及来源，修订不得早于Run；当前删除fence覆盖的旧Run进入CANCELLED，写入JOB_DELETED完成事件并设置RunRetentionMillis。删除裁决先于暂停，删除重建不能让旧Run恢复派发。

当前任务或命名空间未ENABLED时，只将HASH与ZSET截止点共同推迟MaxScanIntervalMillis，不创建消息。允许派发时，Run转QUEUED，连续dispatchAttempts增加并饱和于MaxDispatchAttempts加一；未超过阈值使用VisibilityTimeoutMillis，超过后使用MaxScanIntervalMillis并保留NO_CAPABLE_EXECUTOR诊断。长退避仍创建消息，兼容执行器恢复后可以重新取得执行权。

派发信封保留原Run的jobName、workerName、protocolVersion、definitionRevision及schedulerQualifier，写入其原Worker Stream；新定义改变Worker或schema不会改变旧Run路由。Dispatch与Completion沿共同合同使用近似MAXLEN 100000。所有候选可能触及的目标类型及控制门禁在第一项写入前检查；存储类型、身份、数值、限额或时钟不成立时返回ErrVisiblePromotionRejected。

`VisiblePromotionResult.Description()`显式交付Promoted、Skipped、HasNext、NextVisibleAt和RedisNow的独立值副本。Promoted只确认本次新建Dispatch消息，Skipped包含计划变化、陈旧清理、暂停及删除；HasNext为假时没有剩余可见坐标，为真时NextVisibleAt是提交结束时的最早分数。默认格式化、结构日志及JSON保持不透明。

只读计划失败返回ErrVisiblePromotionRead且不进入发布。提交命令发送后遇到I/O、异常、部分写入或不完整回复，返回ErrVisiblePromotionUnknown；可能已经发布部分或全部事实，不隐式重发或补偿。调用取消和等待超时不证明Redis及日志已经退出。保护、未知及恢复采用有限事件域，不记录任务、Run、Worker摘要、原始key、载荷或任意错误正文。

本入口不创建定时扫描、节点心跳、消费或租约恢复循环，不投递额外唤醒，也不推进Fanout。宿主显式安排下一次提升，并将派发消费及过期Run恢复接入相应原入口。

## Fanout根准备请求

`profile.NewFanoutRootPrepareRequest(rootDeclaration, runID, rootAttempt, attemptToken, snapshot)`把普通根声明和原非空Fanout能力快照冻结为不可变准备材料。根声明与快照须来自同一私有Keyspace及完整RuntimeConfig，相同文本前缀或持久指纹不能替代这些约束；根必须为普通任务，目标必须来自FanoutOnly声明及已选择的允许编码。

runID使用规范32位小写hex，rootAttempt为1至2147483647，attemptToken为共同正精确整数。批次FanoutID从runID和完整attempt派生，不提供可独立更换的批次参数。分片总数严格等于快照成员数，必须非空且不超过FanoutMaxMembers与1024，不通过截短成员改变既有快照。FanoutMaxAssignments限制重新分配次数，不是成员数量上限。

`request.Description()`交付独立标量及数组：普通根来源、调度分片、任务与Worker、执行器、attempt及token、FanoutID、SnapshotID、目标Worker/contract/schema/codec、分片总数与创建超时。四键为普通根Run、leases、waiting和根定义，七个基础参数为runID、owner、attemptToken、FanoutID、SnapshotID、shardTotal、createTimeoutMillis；它们位于普通根原调度slot，尚未指向Fanout桶。输入wrapper与返回副本的修改不能改写原声明或快照，默认格式化、JSON和结构日志保持不透明。

本构造仅准备内存意图，不访问Redis、不确认布局、不建立或提交Fanout批次，也不撤销普通checkpoint、续租或完成权威。历史快照不是当前目标存活或执行资格的证明，构造成功也不证明根Run存在、owner/token有效或根attempt仍持有租约。持久准备及本地移交使用下面的显式入口，不能把材料冻结当成Fanout已经受理。

## Fanout普通根持久准备与本地移交

`profile.PrepareFanoutRoot(ctx, request)`先确认原布局与完整运行参数，再以来源额度执行一次普通根同槽准备。ctx须存活且剩余期限最多30秒。四键七个基础参数之外附加串行running槽、永久fences及可信普通合同；完整准备意图还绑定目标Worker、contract、schema、codec和原快照JSON字节，以fanoutIntentDigest保存在根Run中。

首写前核对全部固定类型、有界控制字段、原普通合同、来源、owner/token、正int32 attempt、未回退的定义及fence、删除与取消门禁、串行排他槽、HASH和leases一致且仍有效的租约。只有RUNNING可首次准备；HASH有限TTL须严格覆盖创建预算，无自动到期的活动根继续由状态机收口。服务端TIME与新截止须处于共同精确整数范围，不延长原记录TTL。

PREPARED先将普通根写为FANOUT_CREATING并保存批次、快照、数量、attempt、截止及完整意图摘要，再撤普通leases并加入原waiting；owner、token、旧lease历史和串行槽保留。ADOPTED要求完整冻结意图与持久材料完全相同、普通租约索引已撤且waiting等于原截止；不补旧记录缺少的摘要、不更换目标、不刷新创建截止。原截止已到期的ADOPTED只交付历史事实，不授予新的创建窗口。

`result.Description()`交付Code、RedisNow、CreateDeadlineAt。PREPARED交付同一次服务端时刻与原预算形成的截止；ADOPTED仅交付原截止，RedisNow为零。STATE_MISMATCH、STALE_OWNER、JOB_DELETED、LEASE_EXPIRED、IDENTITY_MISMATCH、INTENT_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT、FENCING_REGRESSION、CANCELLED、RETENTION_LIMIT以完整单项回执及ErrFanoutRootPrepareRejected交付，不虚构时刻。异常、畸形响应及协议未知整体返回ErrFanoutRootPrepareUnknown，不交付部分回执或自动重发。

Lua运行时错误不回滚，可能已经发布FANOUT_CREATING但索引尚未切换。随后重复同意图不能自动补偿部分索引；宿主仍须核对原未知责任。来源额度保留到真实I/O、解释与最终日志结束。低层profile入口只负责持久准备，宿主自行连接本地业务与完成门禁。

`attempt.PrepareFanoutRoot(ctx, snapshot)`与`execution.PrepareFanoutRoot(ctx, snapshot)`沿原owner真实取得的attempt和token派生请求。准备预约先暂停新的普通续租、读取与业务checkpoint，并等待旧调用及日志真实退出，等待、发送共同消耗原单调窗口。准备期间Checkpoint和Renew返回ErrRunAttemptPreparing；预算到期不丢弃旧调用责任。非法材料、确认或确定未发送的容量拒绝不移交权威；确定拒绝仍沿原普通完成门禁收口。

完整PREPARED、ADOPTED及已发送Unknown在低层日志前不可逆移交普通完成权威，此后Checkpoint、Renew及再次准备返回ErrRunAttemptTransferred，不能通过迟到ACK、复制句柄或重新提供快照复活。Status增加PreparingFanout、TransferredToFanout和FanoutOutcomeUnknown，InFlight包含准备预约、真实命令及日志；Wait覆盖已受理的准备责任。业务仍须在外部副作用中使用fencing和幂等。

受管Execution还绑定原业务取消与节点窗口。已移交会撤回业务意图；此原因不被CancellationRequested误记为业务取消。回调及defer、已受理的派生准备调用、自动续租和日志全部真实退出后，HandlerExecutionResult以TransferredToFanout及FanoutPrepare交付事实，Outcome与Finish为空，业务返回RETRY或异常也不能提交普通完成覆盖根等待。已知准备表示完成权威交给持久创建流程；Unknown立即关闭新准入并保留唯一待核对身份，元数据注销不能清任务未决。回调返回后保存的Execution不能再受理控制调用。

本持久准备入口尚不建立Fanout桶、执行Begin/AddShards/Commit、投递分片、聚合或协调跨槽完成。准备成功不表示分片已受理或完整Fanout已提交；宿主必须继续原创建流程并遵守原截止，不能将普通根移交当成业务成功。

## Fanout桶创建请求

`profile.NewFanoutBeginRequest(prepared, failurePolicy)`仅从PREPARED或ADOPTED完整准备回执派生。回执须携带同一私有Keyspace及完整RuntimeConfig下原冻结准备请求；相同公开描述、另一来源的成功回执、JSON恢复的空句柄、确定拒绝或Unknown均不能成为创建依据。构造不访问Redis、不确认布局，不证明普通根当前状态、目标存活或已存在的桶记录仍与历史确认一致。

根Run、正int32 attempt、稳定FanoutID、原SnapshotID、目标Worker/contract/schema/codec与成员数量全部沿原准备意图；不提供独立替换参数。snapshotPayload为原快照JSON字节的标准Base64，不通过重新序列化描述改变顺序或字节。根通知期限和重试次数来自原普通根定义，failurePolicy须显式传入REASSIGN_ON_FAILURE、STRICT_SNAPSHOT或BEST_EFFORT，不从根定义的同名缺省推断本批次的选择。

`request.Description()`交付独立标量与数组：两键为稳定桶中的Fanout根HASH及roots/watch ZSET；十七参数依次为FanoutID、RootRunID、RootAttempt、SnapshotID、snapshotPayload、WorkerName、ContractRevision、SchemaID、codec、ShardTotal、receiptTimeoutMillis、receiptMaxRetries、failurePolicy、createTimeoutMillis、RootJobName、RootScheduleShard、Qualifier。通知期限使用正精确整数，重试次数允许零；目标数量与原完整快照一致。默认格式化、JSON及结构日志保持不透明，输入wrapper与返回副本不能改写原请求。

PreparedDeadlineAt单独保留普通根已确认的原创建截止；构造允许保存已经到期的历史确认，但不能据此取得新窗口或延长截止。创建命令仍须在发送时独立复验原意图与有效截止、桶状态、类型和索引。本入口仅冻结材料，尚不执行跨槽Begin、通知、AddShards、Commit、投递或恢复，也不清除此前任何Unknown责任。

## Fanout桶持久创建

`profile.BeginFanout(ctx, request)`只接受原私有来源及完整运行参数的FanoutBeginRequest。ctx须存活且剩余期限最多30秒，确认、证明、发送与全部日志共同消耗本次预算。入口在借用I/O前保存原请求与profile，不能通过改写公开wrapper替换根证明、目标桶或原快照。Source额度保留到所有真实命令、解释、defer与最终日志退出，取消或等待超时不能提前归还。

首先在普通根原调度槽执行六键只读证明：要求根仍FANOUT_CREATING，原身份、来源、普通合同、owner/token、正int32 attempt、完整准备摘要、定义及永久fence、删除和取消门禁均成立，串行槽仍属原根。普通leases已经撤销，waiting须恰为原创建截止；HASH有限TTL须覆盖剩余窗口，无自动到期的活动根继续由状态机收口。原准备截止必须与请求保存值完全一致且严格晚于本次服务端TIME。查询不重放prepare、不补摘要或索引，也不恢复普通执行或完成权威。

证明回执从其调用前单调起点扣除完整等待、RenewRTTAllowanceMillis及ClockDriftAllowanceMillis，剩余预算与原ctx取早者。原普通根与桶不处同槽，两次调用不是跨槽事务；桶脚本再次核对本地服务端TIME与原截止，不能以延后Begin重新取得整段createTimeoutMillis。后续分片写入、提交及根收敛仍须独立复验对应阶段的权威，桶创建本身不授予分片执行许可。

桶命令使用原两键十七参数，内部再绑定完整beginIntentDigest、原普通根截止及rootPrepareIntentDigest。创建摘要覆盖原全部参数、截止、准备摘要、namespace及布局和运行指纹；同SnapshotID也不能替换失败策略、目标合同、原快照字节或根关联。全部固定类型、时刻、截止及旧watch成员先于首写检查；根HASH缺席但watch仍含本身份时拒绝重建。

首次OK保存完整冻结合同、两份摘要与CREATING状态，createdAt采用本次时刻，createDeadlineAt及nextWatchAt均为普通根原截止，再发布同值watch分数；createdShardCount、deliveryCursor和五类结果计数初始为零。普通根记录、等待索引和串行槽保持原值。新桶没有自动TTL，后续状态迁移与宿主持久收敛负责其生命周期。

ADOPTED只确认仍处CREATING、完整合同与摘要逐值一致、创建时刻和进度规范、原截止及watch完整一致的既有根；合法部分创建进度不被清零，有限TTL须覆盖剩余原窗口。缺失历史摘要不自动补写，错位或缺失watch不自动补偿，已经进入后续阶段的桶不能经此入口重新开放。采用不刷新createdAt、deadline或TTL，不表示此前Unknown已经清账。

`result.Description()`交付Code、RedisNow、CreateDeadlineAt和可选RootRefusalCode。OK及ADOPTED只接受完整三字段回执，交付本次正精确服务端时刻和逐值相同的原截止。CONFLICT、STATE_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、DEADLINE_EXPIRED、INTENT_MISMATCH、LIMIT、RETENTION_LIMIT交付完整单项拒绝及ErrFanoutBeginRejected，时刻为零。普通根证明的确定拒绝以ROOT_REJECTED及封闭RootRefusalCode交付；根截止耗尽单独保留DEADLINE_EXPIRED。RootRefusalCode为零表示没有根拒绝，显式描述的JSON省略此空字段；回执自身默认格式化、结构日志及JSON保持不透明。

根只读证明的传输或协议异常为ErrFanoutBeginVerification，不发送桶命令；原普通根已经移交的持久等待责任仍须保留。取得桶发送许可后，传输、panic、Goexit、形状或因果关系不明整体为ErrFanoutBeginUnknown，无部分成功材料。Lua意外失败不会回滚已经执行的HSET；重复同意图遇部分watch发布仍拒绝，入口不自动重发、删除、补索引或续截止。取消后收到完整桶ACK继续交付已知事实，迟到日志不把它改成未执行。

事件区分固定root、bucket及control阶段，并在有限原因域内记录拒绝、Unknown、容量、抑制数及诊断恢复，不输出根身份、token、快照、合同、摘要、时刻或原始异常。普通节点原工作上下文中的桶Unknown先关闭共同准入并保留任务未决；已知普通根移交和后续元数据注销都不能清除此账本。独立低层调用由宿主保留控制生命周期与未知核对责任，不自动接管Handler、关闭客户端或启动watchdog。

当前入口仅建立或确认创建意图，不执行AddShards、Commit、根完成转换、通知、投递、分片执行、聚合或创建超时恢复。OK不表示完整批次已经提交，宿主必须沿原截止继续各阶段并保留中断后的持久责任。

## Fanout分片写入计划

`profile.NewFanoutAddShardsRequest(begun, payloads)`只从本profile原私有Keyspace及完整RuntimeConfig下OK或ADOPTED桶创建回执派生。回执须携带原私有创建请求，公开描述、空句柄、其它来源的成功、确定拒绝或Unknown不能成为依据。构造不访问Redis、不确认布局或延长原窗口，不证明桶当前仍可写。

payloads必须与原快照成员按位置一一对应，非空且完整等于ShardTotal，不截断、补缺项或重新排序。每片须由NewPayload冻结，SchemaID与所选codec逐值匹配目标合同。单片原始字节不得超过MaxParameterBytes，累计不得超过FanoutMaxTotalParameterBytes；先完整校验再Base64及分批，超量不交付部分计划。JSON原字节不重新序列化，RAW和Protobuf继续保留原二进制语义；空RAW参数允许。

每批最多FanoutDeliveryBatchSize个成员，数量与原SnapshotID、Worker、contract、schema及codec保持一致。originExecutorId沿原普通根执行器身份；targetNodeIdentity、targetStartupId和targetHeartbeatRevision沿原成员顺序，index与seq均为该成员从零开始的全局位置，executionKey由原Keyspace按FanoutID及seq派生。原准备截止始终保留，计划构造不授予新的创建时段。

`plan.Description()`交付来源、桶、根关联、目标合同、origin、总片数、批量配置、BatchCount、PayloadBytes、原截止及PlanDigest。完整摘要同时绑定原创建合同、原快照字节、普通根token、全部分片分配与正文，各批次共享同一摘要；后续批次的参数改变也改变前序批次携带的核对依据。摘要只供冻结意图核对，不能单独形成发布权限。

`plan.Batch(index)`按零起始批次编号交付不可变FanoutAddShardsBatch，越界整体拒绝。`batch.Description()`复制Keys与Arguments切片，修改不改变原材料；默认格式化、结构日志及JSON不展开计划或正文。Keys首项为原Fanout根，其后为本批每片HASH；四个共同头参数为SnapshotID、本批数量、Qualifier及ProtocolVersion。每片十五项依次为index、FanoutID、RootRunID、WorkerName、ContractRevision、SchemaID、codec、ShardTotal、seq、executionKey、targetNodeIdentity、targetStartupId、targetHeartbeatRevision、originExecutorId及标准Base64参数。

本入口只冻结完整计划和有界批次，不调用AddShards、不增加createdShardCount、不创建分片HASH、发布ready或执行Commit，也不执行通知、投递或分片业务。宿主继续持有原已移交根及Unknown责任，实际发布仍须逐阶段复验当前完整意图与原截止；构造成功或取得一个批次不证明前序已经成功。

## Fanout分片批次持久发布

`profile.AddFanoutShards(ctx, batch)`只接纳本profile同私有Keyspace及完整RuntimeConfig的FanoutAddShardsBatch。它每次处理一个固定批次，ctx须存活且剩余期限最多30秒，不自动遍历计划或推进下一批。入口在借用I/O前保存原profile、批次及全部可信参数，修改公开wrapper不能改绑目标或正文。

发布先复用普通根的六键只读创建证明，要求仍FANOUT_CREATING、原完整准备意图及合同、删除取消与fence、串行槽、普通lease已撤、waiting与原截止一致且当前有效。证明失败不发送分片，ErrFanoutAddShardsVerification不代表已有分片Unknown；已移交根的持久等待责任仍须保留。证明前单调起点扣除全部等待、RTT及drift余量，剩余与原ctx取早者；分片脚本再次核对TIME与原截止，不为批次重新提供整段创建期。

同槽命令沿原root及N个分片键追加roots/watch，保留共同四头参数和逐片十五字段，内部追加完整计划、当前批次、Begin及普通根准备摘要、原截止、固定分批规模、字节预算及原创建合同。根完整Begin合同、两份创建摘要、CREATING状态、createdAt、原deadline/watch及全部控制计数须成立；全部分片类型与已有状态在首写前核对，后片错误不能留下本次新增前片。

根以shardPlanDigest、shardPlanBatchSize、shardPlanBatchCount及shardPlanPayloadBytes绑定完整参数计划。首次计划字段同条写入且先于分片；已绑定计划不能换正文、成员、参数预算或分批边界，缺失部分字段不自动补全。固定批次编号采用有界shardBatch记录，createdShardCount须恰等于已有批次证据对应的尺寸之和，残缺或矛盾计数在数据写入前拒绝。

当前批次没有完成证据时，全部本批分片必须缺席；任一已有分片属于未确认发布，不能通过重复调用补计数或标记。本批证据存在时，摘要须匹配且全部分片HASH存在，完整十五字段、snapshot、source/protocol、两份分片计划摘要、AWAITING_RECEIPT状态及初始执行控制字段逐值相同，有限TTL须覆盖原剩余窗口。正文、目标、seq或状态损坏不会被只比index的采用掩盖；采用保持所有字段、TTL与根计数不变。

首次发布在全批核对后保存完整计划、写入本批所有新片，最后以同一条根HSET同时发布createdShardCount及本批证据，避免计数与证据分离。新片为AWAITING_RECEIPT、attempt与assignmentEpoch为零、assignmentCount为一、receipt重试及唤醒计数为零；没有ready或inbox发布。单批只确认本批与根账本的一致性，不能据此推断其他批次的实际数据完整；最终提交仍须核对全部计划、分片及完成证据。

`result.Description()`交付Code、AddedCount、CreatedShardCount及可选RootRefusalCode。OK严格接受原三字段回执：AddedCount只能为本批完整数量或零，CreatedShardCount不少于本批数量且不超过总片数；零新增表示本批已有完整证据，不能计为再次新增。ROOT_REJECTED单独保留普通根封闭拒绝原因，其他确定拒绝为STATE_MISMATCH、CONFLICT、IDENTITY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、DEADLINE_EXPIRED、INTENT_MISMATCH、PLAN_MISMATCH、LIMIT或RETENTION_LIMIT，均以ErrFanoutAddShardsRejected及零计数交付。空子拒绝码在显式描述的JSON中省略，默认格式化、结构日志及回执JSON保持不透明。

分片发送后传输、panic、Goexit、畸形或矛盾回执整体为ErrFanoutAddShardsUnknown，不交付本批局部计数，也不自动重发。Lua意外失败可能留下仅计划绑定、部分或全部未确认分片；有未确认分片的重复调用拒绝补账。有完整批次证据时，宿主可显式提交同一原批次核对采用，原Unknown仍须独立保留；仅计划已绑定但本批全片缺席时，同一冻结计划可继续发布新数据。取消不抹去迟到完整ACK，Source额度持续保留至所有真实I/O、defer、解释与最终日志退出。

日志区分固定root、shards及control阶段，在有限原因域内记录新增确认、拒绝、容量、Unknown、抑制数及诊断恢复，不输出身份、token、目标、正文、摘要或原始异常。普通节点原工作上下文中的分片Unknown在低层日志前关闭共同准入并保留独立任务未决，已知准备、桶确认及元数据注销不能清账。独立低层宿主负责整个发布循环和前序ACK；任一拒绝或Unknown后停止后续批次，等待真实调用与日志退出再处理资源。

当前入口不执行Commit、普通根完成转换、通知、投递、分片业务、聚合或超时恢复。分片已确认和根累计数量齐全都不等于Fanout已经提交，也不提供直接开放业务的许可。

## Fanout提交请求

`profile.NewFanoutCommitRequest(shards)`只接受本profile同私有Keyspace与完整RuntimeConfig产生的FanoutAddShardsRequest。请求保留原已确认Begin、全部固定批次、参数及目标所绑定的完整不可变计划，不能用单批ACK、公开描述、外部FanoutID或另一来源代替。相同私有Keyspace及完整参数的新profile句柄可以共享原计划；任一运行参数改变则拒绝。

`request.Description()`显式交付Qualifier、Namespace、Bucket、FanoutID、RootRunID、SnapshotID、ShardTotal、BatchSize、BatchCount、PayloadBytes、PreparedDeadlineAt及PlanDigest，并保留原三键一参数：Keys依次为root、roots/watch、completion，Arguments只有原FanoutID。标量与固定数组按值复制，改写描述不影响原请求；请求共享原不可变完整计划，不重复编码正文，公开wrapper或原payload的后续改写不能替换已保存材料。默认格式化、JSON及结构日志不展开身份、摘要或分片正文。

构造纯内存，不访问Redis、不读取分片或补计数、不发布COMMITTED、watch或completion事件，不延长原创建截止。它允许尚未发布的完整计划形成提交材料，因此构造成功、PlanDigest一致或旧Begin已确认都不能证明当前窗口、所有分片或批次证据有效。持久提交须另行核对原意图、全部实际分片与批次账本；普通根完成、通知、投递、执行及聚合仍须显式接线。

## Fanout整批持久提交

`profile.CommitFanout(ctx, request)`只接受本profile同私有Keyspace及完整RuntimeConfig的整个FanoutCommitRequest。ctx须存活且剩余期限最多30秒。请求在借用I/O前冻结原来源及全计划；先只读复验普通根仍处于原FANOUT_CREATING等待，完整准备意图、合同、owner/token、fence、删除取消、串行槽及原waiting截止均须成立，普通lease索引已经撤除。证明与提交共用原预算，单调起点扣除I/O、RTT和drift余量；桶脚本再次检查TIME与原创建截止，不因分片齐全、旧ACK或显式重复调用重置窗口。

同槽提交以原root、roots/watch和completion为前三键，随后加入全部原序分片。除完整Begin及普通根准备意图外，根必须匹配完整计划摘要、原分批边界和原始字节预算；createdShardCount等于总数且每批完成证据逐值匹配。全部分片须存在，完整十五字段、稳定seq和目标、snapshot/source/protocol、计划及批次摘要逐项核对，严格保持原26字段的AWAITING_RECEIPT初态及初始执行计数，额外执行或取消控制字段拒绝。根、watch、既有completion及所有分片的有限TTL须覆盖原剩余创建窗口，不自动续期。最多1024成员的完整扫描比单批写入工作量更大，客户端I/O期限和ctx须覆盖整个调用；期限不足仍按实际命令结局保留未决。

确定的合同、计数、类型、字段、时刻及保留期限拒绝先于首写。首次提交先在根保存commitIntentDigest及commitPreparedAt，再追加一条FANOUT_COMMITTED事件并更新watch，最后以一条根HSET发布COMMITTED、committedAt、nextWatchAt及commitEventId。事件沿原fanoutId/rootRunId追加提交及完整计划摘要。Lua意外失败不回滚：根可保留CREATING及提交意图，可能已有孤立事件或watch变化；显式重复调用也拒绝补齐或重发。消费者必须重新核对根提交状态、同一提交意图及事件身份，孤立事件不能成为普通根完成、投递或业务执行许可。

采用只接受仍在原创建窗口且所有分片保持初态的COMMITTED。除重新核对完整计划及全部实际分片外，commitIntentDigest、原提交时刻、watch及nextWatchAt须一致；commitEventId必须是完整规范Stream ID，按原ID读取的一条事件须保留全部原绑定字段。缺失或替换事件、仅有COMMITTED、损坏账本、已推进投递或执行的数据均拒绝，不补事件、不恢复索引、不重置进度；已进入WAITING_CHILDREN等后续状态也不在本采用范围内。

`result.Description()`交付Code、RedisNow、CommittedAt、CompletionID及可选RootRefusalCode。OK和ADOPTED都要求完整四字段回执，首次提交两个时刻相等，采用保留原时刻及事件ID。确定拒绝为ROOT_REJECTED、STATE_MISMATCH、CONFLICT、IDENTITY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、DEADLINE_EXPIRED、INTENT_MISMATCH、PLAN_MISMATCH、INCOMPLETE、LIMIT或RETENTION_LIMIT，返回ErrFanoutCommitRejected且不交付成功时刻或事件；根拒绝单独保留封闭原因。根证明不可用为ErrFanoutCommitVerification且不发送桶命令，已经移交的普通根等待责任仍须保留。成功回执关联原私有准备意图及提交材料，不从公开描述重建确认，也不继续持有全部分片参数正文。

提交发送后传输、panic、Goexit或畸形回执整体ErrFanoutCommitUnknown，不自动重放或清账；取消不抹去迟到完整ACK。Source额度保持到真实I/O、defer、解释及最终日志退出。普通节点工作链中的Unknown先关闭共同准入并保留独立任务未决，再输出日志，已确认准备、Begin、分片与元数据注销都不能清除此账本。日志在固定root、commit及control阶段记录确认、有限拒绝、容量、抑制及恢复，不输出身份、正文、摘要、原始异常、时刻或事件ID。

当前提交入口不完成普通根转换、不发送通知或投递、不执行分片业务，也不聚合或启动watchdog。桶已提交与普通根完成属于独立阶段，宿主须保留原跨槽责任，不能根据单次提交回执直接运行子任务。

## Fanout普通根等待请求

`profile.NewFanoutRootWaitingRequest(committed)`只接受本profile同私有Keyspace及完整RuntimeConfig的真实OK或ADOPTED提交回执，须保留原准备和完整提交意图的私有关联。公开描述、JSON副本、拒绝结果、外来来源或任一运行参数变化都不能成为依据；相同私有Keyspace及完整配置的新profile句柄可以共享原确认。

请求保留原普通根身份与调度分片、Fanout桶、原attempt、ExecutorID/AttemptToken、snapshot、计划及提交摘要、CommittedAt/CompletionID和原创建截止。MaximumWaitMillis沿原配置，WaitDeadlineAt固定为原CommittedAt加MaximumWaitMillis，不从构造时刻、采用时刻或后续回填时刻重新起算；加法超出共同精确整数范围时整体拒绝，不截断。构造不读取本地或Redis当前时刻，历史回执可以形成材料，当前窗口和控制状态仍须在实际转换时复验。

`request.Description()`按值交付标量及独立固定数组。Keys依次为普通run、waiting、running、visible、原job.waitq、普通completion；Arguments依次为rootRunId、fanoutId、rootAttempt、COMMITTED、空errorType、最大等待毫秒、空resultSummary、rootJobName、Run保留期、可见性延迟、原分片前缀。共同参数保持原顺序，固定WaitDeadlineAt单独保留；改写描述或公开回执wrapper不会改变原请求。默认格式化、JSON及结构日志不展开根控制令牌、提交身份、时刻或事件证据，请求不继续持有全部分片参数正文。

本入口纯内存，不确认当前桶或普通根、不写入WAITING_CHILDREN、不重置waiting、不释放serial running槽、不唤醒下一项、不发布普通终态completion，也不通知、投递或执行业务。桶提交、普通根等待转换和终态回填是独立阶段；已提交桶遇根删除或取消时仍须显式保护桶的新执行权，冻结请求不能替代取消协调。

## Fanout普通根持久等待

`profile.MarkFanoutRootWaiting(ctx, request)`只接受同私有Keyspace及完整RuntimeConfig的冻结等待请求。ctx须存活且剩余期限最多30秒。它先在原桶只读复验COMMITTED、原创建及提交意图、计划与批次账本、完整原分配、全部分片控制初态、原提交事件和watch；根、事件、watch及全部分片的保留期限须覆盖整个剩余固定等待，转换不自动续期。正文只检查字段存在及长度预算，不重新读取或重算原参数正文身份；等待确认不能替代后续投递所需的完整计划与正文门禁。

WaitDeadlineAt始终是原CommittedAt加FanoutMaxWaitMillis。合法原提交可以在旧创建截止之后转换，但当前固定等待必须仍有效；单调起点扣除证明I/O、RTT及drift余量，普通根脚本再次核对服务端时刻。跨slot时钟容差不延长等待，达到共同精确整数上限仍须保持原十进制时刻；超量或到期整体拒绝。

普通根在原调度slot复验准备意图、来源及执行合同、原attempt、owner/token、未回退的fence、当前定义及删除取消、原waiting索引、串行槽与普通lease索引。并行任务推进更高的共同fence不改变本根历史token。采用已有WAITING_CHILDREN时仍复验当前删除取消、控制状态、原提交事件关联及完整等待索引，不能仅凭状态采用、补索引或补证据。

首次转换先保存等待意图及原提交关联，再将waiting移动到固定截止，最后同一次根写入开放WAITING_CHILDREN并清空owner。后部命令异常会保留FANOUT_CREATING及未完成证据，显式重复调用也不补齐；这不是跨slot事务。转换不释放serial running槽，不推进visible或job.waitq，不唤醒下一项，也不发布普通终态completion。

`FanoutRootWaitingResult.Description()`成功交付OK或ADOPTED、StateWaitingChildren、固定WaitDeadlineAt及RedisNow，完整五字段回执还要求原无唤醒标记。封闭拒绝码为BUCKET_REJECTED、STATE_MISMATCH、STALE_OWNER、JOB_DELETED、CANCELLED、FENCING_REGRESSION、IDENTITY_MISMATCH、INTENT_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、DEADLINE_EXPIRED、LIMIT和RETENTION_LIMIT；桶拒绝另交付BucketRefusalCode，拒绝不交付部分等待确认。确定拒绝返回ErrFanoutRootWaitingRejected；只读桶证明不可用返回ErrFanoutRootWaitingVerification且不发送普通根转换；根命令发送后异常、响应不完整或无法解释返回ErrFanoutRootWaitingUnknown，不自动重发。

来源容量持续覆盖确认、真实证明与转换I/O、完整解释、defer及最终日志；取消或等待超时不代表责任已退出。根转换Unknown先保留OrdinaryNode独立任务未决并关闭准入，再输出有界诊断；后续成功观察和注销元数据都不能自动清账。已提交桶遇普通根删除或取消时，可显式调用RequestFanoutCancel先持久关闭桶新执行权，再继续分片取消及聚合协调；等待转换入口不执行桶取消、业务投递、执行或聚合。

## Fanout首次分片投递计划

`profile.NewFanoutDeliveryPlan(waiting)`只接受同私有Keyspace及完整RuntimeConfig下真实`MarkFanoutRootWaiting`产生的完整OK或ADOPTED确认。计划保留原Commit、Begin、成员快照和完整等待确认，WaitDeadlineAt始终沿原CommittedAt加FanoutMaxWaitMillis；历史纪元整数保持精确，不用构造时钟续期。公开描述、JSON、裸提交或其它取消来源不能重建这份私有材料。

计划按原FanoutDeliveryBatchSize冻结稳定seq、首次AssignmentEpoch=0、目标NodeIdentity/StartupID/HeartbeatRevision、原根OriginExecutorID、ShardRunID和ExecutionKey。Keys依次为桶root、receipts及逐成员shard、inbox、notify；通知模式沿原布局PubSubMode，分别使用PUBLISH或SPUBLISH。`plan.Batch(index)`按从零开始的连续范围形成独立批次，原共同参数依次为成员数、fanoutId、发布命令、advance_cursor=1，再逐成员附加seq、epoch、shardRunId、receiptTimeout。末批只覆盖剩余成员。

完整计划材料最多32MiB，单批最多4MiB，成员最多1024；`Description()`返回全部嵌套数组与切片的独立副本。默认格式化、JSON和结构日志不展开原控制材料。计划不额外保存每分片参数正文，也不将历史目标解释为当前存活或仍持有assignment。

构造和分批均为纯内存操作，不借用Source、不访问Redis、不建立inbox或receipt、不发布通知或推进deliveryCursor，也不清除未决责任。实际持久投递使用`DeliverFanoutBatch`并显式交付原Add参数及已知前批，重新核对当前普通根、桶、逐分片assignment及原固定等待窗口；冻结计划本身不能授予当前写入权。

## Fanout首次分片持久投递

`profile.DeliverFanoutBatch(ctx, batch, original, previous)`消费原`FanoutDeliveryBatchRequest`与同一私有Begin、完整RuntimeConfig和PlanDigest下的`FanoutAddShardsRequest`。original显式承担全部原分片参数的交付责任，当前shard上保存的摘要不能代替原正文。首批只能为index=0且previous为空；后批必须来自同一私有投递计划的真实完整前批OK或ADOPTED，保持原连续范围。公开Description、JSON、另一计划的确认或裸deliveryCursor均不能授予后批资格。

ctx须存活且剩余期限最多30秒。Source自完整材料编码起覆盖两个现有marker的有界只读核对、当前普通根证明、桶命令、严格响应解释、defer及最后日志。缺席或不一致marker不补建。普通根须仍为WAITING_CHILDREN，原等待证据、固定截止、定义及删除取消、token/fence、串行槽和无普通lease全部成立；证明不会把FANOUT_CREATING重新转换成等待。跨slot不是事务，桶同次还须核对原Commit/Begin/快照、全部Add批次账、原事件、逐片初始assignment与参数字节、索引类型及足够保留期。

当前投递仍限COMMITTED、assignmentEpoch=0的原分配阶段。未发布分片保持AWAITING_RECEIPT；已发布范围允许完整AWAITING_RECEIPT、[已接收前缀](#fanout已接收前缀与连续投递)、规范重试或[执行历史与早终态前缀](#fanout执行历史与早终态前缀)。每类根计数须与全部原序分片的实际分类精确相等，终态总数严格小于成员数；重分配或watch推进后的状态不在本入口采用范围。每片原参数逐字节比较；完整证明JSON最多32MiB，在完整编码正文前按原标准Base64与元数据核对预算，超量不发送桶写入。批量沿原配置，末批只覆盖剩余成员，最大1024成员。

固定等待沿原CommittedAt加FanoutMaxWaitMillis。桶TIME须为共同精确整数，跨slot正向差限制在原调用剩余预算与drift内，负向差不超过drift；后批桶时刻不得早于已知前批观察。receiptDeadlineAt按本批原投递时刻加原receiptTimeout计算且不得溢出，不以采用时刻重计。根、索引、消息和全部分片须覆盖固定等待与receipt责任；已有共享inbox不续期、不设TTL、不删除或裁剪，任何消费组和PEL保持原责任。

首写前全批预检后片类型、寿命、原参数与assignment、共享Stream ID是否耗尽及通知模式。先保存不可自动重放的pending，再建立原五字段inbox信封、分片消息ID/receiptDeadline和receipt索引；完整本批账及连续cursor发布后解除pending，最后按原布局PUBLISH或SPUBLISH。通知只是提示；返回完整持久确认不保证订阅方收到通知。

ADOPTED只接受当前恰好完成本批、规范完整原账、原消息坐标及deadline匹配的状态；AWAITING_RECEIPT保留原receipt分数，RECEIVED须有完整互斥ready事实，不重新发送消息或通知。完整执行历史仅可按下述边界只读观察原消息缺席；初投未执行消息缺失、非空错误信封、整个inbox缺席、已进入后批、索引不完整、额外控制、损坏或半发布均拒绝，不补账、补索引或重置期限。完整确认交付RedisNow、原DeliveredAt/ReceiptDeadlineAt、NextCursor、Completed及独立MessageIDs；默认JSON、格式化和结构日志不展开私有材料。

确定拒绝为ErrFanoutDeliveryRejected，Code区分STATE_MISMATCH、CONFLICT、IDENTITY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、DEADLINE_EXPIRED、INTENT_MISMATCH、PLAN_MISMATCH、INCOMPLETE、LIMIT及RETENTION_LIMIT；ROOT_REJECTED另交付RootRefusalCode。只读证明不可用为ErrFanoutDeliveryVerification且不发送桶写入。桶发送后异常、响应不完整或不一致为ErrFanoutDeliveryUnknown，先保留OrdinaryNode独立未决并关闭准入，再输出有限日志；取消或等待超时不表示实际I/O退出，后续成功、严格采用及元数据注销不清旧Unknown。

本入口不接收或执行业务，不提供自动续投、重分配、聚合或投递账与共享消息的终态回收。取消仍须显式先通过RequestFanoutCancel关闭桶新执行权；已投递账的后续处理需要相应当前责任证明。现有Rust/Java完整协调器同source并行尚未支持。

## Fanout已接收前缀与连续投递

已发布分片可以在下一批发出前被目标持久接收，连续投递不要求全部成员先完成投递。`DeliverFanoutBatch`在继续或严格只读采用时，仍验证完整原参数、assignment、消息、批次账和固定等待，可观察尚未开始业务执行的完整RECEIVED状态；已执行历史另按[执行历史与早终态前缀](#fanout执行历史与早终态前缀)核对。

RECEIVED保留原inboxMessageId、receiptDeadlineAt、目标NodeIdentity/StartupID/HeartbeatRevision及全部合同。receivedByExecutorId必须精确等于原目标节点与Startup组合；receivedAt是规范正整数，不早于该片原批次DeliveredAt、不晚于当前桶时刻。startVisibleAt必须精确等于receivedAt加原MinScanIntervalMillis，不能溢出共同整数上限。receipt成员必须已删除，ready分数必须精确等于startVisibleAt；分片完整31字段及全部依赖的寿命仍须成立。接收可以发生在原receipt截止之后，只要assignment仍是当前原分配，本入口不会因观察较晚而重计截止。

只把state改为RECEIVED、残缺接收者或时刻、错误ready、残留receipt、未执行分片原消息缺席和额外执行控制均拒绝。未发布分片及AWAITING_RECEIPT不能带ready。首次RUNNING前缀须保留全部原身份、参数和接收事实，attempt为1，token为规范正整数，owner为原Node:Startup，startedAt不早于可见时刻，leaseUntil不小于startedAt加原LeaseMillis，未来租约跨度不超过原LeaseMillis，根fence精确等于token且leases分数一致，receipt和ready均已退出。完整历史租约到期后仍可作为继续投递的观察，不恢复执行权。后续重试、执行终态及原消息退出须满足各自完整门禁；重分配、容量延后及其它协调阶段仍拒绝。

实际桶材料在原共同KEYS和完整证明之后显式追加同桶ready键，并冻结StartDelay为原MinScanIntervalMillis；公开纯计划坐标及原共同参数保持原名。ready只读，不由投递创建、续期、删除或裁剪。其它Fanout成员、共享inbox、消费组及PEL不由本入口回收；成功只证明投递进展，不取得分片执行权，也不清除旧Unknown。

## Fanout执行历史与早终态前缀

`DeliverFanoutBatch`可在其它分片已经执行或提前完成时继续投递。桶须保持原COMMITTED、完整创建与投递账、固定等待及原assignment；全部原序分片仍逐项核对原身份、来源、Worker合同、快照、Add见证和参数字节。执行终态仅接受SUCCEEDED、FAILED、DEAD、CANCELLED的完整38字段：正attempt与token、精确根fence、原接收者及接收时刻、开始和结束的因果关系、明确空owner与leaseUntil，以及receipt、ready、leases本成员全部退出。finishedAt不得早于startedAt或晚于当前Redis TIME。

已接收分片可以保留规范容量等待起点；生产端要求它仍为RECEIVED、不早于接收及已有执行开始、不晚于本次服务器时间，ready精确对应当前可见时刻，字段集合仅增加该一个容量字段。容量提前启动后，运行、重试及终态沿真实接收、可见、开始与完成时序核对，不从已经清除的起点反推固定接收延迟。原生执行后保留的唤醒计数限规范int32范围；初次未执行且无容量证据时仍要求唤醒0及原精确可见时刻。所有采用均不修改已有分片、参数、消息或根计数。

State与resultCode必须精确配对：SUCCEEDED对应SUCCESS，FAILED对应FAIL_PERMANENT或TIMEOUT，DEAD对应RETRY，CANCELLED对应CANCELLED。resultSummary必须存在且不超过共同16MiB上限，脚本只检查存在和字节长度，不读取摘要正文。生产端按全部分片实际状态分别统计successCount、failedCount、deadCount、skippedCount及cancelledCount，与根逐类精确相等且总数小于成员数后才允许发布或严格只读采用。当前未接入跳过、重分配或恢复产生的其它终态形状，不能用相同总和掩盖分类错误。

原执行器确认消息后可以删除Stream条目。生产端仅在原inbox仍为Stream、原ID干净缺席且完整RUNNING、规范重试RECEIVED或上述执行终态全部成立时，依靠原冻结投递账、消息坐标、期限、执行身份及当前索引只读观察这段历史。初投AWAITING_RECEIPT和未执行RECEIVED仍须原完整信封；整个Stream缺席、非空错误消息、错误ID或账本均拒绝。不重建消息、不代其它组ACK或回收其PEL、不延长TTL；历史消息退出只供投递观察。

首次接收和领取须有本片的原消息。首代消息经原生执行器退出后，完整的租约过期重试可以重新领取。仅观察到同一 RUNNING 租约时，新建的本地持有者不能据此开放执行窗口。已持权者加载载荷时仍须复验原 owner、token 和有效租约。其共用根门禁仅证明五类计数各自规范且不超过total、总数小于total以及根仍为COMMITTED。这不替代生产端的全量物理分类，也不声称本地接收或领取审计了其它分片。当前普通根、唯一目标、合同、assignment、fence及本片索引仍须独立成立。

桶已经终态时拒绝新投递和采用，不重复发布完成事件或GC。此处只扩展历史观察与当前其它分片的准入，不提交本地分片结果、处理半完成写入、执行普通根聚合或清除已有Unknown。

## 接收 Rust 和 Java 的 Fanout 分片

Go 处理 Rust 或 Java 创建的批次时，先核实原提交事件、冻结快照、已发布分片、当前收件、目标登记和仍在等待的普通根。通过后可直接领取原生首投，重复唤醒不会提前开放业务重试。原生批次不需要补写 `deliveryRootProof`。Go 创建的批次仍须保留该证明和摘要。缺少原消息、出现未完成的提交或证据相互矛盾时，停止接单并核查原批次。三端处理同一批次时，按各自的 `executionKey` 识别分片。

`ReadFanoutDeliveryRootProof` 只读取带扩展证明的投递。托管通知、接收和领取在内部单独核对原生提交，不把原生历史转换成可导出的扩展证明。原生首代消息没有容量等待时可在接收后申请新的执行权。重试的退避截止独立于下一次唤醒，持权加载、续租和完成必须复验同一提交与当前令牌。

同一桶、同一目标的收件流可被多个批次使用。已完成全部首投的兄弟分片在实际领取后可能已经删除消息。按原分片记录、接收人、执行历史、栅栏、消息 ID 与删除水位对账。缺失执行历史时，空流不证明投递成功。后端在排队前采样时，完整首投的历史领取与结算可按已配置的时钟偏差核对。此偏差不能延长租约或提前授予业务重试权。

## Fanout投递的普通根证明

`DeliverFanoutBatch`在首个持久pending中同时保存`deliveryRootProof`及`deliveryRootProofDigest`，再建立inbox消息与receipt，发布完整批次账、cursor并解除pending，最后发送通知。证明按原真实等待链冻结完整RuntimeConfig、布局与runtime指纹、RootScheduleShard，以及原普通根只读校验的九键三十七文本参数。材料最多`MaxFanoutDeliveryRootProofBytes`即16KiB，确定JSON的SHA-256以十六进制保存，不包含快照或分片参数正文。

后续批次和严格只读采用必须逐字节匹配同一原证明与摘要。首批遇预存任一证明字段会拒绝；已有投递缺少、变更或超量证明时也会拒绝，不自动补写、替换或继续发布。证明保留原token、来源与合同、串行责任和固定等待截止，不按下一批或重复调用重新计时；当前普通根仍在每次投递前独立只读复验。

这些材料记录原投递合同，摘要提供字节一致性见证，不是签名或接收权。目标端可显式[读取原投递证明](#目标端读取投递普通根证明)，当前普通根可通过[接收前复验](#目标接收前的当前普通根复验)显式检查；目标登记可通过[当前登记复验](#目标接收前的当前登记复验)检查，[持久接收](#fanout持久接收)由catalog.Accept显式执行；业务执行仍须独立接线。通知、历史证明或自洽JSON均不能代替当前普通根与桶、目标登记和原消息回执的完整校验；同源协调仍须保持现有明确边界。

## 目标端读取投递普通根证明

`profile.ReadFanoutDeliveryRootProof(ctx, request)`沿同私有Keyspace及完整RuntimeConfig的真实`FanoutAcceptRequest`读取`FanoutDeliveryRootProofRecord`。原调用须存活且剩余期限最多30秒。入口只读核对既有布局与runtime marker，再在单桶原子读取最多16KiB证明、摘要和固定根元数据；不创建marker、读取快照或参数正文。

根须仍为COMMITTED，来源、FID、RootRunID、SnapshotID、目标Worker合同及总数匹配原请求，原序号须属于已完整发布的前缀。根缺席或序号尚未完整投递时返回nil、nil；pending、单边证明、已有证明却为零发布游标、字段缺失、类型异常或超量均拒绝，不补写。完整读取仍核对规范唯一JSON、SHA-256、完整配置与指纹、原originExecutorID、全部三十七参数的形状与关系、固定等待加法及根元数据，并从本Keyspace重新计算普通根调度分片与全部九坐标。

`record.Description()`交付完整配置、指纹、九键三十七参数、ProofDigest、RootAttempt、CommittedAt、CompletionID、DeliveryCursor和RequestIntentDigest的独立值副本。默认JSON、格式化与结构日志保持不透明。历史最大整数时刻按原精确纪元保留；读取不依靠本地墙钟改写或续期原窗口。

Source从marker读取覆盖真实I/O、JSON与摘要和路由验证、defer与终态日志全部实际退出。取消或超时不会提前归还仍在读取的额度；固定原因事件限频并报告完整读取后的恢复，不输出证明、控制令牌、身份、参数或原始错误。

本入口观察原持久合同，不执行当前普通根脚本、目标ACTIVE登记与Heartbeat门禁、原消息和receipt裁决，不接收或执行分片，也不清除旧Unknown。自洽历史合同不证明当前普通根仍符合它；实际接收须另行进行当前权威校验和最终桶原子动作。

## 目标接收前的当前普通根复验

`profile.VerifyFanoutAcceptRoot(ctx, request, proof)`接入原`FanoutAcceptRequest`和同一次私有请求绑定的真实`FanoutDeliveryRootProofRecord`，返回不透明`FanoutAcceptRootVerification`。相同公开字段、JSON、外来来源或另一份请求不能替代私有关联；完整RuntimeConfig必须相同，原调用剩余期限最多30秒。

入口先重新只读核对两个既有marker及当前桶证明。原证明字节、摘要、rootAttempt、committedAt和completion ID必须保持，投递游标允许前进、拒绝回退；当前缺席、pending或损坏不补齐。随后只沿本Keyspace重新派生的九键和原三十七参数，执行强制WAITING_CHILDREN的只读采用路径，复验原token、空owner、普通lease缺席、原串行槽责任、定义来源与修订、删除取消、fence、完整等待意图与索引、固定截止及足够保留期。PARALLEL不得占同一Run槽，SERIAL_QUEUE与DISCARD_IF_RUNNING在等待期间仍保留原槽；验证不重新转换创建态或续期。

只有完整ADOPTED五字段回执形成成功观察。`verification.Description()`交付Root、RequestIntentDigest、ProofDigest、BucketDeliveryCursor和CommittedAt的独立值。Root保留本次正精确RedisNow、原WaitDeadlineAt及WAITING_CHILDREN；确定拒绝返回`ErrFanoutAcceptRootRejected`并只保留有限Root.Code。OK、未知、部分或矛盾回复不能成为验证，默认JSON、格式化和结构日志不展开私有材料。

Source覆盖两marker、当前桶读取、普通根脚本、完整解析、defer与终态日志实际退出；取消、超时、EOF、panic或Goexit不提前归还额度。纯只读错误不产生写入Unknown，也不清除旧Unknown，有限事件有抑制和恢复，恢复不等于接收许可。

本结果记录本次观察，不构成跨槽事务或可无限复用的执行权。目标ACTIVE、Startup与Heartbeat可显式[复验当前登记](#目标接收前的当前登记复验)，[持久接收](#fanout持久接收)由catalog.Accept同次刷新这些权威并核对原inbox、receipt和最终桶裁决；实际接收必须在同次动作刷新全部当前权威，不能只传入此前的成功观察便执行业务。

## 目标接收前的当前登记复验

`profile.VerifyFanoutAcceptTarget(ctx, request)`只接受同私有Keyspace及完整运行配置的真实`FanoutAcceptRequest`，返回不透明`FanoutAcceptTargetVerification`。原调用须存活且剩余期限最多30秒。入口只读核对既有布局和runtime marker，不以确认或读取名义创建marker、刷新心跳或补合同。

registry slot内一次观察复用完整候选选择：候选最多FanoutMaxMembers且不超过1024，多取一项证明没有截断；同一NodeIdentity必须仍由最高HeartbeatRevision的唯一Startup代表。最高修订并列会拒绝，明确旧ExecutorID仍ACTIVE也不能绕过新的当前Startup。当前修订可以高于原分配快照，但不能低于它。该选择按完整候选预算工作，超量时不会只检查前缀或仅查旧ID。

明确目标还须保持完整四身份、ACTIVE及fanoutReady、有效心跳和主记录/live/cap三个存活截止、reverse capability、成员元数据、完整Worker合同与canonicalDigest和binding。主记录与索引、合同和binding的类型、字段预算与足够寿命须成立。runtime和implementation只作为观察，不作Worker兼容权限；主capabilityDigest可能是多Worker整体摘要，不与单个声明摘要盲比。

同次观察固定一份规范TIME供候选及目标共用，兼容Redis实现的文本或数值原生组件，拒绝非法类型、小数、越界及不规范文本。`verification.Description()`交付Member、RedisNow、ValidUntil、HeartbeatAt、Capacity、Inflight、CapabilityDigest、RequestIntentDigest、ExpectedHeartbeatRevision与六键数组的独立值；键依次为live、members、metadata、contract、executor、binding。ValidUntil取三个存活截止的最早值，所有时刻与修订保持共同精确整数域。Capacity与Inflight是观测，满容量不会被本入口当作缺席，也不能据此取得本地业务permit。

Source覆盖marker、完整选择、解释及终态日志真实退出，取消、超时、EOF、panic或Goexit不提前归还。固定原因事件有抑制与恢复，不输出目标、合同、候选正文或原始错误。默认JSON、格式化与结构日志不展开验证内容。

本结果只是本次有时刻和截止的registry观察，不证明Handler已经安装，也不是跨槽事务或可复用接收许可。当前普通根、真实本地Handler与业务准入、原inbox和receipt以及最终桶裁决仍须在实际接收时同次刷新；本入口不接收、执行或清除旧Unknown。

## Fanout本地Handler绑定

`profile.NewFanoutHandlerCatalog(bindings)`使用现有`HandlerBinding`和`Handler`函数引用，整批接受1至MaxExecutorDeclarations项本profile原FANOUT_ONLY声明及非nil函数。声明须属于同私有Keyspace及完整RuntimeConfig，完整ExecutorIdentity相同；任务名与Worker分别唯一。当前FANOUT_ONLY定义会把Worker固定为任务名，输入中的另一WorkerName不会建立额外路由。普通`NewHandlerCatalog`仍只接受普通角色。

构造冻结原声明状态和函数引用，不保留输入切片或可改写wrapper；不深拷贝闭包捕获的业务状态。`catalog.Resolve(workerName)`按精确Worker交付独立声明wrapper与原函数，不裁剪、改变大小写或回退。`catalog.Description()`交付按Worker排序的独立值和切片，默认JSON、格式化和结构日志不展开函数、节点或声明。

`catalog.Registry()`交付同计划的共享登记owner。多次取得的wrapper共享撤回、在途、未决及已注销状态，取新wrapper不会重开实例。宿主仍须显式登记、心跳、撤回和注销；catalog不自动与其它同身份Registry合并，不能以分别构造的owner替代统一的登记责任。

`catalog.ParseNotification(workerName, channel, envelope)`使用原绑定声明调用严格通知定位入口。`catalog.NewAcceptRequest(notification, observed)`先要求通知receiver为本表精确原声明，再按原接收请求合同验证真实ReadFanoutShard观察；`catalog.ResolveRequest(request)`找回该私有关联的原函数。相同公开描述、JSON或重新构造的不同声明都不能代替该关联。直接沿原声明wrapper产生的合法通知仍可绑定，无须伪造发送端私有链。

上述操作纯内存，不占Source、读时钟、访问Redis、创建协程或调用Handler。绑定证明本地函数引用存在，不证明当前能力已登记、业务permit可用或执行权成立。当前Execution仍由真实普通attempt提供；本表不构造Fanout执行上下文，不能通过伪造普通Execution调用分片业务。[catalog.Accept](#fanout持久接收)提供显式持久接收，同次刷新当前Root、target、原inbox/receipt和最终桶裁决。Fanout start、续租、完成和执行监督仍须独立接线。

## Fanout定向通知定位

`profile.ParseFanoutNotification(receiver, channel, envelope)`把原`FID|seq|assignmentEpoch|inboxMessageID`通知冻结为`FanoutNotification`。receiver必须是同私有Keyspace及完整RuntimeConfig下的真实FanoutCapable声明；普通角色、公开Description、JSON或外来私有来源均不能替代。channel须完整匹配FID稳定桶与本节点NodeIdentity的notify频道，不裁剪、补前缀或转到其它节点；receipt频道及其信号不属于本入口。

信封最多128字节且恰好四字段。FID为32字符小写hex，seq为0至1023的规范十进制序号，assignmentEpoch为不超过MaxPersistentInteger的规范非负整数。空数值、符号、前导零、浮点、指数或额外字段拒绝；messageID完整保留两段uint64规范十进制域，禁止0-0，不用Lua整数上限截断历史Stream ID。

描述冻结原完整信封、PubSubMode、本地receiver身份与StartupID/Worker合同期望、稳定ShardRunID/ExecutionKey和同桶六键。Keys依次为root、shard、receipts、ready、inbox、notify。摘要绑定完整配置、布局与本地声明及原定位材料，全部JSON材料最多16KiB。Description为完整值与数组副本，后续改写输入字节或公开wrapper不能改变定位；默认JSON、格式化和结构日志不展开信封或身份。

本入口纯内存，不读时钟、不借用Source、不访问Redis、不订阅、创建消费组、读取或确认PEL，不接收、执行分片或清除未决。它不证明消息仍在inbox、seq仍在当前根范围、assignment未变、本地声明仍已登记或本地合同与持久shard匹配。实际接收仍须按当前目标Startup/Heartbeat/登记、真实原消息与receipt、根及shard状态和Worker合同原子复验，通知和本地期望都不能代替当前持久权威。

## Fanout接收原请求

`profile.NewFanoutAcceptRequest(notification, observed)`绑定原`FanoutNotification`与同私有`Layout.ReadFanoutShard`得到的完整观察，形成`FanoutAcceptRequest`。通知须沿同一完整RuntimeConfig；公开Description、JSON或另一私有来源的相同布局和字段不能恢复来源。此请求只冻结原材料，尚不执行持久接收。

改派代次的待接收观察可以保留这个物理分片的旧尝试次数。此时调用方使用当前目标、代次和持久消息定位，当前 owner、token、租约及 Ready 必须为空。可以沿同一请求分别读取原根证明并复验当前普通根和目标登记。

观察必须仍为AWAITING_RECEIPT，FID、seq、assignmentEpoch、原消息ID、ExecutionKey、目标NodeIdentity与StartupID匹配通知，本地Worker、contractRevision、schema和编码集合必须兼容。原RootRunID、SnapshotID和总数必须规范；attempt为零，token与owner为空，lease和startVisible为零，receiptDeadline和targetHeartbeatRevision为正。已接收观察不能重新构造首次请求，原请求可以保留历史截止，构造不读当前时钟或续期。

`request.Description()`交付独立值与固定数组。Keys依次为root、shard、receipts、ready、原originExecutorID的receiptChannel；Arguments依次为FID、seq、targetNodeIdentity、本接收者ExecutorID、assignmentEpoch、minScanInterval、PUBLISH或SPUBLISH、source qualifier、protocolVersion、contractRevision、schemaID、wireCodecs。InboxKey和NotifyChannel另行保留。所有数值保持规范十进制及共同精确整数域，消息ID保留完整uint64两段。

原参数由读取路径验证标准Base64，本入口按真实解码长度核对当前MaxParameterBytes，并用固定4KiB缓冲对原规范Base64字节分段计算SHA-256，避免整份编码正文的临时副本。请求只保留ParameterBytes与十六进制ParameterDigest，不持有原参数正文或读观察；摘要绑定完整配置、原通知与元数据，材料上限16KiB。默认JSON、格式化和结构日志不展开私有材料。

纯构造不借用Source、不访问Redis、不创建消费组、读取或确认PEL、不接收或执行分片，也不清除未决。catalog.Accept在持久接收时重新核对当前目标登记、Startup及Heartbeat、合同、根与分片窗口、原inbox消息和receipt；历史请求、正文摘要和本地声明都不能代替当前权威。

## Fanout持久接收

`catalog.Accept(ctx, request)`在本地FanoutHandlerCatalog精确原声明和函数路由上确认接收。ctx须存活且剩余期限最多30秒；request须由本表原声明形成，同私有Keyspace和完整RuntimeConfig。公开描述、JSON、重新构造的不同声明及历史verification不能取得写入权。初始代次沿首次消息及其回执重发历史复验接收。改派代次使用当前目标和首次持久收件窗口，接收后保留旧尝试和fence，建立当前Ready。已有相同代次的完整接收可只读采用。该入口在当前代次持权前工作。

同次Source责任内先只读核对现有布局和runtime marker，再重新读取桶原投递证明、执行当前普通根WAITING_CHILDREN完整只读门禁、检查完整当前target候选及同Node唯一Startup和不低于原快照的HeartbeatRevision。原根定义、删除取消、token/fence、串行责任、等待索引及固定截止均须保持。登记容量、runtime和implementation仍是观察，不代替本地业务permit。注册表与普通根、桶之间使用有界当前观察，不构成跨slot事务或可无限复用的权威。

当前根snapshotPayload最多4MiB规范标准Base64。快照成员在逐项解码前按FanoutMaxMembers及1024封闭预算，完整身份、排序唯一性、规范JSON、SnapshotDigest与SnapshotID重新派生。此seq的原NodeIdentity、ExecutorID、StartupID及HeartbeatRevision须与原请求和当前shard一致。原17项创建材料连同完整快照重算Begin摘要，再重算Commit摘要并与当前普通根保留的原合同相符，当前根的策略、快照或计划不能单独被替换。

当前参数按规范Base64字节核对原请求ParameterDigest与真实字节数；使用固定4KiB分段哈希，不解码业务JSON。读取和最终材料编码共享原总预算。最终JSON最多32MiB，在完整编码前剥离Base64正文准确预检预算；当前快照和参数的原字节会在同槽最终裁决中再次比较，读取之后发生的替换也会拒绝。

最终命令保留原root、shard、receipts、ready、origin receiptChannel五键及十二参数前缀，并显式声明inbox、notify、watch、completion和leases，总计十键十三参数。首写前同槽核对COMMITTED根及原proof、完整创建提交合同、未回退的已发布cursor与规范原账、原提交事件和watch、完整原消息十字段及精确ShardRunID、原epoch和目标Startup、参数、空执行控制、字段数和足够寿命。AWAITING_RECEIPT须完整28字段，原receipt分数存在且ready/lease缺席。receipt截止已经到达但assignment仍为原分配时可以接收，不重计原receipt期限。

两份当前观察的跨度受原总预算、ClockDriftAllowanceMillis和有限有效截止约束；本地单调耗时扣除RTT及drift余量后才授权发送。原生TIME兼容数值和文本组件，整数及加法保持MaxPersistentInteger域。所有可预测拒绝在首写之前完成；本入口的拒绝不写rejected证据或补齐半态。

首次成功先HSET完整RECEIVED、receivedByExecutorId、receivedAt、startVisibleAt，再删除receipt、建立精确ready分数，最后向原origin发送`FID|seq|epoch|RECEIVED`。startVisibleAt精确等于receivedAt加原MinScanIntervalMillis。完整31字段RECEIVED只有在所有当前门禁、原消息、接收者、时刻、receipt缺席与ready分数同时成立时才可ADOPTED；采用零写、不再次通知、不改变原接收时刻。共享inbox、其它Fanout索引成员、消费组及PEL不由本入口删除、裁剪或确认。

`result.Description()`交付独立Code、RedisNow、ReceivedAt、StartVisibleAt与RequestIntentDigest。OK和ADOPTED只接受完整规范四字段回执；确定拒绝只交付有限Code，不包含时刻或请求见证。桶拒绝类别为STATE_MISMATCH、IDENTITY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、DEADLINE_EXPIRED、INTENT_MISMATCH、INCOMPLETE、CONTRACT_MISMATCH、LIMIT和RETENTION_LIMIT，返回ErrFanoutAcceptRejected。绑定、当前材料、权威窗口及各只读门禁另保留相应固定组件错误。默认JSON、格式化和结构日志不展开私有材料。

发送后异常、EOF、panic、Goexit、畸形或矛盾回复均为ErrFanoutAcceptUnknown。Source和Active覆盖真实I/O、完整解析、defer及终态日志；取消、超时或日志堵塞不会提前归还额度，已经收到的完整真实写入回执仍保留。Unknown在任何可能阻塞的诊断之前永久关闭本catalog新接收，并保留独立待核对身份；携带原OrdinaryNode工作上下文时同时进入节点共同保护。命令不自动重发或补写，成功观察、严格采用及元数据注销都不自动清除旧Unknown。

`catalog.StopAccepting()`永久关闭新准入和尚未获得写入授权的调用；已授权命令继续承担真实退出和未知责任。`catalog.AcceptStatus()`区分Accepting、Active与按稳定分配去重的Unsettled。`catalog.AcceptPending()`显式交付按FID、seq、epoch和messageID排序的独立待核对描述，保留Worker及原RequestIntentDigest，不保存参数正文。复制wrapper、恢复诊断或取新Registry句柄不能重开原实例；独立构造的owner仍须由宿主管理，不能代替旧未决核对。

本入口确认持久接收，不调用Handler、不取得业务permit、不授予执行、续租或完成权。Fanout执行上下文、start、执行监督、续租、finish、watch、聚合与共享消息和投递账的终态责任仍须显式接线。

## Fanout领取原请求

`profile.NewFanoutStartRequest(acceptRequest)`沿原私有Keyspace、完整RuntimeConfig和FANOUT_ONLY/FanoutCapable声明冻结领取材料。原接收请求只提供不可改绑的历史消息、目标与参数见证；构造不读取当前RECEIVED、登记或普通根状态，不证明可以领取执行权。

`catalog.NewStartRequest(acceptRequest)`还要求接收请求来自本catalog精确原声明。`catalog.ResolveStartRequest(request)`返回原函数引用和独立声明wrapper；同名合同的另一声明、公开描述或JSON不能替代该关系。纯构造和函数路由不借Source、不读时钟或Redis，不因owner已停止而重新开放执行入口。

材料保留原接收元数据、ParameterBytes与ParameterDigest，不保存参数正文。九个键依次为shard、leases、ready、root、receipts、root、inbox、completion、root；原二十三参数包含Worker、ShardRunID、ExecutorID、messageID、原LeaseMillis、PARALLEL、零串行积压、MinScanIntervalMillis、固定组`redis-job-fanout`、FanoutRetentionMillis、FANOUT、NodeIdentity、assignmentEpoch、FID、seq、ExecutionKey、两个空保留项、qualifier、protocol、contractRevision、schema和codec集合。原root重复键及空项保持精确顺序，不通过普通Run请求推断。

完整配置和请求摘要材料限制为MaxFanoutStartRequestBytes，即32KiB。`Description()`交付原接收描述、九键与二十三参数数组和IntentDigest的独立值；修改副本不改变原请求。空请求或不成立的profile私有关系返回ErrFanoutStartRequest，空profile保留ErrRuntimeProfile；catalog绑定不成立保留ErrFanoutHandlerCatalog。默认JSON、格式化和slog不展开原材料。共同精确整数域内的epoch和完整uint64消息ID保留原规范文本；纯数据请求不扩大当前持久接收支持的分配范围。

本入口不订阅、创建组、ACK或XDEL消息，不保留业务permit、分配attempt/token、开放checkpoint或调用Handler。历史接收和领取意图不能作为当前持久权威；持久领取使用下述独立入口，真实执行上下文、租约监督与完成仍须显式提供。

## 已接收通知的领取定位

`catalog.NewReceivedStartRequest(notification, observed)`用于宿主处理通知时，持久分片已经是RECEIVED的情况。通知须由本catalog精确原声明、同私有来源及完整RuntimeConfig解析，观察须来自同私有Keyspace，消息、目标NodeIdentity及StartupID、Worker合同、schema和编码均须一致。同代次业务重试保留规范正token，作为下一次领取的递增基线。改派代次的初次接收保留旧attempt，当前token为空。两种等待都要求owner及lease为空、可见时刻为正、执行次数仍可推进。

该入口交付现有FanoutStartRequest，供`catalog.Start`、`NewFanoutAttempt`或受管执行器继续使用，九键二十三参数和32KiB预算保持。嵌套AcceptRequest描述提供关联接收定位与参数见证，保留观察中的唤醒计数；它不代表宿主保存过AWAITING_RECEIPT请求，也不交付可用于Accept的请求。`NewFanoutAcceptRequest`和`NewAcceptRequest`要求当前代次处于AWAITING_RECEIPT。已接收定位和原接收链使用不同意图，公开描述或JSON不能恢复私有函数绑定。

构造只校验输入的attempt/token资格，不持有执行token或把旧可见时刻、唤醒计数当作当前许可。实际Start重新读取当前接收、容量及执行历史，复验原消息、完整快照、根证明、当前目标、fence、索引、保留期及固定预算，再决定当前attempt。合法容量或重试推进不会因旧观察中的计数不同而绕过或替代这些门禁。原生消息已退出时，领取还须满足对应分配代次的恢复条件，并核对原消费组。分片保持原消息标识。

构造、ResolveStartRequest及Description不访问Redis、读取时钟、登记、建组、订阅或取得业务容量，参数仅保留规范Base64正文的摘要与真实字节数。Source忙或已停止时仍可形成历史定位，不改变Source责任、停止或未决状态。wrapper、描述和数组为独立副本，默认JSON、格式化及slog保持不透明。宿主仍须管理通知generation、订阅及本地接收准入；纯构造不证明目标持续在线或业务已经开始。

## Fanout首次持久领取

`catalog.Start(ctx, startRequest)`沿本catalog精确原FANOUT_ONLY声明及完整RuntimeConfig执行一次领取。ctx须存活且剩余期限最多30秒。初始代次按当前原接收及重试历史领取，改派后首领按当前消息和首次Ready领取。改派后的同代次重试按原接收、完整RETRY、已退出的token及Worker退避领取，使用 `NewReceivedStartRequest` 重建当前定位。两者都沿同一物理分片递增原attempt与根fence，保留业务幂等键。原生执行已确认并删除消息时，同代次重试须复验现存消费组和完整Ready。已持久运行的执行可按同一个owner、fence与租约采用并加载载荷。请求的公开描述或历史接收事实不能替代当前权威。

同次Source责任覆盖两个marker、最新桶proof、普通根WAITING_CHILDREN只读复验、唯一当前Startup及完整登记候选、规范原快照成员和参数见证，再执行最终同桶命令。原九键二十三参数保持前缀，追加receiptChannel、notify、watch及有界packet和原PubSub命令，共十二键二十五参数。整个链条使用原总预算、单调耗时、RTT和时钟余量，不重新计时；最终首写前复验原合同、完整投递账和十字段消息、字段数、类型、TTL及共同精确整数。根的全部规范创建与投递批次字段须存在，相同字段总数不能替代字段集合。

初次RECEIVED须完整保留31字段、原接收者和可见时刻，receipt已退出、ready分数一致，且本片没有fence或lease。未到可见时刻返回NOT_DUE且不写。首次领取在真实已有Stream上按需建立自己的固定`redis-job-fanout`组，不创建空Stream；随后发布根fence=1、完整35字段RUNNING和attempt/token=1、owner、startedAt及leaseUntil，写leases、移除ready，最后只ACK本组原消息。共享Stream原消息及其它组PEL保留，不XDEL、DEL或trim。

完整同 owner 的 RUNNING 采用须复验原 fence、lease 索引、消费组、接收事实及尚未到期的租约。首代重试的原消息已退出时，原执行器可以只读确认已有租约，已取得本地窗口的持有者可以加载载荷。新建的本地持有者须取得有效的领取依据。采用保留最初startedAt和当前已持久leaseUntil，已完成续租可以推进该截止，采用动作本身不延长或复活租约。自己的固定组缺席也不补建。根允许已发布范围内的规范正fence历史。其它片的历史不授予本片执行权。

`FanoutStartResult.Description()`只显式交付完整六字段事实及原请求摘要，确定拒绝仅含Code并返回ErrFanoutStartRejected。持久命令取得连接前遇到原生池超时，返回 `ErrSourceBusy`。命令可能已经发出时，命令、解码、panic或异常退出为ErrFanoutStartUnknown，不自动重发、回滚或补齐。Unknown先关闭本catalog接收和领取准入、按原FID/seq/epoch/message保存独立StartPending，再传播可选普通Node保护，最后输出有限诊断。StartStatus的Active覆盖I/O、解释、defer和日志真实退出；取消和超时不提前释放Source。StopAccepting统一停止尚未取得发送授权的新接收和领取，已授权调用继续承担真实退出责任。

StartPending与AcceptPending各自保留独立列表，成功观察、元数据注销、wrapper复制和日志恢复均不清除旧未决或重开准入。本入口仅交付持久事实，不借业务permit、调用Handler、建立本地唯一业务责任或checkpoint，不自动续租、完成、重试或重分配；宿主须显式管理相应执行域和真实退出。

## Fanout重试前缀

同一原assignment、消息、Worker及私有领取链可以继续处理共同协议形成的RETRY历史。历史RECEIVED保留正attempt、token、上一attempt的startedAt及原receivedByExecutorId/receivedAt，owner和leaseUntil明确为空文本，resultCode为RETRY且resultSummary字段存在，总计37个规范字段。ready分数须等于当前startVisibleAt，lease与receipt成员须缺席，根fence精确等于保留token；原初次RECEIVED仍为未执行的31字段，不混用两种前缀。

没有当前容量字段时，重试可见时刻按原私有Worker定义的RetryDelayMillis反推完成时刻，须不早于上一attempt开始且不晚于当前Redis TIME。容量超窗可以使原执行提前开始，因此合法重试也可能早于最初receivedAt加MinScanIntervalMillis；仍须receivedAt不晚于真实startedAt，且startedAt严格早于当前重试可见时刻。存在当前容量字段时按其真实因果核对，不从已被覆盖的可见时刻反推旧完成。历史attempt须小于原MaxAttempts；尚未到期返回NOT_DUE。新attempt和token在首写前验证分别不越int32及MaxPersistentInteger，再各递增一次。随后沿原顺序发布fence、完整RUNNING及租约、leases和ready退出，最后只ACK自己的固定组。已有执行历史的消费组缺席时拒绝，不通过重建组掩盖消息责任损坏。

后续RUNNING保留37字段及RETRY历史，当前attempt、token、根fence、owner和lease索引须精确一致。ADOPTED仍只交付当前存活租约，不增加attempt/token或延长窗口；Execution只接受自身owner实际取得的token，后续显式续租和完成请求继续使用该值。每个FanoutAttempt保持单生命期，下一attempt须由新的owner承担；旧缓存、显式撤权或过期窗口不会因下一次领取恢复。

领取、上下文读取和续租只验证历史摘要字段存在及长度，不把resultSummary读取为新执行参数或复制进完整参数packet。领取使用原配置的摘要预算并受共同16MiB输入上限约束；连续投递仅按共同上限观察历史，保留不同节点的摘要配置边界。完整重试RECEIVED或后续RUNNING可以作为已发布前缀继续投递其它片，原快照、参数、消息、assignment、接收因果、fence与索引仍须一致；历史观察不授予执行权。

接收处理当前代次的首次持久接收。原代次重试依靠真实重试状态与Ready索引继续领取。连续投递可观察完整早终态前缀，并逐项证明根计数与所有原序分片分类相等。重试保留共享消息、其它组PEL、物理TTL与原StartPending；后部异常沿共同保护及独立未知责任处理。

## Fanout本地attempt

`catalog.NewFanoutAttempt(startRequest)`仅接受本catalog精确原FANOUT_ONLY声明及同私有Keyspace、完整RuntimeConfig的原领取请求，构造时没有本地执行权。纯构造不读取Redis或时钟，owner停止后新建句柄也不重新开放catalog准入。公开描述或JSON不能恢复原私有绑定。

`attempt.Start(ctx)`只尝试一次，ctx须存活且剩余期限最多30秒。单调起点在全部原读取、发送和日志之前固定，底层仍由`catalog.Start`执行同次当前门禁并交付持久事实。窗口取同次原leaseUntil、根WaitDeadlineAt及目标ValidUntil的最小截止减redisNow，再扣RenewRTTAllowanceMillis、ClockDriftAllowanceMillis及从原单调起点已经消耗的全部时间。巨大绝对纪元仅做精确差值，不转换为Duration；正差值还须落在MaxRuntimeDurationMillis内。

完整STARTED或ADOPTED只提供原持久事实；只有日志真实退出后本地窗口仍有效，`Checkpoint()`才可用。采用保留当次已确认的当前leaseUntil和最初startedAt；后续持久续租、节点心跳、状态读取或另一份历史回执不自动延长已有owner窗口。完整回执可与ErrFanoutAttemptExpired、ErrFanoutAttemptStopped或ErrFanoutAttemptCancelled共同返回，调用方应分别保留持久事实与本地执行结果。原总ctx在调用期间取消时永久撤回本地继续执行意图；调用结束后的业务ctx由受管执行层管理。

`Status()`交付Started、InFlight、Revoked、Expired、CancellationRequested、Remaining、Attempt和AttemptToken的独立值。Started只表示本owner已经尝试Start，不等同于远端分片已经RUNNING。InFlight覆盖本owner真实Start、LoadExecution、Renew及其终态日志，底层Source额度覆盖各自完整实际调用；catalog的StartStatus.Active和RenewStatus.Active分别描述对应Raw责任。Start或LoadExecution尚在交付时Checkpoint返回ErrFanoutAttemptBusy；Renew在途时业务仍只能使用原旧窗口，不能提前使用新回执延长执行。快照不提供持续授权。

`Revoke(false)`永久关闭本地门禁，`Revoke(true)`同时记录粘性协作取消。保护先于可能阻塞的诊断，状态锁不跨日志；它不强停命令或业务代码，也不写远端取消。`Wait(ctx)`以最多30秒预算等待该owner当前真实控制调用和日志退出，等待取消或超时不清除在途责任、原catalog未决或持久状态。

领取拒绝、Unknown、异常退出、撤权或过期后，该owner不能再次发送或恢复窗口。原Unknown继续由catalog保存独立待核对身份；等待成功不解除旧未知。此处的checkpoint仅检查已观察事实和本地单调门禁，不轮询远端；外部副作用仍须使用原token和稳定ExecutionKey实施fencing与业务幂等。

本owner不分配业务容量、维护跨owner物理分片去重、调用Handler、自动续租或完成。宿主须为同一物理分片管理唯一执行域和真实退出；默认JSON、格式化及slog保持owner私有材料不透明。

## Fanout业务上下文

`attempt.LoadExecution(ctx)`只接受自身Start已经建立且仍有效的原owner；ctx须存活且剩余期限最多30秒，全部读取进一步受原单调截止约束。未领取、失权或并发调用在网络之前拒绝。同一owner的Source与InFlight覆盖全部读取、解释、defer及最终日志，取消或等待超时不能提前归还责任。

首次加载沿同次两marker、当前桶根证明、普通根WAITING_CHILDREN、当前唯一Startup及完整目标、规范原快照、原参数与创建提交摘要，最后在桶内原子复验原消息、所有批次见证、fence、租约、类型及保留期。原attempt、token、owner和startedAt须与自身Start事实完全一致，leaseUntil须等于本owner最近一次完整采用的领取或显式续租事实。只读分支只允许既有RUNNING且自己的固定消费组仍存在，不创建组、不ACK、不改PEL、索引、TTL或持久状态。已受理读取失败先永久撤权；不产生新的持久Unknown，也不清除原StartPending。

原载荷经最终脚本逐字节复验后，再按MaxParameterBytes、严格Base64、JSON及本地原声明schema/codec冻结为Payload。全部解释、最终日志和原窗口复验通过后才发布Execution；日志堵塞同样消耗原窗口。成功重复加载只检查本地门禁并返回原冻结对象，不再读取或重新解释已变化的远端材料，后续心跳和新观察截止不会延长本owner。

`Execution.Description()`中的RunID为稳定派生ShardRunID，JobName及WorkerName均为分片Worker；LogicalFireAt、TriggeredAt和DefinitionRevision均为零，因为分片没有普通任务触发时刻或持久定义修订。Shard表示Fanout物理桶，ContractRevision、SchemaID、WireCodec和ProtocolVersion来自同次受检原分片。`Execution.FanoutContext()`显式交付FanoutID、RootRunID、SnapshotID、ShardIndex、ShardTotal、Seq、ExecutionKey、目标NodeIdentity与StartupID及AssignmentEpoch；普通Execution返回nil、nil。描述是独立值副本，默认格式化、JSON和slog不展开私有材料。

Execution的Checkpoint和CancellationRequested继续共享真实Fanout owner；复制上下文不能绕过撤权或粘性取消。描述及Payload仅提供数据，不代表持续授权，业务外部写入仍须使用原token及稳定ExecutionKey实施fencing和幂等。Fanout Execution.PrepareFanoutRoot在任何控制调用前拒绝递归Fanout。加载不自动调用Handler、借用业务permit、建立跨owner唯一执行责任、续租或完成。

## Fanout容量等待前缀

原接收链形成的Start请求可接续CONTINUE容量等待：当前RECEIVED分片的`capacityDeferredAt`须为有界规范正整数，不早于接收或已有attempt的开始时刻，也不能晚于同次服务器时间。该字段的原始文本、当前可见时刻与唤醒计数随领取材料冻结，并在最终桶脚本中逐字复验；ready索引必须精确指向当前`startVisibleAt`。容量历史不替代当前普通根、唯一目标、原快照、消息、参数、fence、租约或保留期门禁。

CONTINUE保持首段容量等待时刻。正常延后清除失联唤醒计数；严格快照超窗保留既有可见退避，非严格策略超窗可使当前目标立即可见并达到容量路由阈值。取得执行槽后，Start只有在全部门禁通过时才清除容量标记、归零唤醒计数并发布新fence；后部异常继续保留独立Unknown，不能自动补做或重放。沿同一原请求采用RUNNING记录仍保留原lease和token，不延长租约。

容量协调会改写可见时刻，领取又会清除容量标记；LoadExecution和完成校验沿真实接收、可见、开始与租约的因果关系核对，不从可见时刻反推已经消失的固定延迟或旧完成时刻。当前完成可同时核对仍在容量等待的兄弟RECEIVED分片，保留它们的目标、ready索引及执行历史，根计数仍须与全部真实终态逐类一致。收到过容量延后的业务可继续沿同次owner加载、续租、受管执行和完成；外部写入仍须使用原ExecutionKey和token实施幂等与fencing。显式容量提交见[Fanout持久容量延后](#fanout持久容量延后)，本能力不重新开放等待窗口或重分配目标。

完成校验也接受容量等待后的完整取消历史：取消动作可以保留`capacityDeferredAt`，但它必须不早于接收及已有执行开始、不晚于取消完成，当前保护动作、意图、精确字段、空owner及退出的恢复索引仍须完整成立。原生领取清除容量标记后保留的规范`readyWakeupCount`可作为已有运行、重试或终态的历史数据，范围为0至2147483647；该计数不能代替初次RECEIVED的容量证据，也不授予执行权。完成不会改写兄弟分片历史或重建已删除的收件消息。

连续投递可只读核对当前容量RECEIVED，以及提前启动后的运行、重试和执行终态。原Add参数继续逐字节匹配，历史结果摘要只检查存在与长度。原消息保留时，重试可继续由新的本地attempt领取、加载、续租并完成。原生已删除消息时，首代的新本地持有者须走完整的租约过期重试并取得新 token。已有 RUNNING 的只读回执本身不能开放新窗口。改派代次沿当前接收、owner、fence、消费组与租约另行核验。取消和兄弟完成同样沿真实接收与执行因果收口，不要求已提前执行的分片曾等待完整初始接收延迟。

## Fanout容量延后请求

`catalog.NewCapacityDeferRequest(observed)`从同私有Keyspace的完整RECEIVED观察冻结容量不足时的延后意图。分片须未持有owner或租约，目标NodeIdentity与StartupID、Worker、合同、schema及编码须匹配本catalog的原FANOUT_ONLY声明。原attempt及token历史保持不变；历史收到或重试收到的观察只提供定位材料，不能证明当前仍可延后。

`FanoutCapacityDeferRequest.Description()`交付三键八参数及有界历史见证。键依次为分片HASH、桶ready ZSET及Fanout根HASH；参数依次为FanoutID、seq、本地NodeIdentity、assignmentEpoch、MinScanIntervalMillis、FanoutCapacityWaitMillis、ReadyMaxWakeups及固定CONTINUE。入口不提供REOPEN模式，不能重新开放已开始的容量等待窗口。IntentDigest绑定完整RuntimeConfig与控制材料，请求最多MaxFanoutCapacityDeferRequestBytes（32KiB），不保留参数正文。

`catalog.ResolveCapacityDeferRequest(request)`只找回相同私有来源、完整配置及精确原声明的业务绑定。描述和数组为独立副本，默认JSON、格式化及slog不展开控制材料，公开JSON不能恢复私有请求。构造和解析不读取时钟、借用Source、访问Redis或改变接收门禁；Source忙或已停止接收时仍可处理历史材料。本入口不执行持久延后、创建收件组、订阅通知或授予执行容量，实际提交仍须重新复验当前状态和assignment。

## Fanout持久容量延后

`catalog.DeferForCapacity(ctx, request)`提交原`NewCapacityDeferRequest`冻结的CONTINUE意图。宿主须先确认本地接收准入仍开放且当前确因执行容量不足而不能开始业务；本入口不自动登记、续心跳或订阅，也不证明目标持续在线。冻结的NodeIdentity及StartupID只限定当前可调整的记录，不能替代宿主对Registry、订阅状态和本地容量的监督。结果不授予执行权或路由权。

请求须绑定同私有来源、完整RuntimeConfig及精确原FANOUT_ONLY声明，ctx须存活且剩余期限最多30秒。两marker和原普通根attempt复算后，最终同槽命令沿原三键八参数追加必要控制，共八键、至多三十参数及32KiB。改派代次额外绑定当前接收的消息坐标。参数正文、快照正文及历史摘要不进入容量RPC，持久校验只检查它们的存在及有界长度；消息不被读取、确认、删除或重建。

初次分配与改派后的当前分配均可延后。分片须仍为RECEIVED，目标、进程、合同、attempt及token须与请求一致。改派代次沿当前消息、接收、Ready 及物理 fence 接续，首投账只证明原分片位置。同代次的业务重试须保留完整RETRY历史、空owner与lease及原fence。当前ready须精确对应可见时刻，leases和receipts须已退出。根须仍为原COMMITTED批次，创建、当前投递账、提交事件、watch、规范终态计数、必要类型和保留期均须成立；读取后被换根也拒绝。校验覆盖当前分片及必要的有界根控制。所有可预测拒绝、时钟加法和保留期判断均先于首写，原固定等待截止不会因容量操作延长。

正常`DEFERRED`保留首个`capacityDeferredAt`，将`startVisibleAt`和ready分数设为同次服务器时间加MinScanIntervalMillis，唤醒计数归零。连续等待达到FanoutCapacityWaitMillis时，`CAPACITY_EXHAUSTED`交付原起点和经过毫秒数；严格快照保留既有可见时刻与唤醒计数，已有容量起点时零写入；其它策略将当前目标立即可见并设置ReadyMaxWakeups。超窗证据不会更换目标、累加失联证据或开放新容量窗口。实际Start仍须完整复验当前执行权，原消息已退出时不能靠容量延后重新取得执行。

`FanoutCapacityDeferResult.Description()`仅显式交付完整延后时刻、超窗证据或封闭拒绝码；确定拒绝返回ErrFanoutCapacityDeferRejected，畸形、额外字段及未知码整体成为ErrFanoutCapacityDeferUnknown，不交付部分事实。默认格式化及slog不展开控制材料。正常延后和容量超窗为INFO；失败原因按有限类别限频，不记录动态身份、正文或原异常内容。

`CapacityDeferStatus()`区分Accepting、Active及独立Unsettled。有效调用即使因关闭或Source忙而拒绝，Active仍持续到日志真实退出；已经借用的Source覆盖命令、解释、defer及全部诊断，调用取消不代表服务端停止。`StopAccepting()`关闭尚未获得发送授权的新容量调用；已授权调用保留真实迟到确认或未决责任。

发送后EOF、panic、异常退出或不明确回复先关闭本容量域及共同接收、领取准入，再保存原FID、seq、epoch、attempt、token和意图的独立Pending，并传播已绑定的节点保护，最后输出诊断。`CapacityDeferPending()`交付按这些坐标及数值token排序的独立有界描述。一次CONTINUE即使意图相同也可能再次改变可见性，因此不自动重发、补做或自行清账；其它阶段成功、复制wrapper、等待、诊断恢复及注销均不能清除未决或重新开放准入。

## Fanout续租请求

`catalog.NewRenewRequest(observed)`接受同私有Keyspace读取的完整RUNNING分片观察，按本catalog冻结的Worker声明核对owner、目标NodeIdentity与StartupID、schema、contractRevision及允许编码。attempt及token须为共同正精确整数，token最多MaxPersistentInteger；真实记录已经核对的稳定FID、seq、ExecutionKey及assignmentEpoch/count保持原值。公开描述、JSON、空记录或另一私有来源不能恢复请求。

FanoutRenewRequest.Description交付三键四参数及独立控制描述：键依次为原Fanout shard HASH、桶leases ZSET和桶roots ZSET；参数依次为FID:seq、owner、attemptToken及LeaseMillis。原本地声明、完整RuntimeConfig与私有来源保留在不公开的状态中，IntentDigest绑定配置和控制材料。请求最多MaxFanoutRenewRequestBytes（32KiB），不保存或复制参数正文、快照及消息正文；默认JSON、格式化与slog不展开私有材料。

`catalog.ResolveRenewRequest(request)`仅找回相同私有来源、完整运行参数和原精确声明的函数绑定。同形但重新构造的另一声明不能替换原函数。描述及数组是独立值副本，复制请求共享不可变状态，不调用Handler、取得permit或授予执行权。

本入口是纯请求构造，不读取时钟、确认marker、借用Source或发送续租。历史或已经过期的RUNNING观察仍可形成定位材料，原租约、fence、assignment及取消状态在实际持久操作时仍须重新复验；构造成功不证明当前仍持权，也不延长任何FanoutAttempt或Execution的本地窗口。该请求自身不提供命令重放、批量续租或自动监督。

## Fanout持久续租

`catalog.Renew(ctx, request)`接受本catalog精确原声明、私有来源和完整运行参数的FanoutRenewRequest。ctx须存活且剩余期限最多30秒；同次两marker只读复验后，沿原三键四参数前缀追加同槽当前控制门禁，总计六键二十二参数。固定控制文本先限额，不读取参数正文、快照或Stream。Source和RenewStatus.Active覆盖全部命令、解释、defer及终态日志，取消或等待超时不能提前归还真实责任。

分片须保持完整RUNNING字段、原Worker与来源合同、目标NodeIdentity与StartupID、assignmentEpoch/count、attempt、owner和token。根须保持原稳定身份且为COMMITTED或CANCELLING。HASH当前leaseUntil须严格晚于服务端TIME并等于leases分数，fence须精确等于原token，receipt及ready不得仍含本成员。固定类型、原watch、创建与投递进度、终态计数、字段完整性和物理保留期均在首写前复验；缺席或错位索引不能靠续租补造。等待截止按原committedAt与FanoutMaxWaitMillis精确派生，COMMITTED已经耗尽等待预算时拒绝。

改派后的有效租约沿新代次独立续期。上一尝试在过期前没有产生结果时可以保留空的业务历史；已经记录的 `RETRY` 与摘要必须完整成对。续租保持历史内容和实际消息，由当前 owner、token 和根 fence 决定是否更新截止。

单次TIME须在共同精确整数域内，now加LeaseMillis不得越界，新截止不得早于当前截止；过期租约返回LEASE_EXPIRED，不复活旧owner。成功只更新分片leaseUntil，再发布leases中FID:seq的同一截止，不改变token、attempt、assignment、最初startedAt、根watch、receipt、ready、参数、Stream或PEL，也不刷新物理TTL。已续期的完整RUNNING前缀可继续投递后批，采用仍须当前租约有效、未来跨度不超过LeaseMillis及原fence/索引/消息等完整门禁；历史过期前缀仅供连续投递观察，不授予执行权。

完整OK返回Code、RedisNow、LeaseUntil与CancellationRequested。分片已有非空规范cancelRequestedAt时携带取消事实；CANCELLING根须有完整当前保护时刻、游标、意图、原因和watch证据，并以原保护时刻形成取消信号。OK与取消可同时成立，当前分片的真实退出不能由取消入口假定；宿主须立即关闭本地继续执行业务的门禁，再管理真实退出。

STATE_MISMATCH、STALE_OWNER、LEASE_EXPIRED、IDENTITY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT、FENCING_REGRESSION、RETENTION_LIMIT及DEADLINE_EXPIRED均在写前以有限Code和ErrFanoutRenewRejected交付。四字段OK须整体满足规范时刻及精确租期加法；额外字段、未知类型、非法整数、命令错误或发送后异常整体为ErrFanoutRenewUnknown。Lua异常不回滚，可能已经更新HASH而leases仍为原分数，入口不补半索引、不重发。完整ACK不因返回前调用取消丢弃。

Unknown在任何可能阻塞的日志之前关闭本catalog新续租及新接收、领取准入，独立保存原FID、seq、assignmentEpoch、attempt、token、Worker与意图摘要；原节点工作链同时进入共同保护。`RenewStatus()`交付Accepting、Active和Unsettled，`RenewPending()`显式返回按FID、seq、epoch、token排序的独立待核对值切片。复制wrapper、成功观察、元数据注销、等待或诊断恢复均不清旧账或重开准入，原AcceptPending和StartPending保持独立。

`StopAccepting()`关闭新的接收与领取，已有RUNNING分片的独立续租仍可承担排干；续租自身Unknown关闭后不能借此重发。Raw续租结果只交付持久事实，不自动撤销或延长任何FanoutAttempt、Execution及其缓存窗口。已有owner首次加载时仍要求自身原lease与当前记录精确一致，后续外部Raw续租不能被旧回执自动采用。宿主须管理同一物理分片的唯一执行域、取消、安全点、业务幂等与fencing。本入口不提供本地owner自动续期、Handler调用、批量监督、完成或重分配。

## Fanout本地显式续租

`attempt.Renew(ctx)`沿原私有领取链、原精确声明和已确认attempt/token派生请求。ctx须存活且剩余期限最多30秒；只在原单调窗口仍活且本owner没有其它控制调用时受理，实际RPC期限再裁剪至旧窗口。原caller的取消永久撤回本地继续执行意图，派生RPC期限的释放不会撤销已经成功发布的新窗口。

同次Source和RenewStatus.Active覆盖两marker、持久续租、完整回复解释、附加只读权威以及Raw终态日志。确定错误、取消信号、旧窗口耗尽和异常退出均在Raw日志前先关闭本地门禁；SourceBusy及续租已关闭的早期拒绝也先保护owner。已确认的持久OK不会因后置只读失败、取消或窗口耗尽被转换为Unknown或丢弃。真正发送后的不明确结局继续保留原RenewPending及节点保护责任。

完整OK且无取消、旧窗口仍活时，追加当前桶根证明、普通根WAITING_CHILDREN及完整当前目标选举。新预算取当次LeaseUntil、当前根WaitDeadlineAt及目标ValidUntil的最小值减原续租RedisNow，再扣RTT和时钟余量，并从原调用前单调起点消耗全部I/O、解释、defer和日志时间。观测时刻须处于本次原整体预算和时钟余量内；绝对纪元只做精确差值，不转为Duration。只读链不读取业务参数或快照正文，缓存Execution保持原冻结载荷。

已有RUNNING目标可在DRAINING且持续心跳时排干，即使fanoutReady=false仍可证明原租约责任；原ACTIVE目标仍须就绪，FANOUT_UNREADY拒绝。此私有选举纳入同Node全部兼容存活Startup，以最高心跳修订证明原Startup仍唯一；新启动未就绪不能让旧启动绕过替换或歧义裁决。普通快照、新接收和Start仍要求ACTIVE且就绪，排干续租不开放新业务路由。

Raw日志退出后先复验旧窗口，再记录有限renewal_ack确认事件；该事件只确认持久事实。全部本地日志也真正退出后，锁内再次复验旧窗口、原caller、粘性取消及新预算，最后发布同owner的新窗口和leaseUntil。原startedAt、attempt和token不变。旧窗口一旦耗尽即永久Expired，晚到ACK、新心跳或远端更长租约不能恢复旧owner。

续租在途时Checkpoint及缓存Execution的安全点继续消费旧窗口；重复Renew、LoadExecution仍串行拒绝。Wait和Status.InFlight保持到本地最终日志真实退出，Raw责任可能已结束而owner仍在交付确认。完整持久成功可以与ErrFanoutAttemptExpired、ErrFanoutAttemptCancelled、ErrFanoutAttemptStopped或ErrFanoutAttemptRenewalAuthority同时返回，宿主须分别保留事实与本地执行结果。本入口不安装自动监督、不取得业务permit、不调用Handler或提交完成，唯一执行域、fencing与业务幂等仍由宿主管理。

## Fanout完成请求

`catalog.NewFinishRequest(observed, outcome)`从同私有Keyspace读取的完整RUNNING分片与原NewOutcome结果冻结完成意图。owner、目标NodeIdentity与StartupID、Worker、schema、合同、允许编码及正attempt/token须匹配本catalog原精确FANOUT_ONLY声明。历史已经过期的RUNNING观察仍只是定位数据，构造不读取时钟、借用Source、访问Redis、确认业务退出或授予完成权。

FanoutFinishRequest.Description显式交付原控制、结果及独立八键十四参数。键依次为shard、leases、ready、receipts、根HASH、roots/watch、completion和GC；参数依次为稳定ShardRunID、owner、token、Worker、ResultCode、保留摘要、MaxAttempts、定义原RetryDelayMillis、FanoutRetentionMillis、FANOUT、FanoutID、seq、assignmentEpoch及原Keyspace重新派生的ExecutionKey。Fanout重试延迟使用定义基数，不应用普通任务的RunID抖动；请求不提前推断是否会重试或进入哪一种根终态。

Outcome沿既有五种封闭结果码及16MiB合法UTF-8原输入上限；摘要按完整RuntimeConfig的MaxResultSummaryBytes在字符边界截断并独立冻结。控制材料单独受MaxFanoutFinishControlBytes（32KiB）限制，摘要单独最多min(MaxResultSummaryBytes, MaxRunFinishInputBytes)。允许配置较大摘要，不把整个请求误限为32KiB。IntentDigest绑定完整运行配置、原执行控制、结果码及最终保留摘要，大摘要不参与重复JSON转义。请求不保留参数或快照正文，修改描述数组不改变原意图，默认JSON、格式化及slog不展开身份、token或摘要。

`catalog.ResolveFinishRequest(request)`只找回原精确声明与函数，公开描述、JSON、另一声明或不同完整配置不能恢复绑定。复制请求保留相同不可变意图；纯请求不释放租约、不写结果或Completion、不增加根计数，也不证明Handler已真实退出。持久提交通过catalog.Finish显式执行；未知结局核对和执行监督仍由宿主管理。

## Fanout分片持久完成

`catalog.Finish(ctx, request)`显式提交原NewFinishRequest冻结的一次结果。调用前宿主须结束该attempt的业务副作用；本入口不建立业务permit、执行Handler或自动监督。原私有来源、完整RuntimeConfig与精确原Worker声明必须匹配，ctx须存活且剩余期限最多30秒。`StopAccepting`停止新接收和领取，已有责任仍可通过Finish排干。

同一次来源责任先只读核对布局及运行参数，再读取最小根身份，按RootRunID和正rootAttempt复算FanoutID；最终同槽脚本再次核对该attempt，防止读取后换根。当前分片必须仍为原owner、token、attempt、assignment及合同的RUNNING，租约严格晚于Redis时刻，根fence与lease索引一致，ready和receipt已经退出。根必须保持完整COMMITTED或CANCELLING；watch可以合法向后推进，其时刻不授予新租约。原执行消息已由共同Start确认或删除时，不重建、确认或删除消息。

请求公开描述保持共同八键十四参数。实际提交追加全部原序物理分片键及固定控制，共8+ShardTotal键、35个文本参数；成员同时受FanoutMaxMembers和1024上限限制。控制材料独立限2MiB，摘要仍遵守请求的独立预算。脚本核对全部成员的固定身份、完整创建及投递账、索引、保留期和实际状态分类，逐类对照五种根计数后才写入；业务参数、快照和历史结果摘要只检查存在与长度，不读取正文。当前支持初始assignmentEpoch为0、assignmentCount为1且未重分配、恢复或跳过的共同状态，其他形状确定拒绝。

RETRY且attempt小于原MaxAttempts时，退出执行租约，保存RECEIVED、空owner和空leaseUntil，再按定义原RetryDelayMillis发布ready；延迟不应用普通Run抖动。其他结果写入SUCCEEDED、FAILED、DEAD或CANCELLED并增加对应计数。CANCELLING强制CANCELLED，不开放重试。现有完整取消动作须保留原范围、时刻和意图，当前动作范围内的取消分片须匹配同一意图。最后一个物理成员按原失败策略及取消保护发布桶终态、固定保留期、GC与FANOUT_COMPLETED事件；普通WAITING_CHILDREN根的完成仍须独立协调。

兄弟分片可保留[容量等待历史](#fanout容量等待前缀)，包括取消前的容量时间及原生领取后保留的有界唤醒计数；这些字段只解释已有状态，全部执行、取消动作、物理终态计数及索引门禁继续成立。当前owner完成不清除兄弟历史，也不从裸桶终态取得普通根的完成权。

`FanoutFinishResult.Description()`在完整OK时交付State和RedisNow；确定拒绝仅交付Code并返回ErrFanoutFinishRejected。已发送后的异常或无法完整解释的回执返回ErrFanoutFinishUnknown；只读身份阶段异常返回ErrFanoutFinishVerification，不登记写入未决。全部可预测门禁和时刻加法先于首写；后部失败不回滚、补账、自动采用或重发。

`FinishStatus()`和`FinishPending()`独立交付完成域真实在途与未决，Pending按原分片、assignment、token及结果意图区分，同一attempt的不同结果不能折叠。Unknown在任何诊断前关闭新接收、领取与本完成域，并传播绑定的OrdinaryNode保护；成功、包装副本和注销不清除旧未决。Active覆盖有效调用至日志真实退出，包括容量或关闭拒绝；已经借用的Source覆盖全部读取、提交、解释、defer和日志，取消不代替退出。日志使用有限原因域并限频，恢复不重新开放未知责任，默认结果格式化不展开身份或摘要。

## Fanout本地单次完成

`attempt.Finish(ctx, outcome)`只沿本FanoutAttempt真实领取确认的原attempt、token及私有合同提交一次结果。outcome须来自NewOutcome，ctx须存活且剩余期限最多30秒，实际提交预算还受原本地单调窗口限制。宿主须先确保业务及defer真实退出；入口不会停止任意业务代码或等待派生子任务。

摘要准备在控制锁外完成，受理前再次核对旧预算、在途状态与调用取消。有效受理在任何Raw读取或诊断前关闭所有缓存Execution及owner副本的业务安全点；`Checkpoint()`返回ErrFanoutAttemptCompletion，后续Start、Renew、LoadExecution或第二次Finish不能重新开放业务或重放结果。该错误表示已经受理完成意图，不等于持久状态已经提交。输入及构造拒绝不消耗单次完成权，在途Renew或Load返回Busy时须等待其真实退出后再决定是否完成；普通StopAccepting仍允许已有责任收口。

协作取消在仍活的旧预算内固定为CANCELLED，摘要遵守原独立限额。显式Revoke(false)、续租Unknown、载荷读取失败、原调用取消或过期永久阻止本地完成；随后Revoke(true)不能把失权改成合法取消收口。取消标记不会延长旧窗口，也不能掩盖已耗尽的预算。持久CANCELLING仍由Raw脚本在最终同槽门禁内强制取消。

`Status()`分别交付CompletionRequested、CompletionConfirmed和CompletionUnknown。Requested在受理时发布，Confirmed在完整Raw OK返回后、本地确认日志之前发布；Unknown还沿相同原意图观察Raw已经发布的未决，因此阻塞诊断不能隐藏既有保护。已确认事实与原未决分别保留，成功不清除旧账。状态只保存有界意图坐标，不额外保留已交付的结果摘要正文。

完整迟到Raw ACK保持原事实，即使调用随后取消、旧窗口耗尽或本地日志仍在阻塞，也不改成假Unknown或重新开放业务。Raw Source责任与本地InFlight分别按实际退出结束；`Wait(ctx)`覆盖本地调用、解释、defer及确认日志，取消等待不抹去仍在运行的责任。正常完成输出INFO，已受理完成后的上下文拒绝不冒充权威异常。已发送Unknown仍在Raw诊断前关闭共同准入并传播绑定的OrdinaryNode保护；本入口不提供Handler监督、业务容量、物理分片唯一责任或自动核对。

## Fanout桶持久取消保护

`profile.RequestFanoutCancel(ctx, fanoutID, reason)`沿冻结来源和原稳定桶关闭新的分片执行权。fanoutID须为原32字符小写hex身份；reason须为1至4096字节、非全空白的UTF-8原文，不自动进入诊断。ctx须存活且剩余期限最多30秒；原profile、来源和输入在首次借用I/O前冻结。基础布局及运行参数必须确认，当前持久根仍须通过有界身份、来源和不可变合同复验；根缺席不重建。

取消保护不依赖当前Worker登记、共享任务定义、快照正文或分片参数，也不要求普通根租约或旧创建窗口仍有效。它只读取根元数据，再在原root/watch两键脚本内复验读取到的不变合同；读取与写入之间的来源、根attempt身份或合同变化整体拒绝。CREATING、COMMITTED及WAITING_CHILDREN均可进入CANCELLING；已有根终态只作零写观察。

首次保护在同一次根写入中保存CANCELLING、原取消原因、初始cancelCursor、完整意图及保护时刻，再发布watch。CANCELLING立即封闭共同协议的新attempt入口，watch后部异常仍保留保护态；显式重复也不自动补齐缺失或错位的watch。初次取消允许为尚无watch的根建立自己的持久取消索引，这不会确认旧创建流程或清除其未知责任。

运行中分片可以继续持有原owner、token和租约，真实退出时间由业务及后续状态机决定。因此活根及既有共享watch必须没有物理TTL；有限TTL返回RETENTION_LIMIT，不自动PERSIST或延长保留。保护不读取或取消分片，不确认inbox，不推进ready或leases，也不发布完成事件、GC、普通根终态或串行槽交接。

采用已有CANCELLING必须保留完整相同意图、原取消原因及保护时刻、合法当前cancelCursor和与nextWatchAt一致的watch。后续合法取消进度可以采用，不把游标重置为0；原因或任一完整RuntimeConfig参数变化都不能替换原意图，包括不进入共享指纹的本地参数。只有CANCELLING状态而缺少这些证据的既有记录不会被自动补齐或认作完整采用。

`FanoutCancelResult.Description()`以OK或ADOPTED交付CANCELLING、ShardTotal、CancelCursor、ProtectedAt及RedisNow；ALREADY_COMPLETED只交付当前根终态和观察时刻，不证明全部物理分片或普通根已收敛。确定拒绝码为NOT_FOUND、STATE_MISMATCH、IDENTITY_MISMATCH、INTENT_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT和RETENTION_LIMIT，返回ErrFanoutCancelRejected且不交付部分状态或时刻。只读观察不可用返回ErrFanoutCancelVerification，不发送保护；根命令发送后异常或回执无法完整解释返回ErrFanoutCancelUnknown，不自动重发。布局、配置、容量和上下文错误保留原类别。

来源额度覆盖实际读取、保护命令、解释、defer和最终日志真实退出，取消不提前释放额度。保护Unknown先保留OrdinaryNode独立任务未决并关闭准入，再输出有限诊断；成功采用和注销元数据都不能自动清账。关闭新执行权后，可显式读取并冻结取消批次，再调用CancelFanoutBatch处理完整现有分片；取消后的租约收敛、聚合及普通根终态仍需独立协调。

## Fanout取消批次元数据

`profile.ReadFanoutCancelBatch(ctx, fanoutID)`只读观察已完整保护的CANCELLING根及其当前批次。ctx须存活且剩余期限最多30秒，来源在入口冻结；基础及运行参数marker必须已经存在且匹配，读取不会创建或更改marker。根身份、来源、完整取消意图、原原因、保护时刻、watch及无物理TTL约束须成立，任一完整RuntimeConfig参数变化都不能替代原保护意图。

范围固定为原cancelCursor开始的`min(FanoutCleanupBatchSize, shardTotal-cancelCursor)`项，总分片不超过1024。根读取与批次原子观察之间游标变化返回ErrFanoutCancelBatchStale，不自动重新读新范围；不变合同变化整体拒绝。空剩余范围可以返回零项，不能据此推断所有物理业务已经退出。

观察只读取字段白名单：稳定seq/executionKey、当前target/startup/heartbeat revision、assignment epoch及次数、状态、attempt/owner/token/lease、inbox消息身份、origin、回执及唤醒次数、取消与完成时刻和结果类别。每个非空分片必须声明相同来源、当前协议及原根合同；错误后片不会留下可误用的前缀。字段独立上限和累计4MiB字符串预算共同限制工作，不读取snapshotPayload或parameterPayload，不要求当前Worker或普通定义存在，也不调用业务解码器。

`batch.Description()`显式交付根合同、snapshot、原范围、同次RedisNow、原ProtectedAt、NextWatchAt、声明计数及Action，并深拷贝Shards和Keys。Keys保持共同root/watch/completion/gc/receipts/ready/leases，随后逐片shard/inbox；Arguments保持fanoutId、原取消原因、终态保留期、原cursor、数量、固定inbox消费组和再扫描间隔。当前assignment与所派生inbox保持同一原子观察；这是历史材料，后续副作用前仍须重新复验当前门禁。

物理键干净缺席时对应Exists=false，只保留原seq和executionKey，并按共同规则以cancel占位定位inbox。缺席不证明从未发布、没有在途业务或允许直接计入取消；非空但缺来源、协议或合同的残缺终态不被升级为完整材料。声明计数也不替代全部物理分片终态证明。默认格式化、JSON和结构日志保持批次不透明，取消原因及控制令牌只在显式Description中交付。

根缺席、未取消、游标变化、身份或意图、来源、协议、存储、时钟、预算和保留门禁分别交付ErrFanoutCancelBatchMissing、ErrFanoutCancelBatchState、ErrFanoutCancelBatchStale、ErrFanoutCancelBatchIdentity、ErrFanoutCancelBatchIntent、ErrFanoutCancelBatchSource、ErrFanoutCancelBatchProtocol、ErrFanoutCancelBatchStorage、ErrFanoutCancelBatchClock、ErrFanoutCancelBatchLimit和ErrFanoutCancelBatchRetention。完整解释不成立为ErrFanoutCancelBatchRecord，真实读取或异常退出为ErrFanoutCancelBatchRead；布局、配置、容量和上下文错误保留原类别，均无部分结果。Source持续覆盖真实读取、完整解释、defer及最终日志，取消不提前释放责任；只读失败不会制造新的持久发布未决。

本读取入口不推进cancelCursor、不确认消息、不取消分片、不修改owner/token/lease，不发布完成事件或GC，也不完成普通根。持久取消可使用独立CancelFanoutBatch入口，最终物理终态收敛仍须独立处理。

### 取消动作修订与完整材料

Action.Revision是业务取消动作的精确修订，用于区分游标归零后的后续动作；初始状态只有在全部动作字段缺席时才成立，此时Action整体为零值。已有动作须同时包含cancelActionRevision、cancelActionPendingDigest、cancelActionCompletedDigest、cancelActionStartedAt、cancelActionCompletedAt、cancelActionStart、cancelActionCount、cancelActionNextCursor、cancelActionNextWatchAt、cancelActionCancelled和cancelActionSignalled。非初始修订须为正且不超过MaxPersistentInteger，pending与completed摘要必须是相同的完整小写SHA256。

开始时刻不得早于原保护，完成时刻不得早于开始或晚于本次RedisNow；原范围、后续游标和取消/信号数量须完整有界，末批后续游标为零。最后动作的NextCursor与NextWatchAt必须仍匹配当前根及watch。任一字段残缺、摘要不一致或发生未记录的新游标进展均返回ErrFanoutCancelBatchStorage，不为部分副作用补完成材料；畸形完整回执返回ErrFanoutCancelBatchRecord，不交付前缀。

Action只是同次历史控制观察，不证明各片当前仍符合动作后置条件，也不证明信号接收、业务退出或全部物理终态。冻结请求摘要包含完整Action，后续写入仍须精确复验当前修订和逐片权威；本读取入口不分配新修订，不写入动作意图或完成材料。

## Fanout取消批次请求

`profile.NewFanoutCancelBatchRequest(batch)`只接受本profile同私有Keyspace及完整RuntimeConfig的原FanoutCancelBatch。公开Description、JSON、外来来源和参数不同的profile均不能替代；同私有Keyspace及完整参数的新profile可以接入原观察。空材料或来源、配置不一致返回ErrFanoutCancelBatchRequest。

请求保留原根合同、snapshot、固定范围、观察与保护时刻、watch、创建及五类声明计数，全部逐片路由、assignment、状态、owner/token/lease、消息、信号和终态元数据，以及原共同七键、逐片配对键和七参数。覆盖旧batch或profile包装不会改变原请求。`request.Description()`交付独立Batch副本和IntentDigest，Shards及Keys深拷贝；默认格式化、JSON和结构日志不展开材料。

IntentDigest按明确长度边界绑定原布局fingerprint、完整运行配置与全部原观察，后片控制变化也形成不同意图。相同原观察重复构造得到相同摘要；不更新RedisNow、不延长原时间窗口、不读取正文、不访问Redis或推进取消。摘要仅标识请求，不能代替当前游标、assignment、动作身份与真实执行权威的复验，也不构成完成证据或游标归零后自动重放的许可。缺席与声明计数的边界沿用原观察，实际取消由独立CancelFanoutBatch入口复验，最终聚合须另行协调。

## Fanout有界持久取消

`profile.CancelFanoutBatch(ctx, request)`只接受同私有Keyspace及完整RuntimeConfig的原FanoutCancelBatchRequest，ctx须存活且剩余期限最多30秒。入口冻结原来源与请求，确认布局后借用Source；发送时保持原共同七键、逐片shard/inbox及七参数，追加原完整保护、协议、全部控制观察和固定动作摘要。原控制读取受4MiB累计字符串预算限制，包含JSON转义与结构开销的发送材料不超过MaxFanoutCancelApplyBytes（32MiB），分片不超过1024。不读取snapshotPayload或parameterPayload，也不要求当前Worker或普通定义仍存在。

脚本在首写前核对全部键类型、相关控制无物理TTL、原根合同及完整取消保护、snapshot、创建和五类声明计数、当前watch与规范时钟。新动作必须仍是原Action.Revision、原cursor、原NextWatchAt及原完整动作材料；每片来源、协议、稳定身份、当前target/startup/heartbeat revision、assignment、状态、attempt/owner/token/lease、消息及信号和终态元数据须与原观察一致。后片或尾部索引不成立时不改变前片。观察时Exists=false的分片仍缺少完整业务责任证明，返回INCOMPLETE，不创建残缺终态或加入取消计数。

完整现有分片中，AWAITING_RECEIPT、RECEIVED、RETRY_WAIT及AWAITING_CAPABILITY可直接取消；原消息存在时仅按原inbox和精确消息ID确认、删除，并退出原receipt、ready和lease成员。未投递且没有消息或索引的完整AWAITING_RECEIPT也是合法状态。分片保留原合同、参数和路由，写入CANCELLED、完成时刻、固定结果类别及本动作证据，owner清空、lease为零。已有合法终态不再次计数。

RUNNING只持久记录首次cancelRequestedAt，原已存在的取消时刻保持不变；owner、attempt、token、lease和对应租约索引全部保留，租约已到期也不能借此宣布业务退出。到期权威恢复及真实业务退出须独立收敛。取消数量与运行信号数量是本有界动作的分类结果，均不证明全部物理业务已经排干。

原CANCELLING保护始终保留。脚本先固定cancelActionPendingDigest及开始时刻，再处理各片，之后发布watch，最后在同一根写入发布取消计数、cursor、下一watch、修订加一及完整动作结果。中间页cursor为原start加count、watch为动作时刻；末页cursor归零、watch为动作时刻加MinScanIntervalMillis。修订不能超过MaxPersistentInteger，加法溢出在首写前拒绝。即使全部当前分片已取消，根仍保持CANCELLING；本入口不发布最终完成事件或GC、不完成普通根或释放串行槽。

已完整提交的同原请求可以显式核对采用：必须是原修订加一、同摘要和完整动作结果，当前根计数、游标/watch、每片原或预期后置及对应索引均成立。若某直接取消分片的原InboxMessageID非空且共享Stream仍存在，当前无法在不读取任意消息正文的前提下证明该消息已经消失，返回ADOPTION_UNAVAILABLE，不再次删除消息或改写动作。无原消息、原消息键当前干净缺席等满足全部后置的情形才允许采用。采用不清除原Unknown；较新的动作修订使旧请求即使遇到相同cursor也返回STALE。

`FanoutCancelApplyResult.Description()`显式交付Code、Revision、Start、Count、NextCursor、AppliedAt、NextWatchAt、Cancelled、Signalled及RedisNow，默认格式化、JSON和结构日志保持不透明。OK和ADOPTED必须有完整精确进度，确定拒绝只交付Code并返回ErrFanoutCancelApplyRejected。封闭拒绝包括NOT_FOUND、NOT_CANCELLING、STALE、IDENTITY_MISMATCH、INTENT_MISMATCH、SOURCE_MISMATCH、PROTOCOL_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT、RETENTION_LIMIT、INCOMPLETE及ADOPTION_UNAVAILABLE；空请求或来源、参数不同返回ErrFanoutCancelApplyRequest。

已发送后的传输错误、异常退出或畸形、矛盾回执整体为ErrFanoutCancelApplyUnknown，不交付局部结果、不自动重发。意外可能留下未完成动作，后续读取或显式重复均拒绝补账。完整迟到ACK继续交付实际已知事实，取消或等待超时不提前释放Source；真实发送、完整解释、defer和最终日志全部退出才归还额度。OrdinaryNode工作链的Unknown先保留独立未决并关闭准入，再输出有限诊断，已确认普通根等待、后续采用和元数据注销均不能自动清账。

## Fanout取消终态证据

`profile.ReadFanoutCancelFinalization(ctx, fanoutID)`取得取消后的全量持久记录证据。ctx须存活且剩余期限最多30秒，原基础与运行参数marker必须存在且匹配；读取不会创建或替换声明。根须仍为CANCELLING、cancelCursor为零、取消保护及Action完整，不能夹带既有expiry、cleanup或reconciled进度。状态、来源、完整配置、时刻、watch和物理保留门禁沿用原取消观察，不搜索其它命名空间或补齐缺失材料。

同次脚本读取最多1024个原序完整分片，独立核对root/watch、三个控制索引及全量记录。每片须属于原source/protocol及完整根合同，物理键存在且无过期时间，状态为SUCCEEDED、FAILED、DEAD、SKIPPED或CANCELLED，owner为空、lease为零、完成时刻为不晚于本次RedisNow的规范正整数、结果类别完整。每个原fanoutId/seq成员在receipts、ready及leases中均须缺席；相同bucket中其它批次的成员保留，不要求整个共享索引为空。

脚本按实际HASH状态逐类统计，并逐项等于根的SuccessCount、FailedCount、DeadCount、SkippedCount和CancelledCount。总数、取消信号、游标归零或租约到期都不能单独替代这些检查；RUNNING即使租约已经过期仍不能提供终态证据。缺席键和残缺终态不计入取消，不创建分片、不重写计数或删除索引。不读取snapshotPayload或parameterPayload，不要求Worker及普通定义仍存在，业务正文损坏不能改变控制证据的解释。

本读取固定全量count，普通ReadFanoutCancelBatch仍按FanoutCleanupBatchSize限制单页。全量证据是独立私有类型，不能通过公开Description或JSON反向构造普通FanoutCancelBatch以扩大取消批次权限。`proof.Description()`交付独立Batch及实际只读Keys，后者顺序为root、watch、receipts、ready、leases和全部原序shard；Batch内保留原共同键参数和逐片控制。Keys、Batch.Keys及Shards都深拷贝，默认格式化、JSON和结构日志不展开原身份、取消原因、路由或令牌。

原控制字段和累计4MiB字符串预算继续生效，回复须同时包含全量元数据及独立INDEXES_CLEAR标记，普通单页元数据不能冒充索引证明。未就绪、缺席、分类计数不符和残留控制索引分别为ErrFanoutCancelFinalizationNotReady、ErrFanoutCancelFinalizationIncomplete、ErrFanoutCancelFinalizationCounters和ErrFanoutCancelFinalizationIndexes；真实读取或异常退出为ErrFanoutCancelFinalizationRead，畸形完整回复为ErrFanoutCancelFinalizationRecord。原根记录、布局、取消保护、来源、协议、存储、时钟、预算和保留错误保留原类别，任一失败均不交付前缀或制造新的持久副作用未知。

Source持续覆盖真实marker、根及全量读取、完整解释、defer和最终日志，取消或等待超时不提前释放；取消后迟到的只读材料不作为证据交付。证据只描述同次历史持久记录，不证明所有旧Handler、I/O和defer已真实退出，也不授予最终发布、普通根完成或GC清理权。执行最终副作用前仍须复验当前全部门禁，Node既有未知和真实执行容量保持独立。

## Fanout取消最终请求

`profile.NewFanoutCancelFinalizationRequest(proof)`只接受本profile同私有Keyspace及完整RuntimeConfig的原FanoutCancelFinalizationProof。nil、空句柄、公开Description或JSON、其它来源及任一运行参数变化均不能替代原证据，返回ErrFanoutCancelFinalizationRequest；同私有Keyspace及完整参数的新profile可以接入。空profile返回ErrRuntimeProfile。

请求保留原完整终态证据和Action、Root控制及逐类数，固定有序Keys为root、watch、completion、gc、receipts、ready、leases及全部原序shard，共7+N项。Arguments固定原fanoutId、原取消原因和FanoutRetentionMillis，不传无关inbox或据此删除消息。IntentDigest以明确长度边界绑定独立请求类别、原布局fingerprint、完整运行参数、完整证据、全部键及业务参数。相同原证据重复构造得到相同摘要，后片控制、Action或原时刻变化形成不同意图。

构造只进行内存工作，不读写Redis或系统时间，不更新原RedisNow，也不确定实际FinishedAt或ExpireAt。实际首次发布时刻不会早于原观察，因此原RedisNow加保留期已超出MaxPersistentInteger时直接拒绝；恰好落在精确范围内只表示必要整数条件成立，执行仍须核对实际时刻及全部当前门禁。重复构造不延长保留窗口，历史采用也不能重新计时。

`request.Description()`显式交付完整Proof、独立Keys、原Arguments和固定摘要，各层Keys及Shards都深拷贝。覆盖原proof或profile包装不改变已经构造的请求；默认格式化、JSON和结构日志不展开证据、身份、原原因、时刻或令牌。本请求不发布根终态、完成普通根、清理GC或清除既有未知；历史持久证据和固定摘要均不能代替当前执行权威或所有旧业务的真实退出。

## Fanout取消最终发布

`profile.FinalizeFanoutCancel(ctx, request)`执行本profile同私有Keyspace及完整RuntimeConfig的原冻结最终请求。空或外来请求、任一配置变化均返回ErrFanoutCancelFinalizationRequest，不发送最终脚本。ctx须存活且剩余期限最多30秒，确认原运行参数后借用Source额度，额度覆盖真实发送、完整解释、defer及最终日志；取消不代表已经发送的Redis工作真实退出。

一次脚本接收root、watch、completion、gc、receipts、ready、leases及全部原序shard，共7+N键，最多1031键；固定25参数包含完整原Proof及摘要，控制JSON最多MaxFanoutCancelFinalizationBytes，即32MiB。首写前复验所有键类型与永久物理保留、根身份及取消保护、原Action修订和游标/watch、每片合同及完整当前路由/尝试/终态控制、五类实际计数，以及每片receipt、ready和lease索引均退出。缺席、仍在执行、稀疏记录、声明计数或历史证据均不能代替当前完整终态；不读取业务正文、快照正文或普通定义。

首写保存cancelFinalizationIntentDigest及第一次实际Redis TIME，随后发布FANOUT_COMPLETED事件与GC截止，最后一次HSET同时发布根CANCELLED、FinishedAt、ExpireAt、完整最终摘要及原事件ID。ExpireAt严格等于首次完成时刻加FanoutRetentionMillis，整个加法须保持共同精确整数；部分写入时根继续CANCELLING，不自动补齐、生成第二份事件或重新计时。全量只读终态证据也拒绝任何残存最终字段，不能构造另一份请求绕过部分发布。

完整8项确认交付FanoutCancelFinalizationResult，其Description包含Code、State、ShardTotal、ActionRevision、FinishedAt、ExpireAt、CompletionID及RedisNow。OK表示本次完整发布；ADOPTED只在同原意图、原固定时刻、完整当前根和逐片后置、原完成事件精确字段及GC截止全部成立时交付，不延长保留期或补证据。两者均不修改分片、不完成普通根、不释放串行职责、不标记reconciled，也不证明所有旧Handler、I/O和defer已经真实退出。默认格式化、JSON和结构日志不展开回执控制材料。

确定拒绝返回只有Code的回执及ErrFanoutCancelFinalizationRejected：NOT_FOUND、STATE_MISMATCH、STALE、IDENTITY_MISMATCH、INTENT_MISMATCH、SOURCE_MISMATCH、PROTOCOL_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT、RETENTION_LIMIT、INCOMPLETE、INDEX_MISMATCH或COUNT_MISMATCH。已发送后的异常、panic、Goexit或畸形/矛盾完整回复统一为ErrFanoutCancelFinalizationUnknown，无前缀结果或自动重放；关联OrdinaryNode在日志前关闭准入并保留独立未决，已知等待、后续严格采用或元数据注销不自动清除旧责任。Source容量拒绝为ErrSourceBusy，固定日志保留限频抑制数和恢复事件，不记录原原因、事件ID、身份、令牌或任意异常正文。

## 普通根取消完成请求

`profile.NewFanoutRootCancelRequest(finalized, errorType, summary)`只接受同私有Keyspace及完整RuntimeConfig的真实OK或ADOPTED最终取消回执。最终执行仅在完整确认后保留原私有请求关联；nil、空回执、公开Description、JSON、外来来源或确定拒绝不能构造普通根请求，返回ErrFanoutRootCancelRequest。同私有来源及全部参数的新profile可接入，空profile返回ErrRuntimeProfile。此入口依赖仍保留的原私有回执，不从裸桶终态重建完成权威。

errorType是宿主显式传入的业务分类，最多4096字节合法UTF-8，原文保留且不裁剪或转换大小写。精确WAIT_TIMEOUT对应普通根FAILED及结果码CANCELLED，精确JOB_DELETED对应普通根CANCELLED及结果码JOB_DELETED；其它分类（包括空字符串）对应普通根CANCELLED及结果码CANCELLED。构造不从原CancelReason文本推断分类。summary原始输入最多MaxRunFinishInputBytes，即16MiB，先验证UTF-8和输入预算，再按原MaxResultSummaryBytes在完整字符边界保留；摘要和分类均不进入默认日志。

请求固定原普通根Run、waiting、running、visible、任务waitq及completion六键。十一参数依次为rootRunId、fanoutId、rootAttempt、CANCELLED、errorType、FanoutMaxWaitMillis、保留摘要、rootJobName、RunRetentionMillis、VisibilityTimeoutMillis及原调度分片前缀。Description同时保留原最终请求摘要、完整最终确认、普通根状态和结果映射及独立IntentDigest；摘要绑定独立请求类别、布局fingerprint、完整运行参数、完整原最终证据、完整回执及全部业务材料。相同原确认和保留材料形成稳定意图，历史ADOPTED保留原FinishedAt、ExpireAt和CompletionID，不重新计时。

构造和Description均只做内存工作，不访问Redis或系统时钟，不决定普通根实际完成时刻与到期、不复验当前桶或普通根、不释放串行槽、不标记reconciled或清除Node旧未知。Description中的数组及确认按值复制，覆盖旧回执、最终请求或profile包装不改变已经冻结的普通根请求；默认格式化、JSON和结构日志不展开身份、原事件、业务分类或摘要。实际持久回填仍须独立当前桶后置、普通根身份/等待、删除取消fence、串行槽与保留门禁。

## 普通根取消持久完成

`profile.FinishFanoutRootCancel(ctx, request, waiting)`接入原FanoutRootCancelRequest与同私有来源及完整参数的FanoutRootWaitingRequest。waiting保留原普通根Worker合同、定义修订、owner/token、完整准备与提交意图和固定等待证据；桶分片的Worker合同不能替代普通根合同。两份材料须同根Run、fanoutId、attempt、快照、总数、原创建策略及目标合同，任一不符返回ErrFanoutRootCancelRequest且不发送Redis操作。公开Description、JSON或裸终态不能重建这份权威。

ctx须存活且剩余期限最多30秒，两阶段共享原预算。确认运行参数并借用Source额度后，先只读复验当前桶CANCELLED及原最终意图、全量终态与计数、索引退出、原事件和GC。只读脚本在同次Lua内先封闭非CANCELLED分支，不能重新进入最终发布首写路径；桶拒绝或读取异常均不发送普通根命令。额度持续保留到两阶段真实I/O、完整解释、defer及最终日志退出，取消不代表实际操作已结束。

当前完整桶确认还须与请求保存的原真实最终确认逐字段一致，仅允许Code变为ADOPTED及RedisNow自然推进。同原意图但完成时刻、到期、事件或其它确认历史被整体替换，返回BUCKET_REJECTED及STALE；当前观察早于原确认返回BUCKET_REJECTED及CLOCK_MISMATCH。这两类拒绝不发送普通根、不写桶或普通根，也不产生新的持久Unknown；当前桶内部自洽不能替代原历史关联。

普通根脚本使用原六键及definition、fences、leases，共9键；59参数保留原十一参数前缀，追加完整根控制门禁、动作摘要、桶最终确认、本次原剩余预算及封闭来源状态。等待入口明确选择WAITING_CHILDREN。首写前同槽复验普通根来源与旧合同、原attempt/token、单调fence、准备及等待/commit关联、原固定waiting分数、owner、可见/等待队列/lease责任、当前定义和删除fence、键类型、物理保留及精确时间加法。负向跨槽时刻差只允许ClockDriftAllowanceMillis，正向差还包含原剩余调用预算所能覆盖的两次RPC耗时，不重新取得预算。

当前入口只收尾完整WAITING_CHILDREN；FANOUT_CREATING或其它尚需建立独立收尾证明的状态返回NOT_WAITING。原SERIAL_QUEUE或DISCARD_IF_RUNNING角色必须仍持有本Run的running槽；同次首写前预检最多100个潜在队首，包括第一可开放项之后的有界候选，类型、来源、任务、修订、UTF-8控制材料、索引或物理保留冲突均拒绝。只有缺席、五种普通终态及无owner/lease的BLOCKED可以处理；其它活动或非终态返回HANDOFF_REQUIRED，保留原根和槽。候选保留自己的Worker及合同，不以当前升级定义替换历史路由。

缺席及终态残留只移除队列坐标，不改已有结果、事件或TTL。删除fence内的BLOCKED收口为CANCELLED/JOB_DELETED，第一合法的fence外BLOCKED回到QUEUED及统一visible索引；暂停等派发门禁仍由promoter和消费者复验。最多处理100项后仍有余量时，先将任务真实登记到持久reaping SET，再确认本次交接；宿主显式调用ReapMarkedJob继续推进。并行根保留独立串行槽、队列与reaping责任。交接不自动运行后继Handler，也不表示队列余量已经全部完成。

交接控制见证最多262144字节，JSON转义后的上限和新增时刻、摘要及事件余量在首写前核对。CompletionMaxLen必须容纳本次父根事件与全部删除子事件，不能由同次后续事件裁掉自己的完成证据；容量不足返回LIMIT且不写入。缺席或部分创建收敛及完整Fanout协调仍须独立连接。

显式errorType仍须符合当前事实：定义已删除或旧修订命中删除fence时要求JOB_DELETED；定义未删除时不能伪造同名结果。WAIT_TIMEOUT须原固定等待已届满，且不以超时覆盖截止前已经存在的普通取消信号；不相容返回POLICY_MISMATCH，不静默重写原请求的结果政策。

首次执行先保存完整动作意图和本次Redis首次时刻，发布普通completion事件、退出本根waiting，再持久发布普通根终态、摘要和原事件/保留截止。首次物理TTL使用原RunRetentionMillis的相对PEXPIRE，保持有界保留时长；之后才释放旧串行槽并执行已预检的有界交接，完整结束摘要及固定时刻最后发布。ExpireAt逻辑值严格等于首次FinishedAt加原RunRetentionMillis；物理TTL按本次服务端命令时刻建立，采用按脚本进入至当前时刻的毫秒边界核对。部分发布保留原意图，不补事件、TTL、槽、后继可见性或结束标记，不重新计时。

完整回执交付Code、State、ResultCode、FinishedAt、ExpireAt、CompletionID、RedisNow及交接信息。ProcessedQueuedRuns为本次处理的0至100项，CancelledQueuedRuns只计本次按删除fence收口的成员；HandedOffRunID只标识本次唯一开放的后继，WakeDelayMillis在开放时为0、否则为-1。ReapingDelegated表示余量已经持久登记，不能将其解释为余量已经完成。

OK表示本次全部收尾及交接确认。父根意图先于副作用，父根事件、终态与首次相对TTL先于旧槽释放及任何子Run终态或可见性；持久交接见证及完整结束标记最后发布。ADOPTED须同原完整意图、原根合同及结束标记、原完成事件精确内容、固定期限及物理TTL、普通索引退出和旧槽已释放全部成立；非空交接还逐项核对原控制投影、子事件、保留期、索引及持久委托，校验和不能单独替代完整后置。采用不执行写入、重新发布事件或延长TTL。裸父根终态不是本次动作的完整采用；后继已经合法执行、委托已经消费或其它后置无法完整复验时保守拒绝，不撤销新槽、业务结果或队列进度。

确定拒绝返回回执及ErrFanoutRootCancelRejected。BUCKET_REJECTED的BucketRefusalCode保留原最终桶类别；普通拒绝为NOT_WAITING、IDENTITY_MISMATCH、STALE_OWNER、FENCING_REGRESSION、STORAGE_MISMATCH、INTENT_MISMATCH、CLOCK_MISMATCH、RETENTION_LIMIT、LIMIT、POLICY_MISMATCH或HANDOFF_REQUIRED。桶真实读取或完整解释不可用为ErrFanoutRootCancelVerification；普通根已发送后的异常、panic、Goexit或畸形/矛盾完整回执整体ErrFanoutRootCancelUnknown，不交付前缀结果或自动重放。关联OrdinaryNode在底层日志前关闭共同准入并保留独立未决；已知桶完成、普通根裸终态、后续严格采用或元数据注销均不自动清除旧未知。

普通根完成仍不标记桶reconciled、不驱动GC，也不证明所有旧Handler、I/O或defer已经真实退出。默认格式化、JSON及结构日志不展开回执、身份、事件、摘要、时刻或令牌；固定阶段理由保留有限限频、抑制数和恢复事件。

## 创建态普通根取消完成

`profile.FinishFanoutCreatingRootCancel(ctx, request, beginning)`与等待态入口共享FanoutRootCancelRequest、完整桶只读复验及FanoutRootCancelResult。beginning须为同私有Keyspace及完整运行参数的原FanoutBeginRequest，传递真实Prepare确认、原普通声明和执行器、attempt/token、冻结目标快照、固定PreparedDeadlineAt及显式FailurePolicy。公开描述、JSON、另一根、配置或不同创建策略不能替代这份权威；不相容输入返回ErrFanoutRootCancelRequest且不发送Redis操作。

本入口明确选择FANOUT_CREATING。当前普通根须保留原owner与token、positive历史leaseUntil、原准备摘要、fanoutId/snapshotId/成员总数及CreateDeadlineAt；普通lease索引已经退出，creating waiting分数须精确等于原创建截止。历史普通lease已经过期仍可按已移交权威完成收尾，不能将保留的owner/lease字段当作仍有普通执行权。创建态当前根及索引仍须通过同槽source、旧合同、fence、当前定义/删除政策、类型、TTL、时钟与全部交接门禁。

完整桶后置及原真实最终确认历史门禁与普通等待根相同；即使当前桶仍可完整采用，原确认的完成时刻、到期、事件等历史变化或已知观察回退也不能取得普通根发送许可。

fanoutWaitingIntentDigest、fanoutCommitIntentDigest、fanoutCommittedAt、fanoutCompletionId和waitDeadlineAt五项须真正缺席，空串或零值也不作为缺省。已有任一部分等待转换证据时返回INTENT_MISMATCH，不补齐或绕过未完成的发布。来源状态不符返回NOT_CREATING。完整普通等待根使用FinishFanoutRootCancel；两种来源的完成意图不能相互替代采用。

显式WAIT_TIMEOUT以原CreateDeadlineAt届满为条件，不能重新取得FanoutMaxWaitMillis窗口；创建截止前已有普通取消信号时仍保留其取消归因。当前定义已删除或原修订命中删除fence时要求显式JOB_DELETED，其它结果政策同普通等待根；不相容返回POLICY_MISMATCH且不写入。

当前要求桶全部物理成员已经完整最终取消，适用于全部分片已经发布但桶尚未Commit，或桶已Commit而普通根尚未完成等待转换的情形。缺席桶、缺席或部分发布分片不能凭缺席推断没有在途职责，不创建终态stub或凑齐计数。普通根终态先于串行槽释放及有界队首交接，完整后置最后确认；原owner/token与lease历史保留，普通租约不会恢复。完整采用保持原事件与TTL，不回滚后续业务或清除原Unknown；对账、GC及物理Handler退出仍有独立责任。

## 创建计划发布只读观察

`profile.ReadFanoutCreatingPublication(ctx, plan)`使用同私有Keyspace及完整运行参数的原FanoutAddShardsRequest。plan保留真实Begin及Prepare确认、固定创建截止、完整成员顺序、参数计划摘要和分批边界；公开Description、JSON、相似来源或不同配置不能替代原计划。ctx须存活且剩余期限最多30秒，Source额度保留到真实读取、完整解释、defer及最终日志退出。

当前要求桶处于完整CANCELLING保护，cancelCursor为零，没有任何Commit首写、最终发布或回收进度。脚本在同次执行内复验原创建合同、原准备及Begin摘要、固定创建截止、计划字段、每个原批次摘要、全量物理成员和receipts/ready/leases索引；进行中的取消轮次须先走完原有界范围，不能拼接不同游标的观察。根和控制索引、已有成员须永久保留，物理TTL不能作为责任结束依据。

已确认批次必须有全部原成员，createdShardCount须精确等于完整批次之和；成员来源、协议、路由、原计划及批次摘要均须匹配。当前只接受未领取的AWAITING_RECEIPT或已实际取消的CANCELLED成员，拒绝租约、执行、消息或重分配进度及任何相关执行索引。未确认批次须当前全部物理缺席；若有任一成员，返回ErrFanoutCreatingPublicationUnconfirmed；已确认批次缺片、计划或计数矛盾返回ErrFanoutCreatingPublicationLedger，不补marker、计数或stub。

Description交付完整Batch控制观察、PlanDigest、PublishedBatches、PublishedShardCount和UnconfirmedAbsentShardCount的独立副本。最后一项只表示原批次未确认且当前物理缺席，不是历史从未发布或没有外部副作用的证明。观察不读取snapshotPayload或parameterPayload，也不重新计算存储正文摘要；它核对的是原计划绑定的发布控制账本，不能作为存储正文校验接口。

本入口不创建运行marker，不取消缺席成员、不写根终态、事件、GC或TTL，不清除Unknown或证明旧Handler退出。整个桶缺席仍拒绝，不能建立阻止迟到Begin的持久屏障。后续动作须在自己的同次当前门禁内重新核对原计划、保护及完整控制事实；只读观察和默认不展开的句柄不能独立取得执行或清理权。

## 创建取消批次请求

`profile.NewFanoutCreatingCancelBatchRequest(publication, batchIndex)`只接受同私有Keyspace及完整运行参数的真实FanoutCreatingPublication。原全量观察须包含至少一个未确认且当前缺席成员；全物理成员仍使用既有取消流程。公开Description、JSON、另一来源或不同完整配置不能替代原观察。

batchIndex是按原FanoutCleanupBatchSize划分的零起点编号，范围固定且不重叠。Description中的Start/Count只限定本次作用范围；Keys仍保留原root/watch/receipts/ready/leases及全部原序分片，共5+N个同槽预检坐标，不能裁掉范围外的责任。PresentCount、AbsentCount和AlreadyCancelledCount分别保留物理成员、当前缺席与已有取消终态；AbsentCount不是已经登记取消或历史从未发布的证明。

请求摘要绑定原完整配置、全量发布观察、固定坐标及本次范围，范围外控制变化也会改变意图。原观察的编码预算最多MaxFanoutCreatingPublicationBytes；非法来源、范围、配置或预算返回ErrFanoutCreatingCancelBatchRequest。Description交付独立副本，默认格式化、JSON及结构日志不展开身份、路由、原因或摘要。

当前入口仅构造请求，不读写Redis、不创建stub、登记缺席、补批次标记或计数、取消物理成员、发布根终态或GC。原观察和固定请求均不授予无需当前复验的动作权；有界持久动作由CancelFanoutCreatingBatch执行，匹配的最终化及普通根完成仍须分别连接。

## 创建取消持久有界动作

`profile.CancelFanoutCreatingBatch(ctx, request)`只接受同私有来源及完整配置的原FanoutCreatingCancelBatchRequest。ctx须存活且剩余期限最多30秒；确认原运行参数后借用Source额度，额度保留到真实I/O、完整解释、defer及最终日志退出。取消或等待超时不表示实际调用已经结束。

同次Lua先复验原全量创建发布观察、完整CANCELLING保护、NoCommit、固定创建截止、原计划及逐批Add账、全部成员控制与三个执行索引，再核对独立创建取消账。首写前检查完整范围外责任，实际作用只在原Start/Count。当前只支持已确认Add批次与未确认且全部物理缺席批次的组合；未确认Add已有片仍确定拒绝，不忽略这段部分发布。

本批真实AWAITING_RECEIPT成员才写入CANCELLED并增加原cancelledCount；已有取消终态保留原字段与时间。缺席成员只增加独立creatingCancelledAbsentCount，不生成Shard stub、不增加物理终态计数、不补createdShardCount、Add计划或批次标记。创建发布只读观察中的UnconfirmedAbsentShardCount仍表示未确认且当前物理缺席，不报告独立缺席登记进度，也不能替代动作账证明。

共同账摘要绑定原完整配置、创建计划及取消保护；固定清理批量和最多1024个批次限制全部账本工作。任一批次必须全无或有完整pending、开始时刻、完成证明与完成摘要；部分批次阻止其它范围继续。仅有策略主字段而没有完整批次、或物理片带本动作标记却缺少对应批次证明时也拒绝。不同固定范围的动作摘要必须互异，本动作标记对应的物理完成时刻须等于原批次证明。完整批次的物理动作归属、缺席数及全局独立缺席总数必须精确相符，不能只凭裸CANCELLED或一个摘要采用。

顺序为共同策略及本批pending意图先保存，再写本范围真实片终态，之后更新watch，最后同次发布物理取消计数、独立缺席计数和完整本批证明。后部异常留下未完成责任；不通过重放、另一批范围或旧观察补齐。根保持CANCELLING，不发布完成事件、GC或TTL，不改变普通FANOUT_CREATING根、owner/token、串行槽及真实业务责任。

返回FanoutCreatingCancelResult，Description以共同FanoutCancelApplyCode表达结局，并分别交付Cancelled、AbsentRegistered、AlreadyCancelled、原范围和时刻。OK表示本批完整确认，ADOPTED须同原请求及当前完整后置仍成立，保留原AppliedAt、NextWatchAt和计数，不重新取得watch窗口。后续合法跨批进展导致原全量后置无法核对时保守拒绝，保持新事实。新观察产生的不同意图不能替换已完成批次；宿主应保留原请求用于显式核对。

确定拒绝沿ErrFanoutCancelApplyRejected及单项共同Code；发送后的异常、EOF或畸形整体为ErrFanoutCancelApplyUnknown，先保护Node与独立未决账，再记录日志，不自动重发。后续完整采用及元数据注销不能清除此前Unknown。默认格式化、JSON及结构日志不展开身份、路由、摘要或时刻，固定有界日志保留抑制及恢复。

独立缺席账不满足既有全物理终态证明；当前ReadFanoutCancelFinalization仍要求每个物理成员完整终态，不可据两类计数相加绕过。匹配缺席证据的最终化、普通根完成、全桶缺席时阻止迟到Begin的持久屏障、对账及GC仍有独立责任。本入口也不证明旧Handler、I/O或defer已经退出。

## 创建取消全量最终观察

`profile.ReadFanoutCreatingCancelFinalization(ctx, plan)`只接受同私有Keyspace及完整运行参数的原FanoutAddShardsRequest，保留真实Begin、Prepare、固定创建截止和完整原序成员。ctx须存活且剩余期限最多30秒；只读取既有运行声明，Source额度保留到真实读取、完整解释、defer及最终日志退出。

同次Lua复验完整CANCELLING保护、零legacy取消游标、无Commit及最终发布意图、原创建计划和逐批Add账、全部物理控制与执行索引，再与取消动作共用同一有界账本门禁。全部固定清理范围必须有完整且互异的动作证明；物理成员必须真实CANCELLED，缺席成员必须在对应完整批次中独立登记。逐批物理归属、原完成时刻、缺席数、全局计数及最后watch均须精确相符。只有物理取消数与缺席总数相加等于ShardTotal不能替代这些事实，任一未处理、部分账本或孤立动作标记都拒绝。

返回独立FanoutCreatingCancelFinalizationProof。Description交付原全量Publication、LedgerDigest、BatchSize、PhysicalCancelled、AbsentRegistered、全部Actions及真实预检Keys的独立副本。Actions保留固定范围、IntentDigest、原AppliedAt、NextWatchAt和分别计数的Cancelled、AbsentRegistered、AlreadyCancelled；读取不重新取得watch窗口。默认格式化、JSON及结构日志不展开身份、路由、摘要或时刻。公开副本及JSON不能替代私有证据，也不能转换为既有全物理FanoutCancelFinalizationProof。

预检使用原5+N同槽键，N最多1024；只读控制材料和账本，不读取业务正文或重新计算载荷摘要。缺少完整批次返回ErrFanoutCreatingFinalizationNotReady，账本矛盾返回ErrFanoutCreatingFinalizationLedger，畸形完整响应返回ErrFanoutCreatingFinalizationRecord；读取异常返回ErrFanoutCreatingFinalizationRead，原计划或来源不符返回ErrFanoutCreatingFinalizationRequest，其它原创建发布门禁仍保留各自固定拒绝。

该证据要求至少一个独立登记的缺席成员，全物理取消继续使用既有流程。读取不补marker、账本或stub，不发布桶终态、事件、TTL或GC，不完成普通根或清除原有Unknown，也不证明旧Handler、I/O及defer已真实退出。最终发布由FinalizeFanoutCreatingCancel执行，普通创建根收尾由FinishFanoutCreatingCancelRoot显式执行。

## 创建取消最终请求

`profile.NewFanoutCreatingCancelFinalizationRequest(proof)`只接受同私有Keyspace及完整配置的真实FanoutCreatingCancelFinalizationProof。公开Description、JSON、另一来源或任一运行参数变化不能替代原证据；相同私有来源及完整配置可生成相同的固定意图。

请求保留完整Publication、共同账和全部固定Actions，最终坐标为原根、watch、完成流、GC及三个执行索引，加上全部原序Shard键，即7+N键，N最多1024。三个业务参数分别为原FanoutID、原CancelReason和FanoutRetentionMillis。IntentDigest绑定布局、运行参数、全部原证据、最终坐标及参数，范围外动作或原观察变化也进入摘要。

构造不访问Redis或读取时钟，不重新取得watch窗口，也不确定实际完成或到期时刻。原RedisNow已经无法在MaxPersistentInteger内容纳完整保留期时拒绝；控制证据的JSON预算最多MaxFanoutCancelFinalizationBytes。来源、配置或预算不成立返回ErrFanoutCreatingCancelFinalizationRequest，空profile返回ErrRuntimeProfile。

Description交付全部嵌套证据、键和参数的独立副本；默认格式化、JSON及结构日志不展开身份、原因、摘要或时刻。该请求不转换为既有全物理FanoutCancelFinalizationRequest，不发布桶终态、完成事件、TTL或GC，不完成普通根、标记对账或清除未知责任。持久最终发布由FinalizeFanoutCreatingCancel执行当前完整复验。

## 创建取消最终发布

`profile.FinalizeFanoutCreatingCancel(ctx, request)`只接受同私有Keyspace及完整运行参数的原FanoutCreatingCancelFinalizationRequest。ctx须存活且剩余期限最多30秒；确认原运行参数后借用Source，额度保留到真实I/O、整体解释、defer和最终日志退出。取消或等待超时不代表发送已经结束；完整迟到回执仍按真实结果解释。

同次Lua复验原创建合同、Prepare和Begin、原计划与逐批Add账、全部物理控制与执行索引，以及共同创建取消账的全部固定范围。除自然推进的当前Redis时刻外，全部原wire控制和完整Actions必须保持一致，范围外变化也拒绝。全量控制读取仍有原字节和成员预算，不读取业务正文或重新计算载荷摘要。预检使用7+N同槽键，N最多1024；物理取消数与独立缺席总数继续分开，缺席不生成Shard stub。

首次发布要求完整CANCELLING保护、无Commit、无任何已有最终意图、终态时刻或本根GC。先同次保存cancelFinalizationKind=CREATING、最终意图及开始时刻，再写FANOUT_COMPLETED完成事件与固定到期GC，最后同次发布完整CANCELLED、原FinishedAt、ExpireAt和最终完成证明。后部异常保留独立责任，不通过自动重发、补账或新观察完成半发布。完成流只唤醒；事件同时携带物理取消数、独立缺席数及共同账身份，桶终态不能代替普通根完成。

返回独立FanoutCreatingCancelFinalizationResult，使用共同FanoutCancelFinalizationCode表达结局。Description交付State、ShardTotal、PhysicalCancelled、AbsentRegistered、BatchCount、LedgerDigest、FinishedAt、ExpireAt、CompletionID和RedisNow；确定拒绝只有Code。ADOPTED须同原最终意图、完整当前账和控制、原事件内容、原GC及固定期限全部成立，保留原FinishedAt、ExpireAt和事件，不重新取得保留期。原时刻与保留期相加超过MaxPersistentInteger时在首写前拒绝。

只有专用最终采用组合允许只读复验已取消根及原最终字段；ReadFanoutCreatingPublication和ReadFanoutCreatingCancelFinalization仍严格要求CANCELLING及无最终意图，不能因采用能力扩大普通观察域。原独立证据和完整确认保留私有关联，公开Description、JSON或裸CANCELLED不能成为完成证明；该结果也不转换为既有全物理FanoutCancelFinalizationResult。

已发送后的I/O、panic、Goexit或畸形整体回执沿共同ErrFanoutCancelFinalizationUnknown先保护Node，再输出有限诊断。确定拒绝返回ErrFanoutCancelFinalizationRejected，非法请求返回ErrFanoutCreatingCancelFinalizationRequest。不清除旧Unknown、不完成普通根、标记reconciled或删除数据，也不证明旧Handler、I/O或defer已经真实退出；普通创建根须继续通过独立请求及FinishFanoutCreatingCancelRoot收尾。

## 创建取消普通根请求

`profile.NewFanoutCreatingCancelRootRequest(finalized, errorType, summary)`只接受同私有Keyspace及完整运行参数的真实FanoutCreatingCancelFinalizationResult OK或ADOPTED确认。公开Description、JSON、确定拒绝、另一来源或任一配置变化不能替代原确认。原独立最终请求、全部物理与缺席责任及真实完成确认保留在私有关联中，不转换为既有全物理证明。

返回独立FanoutCreatingCancelRootRequest。请求冻结原普通根run、waiting、running、visible、waitQueue和completion六键，以及原runID、fanoutID、attempt、CANCELLED、errorType、FanoutMaxWaitMillis、summary、jobName、RunRetentionMillis、VisibilityTimeoutMillis和分片prefix十一参数。IntentDigest绑定完整配置、原独立最终请求、全部Actions、真实确认及显式普通结果；范围外最后一批动作变化也进入意图。

errorType最多4096字节且须为合法UTF-8，summary输入最多MaxRunFinishInputBytes，再按MaxResultSummaryBytes在完整UTF-8字符边界保留。仅精确WAIT_TIMEOUT选择普通根FAILED，其它选择CANCELLED；仅精确JOB_DELETED选择同名ResultCode，其它为CANCELLED。不从桶CancelReason推断业务政策，也不裁剪分类文本后改变其含义。

Description交付完整值及数组副本，原公开wrapper替换和副本修改不能改变已冻结请求。默认格式化、JSON及结构日志不展开身份、业务摘要或完成事件。空材料、来源、配置、确认或输入不成立返回ErrFanoutCreatingCancelRootRequest，空profile返回ErrRuntimeProfile。

构造不访问Redis或读取时钟，不重新计时、不取得当前桶或普通根完成权威，不完成普通根、释放串行槽、标记reconciled或清除旧Unknown。匹配原Begin权威的持久收尾由FinishFanoutCreatingCancelRoot执行；桶终态或请求存在也不证明旧Handler、I/O及defer已经真实退出。

## 创建取消普通根持久完成

`profile.FinishFanoutCreatingCancelRoot(ctx, request, beginning)`消费原FanoutCreatingCancelRootRequest及原真实Begin和Prepare。私有来源、完整运行参数、原定义、完整创建选择及owner/token必须一致；公开描述或另一份同名根不能取得收尾权。该入口使用独立结果类型，不将缺席责任转换为全物理取消证明。

ctx须存活且剩余期限最多30秒，覆盖两阶段实际I/O、整体解释、defer及最终日志。先在同次Lua中限定桶已完整CANCELLED，再只读复验原最终意图、全部物理与独立缺席账、原完成事件、GC及固定期限。完整结果必须与原真实确认逐字段相同，仅允许Code变为ADOPTED及RedisNow自然推进；原完成历史被替换或观察时刻倒退均拒绝。桶复验失败或预算已失效不发送普通根，也不产生持久Unknown。

随后普通槽脚本独立核对原owner/token、定义fence、串行槽及创建等待责任，沿原固定创建截止和显式错误政策完成根。部分Prepare、waiting或Commit转换保守拒绝，不重开普通租约或重设截止。普通根终态先于旧槽释放和最多100项队首交接，余量持久委托reaper；候选门禁、字节预算及完整交接后置与普通根取消完成一致。

返回FanoutCreatingCancelRootResult，其Description沿共同FanoutRootCancelResultDescription交付终态、完成事件、固定期限及有界交接结果。严格采用须原意图、原根结果和完整当前交接后置全部成立，保持原事件与TTL；部分副作用保留责任，不自动补写或重发。确定拒绝返回ErrFanoutRootCancelRejected，桶拒绝同时交付BucketRefusalCode；非法材料返回ErrFanoutCreatingCancelRootRequest，桶读取异常返回ErrFanoutRootCancelVerification。

普通根已发送后的I/O、panic、Goexit或畸形整体回执返回共同ErrFanoutRootCancelUnknown，先保护Node再输出有限阶段诊断。Source额度保留到实际操作与日志退出，完整迟到回执仍按真实结果解释。成功或显式采用均不清除旧Unknown、不标记reconciled或删除桶，也不证明旧Handler、I/O及defer已真实退出；对账与清理仍有独立责任。

## 整桶缺席创建取消屏障

`profile.NewFanoutAbsentCreationCancelRequest(beginning, reason)`只接受同私有Keyspace及完整运行参数的原FanoutBeginRequest。它保留真实Prepare、完整冻结快照与原创建选择，不要求Begin已经成功，也不把未确认创建转换为已确认Begin、Add计划或物理取消证明。reason为1至4096字节且非全空白的合法UTF-8文本，保持原文；该原因只说明关闭创建的意图，不替代普通根完成时的显式结果政策。

请求冻结root、watch、GC、receipts、ready、leases及全部原序Shard，共6+N键，N最多1024。22项参数保留原完整20项创建材料，再追加原因与屏障摘要；完整配置、原Begin、全量坐标及参数共同进入完整SHA256。控制JSON最多MaxFanoutAbsentCreationCancelBytes，即4MiB。构造不访问Redis或读取时钟，不确认当前缺席或决定保护时刻；Description交付独立副本，公开描述、JSON及默认格式化不能替代私有关联。

`profile.CancelAbsentFanoutCreation(ctx, request)`先只读复验原普通根仍处完整FANOUT_CREATING、原owner/token与定义fence、串行槽、Prepare及原waiting截止均匹配，五项waiting或Commit转换证据必须真正缺席。原截止已经届满、定义已删除或已有普通取消信号均不阻止关闭创建，但本动作不选择或改写普通结果。原普通根证明失败、预算失效或读取异常不发送桶动作，不产生新的持久Unknown。

桶内同次复验6+N键的类型与永久控制保留；全部原序Shard须物理缺席，本批次的receipt、ready及lease成员和GC坐标也须缺席。首次动作还要求root及本批次watch坐标缺席，已有创建、取消或孤立watch不能由本入口接管。共享索引内其它批次保持原样。两阶段时刻差受原剩余预算和ClockDriftAllowanceMillis限制，不重新取得创建窗口。

第一条持久写入即保存完整原合同、原Begin及Prepare摘要、固定创建截止、显式原因和独立屏障意图，并将桶置为CANCELLING；物理取消数、已创建数及游标保持零。随后登记原保护时刻的watch，最后发布完整屏障确认。部分副作用保留保护和未知责任，不自动补写或重发。屏障不生成Shard stub、片终态、完成事件、GC或桶最终态，不完成普通根；当前缺席也不证明从未发布或旧Handler、I/O及defer已经退出。

返回独立FanoutAbsentCreationCancelResult。Description交付共同FanoutCancelCode、State、ShardTotal、ObservedAbsent、ProtectedAt、NextWatchAt和RedisNow；ObservedAbsent只是本次全量控制门禁内的当前缺席数。普通根的确定拒绝使用STATE_MISMATCH并保留RootRefusalCode，桶拒绝使用共同固定类别，均返回ErrFanoutCancelRejected。ADOPTED须同原屏障意图、完整合同、原保护与watch时刻、完整标记、规范字段集合及全部当前缺席后置一致，零写入并保持原时刻；后续进度或残缺记录保守拒绝。

ctx须存活且剩余期限最多30秒，Source额度覆盖真实两阶段I/O、整体解释、defer及最终日志。读取异常返回ErrFanoutCancelVerification，非法请求返回ErrFanoutAbsentCreationCancelRequest；桶已发送后的I/O、panic、Goexit或畸形整体回执沿共同ErrFanoutCancelUnknown先保护Node，再输出有限阶段诊断。完整迟到回执仍按真实结果解释，成功及显式采用均不清除旧未知或标记对账。最终发布由独立请求及FinalizeFanoutAbsentCreationCancel执行，普通根收尾与GC仍须独立接线。

## 整桶缺席取消最终请求

`profile.NewFanoutAbsentCreationCancelFinalizationRequest(protected)`只接受同私有Keyspace及完整运行参数的真实FanoutAbsentCreationCancelResult OK或ADOPTED屏障确认。公开Description、JSON、裸CANCELLING、确定拒绝、另一来源或任一配置变化不能替代原确认；原Prepare、Begin及全量屏障意图保留在独立私有关联中，不转换为Add计划或其它物理取消证明。

请求保存Original完整屏障描述和Confirmation真实确认，最终坐标为原root、watch、completion、GC、receipts、ready、leases及全部原序Shard，即7+N键，N最多1024。三个业务参数依次为原FanoutID、原CancelReason及FanoutRetentionMillis。IntentDigest绑定完整配置、原全部屏障合同及参数、真实确认和全部最终坐标；相同公开确认不能掩盖不同原意图，较晚采用保持原保护时刻并保留其真实观察时刻。

构造不访问Redis或读取时钟，不决定实际完成时刻、不重新计时或取得当前最终发布权。已知RedisNow无法在MaxPersistentInteger内再容纳原保留期时拒绝，完整控制JSON最多MaxFanoutCancelFinalizationBytes，即32MiB。Description交付全部标量、数组及两层键集合的独立副本，修改副本或公开wrapper不会改变原材料；默认格式化、JSON及结构日志不展开身份、快照、原因、摘要或时刻。

输入、来源、配置、确认或预算不成立返回ErrFanoutAbsentCreationCancelFinalizationRequest，空profile返回ErrRuntimeProfile。该请求只提供冻结与检查，不发布桶最终态、完成事件、TTL或GC，不完成普通根、标记对账或清除旧Unknown。实际最终发布由FinalizeFanoutAbsentCreationCancel执行，普通根收尾仍须独立接线。

## 整桶缺席取消最终发布

`profile.FinalizeFanoutAbsentCreationCancel(ctx, request)`只接受同私有Keyspace及完整运行参数的原FanoutAbsentCreationCancelFinalizationRequest，沿已确认的独立屏障收敛当前桶域。公开描述、JSON或裸CANCELLING不能替代原Prepare、Begin、完整屏障及真实确认。ctx须存活且剩余期限最多30秒，Source额度保留到真实I/O、完整解释、defer及最终日志退出。

同次Lua核对原完整合同与快照控制、Begin及Prepare摘要、原创建截止、规范屏障字段集合、零物理及创建计数、全部原序Shard和执行索引当前缺席。原保护时刻、watch与完整屏障历史须保持真实确认的值，当前时刻不得早于原确认观察；即使当前屏障内部完整，整体改写的历史仍拒绝。缺席根返回NOT_FOUND且不重建；已有物理片、执行索引、额外字段或部分屏障保留原责任。最多7+1024个同槽键、28参数，控制字段累计读取最多4MiB，不读取分片业务载荷。

首写前核对完成流与GC及全部控制坐标的类型、永久物理保留和精确时刻加法。首次要求完整CANCELLING、无任何已有最终意图及本根GC；先保存cancelFinalizationKind=ABSENT_CREATION、最终意图与开始时刻，再写FANOUT_COMPLETED完成事件和固定到期GC，最后同次发布完整CANCELLED及结束证明。absentCreationCancelledCount独立保存全部缺席成员数，cancelledCount继续为零；缺席不生成Shard stub或物理片终态。完成事件同时携带独立缺席数及原屏障身份，事件只用于唤醒，不替代普通根完成。

返回独立FanoutAbsentCreationCancelFinalizationResult，共同FanoutCancelFinalizationCode表达结局。Description交付State、ShardTotal、AbsentRegistered、原ProtectedAt、FinishedAt、ExpireAt、CompletionID和RedisNow；确定拒绝只有Code。ExpireAt严格等于首次FinishedAt加原FanoutRetentionMillis，超出MaxPersistentInteger在首写前拒绝；GC负责表达逻辑到期，本入口不设置根的物理TTL或执行清理。

ADOPTED须同原最终意图、ABSENT_CREATION种类、原完整屏障及全部当前缺席、独立计数、固定时刻、原完成事件全部内容与GC均成立。采用保持原ProtectedAt、FinishedAt、ExpireAt及事件，零写入，不重新计时。部分意图、事件、GC或结束标记不补写；完成流不可追加等命令异常可能保留已发布意图及CANCELLING，不能通过自动重发取得另一份完成结果。

非法请求返回ErrFanoutAbsentCreationCancelFinalizationRequest，确定拒绝返回ErrFanoutCancelFinalizationRejected。已发送后的I/O、panic、Goexit或畸形整体回执沿共同ErrFanoutCancelFinalizationUnknown先保护Node，再输出有限诊断；完整迟到回执仍按真实结果解释。成功和显式采用都不清除旧Unknown、不完成普通根、标记reconciled或删除数据，也不证明旧Handler、I/O或defer已经退出。匹配此独立确认的普通根收尾、对账和GC仍须各自核对。

## 整桶缺席取消普通根请求

`profile.NewFanoutAbsentCreationCancelRootRequest(finalized, errorType, summary)`只接受同私有Keyspace及完整运行参数的真实FanoutAbsentCreationCancelFinalizationResult OK或ADOPTED。公开描述、JSON、确定拒绝或另一来源不能替代原确认；原独立最终请求、屏障、全部成员及真实Begin和Prepare保持私有关联，不转换为旧物理取消或Add计划证明。

请求冻结原普通根run、waiting、running、visible、waitQueue及completion六键，参数仍为原runID、fanoutID、attempt、CANCELLED、errorType、FanoutMaxWaitMillis、summary、jobName、RunRetentionMillis、VisibilityTimeoutMillis及原分片prefix。IntentDigest绑定完整配置、原独立最终请求及其全部成员、完整最终确认与显式普通结果；相同公开确认不能掩盖不同原意图。

errorType最多4096字节且须合法UTF-8，summary输入最多MaxRunFinishInputBytes，再按MaxResultSummaryBytes在完整字符边界保留。仅精确WAIT_TIMEOUT选择普通根FAILED，其它为CANCELLED；仅精确JOB_DELETED选择同名ResultCode，其它为CANCELLED。不裁剪分类文本或从原桶取消原因推断普通结果，当前政策是否适用仍须实际收尾时复验。

Description交付全部标量及数组的值副本，修改副本或公开wrapper不影响原材料；默认格式化、JSON及结构日志不展开身份、原因、摘要或事件。输入、来源、配置、确认或控制预算不符返回ErrFanoutAbsentCreationCancelRootRequest，空profile返回ErrRuntimeProfile。构造不访问Redis或读取时钟、不重新计时、不完成普通根、释放串行槽、标记reconciled或清除旧Unknown；实际普通创建根收尾由FinishFanoutAbsentCreationCancelRoot执行。

## 整桶缺席取消普通根持久完成

`profile.FinishFanoutAbsentCreationCancelRoot(ctx, request, beginning)`消费原独立普通根请求及原真实Begin。私有来源、完整配置、完整Begin选择、Prepare及原普通声明必须相同，原owner/token和固定创建截止保持；公开副本或同名根不能替代原权威。新结果保留自身私有关联，不转换为物理取消或其它创建缺席证明。

ctx须存活且剩余期限最多30秒，两阶段共享原预算。先在同次Lua中限定桶现存且为CANCELLED，再只读核对原ABSENT_CREATION完整最终意图、独立缺席数、原全部屏障、成员与执行索引当前缺席、完成事件、GC及固定期限，只能完整ADOPTED或拒绝。当前最终结果还须与原真实确认逐字段相同，仅允许Code变为ADOPTED及RedisNow自然推进；完整但被整体替换的完成时刻、事件等历史返回BUCKET_REJECTED/STALE，观察回退返回BUCKET_REJECTED/CLOCK_MISMATCH。读取失败或预算已失效不发送普通根，也不产生新的持久Unknown。

随后共享普通创建根的9键59参数控制脚本，独立复验当前owner/token、定义fence、原串行槽与创建等待、固定截止和显式结果政策。五项waiting或Commit转换证据必须真正缺席，部分转换不补齐；历史普通租约已过期仍可沿已移交权威完成，但不会恢复普通执行权。普通根终态先于旧槽释放和最多100项队首交接，余量持久委托reaper；候选预算、字节门禁、真实后继可见性及完整后置规则与普通根取消收尾一致。

返回独立FanoutAbsentCreationCancelRootResult，Description沿共同FanoutRootCancelResultDescription交付普通终态、原完成事件、固定期限和有界交接信息。严格采用核对原意图、普通根结果及全部当前交接后置，保持原事件和TTL；部分副作用保留责任，不自动补写或重发。确定拒绝返回ErrFanoutRootCancelRejected，桶拒绝另交付BucketRefusalCode；非法材料返回ErrFanoutAbsentCreationCancelRootRequest，只读不可用返回ErrFanoutRootCancelVerification。

普通根已发后的I/O、panic、Goexit或畸形整体回执返回共同ErrFanoutRootCancelUnknown，先保护Node再输出有限阶段诊断。Source额度保留到两阶段真实I/O、整体解释、defer及最终日志退出；完整迟到回执仍按真实结果解释。成功、严格采用或元数据注销均不清除旧Unknown，不标记reconciled、删除桶或证明所有旧Handler、I/O及defer已经退出；对账和GC仍有独立责任。

## Fanout根记录只读投影

`layout.ReadFanoutRoot(ctx, fanoutID)`按原32位小写hex身份自动选择稳定桶，读取共同的二十三个根控制字段。
它先只读核对既有基础布局，再在同一Lua脚本内执行字段长度预检及HMGET，不创建marker、不修改根或搜索其它桶。
ctx须存活且剩余期限最多30秒，来源额度保留到真实命令、完整解释和终态日志结束。
只有根键干净缺席才返回nil、nil；错误类型、残缺HASH、外来记录或预算拒绝不被当作缺席。

FanoutRootRecord.Description显式交付来源、桶、批次状态、根Run与attempt、根任务与调度分片、Worker合同、codec、分片数量、
投递及能力/取消/清理游标、回执期限和重发上限、终态保留截止、对账时刻、取消原因及创建截止。
ReceiptTimeoutMillis使用毫秒，其它At字段保留原Redis纪元毫秒，不转换为本地时钟或启动计时器。
投影不包含snapshotId、snapshotPayload、分片参数、聚合结果计数或其它未声明HASH字段，不能据此重建完整根载荷。
Description返回独立值，默认格式化和结构日志保持不透明，取消原因不会被自动记录。

记录fanoutId须等于查询身份，并与根Run及正int32 attempt按原FanoutID规则派生的结果完全一致。
rootJobName须按冻结布局映射到记录rootScheduleShard，schedulerQualifier须明确存在且等于当前source。
来源声明缺席或不一致作为独立错误交付，由宿主显式处置，不能按根不存在或已经清理处理。
名称、schema、编码及失败策略须完整合法，文本为有效UTF8，数字为共同精确非负整数；核心正数不得缺失。
调度分片、分片总数、游标、attempt和重发次数还满足共同int32范围，游标不得超过分片总数；读取不按分片总数分配内存。
分片总数可以明确写为0，核心零值字段必须实际存在，不能从缺席猜测空批次或初始分片。

创建中尚未初始化的expireAt、cleanupCursor、reconciledAt、cancelReason、capabilityCursor及cancelCursor保留零或空值。
已终态根必须有正保留截止，非终态不能带有终态保留、清理进度或对账完成事实。
根状态使用独立FanoutRootState，包含CREATING、COMMITTED、WAITING_CHILDREN、CANCELLING、SUCCEEDED、PARTIAL_FAILED、FAILED、CANCELLED，以及载荷回收阶段CLEANING和CLEANED；
它与普通Run或分片的State属于不同合同，不用数值序号互相转换或推断迁移顺序。
取消原因是最多4096字节的业务文本，不猜测为封闭枚举；schema最多1024字节，投影总预算为MaxFanoutRootRecordBytes，即8KiB。
各字段长度与总预算检查和正文读取处于同一原子观察，防止并发写者在预检后扩大返回正文。

底层读取或异常退出返回ErrFanoutRootRead；字段、状态、编码、游标、类型或预算非法返回ErrFanoutRootRecord；
来源、根派生身份或调度路由不一致返回ErrFanoutRootSource。布局未确认、布局不匹配和调用期限失效分别保留原错误。
取消不提前释放仍活动的读取，正常缺席及取消不产生ERROR，固定来源限频记录拒绝、容量和恢复，不输出身份、来源正文或取消原因。
投影只证明读取时刻的持久观察，不授权推进游标、投递、执行、取消、回填根Run或回收证据，也不证明当前Handler已经退出。

## Fanout分片记录只读投影

`layout.ReadFanoutShard(ctx, fanoutID, seq)`按冻结桶数读取原二十八个分片字段。
fanoutID须为32位小写hex，seq为0至2147483646；读取先只读核对既有基础布局，再在单次Lua内完成来源、协议、身份和字段长度预检及HMGET。
分片自带schedulerQualifier须明确等于当前source，protocolVersion须明确等于冻结协议；这两个隐藏字段在读取大参数前校验。
较旧、缺席、未来或非规范协议均返回ErrFanoutShardProtocol，由宿主显式处置，不能按分片缺席处理。

FanoutShardRecord.Description交付原fanoutId、rootRunId、snapshotId、Worker合同及codec、index/total/seq、executionKey、
目标节点和startup、assignmentEpoch和次数、State、attempt及token、owner及lease、Base64参数、inbox消息ID、
回执和ready次数、发起执行器、回执截止、ready可见时刻及目标心跳修订号，并携带已核对的来源、namespace、桶和协议。
Description为独立值，默认格式化和结构日志保持不透明；显式交付的参数、owner与token由调用方按业务授权管理。

record fanoutId和seq须匹配查询，shardIndex须等于seq且小于正shardTotal，executionKey须精确匹配原来源、namespace、批次和seq。
rootRunId和snapshotId为规范身份；该投影没有rootAttempt，不能单凭这些字段证明根attempt与批次的派生关系。
数字须为共同精确非负整数，index、total、attempt及计数使用共同int32范围；读取不按total分配内存。
初始assignmentEpoch可以明确为0，assignmentCount及目标心跳修订号必须为正，核心零值字段也须实际持久化。
未领取时token保持空串，与明确的"0"不同；非RUNNING状态可保留历史token。
RUNNING观察必须包含正attempt、token和lease及非空owner，过去的lease仍按历史事实交付。
State采用共同封闭线名，读取不证明该状态能够通过后续业务迁移门禁。

文本须为有效UTF8，schema和owner各最多1024字节，原参数采用严格标准Base64并流式检查解码后最多16MiB。
参数验证不解释业务JSON或Protobuf，不生成另一份完整明文；inbox消息ID保留共同无符号64位组成域。
字段预检与正文读取保持同一原子观察，返回总预算为MaxFanoutShardRecordBytes，即24MiB。
只有键干净缺席返回nil、nil；底层读取或异常退出为ErrFanoutShardRead，字段、类型、编码及预算非法为ErrFanoutShardRecord，
来源或稳定身份不一致为ErrFanoutShardSource，布局和调用期限错误保留原语义。
ctx须存活且剩余期限最多30秒；取消后仍保留来源额度至真实命令、完整解释及终态日志结束。
固定事件域有界记录拒绝和恢复，协议不兼容及缺席布局为WARN，正常缺席和取消不产生ERROR，日志不输出执行材料。
本入口不创建marker或消息，不确认inbox、不续租、不执行Handler，也不把目标、assignment或token观察变成当前执行权限。

## 两阶段注册表回收

`profile.RegistryGC(ctx, limit)`显式推进registry slot内的过期回收，不创建后台循环。
limit须为1至MaxRegistryGCExecutors，即每阶段最多16个执行器；两个阶段的候选可以不同，本轮最多检查32份主记录。
宽限使用冻结的RegistryGCGraceMillis，不从调用时的可变配置或本地墙钟推断；执行前沿Confirm语义核对共同布局及运行参数。
ctx须存活且剩余期限最多30秒，来源额度覆盖真实命令、完整解释及终态日志。

`RuntimeNode` 就绪后执行首轮登记回收，随后按 `MaxScanIntervalMillis` 接续。每个阶段使用 `ScanBatchSize` 与 16 中的较小值。受管调用只读复验已有布局和运行合同，并在发送回收前复验节点准入。已发送而结果未知时，节点先关闭新准入，再等待实际调用和日志退出，最后注销自己的登记。

第一阶段观察存活索引中截止不晚于同一次Redis TIME的成员，首次观察才以NX登记“当前Redis时刻加宽限”的GC截止。
重复扫描保留第一次观察的截止，不延长宽限；即使主记录已经过期很久，首次观察仍须经过这段宽限。
第二阶段选择GC截止已到的成员，再复验当前主记录。
只有主记录仍缺席，或其当前过期时刻也已完整经过宽限，才清理存活索引、记录的能力成员、八项成员元数据、主记录及GC候选。
主记录在期间恢复到未来时，只解除旧GC候选，不删除当前存活与能力事实。

整个本轮的类型、身份、数字和坐标预算先于首次候选发布及删除复验。
主记录必须有完整一致的执行器、节点、启动及应用身份，非空成员身份不得属于其它进程；损坏身份不会被当作记录缺席。
每份主记录最多320个总字段，其中能力反向字段最多256个；超量整体返回ErrRegistryGCLimit，不删除前缀或遗忘未处理能力。
字段及动态身份保持原ASCII形状和字节上限，各能力坐标保留同一registry slot，不读取其它命名空间。
时刻、修订和索引分数使用共同精确正整数，宽限复验使用减法；新候选截止不能精确表示时拒绝，既有到期候选无需重新形成完整宽限。
共享Worker合同、摘要绑定和其它执行器成员不会被删除。

RegistryGCResult显式提供ReclaimedExecutors、ExpiredCandidates和RedisNow，默认格式化及结构日志保持不透明。
ReclaimedExecutors是本轮完成回收的执行器坐标数，主记录此前已缺席也计入，不等于实际删除的HASH数量。
ExpiredCandidates是第一阶段观察到的候选数，包含已经登记GC的成员，不等于新建NX数量。
两个计数各自不超过limit，第二阶段可以在第一阶段没有新过期成员时仍完成回收。
主记录缺席时无法重新发现已经丢失的反向能力坐标；回收坐标数不证明未知孤立能力已经清空，已知owner仍应通过Unregister的冻结全量坐标清理。

存储、身份、时钟或能力预算拒绝分别返回ErrRegistryGCStorage、ErrRegistryGCIdentity、ErrRegistryGCClock或ErrRegistryGCLimit，无部分计数。
命令、异常或响应无法完整解释时返回零结果和ErrRegistryGCUnknown，可能已有候选或删除事实；Lua运行时错误不回滚。
持久GC候选保留后续显式重试坐标，重试只报告该次观察，不能重建上次未知调用的精确数量；不自动重发或声称未执行。
取消不代表真实命令退出，也不能提前关闭借用客户端。
固定来源限频记录保护拒绝及恢复，完整回收INFO只包含有界计数，不展开身份、键、时刻或错误正文。
回收不取消、等待或证明Handler排干，宿主仍须遵守本地存活、租约和业务副作用门禁。

## 有界Fanout能力快照

`profile.ReadFanoutSnapshot(ctx, declaration, codec)`在registry slot原子选择当前兼容成员，返回不可变ClusterSnapshot。
declaration须由原私有Keyspace及完全相同RuntimeConfig形成，角色明确为Fanout，codec须属于该声明允许的封闭集合。
当前进程不必登记这个Worker；本地声明不证明远端Handler存在。ctx须存活且剩余期限最多30秒。
入口先沿Confirm语义核对或初始化布局及运行参数，选择脚本不改变执行器、能力、合同或索引。

候选预算使用冻结的FanoutMaxMembers，须为1至MaxSnapshotMembers，即最多1024。
只观察能力索引中截止严格晚于同一次Redis TIME的候选，多取一个用于检验完整性。
超过预算返回ErrFanoutSnapshotLimit，不返回前缀、不自动分批，也不把重复节点去重后的较小数量当作完整性证明。
候选中的残留记录也计入预算，宿主须另行处理清理责任，读取不会自动删除或补回成员。

共享合同的Worker、修订、schema、codec及冲突状态必须满足本次声明。
选中成员须同时具备ACTIVE、fanoutReady=true、有效主记录、存活索引、能力索引和对应反向能力字段。
主记录和索引的截止须严格晚于选择时刻，索引不得超出主记录截止；心跳时刻及修订采用共同精确正整数域。
完整进程四项身份与成员元数据必须一致，复合节点和执行器身份保留原字节；runtime及implementationDigest只用于观测，不参与兼容选择。
可预见的存储类型与字段长度在取回正文前检查，非法或不完整的活动成员整体拒绝，不能静默变成较小目标集。
主记录或存活索引缺席、期限已过、排干、未就绪、能力已撤销或合同明确不兼容的成员不被选择。

结果按NodeIdentity升序，同一节点按HeartbeatRevision降序保留一个成员。
同一节点最高修订对应多个ExecutorID时返回ErrFanoutSnapshotAmbiguous，避免按排序偶然性选择启动身份。
这个选择规则不证明不同启动代次的真实时间顺序、节点唯一性或领导权，宿主仍须满足身份唯一和执行门禁。

Description显式交付SnapshotID、WorkerName、SelectedAt、Members和SnapshotDigest的独立副本。
成员字段顺序为NodeIdentity、ExecutorID、StartupID、ApplicationName、Runtime、ImplementationDigest及HeartbeatRevision。
SnapshotDigest沿原source、namespace、Worker、选择时刻及严格有序成员派生，SnapshotID为完整64位摘要的前32位。
WireJSON返回共同camelCase字段名及声明顺序的紧凑JSON副本，空成员保持数组，不自动Base64或写入Fanout根。
默认格式化和结构日志不展开快照、成员或摘要；修改观察值或返回字节不会改变内部数据。

合同、存储、时钟、候选超限及节点歧义分别返回ErrFanoutSnapshotContract、ErrFanoutSnapshotStorage、
ErrFanoutSnapshotClock、ErrFanoutSnapshotLimit和ErrFanoutSnapshotAmbiguous，均无部分结果。
命令、异常或响应不能完整解释时返回ErrFanoutSnapshotUnknown，不自动重发。
来源额度保留到真实命令、完整解析和终态日志退出，取消不冒充资源已经退出。
固定来源限频记录拒绝及恢复，不输出成员、Worker、时刻、摘要、原始键或错误正文。

快照仅证明选择时刻的历史观察，形成后成员仍可能过期、退役或失联；空集合不表示任务可以提交或已经完成。
本入口不创建Fanout根、分片、投递、租约或Handler路由，调用方须在相应业务副作用前执行后续权威门禁。

## 执行器本地存活预算

`registry.Liveness()`显式复验当前注册表最后采用的单调存活窗口，成功交付Remaining和HeartbeatRevision。
Remaining是调用观察时刻的保守剩余预算，快照会随时间失效；使用前须重新调用，复制或改写结果不会延长内部窗口。
尚无完整登记、登记结局不确定或存在未决心跳时返回ErrExecutorHeartbeatUnconfirmed；StopAdmission后返回ErrExecutorWithdrawn。

每次登记或心跳在真实EVAL之前记录单调起点，用回执ExpireAt减RedisNow取得服务端剩余窗口，
再扣除从起点到本地处理时刻的全部耗时。重放使用原截止剩余值，不重新授予整个ExecutorExpireMillis。
内部保存单调起点和有界时长，避免将巨大时长加到墙钟时刻；不使用本地Unix时间判断远端存活。

首次完整登记可建立窗口；已有窗口只允许在旧窗口尚未耗尽时采用新的完整确认。
旧窗口已耗尽或新预算已经在往返中耗尽时，永久关闭本注册表的登记和心跳入口，返回ErrExecutorAuthorityExpired。
即使服务端已经成功写入，迟到回执仍保留OK、RedisNow、ExpireAt和HeartbeatRevision，不把已知写入改称Unknown，
也不以该回执重新开放过期入口。ConfirmedRevision记录原始确认事实，可与最后采用的本地存活修订不同。
未知结局不延长旧窗口；未决请求在原窗口耗尽后不能继续发送，但仍保留请求与全部清理坐标。

发送前、完整确认采用前以及命令和终态日志真实返回时均复验预算，Liveness也执行同一过期门禁。
保护状态先于限频WARN生效，日志不持控制锁。过期不代表命令、日志或Handler已经退出，
真实操作及来源额度继续保留至其退出，宿主随后仍须显式Unregister，不能提前关闭借用客户端。
Status不读取时钟或输出日志，AuthorityExpired只反映已被上述入口观察到的过期。

本包不创建截止计时器或自动监督线程；无入口被调用时不承诺主动通知过期。
本地预算只是一项时间门禁，不提供Handler路由、订阅资格、节点时钟速率证明、集群唯一身份或执行租约。
宿主需要在业务副作用前结合当前节点资格、停止状态与相应执行权复验，不能持有一次快照长期执行。

## 不可变定义

先通过`DefaultDefinitionConfig(name)`取得独立配置，再显式调整并交给原`Keyspace.NewDefinition(config)`。
默认值是Scheduled、手工调度、SerialQueue、FireOnceNow、120000毫秒timeout、3次attempt、10000毫秒retry、
contract revision 1、JSON编码、2000毫秒receipt timeout、3次receipt retry、ReassignOnFailure及definition revision 1。
直接传入零配置不会补齐默认值，非法声明整体拒绝，不交付部分定义。

| 调度声明 | 规范结果 |
| --- | --- |
| Scheduled、Cron为空且两个固定间隔均为0 | Manual，间隔0 |
| Scheduled且仅Cron非空 | Cron，冻结Zone，间隔0 |
| 仅FixedRateMillis为正 | FixedRate，保留完整int64毫秒间隔 |
| 仅FixedDelayMillis为正 | FixedDelay，保留完整int64毫秒间隔 |
| FanoutOnly、Cron为空且两个间隔均为0 | FanoutOnly，WorkerName固定等于任务名 |

Cron、固定频率和固定延迟互斥，负间隔或FanoutOnly带自动调度声明拒绝。
Cron使用下述数字语法与冻结IANA范围，DefinitionConfig.Zone为空时默认UTC；非Cron只接受UTC且Cron字段为空。
TimeoutMillis、RetryDelayMillis、FanoutReceiptTimeoutMillis及两种revision均须为正int64，
MaxAttempts须为正int32，FanoutReceiptMaxRetries须为非负int32。数值不经过浮点或窄化；
定义合法不证明这些预算可直接写入调度持久状态，也不表示Handler已受到运行时间约束。

任务名和普通WorkerName使用同一名称规范；普通WorkerName空白时使用任务名。
FanoutOnly忽略提供的WorkerName，保持任务名就是定向能力身份。
SchemaID原输入最多4096字节，去除共同ASCII六种外围空白后最多1024字节，空白时使用最终WorkerName。
SchemaID须为合法UTF8，拒绝控制字符和其它Unicode外围空白，保留内部普通空格，不做Unicode规范化。
Rust与Java对额外空白及控制字符的接受范围不同；此处只接纳上述有界共同文本。
Codecs须非空、最多32项，允许重复，按JSON、PROTOBUF、RAW排序去重，未知值拒绝。
这只是编码合同，不注册序列化器或验证业务Schema。

`Definition.Description()`交付完整规范值及独立Codecs副本；改写输入、Keyspace句柄或描述不改变已形成的定义。
WorkerKey沿用规范Worker名称的完整摘要。DefinitionDigest是18个字段依次进行四字节大端长度前缀的SHA-256：
name、workerName、trigger、scheduleType、cron、zone、interval、concurrency、misfire、timeout、
maxAttempts、retryDelay、contractRevision、schemaId、编码集合、receiptTimeout、receiptMaxRetries、fanoutFailurePolicy。
数字用完整十进制，摘要中的编码字段带前导逗号；WireCodecs是普通逗号连接的线名，不带前导逗号。
摘要为完整64字符小写hex；定义revision、qualifier及namespace不进入该语义摘要，来源与revision仍保留在原定义中，
因此不同来源可以具有相同摘要，不能只凭摘要跨来源替换定义或忽略修订。

构造不写入布局marker、不登记定义或能力、不安装Handler、不检查集群同修订冲突，也不取得调度权。
定义摘要表达声明内容，不证明记录已经持久化、契约兼容或任何执行责任已经完成。

## 共享定义登记

先从`Layout.Keyspace()`取得原身份，再用它的NewDefinition构造声明，最后调用`Layout.Register(ctx, definition, nextFireAt)`。
只接纳该Layout原私有键空间身份；字段相同的纯Keyspace、另一个Layout或其它来源形成的定义都不能代替原件。
Register先复验共同基础布局，再按任务名选择原shard，使用同slot的jobs、schedule和定义hash执行共享job_register.lua。
首个时刻由调用方显式提供，不读取本地时钟：手工和FanoutOnly必须为0，自动调度必须为正，
Cron还须匹配原冻结计划及共同年份域。运行接线应使用权威逻辑时刻，不能把本地扫描时刻自动当成新身份。

所有进入持久操作的间隔、预算、修订及首个时刻最多MaxPersistentInteger，即9007199254740991，
保持Lua数字与ZSET score的精确整数表示。纯定义与身份摘要的完整int64接受范围不等于可直接持久化；
超过该界限在布局确认之前拒绝，整数均用完整十进制字符串传递，不经过浮点或窄化。

| Code线名 | 结局与副作用 |
| --- | --- |
| OK | 首次或更高修订登记成功，写入定义与任务枚举，按显式时刻维护调度；定义为ENABLED，清除旧tombstone字段 |
| ADOPTED | 同修订同摘要，保留既有状态和原首个时刻；历史空source字段可被补齐，不重新启用已暂停定义 |
| STALE | 当前修订更高，拒绝回滚且不改写原定义 |
| CONFLICT | 同修订不同摘要，定义进入CONFLICT并移出自动调度，须显式选择后续声明 |
| DELETED | 删除修订栅栏拒绝同修订或更低修订复活 |
| SOURCE_MISMATCH | 既有非空schedulerQualifier不同，先于所有修订裁决拒绝，包含缺失修订的历史记录，不改写原件 |

OK与ADOPTED返回RegistrationResult及nil；四种已知拒绝返回完整回执和ErrRegistrationRejected。
Code使用RegistrationCode，支持精确WireName、ParseRegistrationCode、Text及JSON名称编解码；
SourceMismatch的Revision为0且不交付既有来源，其它已知回执提供正修订。
原生节点已写入更高修订时，STALE 和 DELETED 回执保留其完整的正 int64 修订，按规范十进制文本精确比较。
成功、收养和冲突修订必须等于请求修订，STALE须更高，DELETED须不低于请求；不成立视为未知回复。

布局前置失败不发送登记脚本。登记后的命令错误、异常、畸形回复或不可解释修订返回零回执和ErrRegistrationUnknown，
不能据此认为未写入。相同原声明可以再次明确比对，但后次结果不取消先前未知事实。
Redis脚本的运行时错误不回滚已执行命令，可能只写入了枚举和定义而未完成调度索引；
同修订ADOPTED保留已有状态，也不会重建这种缺失索引。排除存储类型等故障后须核对持久事实，
需要重新建立完整索引时显式提交更高修订，不把重发或收养当成补偿成功。

来源容量保留到登记命令、解析和终态日志真实退出，取消或等待超时不释放仍在进行的调用。
nalog记录实际登记与回执恢复，恢复事件只表示本次回执重新可解释，不撤销历史Unknown或证明索引完整；
STALE、DELETED为有界WARN，CONFLICT、来源拒绝及Unknown为有界ERROR，
默认日志不含任务名、定义、Schema、键或底层错误正文。
此定义登记入口不登记Worker、消费任务、获得租约或开放本地执行路由。

## 期望版本暂停

宿主确认管理请求权限后，读取原`Layout.ReadDefinition`快照，再显式调用`Layout.Pause(ctx, expected)`。
快照只是CAS期望条件；Layout和来源接线仍由宿主提供，读取结果不是角色、租约或管理授权。
只接纳本Layout的原私有快照身份，不用可改写的Description或同字段的另一布局记录替代。
DISABLED、ENABLED和PAUSED可以进入或保持PAUSED，CONFLICT、DELETED和未知状态拒绝普通暂停，
避免将原保护态改成随后可普通恢复的状态。

先确认原共同布局，再在一个EVAL内复验当前source、期望修订、完整摘要与允许状态，随后执行原job_pause.lua主体。
Go增加上述原子前置门禁，原暂停脚本资源保持原字节；整个EVAL包含Go门禁，不能将其描述为与其它实现完全相同的调用字节。
并发出现新修订或不同摘要时，旧快照只得到DEFINITION_MISMATCH，不改写新定义或调度成员。
暂停只将定义置为PAUSED并移出schedule，保留内容、修订、原逻辑时刻及已取得执行权的Run和租约证据，
不强制取消或结束Handler，也不声称外部副作用已经停止。

DefinitionControlCode使用精确WireName、ParseDefinitionControlCode、Text和JSON名称编解码：
OK成功且error为nil；NOT_FOUND、SOURCE_MISMATCH、DEFINITION_MISMATCH、STATE_MISMATCH返回完整类别和ErrDefinitionControlRejected。
未知代码、畸形回复、命令或异常失败返回零code及ErrDefinitionControlUnknown。
Lua错误可能已写入PAUSED而尚未完成移除索引，响应丢失也不能说明尚未暂停；
应保留未知事实，排除故障后按相同原快照明确复验。相同版本已处于PAUSED时可以幂等再次暂停。
来源容量持续覆盖命令、解释和终态日志的真实退出，取消不替代完成；日志记录期望修订，
只表示该次动作回执，不证明其后更高修订仍为暂停状态。正常未命中不升级为ERROR。

## 期望版本恢复

宿主确认管理请求权限后，显式调用`Layout.Resume(ctx, definition, nextFireAt)`。
definition必须是本Layout.Keyspace形成的原不可变声明，提供完整期望修订与摘要；
只读核心快照不包含足够的调度契约，不能替代原声明。调度时刻与Register使用相同的精确整数和计划校验：
手工、定向为0，自动调度为正毫秒，Cron还须匹配共同年份域内的原冻结计划。

先确认基础布局，再在同一EVAL内依次复验当前来源、修订、摘要与允许状态。
DISABLED、ENABLED、PAUSED可以恢复，CONFLICT、DELETED和未知状态返回STATE_MISMATCH，
不由普通恢复解除冲突或删除保护。旧声明遇到更高修订或不同摘要返回DEFINITION_MISMATCH。
解除保护前检查schedule必须不存在或为ZSET；手工或定向定义已有调度成员也拒绝，
返回STORAGE_MISMATCH与ErrDefinitionControlRejected，保留原状态、时刻及索引证据。
宿主须先核对异常索引，恢复入口不会静默删除它或重建jobs枚举。

通过门禁后执行原job_resume.lua主体，将定义置为ENABLED、写入明确的nextFireAt，
正时刻同时写入schedule。原脚本资源保持原字节，整个EVAL包含Go新增的原子前置门禁。
只有完整OK为成功；其它已知管理拒绝、Unknown及来源真实容量责任与Pause相同。
索引类型检查避免可预见的类型错误先开放定义，但Redis脚本的其它运行时错误仍可能留下部分写入，
响应丢失也可能已经恢复，不能把Unknown当成没有开放；后次明确比对不撤销先前未知事实。
相同修订可再次明确恢复并设置新的时刻，恢复不证明旧Handler退出、新attempt执行或任何外部副作用完成。
日志分别限频记录暂停和恢复的拒绝及回执恢复，INFO带本次期望修订；不输出原声明或任意错误正文。

## 显式冲突选择

`Layout.ResolveConflict(ctx, definition, nextFireAt)`只解除当前CONFLICT，并将所选定义置为ENABLED。
宿主须先确认管理权限，再提供本Layout.Keyspace的原完整声明和符合Register约束的新时刻。
所选修订与摘要必须仍等于Redis持久定义；竞争的同修订声明不能通过此入口替换原摘要或字段。
需要改变调度语义时，应明确提交更高定义修订。

在同一个EVAL内，先核对来源与CONFLICT状态，再复验修订、摘要及索引类型和零时刻成员门禁，
随后按job_resolve_conflict.lua的共同算法写入状态与调度基准；资源中的控制分支展开书写。
调用包含Go前置门禁，不承诺与其它实现的整个EVAL字节相同。
索引错误返回STORAGE_MISMATCH；选择过期返回原协议STALE，二者均附ErrDefinitionControlRejected且不写入。
其它状态返回STATE_MISMATCH；DELETED不会因此开放，已经解除的同一请求再次调用也返回STATE_MISMATCH。
只有完整OK为成功，未知回复、命令或异常返回零code与Unknown；响应丢失可能已经解除冲突，
后次STATE_MISMATCH不能单独证明是谁完成了选择，须重新读取持久事实。
不改写定义内容、修订、摘要或既有Run和租约，也不重建jobs枚举；来源真实容量与日志规则同其它管理入口。

## 期望版本删除与永久fence

`Layout.Delete(ctx, expected, deletionRevision, tombstoneRetentionMillis)`使用本Layout.ReadDefinition的原快照，
宿主仍须显式确认管理权限。删除修订不得低于快照修订，保留毫秒必须为正，二者均在共同精确整数域内。
脚本在原来源内原子复验当前修订、摘要与已知状态；旧快照不能删除后来登记的新修订或另一摘要。
已有deletedRevision必须是规范正整数且不能高于本次删除修订，拒绝损坏编码或永久fence回退。
来源、期望条件和永久fence校验是Go增加的门禁；删除资源及调用参数因此与其它实现的原脚本字节不同。

以同一次Redis TIME取得权威毫秒，并在任何写入前验证now与now加保留期可精确表示。
先写DELETED、定义删除修订、永久deletedRevision、deletedAt与tombstoneUntil，
再保留jobs成员、移出schedule、加入reaping。时间字段使用规范整数文本，不用宿主时钟代替权威时间。
相同删除修订再次明确调用会刷新保留截止但保留reap进度；新的删除周期清除旧游标及clean、dirty结论。
更高修订重新登记可建立新定义，但永久deletedRevision仍保留，旧Run不会因此重新获得执行权。

### 到期删除任务退出索引

`Layout.RetireTombstone(ctx, expected)`接收本Layout.ReadDefinition形成的原DELETED快照，单次处理一个明确任务。ctx须存活且剩余期限最多30秒；来源、任务名、分片、期望修订与摘要都在同槽Lua内复验。定义、jobs、schedule、fences和reaping类型，以及规范删除时刻和当前Redis TIME，均在第一次写入前核对。

`RuntimeNode` 就绪后按 `MaxScanIntervalMillis` 独立推进墓碑索引退出。每轮从各调度分片最多观察 `ScanBatchSize` 与 16 中的较小值，符合保留期和收敛门禁的候选交给同一退出流程复验，可接续已注销 Handler 的任务。并发重建后的当前定义由新的修订控制。已经发送且结果未知时，节点关闭准入，等待实际调用与日志退出后再注销。

保留期未到或仍在reaping中时，完整回执提供RedisNow、RemainingMillis与Reaping，索引保持。满足两个条件后，只从jobs与schedule移除任务，Retired为true；RemovedJob和RemovedSchedule区分本次实际变化与重复确认。新定义已建立或快照过期时拒绝，不能凭旧删除快照退出新任务的索引。

完整定义tombstone与fences计数持续保留。晚到的旧Dispatch可能没有visible等索引，索引扫描结束不能证明这些消息全部消失；删除记录保护旧修订，fencing历史避免后续新Run复用较小token。更高修订重新登记恢复jobs枚举，旧删除修订及旧Run仍受原fence约束。本入口不承诺删除历史占用空间的完全回收，也不声称存量Handler已退出。

同一键空间内的所有清理器都必须保留删除与fencing历史。部署仍会删除定义HASH或fences字段的其它清理器时，持久历史保证不能成立，不能依靠本入口抵消并发删除。命令失败、异常或畸形回执返回ErrTombstoneRetirementUnknown，可能已有部分索引变化，不自动重放；来源、快照、状态、存储或时刻门禁返回ErrTombstoneRetirementRejected，不交付部分结果。调用方仍须提供显式管理授权，本地快照不授予权限。

完整OK的DefinitionDeletionResult交付Code、Revision、RedisNow和TombstoneUntil；
已知拒绝返回完整类别及ErrDefinitionDeletionRejected。NOT_FOUND不创建残行，
来源、期望定义、状态、存储数字门禁分别使用SOURCE_MISMATCH、DEFINITION_MISMATCH、STATE_MISMATCH、STORAGE_MISMATCH。
STALE携带高于请求的当前Revision，其余拒绝没有时刻或删除成功证据。
命令、异常或畸形回复返回零结果与ErrDefinitionDeletionUnknown；Lua运行时错误不回滚，
可能已写入永久fence而尚未完成索引或reaping。应保留未知事实并读取核对，排除故障后明确继续，不能假称未删除。
`Delete` 登记 reaping 责任并保留删除定义。已取得执行权的 Handler 继续沿原租约及取消门禁退出。
日志只记录本次成功删除修订及有界拒绝和回执恢复，不把删除回执包装成存量责任已经回收。

## Completion Stream 保留

`RuntimeNode` 在墓碑维护循环中清理普通调度分片和 Fanout 桶的完成流，空闲流也会推进。每个槽单轮最多观察和移除 `CompletionTrimBatchSize` 与 4096 中的较小值。同槽读取 Redis TIME，以 `CompletionRetentionMillis` 计算到期时刻，超过 `CompletionMaxLen` 时也从原观察位置选取可清理的事件。

正在存续的 Fanout 根、尚有保护索引的根或仍持有 Fanout 身份的普通 Run 会保留对应完成事件。无法确认身份的事件继续保留。节点在完整回执后沿原槽继续观察。已发送而结果未知时返回 `ErrCompletionTrimUnknown` 并关闭新准入，已知的布局、存储与时间拒绝保留固定错误。

## 逐分片命名空间准入

宿主确认管理权限后，以`Layout.SetNamespaceState(ctx, shard, state, actor)`设置单个调度分片。
state只接受DefinitionEnabled或DefinitionPaused，actor必须是已规范的有界名称，不裁剪或当作授权令牌。
同一次Redis TIME与HSET发布namespaceState、updatedAt、updatedBy；时间须在共同精确整数域内，
资源包含Go的时间边界及规范整数文本处理，不与其它实现的脚本字节相同。
完整NamespaceStateResult提供本次State和RedisNow；已知脚本拒绝为ErrNamespaceStateRejected，
命令、异常或畸形回复为零结果与ErrNamespaceStateUnknown，可能已生效。

`Layout.ReadNamespaceState(ctx, shard)`只GET已匹配的基础marker，不建立布局或控制键，
再以同slot MULTI/EXEC读取三个字段及EXISTS。控制键确实不存在时，返回Configured=false、State=ENABLED的默认快照。
存在但字段残缺、未知状态、非规范actor或时刻返回ErrNamespaceStateSnapshot；命令失败为ErrNamespaceStateRead，
正常读取取消使用上下文拒绝。不交付部分快照，不用残缺数据推断允许执行。
NamespaceStateSnapshot的Description提供来源、namespace、Shard、Configured、State、UpdatedAt、UpdatedBy的独立值；
默认格式化与结构日志保持不展开actor。快照及某次写回执都不提供管理授权或证明后续状态不变。

命名空间暂停作用于普通Run的新触发、领取与可见性恢复，已取得的attempt不被该门禁撤销。
每次只操作一个分片；整命名空间暂停或恢复须逐分片发布并读取核对，期间可能存在分片状态不同的窗口。
该入口不提供跨slot原子切换、领导权或Fanout取消。源容量持续覆盖命令、解析与日志真实退出，取消不替代完成。
nalog记录实际门禁发布及有界拒绝和回执恢复，普通读取不刷屏，日志不含actor、原键或任意错误正文。

## 定义读取快照

`Layout.ReadDefinition(ctx, name)`只读取已存在且匹配的共同布局；不创建marker，也不执行登记或补偿。
名称须已经规范，期限和来源容量规则与其它持久操作相同。基础marker缺失返回ErrLayoutUnconfirmed，
不一致返回ErrLayoutMismatch，不能把无法确定布局解释为任务不存在。

先只读核对marker，再在一个同slot的MULTI/EXEC中取得八个固定核心字段、定义键EXISTS、
jobs集合成员和schedule分数，避免将并发更新的不同瞬间拼成一份快照。
只有定义键确实不存在、全部投影字段为空且两个索引均无成员时才返回nil、nil；
存在但缺少关键字段的hash、孤立索引、非法状态或整数返回ErrDefinitionRecord，不交付部分快照。
来源先于其它字段完整性检查；已有非空schedulerQualifier不同返回ErrDefinitionRecordSource，不交付另一来源材料。
命令或异常失败返回ErrDefinitionRead，不能把读取不可用当成未命中；正常取消使用上下文拒绝，不机械记录ERROR。

返回的DefinitionRecord只保存不可变核心投影，Description交付独立值，包括原来源、namespace、任务名、
shard、ScheduleType、State、Revision、完整Digest、NextFireAt、JobListed、Scheduled及实际ScheduleScore。
正修订与非负时刻遵守共同精确整数范围，摘要要求完整64字符小写hex；摘要仅作为已存字段读取，
不会在此重新校验完整定义、Schema或业务契约。核心读取不重建完整定义，因此可以观察已有IANA定义的核心事实，
不能仅凭可读取CRON类别推断原时区属于本包可登记的共同范围。

JobListed与Scheduled分别是该事务中的实际成员事实，Scheduled为false时ScheduleScore为0。
NextFireAt和ScheduleScore分别保留，不静默对齐；读取不替持久控制协议解释它们差异的原因，
也不把观察值包装成可执行、已恢复或索引一致的授权标记。快照随后可能过期，
不能据此绕过共享脚本的来源、修订、状态、score或租约复验。
记录不保留客户端，不是可传给Register的Definition；其私有布局元数据可作为显式管理的CAS期望，
不提供管理或执行授权。默认格式化与结构日志只有固定类型摘要。
读取拒绝与恢复通过nalog固定来源限频，正常未命中和普通成功不产生逐次故障日志。

## 冻结IANA数字Cron

DefinitionConfig.Cron接受恰好六段的秒、分、时、日、月、星期，最多1024原始字节。
外围只去除共同ASCII六种空白，内部只能用一个或多个ASCII空格分隔，保留内部原文本进入定义摘要。
前五字段接纳数字、*、逗号列表、递增范围和正步进；单个数字带步进时从该数递增至字段上界。
数字范围分别为0—59、0—59、0—23、1—31和1—12；步进上界分别为59、59、23、31和12。
日可用独立?表示无约束。星期只接受*、?或0—7的数字列表，0与7都代表周日，重复项可用，
不接星期范围、步进或名称。日与星期至少一个必须为独立*或?，避免双日期条件的实现歧义。
不接年字段、宏、月份名称、L、W、#或其它引擎扩展；非法语法返回固定ErrCron，不记录原表达式。

CronSemanticsID为spring-numeric-intersection，CronTZDBVersion固定为2025b。
DefinitionConfig.Zone最多128原始字节，只去除共同ASCII外围空白，空值默认UTC；名称区分大小写，别名保留原身份并参与摘要。
位置来自[冻结时区归档](tzdata/README.md)，不读取宿主ZONEINFO、Local、系统tzdb或调用方可变Location。
不接受Local、Z、自定义UTC偏移、路径或未知名字，非Cron不能声明其它时区。
存在非整小时回拨的11个名称在定义构造时返回ErrCronZone，不进入共享登记；完整名称见归档说明。

NextFireAt严格晚于logicalFireAt；FirstFireAtAfter从logicalFireAt与redisNow的较大值求严格后继。
结果是Unix整秒毫秒，UTC名称的基准和结果限定1970年至2100年；其它命名时区限定1970年至2099年，
对应本地墙钟年份也须在各自范围内。命名时区使用该范围内的显式转换点，不以未来规则外推填补原引擎的范围差异。
无日历后继、基准越界或后继超出该范围返回ErrScheduleTime及0，不将无后继当成手工调度成功。
例如2月31日语法合法但没有日历后继。计算按冻结偏移区间与日历字段跳转，最多经过1024个偏移区间，不逐秒追赶遗漏周期。
共同范围内的DST gap跳过不存在的本地时刻，整小时回拨按绝对先后交付两个offset实例，重复墙钟不是同一个执行时刻。

Java还接纳其它Spring语法和更晚年份，Rust接纳更宽的内部空白；这些额外输入不在Go当前范围内。
冻结材料不等于节点已完成tzdb协商。混部须确认承担计算的节点支持同一名称和规则；
JVM可能没有本归档包含的新名称，不能通过替换别名或固定偏移冒充兼容节点。

## 非Cron调度时刻

`Definition.NextFireAt(logicalFireAt)`对固定频率与固定延迟返回逻辑毫秒加原间隔，
不以扫描时间替换上一个逻辑时刻。`Definition.FirstFireAtAfter(logicalFireAt, redisNow)`用于跨过闲置窗口：
固定频率保持原锚点网格，结果至少推进一格且严格晚于redisNow；固定延迟返回redisNow加原间隔。
两者工作量不随遗漏周期数增加。手工与FanoutOnly都返回0，表示没有自动调度时刻。

计算使用完整int64毫秒，不读取本地时钟、不转换时区、不循环逐格追赶。
差值、步数、正跨度及最终和都须可表示；任何溢出返回固定ErrScheduleTime及0，不交付环绕结果。
固定频率以向下取整计算负距离，再保证至少推进一格；即使redisNow早于锚点也不返回原锚点。
Java在部分差值溢出输入上采用BigInteger，这部分不在Go接受范围内；
Rust的步数饱和在极值处可能返回redisNow本身，Go依据严格前进合同拒绝这类输入。
正常共同可表示范围的网格与两端一致，不能把额外极值接受范围视为相同。

redisNow由调用方提供，函数不核对它是否来自Redis TIME，也不检查租约、角色、持久score精度或fencing。
返回时刻不能直接证明允许写入schedule；固定延迟从真实终态重新建立的持久责任仍由对应运行状态机承担。

## 名称与固定键布局

`NewKeyspace(KeyspaceConfig)`冻结Qualifier、Namespace、ShardCount和FanoutBucketCount。
Qualifier是语言无关的source id，须显式提供；不能包含冒号，避免不同source与namespace组合拼出相同scope。
Namespace可包含冒号，两个名称都保留大小写。数量为1至MaxLayoutCount，即2147483647；
构造不按数量创建数组，也不读取Redis既有布局。

普通任务名和命名空间使用 `NormalizeName`，只去除首尾共同允许的ASCII空格、tab、CR、LF、垂直tab和换页。来源名只去除首尾普通空格。
原输入最多1024字节，结果为1至128字节；首字符为ASCII字母或数字，其余可含字母、数字及._:-。
不接纳花括号、路径分隔符、内部空白或非ASCII字符。
普通名称在各语言中的外围空白规则可能不同。路由方法要求已经规范的名称，不再次裁剪输入。

| 入口 | 返回的固定键组与hash tag |
| --- | --- |
| Shard(shard) | rjob:{qualifier:namespace:shard}:前缀；schedule、jobs、control、visible、leases、waiting、running、fences、completion、reaping |
| Registry() | rjob:{qualifier:namespace:registry}:前缀；layout、executors、gc |
| Fanout(bucket) | rjob:{qualifier:namespace:fanout:bucket}:前缀；roots、gc、receipts、ready、lease、completion |

分片与桶下标至少两位十进制，0为00，10及以上保留完整数值；越界不返回部分键。
同一键组共享hash tag，跨键组不提供原子提交。Config和返回键组都是副本，改写它们不能改绑原布局。
零句柄拒绝，不使用隐含默认source、namespace或数量。

ScheduleShard按原任务名、FanoutBucket按冻结批次标识计算FNV-1a 32位哈希，
以有符号int32解释后对原正数量取floorMod，结果始终位于原范围。
它们只核对有界规范名称，不证明任务或批次已经创建。
Go数量范围限定在Java正int与Rust正u32的共同表示范围内，不把Rust独有的更大数量静默窄化。

已有持久状态时，名称、分片数和桶数必须与原布局合同一致；Config和layout键名不构成布局验证。
纯Keyspace不写入或检查marker；只有原来源的Layout.Confirm执行上面的共同基础确认。
地址或基础确认不授予调度与注册权，不能修改数量后直接接管旧命名空间。

## 记录与通知地址

记录和频道使用同一原Keyspace，固定索引与动态地址共用前缀和下标门禁。
任务定位接收已持久选择的shard，不在读取时重新哈希或迁移既有任务。
名称要求已经规范，Run和Fanout身份要求32字符小写hex。

| 入口 | 原位置内的后缀与边界 |
| --- | --- |
| Job(shard, jobName) | 调度分片内job:jobName与waitq:jobName，返回JobRecordKeys完整组 |
| Run(shard, runID) | 调度分片内run:runID |
| Dispatch(shard, workerName) | 调度分片内dispatch:完整WorkerKey摘要 |
| Executor(executorID) | registry内executor:executorID，保留最多386字节复合身份 |
| Capability(workerName) | registry内capability:workerName、capability-meta:workerName、worker-key:完整WorkerKey，返回CapabilityKeys完整组 |
| Contract(workerName, revision) | registry内contract:workerName:正int64修订号 |
| FanoutEvidence(nodeIdentity) | registry内fanout-evidence:完整节点身份，最多257字节 |
| FanoutRoot(fanoutID) | 原批次桶内root:fanoutID |
| FanoutShard(fanoutID, seq) | 原批次桶内shard:fanoutID:非负int64序号 |
| FanoutInbox(fanoutID, nodeIdentity) | 原批次桶内inbox:节点身份，同一桶的多个批次共享目标节点入口 |
| FanoutNotifyChannel(bucket, nodeIdentity) | 显式原桶内notify:节点身份，支持批次建立前准备订阅地址 |
| FanoutReceiptChannel(bucket, executorID) | 显式原桶内receipt:完整执行器身份，保留启动代次 |

这些入口只派生地址，不查询存在性、创建状态、发布能力、订阅或投递消息。
组内失败不交付部分地址，非法来源、名称、身份、下标、修订或序号拒绝；
完整int64十进制不经过浮点或窄化，真实持久整数范围仍由对应运行协议核对。
复合节点和执行器只检查完整长度及字符合同，不重建组成部分或证明它们属于当前owner。
频道可派生不代表目标已接收，inbox记录也不能代替持久回执、租约或assignment检查。

## 稳定运行身份

以下入口采用共享字段次序，每个UTF8字段先写四字节大端字节长度，再写正文，随后计算SHA-256。
不加入本地前缀、分隔符、随机数、扫描时间、时区或语言标签。
名称要求已经规范，不在身份阶段去空白；零布局不使用默认来源。

| 入口 | 身份材料与输出 |
| --- | --- |
| Keyspace.ScheduledRunID | qualifier、namespace、jobName、完整十进制logicalFireAt、triggerType；前16字节小写hex |
| Keyspace.ManualRunID | qualifier、namespace、jobName、MANUAL、requestID；前16字节小写hex |
| FanoutID | 根Run身份、完整十进制rootAttempt；前16字节小写hex |
| ShardRunID | Fanout身份、完整十进制seq；前16字节小写hex |
| WorkerKey | Worker规范名称；完整32字节小写hex，source隔离由外层Keyspace前缀承担 |
| Keyspace.ExecutionKey | qualifier:namespace:fanoutID:seq明文，不取摘要 |

调度triggerType只接CRON、FIXED_RATE、FIXED_DELAY和MISFIRE，补偿触发与常规触发可具有不同Run身份。
logicalFireAt按int64完整参与计算，表示逻辑毫秒；身份计算不验证时刻是否可写入Redis调度状态。
手工requestID为规范名称，重试保持原值，payload与观测时刻不在该身份中；
同requestID改变payload时须由后续持久协议检测冲突，摘要本身不完成去重或重试裁决。

根Run和Fanout身份须为32字符小写hex；只核对格式，不证明记录存在或属于当前source。
rootAttempt先限定为1至2147483647，seq要求非负int64，拒绝后不返回部分身份。
序号不经过浮点或窄化；真实分片总数、持久整数范围和任务所有权须由对应运行协议另行验证。
批次内重发与重新分配保留原Fanout身份和seq；根attempt变化会形成新批次，
不能据executionKey推导跨根重试只执行一次。

身份字段的边界保持独立，namespace含冒号时也不与任务名压成相同材料。
布局数量不参与Run身份，身份相同不证明持久布局一致。
这些摘要不使用认证密钥，不提供认证、租约、fencing或外部写入授权，不改变未知执行结局。

## 有序能力快照摘要

`Keyspace.SnapshotDigest(workerName, selectedAt, members)`计算原能力快照的完整64字符小写hex摘要，
原snapshotId为该字符串的前32字符。材料依次为qualifier、namespace、workerName、完整十进制selectedAt，
再按成员顺序分别加入NodeIdentity、ExecutorID和完整十进制HeartbeatRevision，每个字段独立使用原长度前缀。

members使用SnapshotDigestMember投影，最多MaxSnapshotMembers，即1024项。
NodeIdentity最大257字节，对应两个128字节规范名称及冒号；ExecutorID最大386字节，对应再加启动身份。
保留完整复合身份，不以单个名称的128字节上限截断。字段遵守相同ASCII字符合同，不去空白或拆分重建组成部分。
workerName仍为原规范能力名，节点身份须严格按字节升序且唯一；无序或重复成员返回ErrIdentifier，
不在摘要阶段自动排序，以免改变原分片序号与目标的对应关系。

输入稳定时重复或并发调用得到相同摘要，不保留成员列表或选择状态。
空成员集合可计算摘要，不能据此认定存在兼容执行器。selectedAt和HeartbeatRevision按完整int64计算，
时钟、持久整数范围、修订单调性、startup关联、完整成员字段及契约兼容性仍须由对应运行协议核对。
SnapshotDigestMember只提供摘要字段，不能作为完整ClusterSnapshot或执行器JSON记录使用。
返回摘要不证明成员仍存活、回执有效或当前持有租约，也不建立Fanout批次或选择新的执行目标。

## 定义策略与载荷线名

这些类型只解释共享名称，使用对应Parse入口、WireName、Text和JSON整值编解码。
规则与状态类型一致：名称精确匹配、零值及未知值拒绝、null拒绝、失败保留接收者、JSON对象键使用线名。
文本最多32字节，单个JSON输入最多256字节，不执行策略或形成默认配置。

| 类型与解析入口 | 封闭线名 |
| --- | --- |
| Concurrency、ParseConcurrency | SERIAL_QUEUE、DISCARD_IF_RUNNING、PARALLEL |
| Misfire、ParseMisfire | DO_NOTHING、FIRE_ONCE_NOW、CATCH_UP |
| Trigger、ParseTrigger | SCHEDULED、FANOUT_ONLY |
| ScheduleType、ParseScheduleType | CRON、FIXED_RATE、FIXED_DELAY、MANUAL、FANOUT_ONLY |
| FanoutFailurePolicy、ParseFanoutFailurePolicy | REASSIGN_ON_FAILURE、STRICT_SNAPSHOT、BEST_EFFORT |
| PubSubMode、ParsePubSubMode | SHARDED、BROADCAST |
| SerialOverflowPolicy、ParseSerialOverflowPolicy | SKIP_OLDEST、SKIP_NEWEST |
| WireCodec、ParseWireCodec | JSON、PROTOBUF、RAW |

PubSubMode.PublishCommand只返回对应命令名：SHARDED为SPUBLISH，BROADCAST为PUBLISH，未知模式拒绝。
它不选择Redis客户端、检查权限、订阅频道或实际发布；广播须由调用方明确声明，不能因未知模式静默降级。
串行溢出策略是否可用、Fanout是否允许重新分配、误触发如何补偿及Cron时区语义，
仍须由完整任务定义与持久状态机共同核对，读取一个策略名不授权丢弃、补发或取消业务。
WireCodec仅标识共享载荷编码，不在此注册类型、序列化正文、解码Protobuf或校验JSON。

## 封闭名称

| 类型 | 解析入口 | 线名 |
| --- | --- | --- |
| State | ParseState | CREATED、QUEUED、BLOCKED、RUNNING、RETRY_WAIT、FANOUT_CREATING、WAITING_CHILDREN、AWAITING_CAPABILITY、AWAITING_RECEIPT、RECEIVED、SUCCEEDED、FAILED、DEAD、SKIPPED、CANCELLED |
| FanoutRootState | ParseFanoutRootState | CREATING、COMMITTED、WAITING_CHILDREN、CANCELLING、SUCCEEDED、PARTIAL_FAILED、FAILED、CANCELLED、CLEANING、CLEANED |
| FanoutCancelCleanupCode | ParseFanoutCancelCleanupCode | OK、ADOPTED、NOT_DUE、REFUSED |
| DefinitionState | ParseDefinitionState | DISABLED、ENABLED、PAUSED、CONFLICT、DELETED |
| ResultCode | ParseResultCode | SUCCESS、RETRY、FAIL_PERMANENT、CANCELLED、TIMEOUT |
| RunDeferCode | ParseRunDeferCode | DEFERRED、STALE、JOB_DELETED、IDENTITY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT |

解析要求精确名称，不去空白、改大小写或把未知值转为默认状态。
每个类型的WireName返回共享线名；零值和未声明的整数返回ErrWireValue。
标准MarshalText和UnmarshalText也使用同一精确名称，JSON对象的枚举键使用线名而非数值序号；
文本解码同样先完整验证再替换，失败保留原值。
State.Terminal只把SUCCEEDED、FAILED、DEAD、SKIPPED、CANCELLED识别为终态，未知状态同样拒绝。
枚举数值没有状态推进顺序，不能通过大小比较决定合法迁移。

```go
package main

import (
	"encoding/json"
	"fmt"

	job "nasa/nadis/job"
)

// main 业务作用：读取共享线名、检查终态类别、定位原来源的固定调度索引并计算UTC定义的逻辑后继。
// 参数说明: 无。
// 返回：输出规范状态、终态分类、调度索引和UTC逻辑后继；无效输入立即终止，不执行Redis动作。
func main() {
	state, err := job.ParseState("RUNNING")
	if err != nil {
		panic(err)
	}
	body, err := json.Marshal(state)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(body))
	if err := json.Unmarshal([]byte(`"SUCCEEDED"`), &state); err != nil {
		panic(err)
	}
	terminal, err := state.Terminal()
	if err != nil {
		panic(err)
	}
	fmt.Println(terminal)
	layout, err := job.NewKeyspace(job.KeyspaceConfig{
		Qualifier:         "primary",
		Namespace:         "jobs",
		ShardCount:        7,
		FanoutBucketCount: 11,
	})
	if err != nil {
		panic(err)
	}
	shard, err := layout.ScheduleShard("a")
	if err != nil {
		panic(err)
	}
	keys, err := layout.Shard(shard)
	if err != nil {
		panic(err)
	}
	fmt.Println(keys.Schedule)
	config := job.DefaultDefinitionConfig("nightly")
	config.Cron = "0 0 0 * * *"
	definition, err := layout.NewDefinition(config)
	if err != nil {
		panic(err)
	}
	next, err := definition.NextFireAt(0)
	if err != nil {
		panic(err)
	}
	fmt.Println(next)
}
```

## JSON与对象复用

这些封闭类型实现JSON整值编码与解码。只写出已知名称字符串，未知整数不产生部分编码。
解码只接受一个JSON字符串，其解码后名称仍须精确匹配；null、数字、布尔、数组、对象及未知名称拒绝。
成功后才整体替换接收者，失败保留原值，不把null当成成功、停用或空状态。

单个JSON输入最多MaxWireJSONBytes，即256字节，包含字符串转义与外围JSON空白；
线名解析最多32字节。语法、类型、未知值和容量拒绝均为固定ErrWireValue，错误不包含输入正文。
包外JSON对象的必填字段和缺失语义仍须由对应消息或记录读取器验证。

## 执行权边界

状态名及终态判定只解释记录，不验证owner、attempt token、assignment epoch、租约或当前角色。
RUNNING不授予业务写权，终态记录也不证明本地Handler及全部defer已退出。
定义状态不能替代持久CAS，结果码不自动发起重试、ACK、取消或外部补偿。

当前提供来源绑定、共同基础布局确认、含冻结IANA数字Cron的不可变定义、严格载荷、索引、记录和频道地址、稳定身份与有序快照摘要。
执行共同布局与运行参数确认、命令元数据探测、定义登记及期望版本管理、逐分片准入、定义/Run快照读取、幂等手工Run创建、有界到期观察、本地误触发计划及单项与批量到期触发；
还提供固定Worker集合的显式执行器登记、单Worker能力退役、冻结请求心跳、普通节点受管HeartbeatLoop、单调存活预算与过期撤权、全量注销、有界两阶段注册表回收、兼容能力快照、普通Run冻结请求与持久领取、续租、完成、恢复、延后和取消，以及Fanout根及分片原子投影。冻结Handler绑定、受管真实执行与自动租约续期、PEL优先单条Dispatch消费及受管DispatchLoop、显式ScheduleScanner与RunRecoveryScanner轮次、普通MaintenanceLoop、visible提升、持久标记收敛及保留历史的tombstone索引退出提供显式入口。OrdinaryNode连接普通任务的私有登记、心跳、消费、维护及真实排干，宿主仍管理共享定义及持久未知核对；Fanout跨槽协调执行和未知事实自动清账尚未提供。
这些协议值不能单独建立混合语言运行节点，不能从读取名称相同推导运行时已经互通。


## 新创建根的显式重入采用边界

`BeginFanoutAfterCleanup`、`BeginFanoutAfterPhysicalCancelCleanup`和`BeginFanoutAfterCreatingCancelCleanup`分别保留各自取消来源，只在同一新Begin完整合同、当前普通根权威和原窗口下只读采用新CREATING。新根仅允许正常Begin控制、Add计划的`shardPlanDigest`、`shardPlanBatchSize`、`shardPlanBatchCount`、`shardPlanPayloadBytes`及按新成员总数限定的`shardBatch:`标记；合法Add进度可继续采用并完成原Commit。

额外取消、清理、对账、提交或能力动作控制及未知字段均拒绝，不能以共同字段候选或旧阶段名单推导当前权限。检查只访问有限已知字段并核对完整字段数量，不枚举未知字段名或读取其正文。拒绝不删除额外字段、重置进度、补齐watch或清除旧Unknown；新成员总数可以独立于旧代变化。


## 受管Fanout Handler

`catalog.NewHandlerExecutor()`为原Fanout绑定建立独立执行域，使用`RuntimeConfig.ExecutorCapacity`和`HandlerCapacity`限制总责任数与每Worker责任数；总容量最多`MaxHandlerExecutorCapacity`（65536）。构造不登记节点或启动后台工作。复制执行器句柄共享门禁，分别构造的执行域不提供跨域或跨进程的内存去重；宿主应为本地接收入口复用同一执行域，并继续管理注册、心跳、业务幂等及外部写入的fencing。

`executor.Execute(ctx, startRequest)`同步执行原`FanoutAttempt.Start`、`LoadExecution`、精确原Handler及一次`Finish`。请求须来自本catalog精确原声明、同私有来源和完整配置；公开描述及JSON不能恢复绑定。开始Redis调用前，执行器要求本catalog的Registry已完整确认当前Worker的ACTIVE能力、没有未决且仍在存活窗口内，再原子取得总容量、Worker容量和`FanoutID/seq`物理责任。epoch、attempt或token变化不能让同一分片在旧回调仍活时重入。容量、重复、停止和登记证据不足的拒绝不先领取持久执行权。

ctx须存活，可没有deadline；每次内部Redis调用另受30秒、捕获的节点截止与初始租约共同限制。业务context还受`min(定义TimeoutMillis, MaxRunDurationMillis)`约束，后来的心跳不会扩张本次初始窗口。领取、载荷准备及其确认日志都有独立权威监督；业务监督不等待诊断输出，超时日志堵塞时仍继续检查节点和旧租约。节点撤权、未决或旧窗口耗尽会先关闭业务与完成权、停止新准入并保留已领取责任，再交付日志；无法强制终止忽略context的业务代码。

业务同步返回且全部defer真实退出后，执行器永久关闭保存的Execution业务副本，再沿仍有效的旧权威完成。返回的Outcome保留原结果合同；错误、nil或panic转为固定Retry及有限摘要，不格式化任意Error或String对象。caller取消及定义超时在实际退出后分别以Cancelled或Timeout收口，完成使用独立取消链但不增加权威预算。Goexit和已领取未收口的异常保留原物理责任，不伪作业务成功。真实DRAINING心跳允许已有工作排干，新工作仍要求ACTIVE；注销属于实际撤权。Fanout业务上下文继续拒绝普通根Prepare。

`Status()`的Active计已受理业务责任，ControlActive计有效Execute及StopAdmission控制调用，包括可能阻塞的拒绝或确认日志；观察方法不新占业务槽。回调、defer、监督、底层控制及最终日志实际退出后才归还容量。`StopAdmission()`先关闭本执行域新准入再交付INFO，已有工作继续承担收口责任。宿主先停止上游投递并调用StopAdmission，再用存活且剩余期限最多30秒的ctx调用`Wait(ctx)`；等待超时或caller取消不能提前归还真实在途责任。

`Pending()`交付按FanoutID/seq排序的独立有界值，保留原Start意图、已知attempt/token和已形成的完成意图，不长期保留载荷、Handler或执行上下文。存在Pending时Wait返回`ErrFanoutHandlerUnsettled`。这一物理责任账与Raw Start、Renew、Finish账及父OrdinaryNode责任分别保留；明确的失权或旧令牌完成拒绝不会伪造Raw Unknown。后来的完成、成功等待、句柄复制或元数据注销均不清除旧Pending；需要宿主结合原意图核对持久事实与业务外部副作用，不能自动重放。

该入口只监督初始窗口，不自动续租、注册心跳、消费通知、轮询远端持久取消、重分配或推进普通等待根聚合。真实持久取消在完成时仍服从原原子门禁。正常开始和完成为INFO，异常按有限原因限频，日志不展开Worker、FanoutID、owner、token、意图或业务摘要。


## 受管Fanout自动续租

`catalog.NewRenewingHandlerExecutor()`建立动态续租执行域，复用原私有绑定、总容量、Worker容量和FanoutID/seq物理唯一责任，`Status().AutomaticRenewal`为true。构造不登记节点或启动后台；现有`NewHandlerExecutor()`继续只监督初始窗口。宿主仍负责同一执行域的复用、节点注册、心跳及停止上游投递。

领取和载荷准备阶段仍受当时捕获的节点及首次租约约束。准备真实结束后，业务context保留caller取消和`min(定义TimeoutMillis, MaxRunDurationMillis)`，节点与lease由独立监督及checkpoint复验原Registry和原owner已经完整发布的当前单调窗口。完整心跳可延长动态节点窗口；持久续租还须在同次当前普通根及唯一目标证据成立、Raw和本地确认日志全部返回、旧窗口仍活时才能采用。收到Raw OK或阻塞确认都不能提前延长业务权威，迟到完整回执只保留事实。

周期来自`LeaseRenewMillis`，每次真实返回后重新计时，最多一个续租调用在途，不补发积压时刻。续租复用同一owner和已冻结Execution，不重复读取参数正文。网络、解释或日志等待期间，独立业务监督继续检查旧窗口和节点；真正失权先关闭业务与完成权、停止新准入并保留物理Pending，再交付诊断。Source额度不足同样停止该已领取责任，不排队或隐式重试；明确未发送的失败不会伪造Raw Unknown。

正常业务返回、caller取消和定义超时停止新的续租预约；已经授权的调用保留到全部I/O、defer及日志真实退出，之后才允许唯一Finish并归还容量。持久取消在Raw诊断前关闭业务，不采用取消回复扩大旧窗口；回调及真实defer退出、全部续租完成且原权威仍活时以Cancelled收口。超时以Timeout收口，真正失权不会借取消原因重新获得完成权。

`StopAdmission()`只停止新工作，已有工作继续必要续租以完成排干；宿主应让心跳持续到已有责任实际退出。完整DRAINING心跳允许已有分片续租及完成，新工作仍要求ACTIVE；注销、存活过期或未决心跳真实退出后未确认会关闭动态权威。Active和ControlActive持续到业务、续租监督及全部日志真实退出，Raw Source可能已经释放而本地控制仍在交付确认。Wait及Pending保持原独立责任合同，元数据清理或后来成功不清除旧账。

正常续租和完成保留INFO，失败按有限原因限频，不打印业务身份、token、意图、任意错误正文或摘要。此入口不启动注册心跳、消费通知、批量续租、重分配或普通根聚合；外部副作用仍须使用原token实施fencing与业务幂等。

## Fanout显式通知处理

`catalog.NewNotificationConsumer()`将本catalog解析的定向通知接到持久接收、可见性等待、容量背压和受管自动续租业务。`consumer.Process(ctx, notification)`同步处理当前初投和改派代次的定向通知。构造和观察不登记节点、续心跳或订阅频道。宿主通过`consumer.Registry()`管理同一私有登记域，开始处理前须完整确认精确Worker的ACTIVE能力。通知须来自同私有来源、完整配置及精确原声明，处理时还须符合当前目标、启动身份、代次和收件消息。公开描述和JSON不能恢复处理资格。

AWAITING_RECEIPT沿原持久Accept接收后重新读取；当前RECEIVED沿`NewReceivedStartRequest`形成领取定位，支持原消息仍存在的容量和重试历史。缺席或已经前进的通知正常跳过。实际Start继续完整复验普通根、唯一目标、Worker合同、原消息、参数见证、fence与当前租约。固定收件组由首次Start在全部门禁成立后按需准备，不创建空Stream；正attempt或运行采用丢组仍拒绝，只ACK自己的组并保留共享消息。

可见性由同桶服务器TIME及有界shard、ready和root控制只读观察，不读取业务正文、更新TTL或授予执行权。正常等待交付`Description().Code == "waiting"`、NextVisibleAt和RetryAfterMillis，不调用Handler、不忙等。提示保留原持久ready，**宿主必须按等待结果或持久ready再次交付通知**；本入口不自动重驱。时间提示可能落后于并发状态，实际执行仍以最终领取校验为准。初次处理捕获的节点窗口只会收紧，后来心跳不能复活旧接收；业务启动后沿受管执行器已确认的当前节点和租约窗口续租。

通知许可与业务许可分别计算。通知总量为`min(65536, max(16, 4*ExecutorCapacity))`，每Worker通知量为`min(通知总量, max(16, 4*HandlerCapacity))`；业务槽继续使用原ExecutorCapacity及HandlerCapacity。通知开始访问Redis前取得总量、Worker及FanoutID/seq唯一责任，同一物理片的epoch或token变化不能绕过尚未退出的调用。当前分片因本地业务槽不足未能执行时，在同一接收窗口仍有效且准入开放的条件下提交`DeferForCapacity`，保留该代次的CONTINUE固定容量窗口，正常交付延后或超窗事实。停止、重复和失权不作为容量不足处理。

Process的ctx须存活，可没有deadline；每次内部RPC另受30秒、原调用及捕获节点窗口限制。`FanoutNotificationResult`分别通过Description、Acceptance、Deferral和Execution交付独立副本，只记录本调用实际获得的完整事实。后续读取、取消或业务失败不会抹去已知接收回执；底层在取消后才完整返回时，仍保留已知事实并交付调用取消结果。Observed只表示本次形成了已接收定位，Accepted只表示本次获得完整Accept回执，均不等于已经调用Handler或持续持权。

`Status()`的Active覆盖已受理通知的全部真实I/O、业务、defer、续租及最终日志；Resolving另计[真实信号处理](#fanout真实信号处理)中尚未交接的Worker寻址，与Active合计受通知总容量限制。ControlActive计有效处理、寻址、父子交接、拒绝和停止诊断，一个信号在父子流程中可承担多项控制责任。Source由各实际RPC持有到其真实退出；直接等待探测在最终诊断结束后归还，进入子执行器前先交接Source额度，支持MaxInFlight=1。取消、超时和停止不能提前归还真实责任。`StopAdmission()`先同时关闭新通知和子业务，已授权接收保留迟到事实，已有业务继续续租排干。宿主先停止上游、关闭新准入，再以存活且剩余期限最多30秒的ctx调用`Wait(ctx)`。

`Pending()`按FanoutID/seq交付有界阶段、原意图和已知执行身份，不保留参数或摘要。Raw Accept、容量、Start、Renew、Finish及子执行器继续承担各自独立账；消费者只归属本通知实际授权的发送和子执行责任，在底层未知诊断仍阻塞时即可观察，不重复计算同一物理责任，也不归入共享catalog其它调用的同形意图。存在未决时Wait返回ErrFanoutNotificationUnsettled；复制句柄、注销、后来成功和日志恢复均不清账或自动重放。

复制消费者句柄共享准入和物理责任，独立构造的消费者不提供全局内存去重；宿主应为同一本地接收域复用一个实例，并管理订阅generation、注册心跳、上游停止及持久ready重驱。正常等待、容量延后和完成使用INFO，有限拒绝不展开业务标识、意图、正文或任意错误文本。本入口不提供订阅管理、Fanout节点自动协调、watch轮询、重分配、普通等待根聚合或未知事实自动核对；业务外部写入仍须使用原token实施fencing与幂等。

## Fanout真实信号处理

`consumer.ProcessSignal(ctx, signal)`将`FanoutSubscription.Next(ctx)`交付的真实notify信号接入原通知消费者，支持初投与当前改派分片。会话必须来自构造catalog的同一个私有RuntimeProfile，并使用相同NodeIdentity和StartupID；公开同形配置、描述或JSON不能替代原绑定。Receipt信号、错误桶、非规范四字段信封及已失效的订阅代次在寻址前拒绝。接收回执须由宿主另行路由。

四字段信封不含Worker。入口复用原信封与Keyspace合同取得坐标，再于已确认ACTIVE登记的捕获窗口内执行两项只读marker比较和单桶Worker探测。探测仅访问固定小控制字段，先HSTRLEN再HGET，Worker最多128字节；不读取parameterPayload、历史摘要或根正文，不创组、确认消息、修改索引或TTL。来源、协议和稳定坐标不符返回只读验证失败；目标、消息或分配代次已前进时跳过，累计分配数须与当前代次相容。未知本地Worker正常跳过；随后原Process仍完整复验任务合同、参数见证、普通根和最终持久权威。

Resolving与通知Active合计不得超过通知总容量，尚未定位Worker时不预留或猜测某个Worker业务槽。寻址Source持有到真实RPC与只读失败诊断结束，成功交接前先归还，再进入原有接收与执行RPC，支持MaxInFlight=1。只读异常、取消、panic、Goexit及诊断阻塞不产生任务写入Unknown或Pending；原持久写入和业务未决继续归同一消费者的原独立账。

ctx沿用Process的存活取消及可选总期限，每次寻址另受30秒及本次捕获节点截止约束，后来心跳不延长旧输入窗口。发布通知容量与FanoutID/seq物理责任时，会话失效与准入使用同一状态锁串行化，并复验全部旧健康窗口。完整Worker提示在返回后失效，也不能开始新通知。已经受理后的任务继续按原Registry与任务租约处理；后来传输关闭不会被解释为已经授权的接收Unknown，也不会撤销仍有效的业务写权。

等待结果仍要求宿主按服务器可见性或持久ready重交付。当前信号可继续交付ProcessSignal；订阅已经失效时，恢复定位仍须持久复验及节点准入。未绑定订阅心跳的显式处理域可通过`Process(ctx, notification)`接入恢复定位；绑定订阅心跳的节点在原代次失效后保持排干，显式定位也不能绕过该门禁。本入口不自动重连、扫描、登记/HB、处理receipt或装配完整Fanout节点。宿主先停止上游及新准入，再等待真实控制和已有业务排干。

## Fanout订阅绑定心跳

`registry.NewFanoutHeartbeatLoop(subscription)`为原Registry准备一个`HeartbeatLoop`，必须使用同一私有RuntimeProfile和完整ExecutorIdentity的真实订阅，且Registry至少包含一个Fanout能力。构造无I/O，可在Open之前进行；普通`NewHeartbeatLoop()`继续拒绝Fanout声明。普通与Fanout声明可以共享同一个完整Registry和心跳修订，不能以同一身份并行维护两个独立Registry。

启动顺序为：先`subscription.Open(ctx)`收齐全部固定桶的准确频道ACK，再将该Registry全部声明显式Register为ACTIVE，最后显式调用`loop.Run(ctx)`。Run复验原代次全部健康窗口、完整登记和最后保守节点窗口；没有ACK、部分登记、未知结果、过期或另一个活动owner均拒绝。构造和订阅Ready不代替节点登记，更不授予任务租约。Run使用宿主提供的生命期，每次实际调用仍受30秒及原节点剩余预算约束。

订阅失效先使原代次不能接纳新工作。循环独立于网络和诊断等待，将意图永久降为DRAINING，并在同一连续修订序列发送后续心跳；新通知、显式通知、直接受管Handler及新的ACTIVE心跳请求均检查绑定资格。失效之前已冻结的逻辑心跳保持原载荷和完整回执，随后必须发布DRAINING，不把迟到的已知结果伪装为Unknown。正在运行的业务仍由节点存活窗口、原attempt/token和实际任务续租监督，DRAINING允许其真实排干和一次完成。

`Report(state, inflight)`保留原显式在途观测，DRAINING不能恢复ACTIVE。`Snapshot()`除真实Calling、Active、Attempts和Acknowledged外，提供`SubscriptionBound`、`SubscriptionGeneration`及永久`SubscriptionLost`；历史ACK数和新订阅Ready都不能恢复旧owner。断线只产生有限类别的WARN，日志不展开身份、频道或底层错误材料；输出阻塞不延迟本地门禁或旧窗口撤权。

循环保留同Registry唯一owner、原Unknown请求及真实Source、I/O和日志退出责任。`StopAdmission()`停止本owner的节点心跳，不能代替优雅排干；宿主应先停止上游和新通知，报告DRAINING并保持循环到已有业务真实退出，再停止心跳、显式注销并关闭借用订阅。`Wait(ctx)`超时不移交owner，成功也不证明订阅已关闭或远端已注销；未知事实沿原独立账继续待核对。

本入口只绑定一个真实订阅生命期，不自动Open、Close、Register、Unregister、重连或恢复ACTIVE。即使替换订阅已经取得更高代次完整ACK，旧循环仍保持DRAINING。订阅恢复后的心跳交接、持久ready重驱、receipt/watch及完整Fanout节点协调仍由宿主负责。

## Fanout订阅恢复监督

`registry.NewFanoutHeartbeatSupervisor(subscription)`建立可显式交接更高订阅代次的监督句柄。构造遵循原私有profile、完整ExecutorIdentity及Fanout声明规则；启动仍须先完成订阅全部ACK，再完整Register为ACTIVE，最后显式`Run(ctx)`。同Registry只允许一个心跳owner；普通`NewHeartbeatLoop`和单生命期`NewFanoutHeartbeatLoop`继续保持原有边界。

传输失效后监督器先关闭新工作资格，继续发布DRAINING并监督旧窗口。宿主须等待旧订阅真实关闭，再用同一profile和身份创建候选订阅并完成`Open(ctx)`全部ACK。随后显式调用`supervisor.RecoverSubscription(ctx, replacement)`；候选就绪本身不开放业务。恢复只受理更高原代次、完整已知排干心跳、仍有效节点窗口且无普通周期、另一恢复或未决操作的状态，竞争返回`ErrHeartbeatLoopBusy`，不排队或替换已有责任。

恢复在原Registry连续修订中提交唯一逻辑ACTIVE心跳。完整回执、实际发布状态、候选全部当前健康窗口和未停止事实必须共同成立，并在同一控制临界区交接订阅引用与generation。旧消息永不恢复当前资格；新代次重复提示也不能重复执行已经受理的物理分片。业务继续使用原attempt/token和任务租约，传输交接不会取消仍有效的Handler。

`FanoutHeartbeatRecoveryResult`中的`Generation`为本次候选代次，`Heartbeat`为完整已知心跳事实，`EffectiveState`为同次脚本实际发布的`ACTIVE`或`FANOUT_UNREADY`，`Adopted`才表示本地资格已采用。正常心跳保留原参数及回执合同；私有恢复内部取得实际状态，不能把请求中的ACTIVE当作服务端已经解除保护。`ErrFanoutHeartbeatRecoveryHeld`表示冷却保护仍在：完整租约续期事实保留，候选未采用，监督继续排干；保护期结束且节点仍有效时，可再次显式提交同一仍健康的更高候选。

`RecoverSubscription`需要存活且剩余最多30秒的ctx，实际调用还受受理时捕获的旧节点截止约束。后续确认不能延长本次调用预算。取消只协作通知实际操作，底层忽略取消或诊断阻塞时仍须真实结束才退出；主控独立检查节点窗口，不能用网络或输出等待续命。候选在写入授权前失效不产生写入Unknown；已授权请求的完整迟到ACTIVE保留事实但不采用失效候选，随后以连续修订发布DRAINING。真正Unknown保原唯一意图并停止，不隐式重发，完整注销也不能抹掉监督器的未决事实。

`Report(state, inflight)`继续只允许ACTIVE或DRAINING，后者为宿主永久排干意图，不能被更高代次或恢复回执解除。只有订阅故障产生的临时DRAINING可恢复。`StopAdmission()`永久关闭本owner；停止与恢复并发时，晚到确认不能重新开放本地资格。ctx取消、停止和过期都保留实际调用、Raw诊断与本地回执诊断的真实退出责任，`Wait(ctx)`超时不移交owner，也不证明已经注销或关闭订阅。

`Snapshot()`在同一控制锁内提供原心跳字段及`Recovering`、`RecoveryAttempts`、`RecoveryAcknowledged`、`Recovered`和`ExplicitDraining`。恢复尝试按已受理逻辑周期计数，完整租约回执包括仍处保护态的事实，实际采用另计`Recovered`；计数不代表业务授权。`Recovering`持续到主控收取真实完成通知，API返回后可短暂保留该状态。日志只记录有限类别和实际发布状态，不展开身份、频道、请求或任意底层错误；Raw日志结束才归还其Source，本地诊断继续由监督owner承担。

Source的`MaxInFlight`同时约束宿主订阅初始化、节点心跳及业务控制；配置须覆盖实际并行责任。恢复与普通心跳串行，共用完整RuntimeConfig中的`HeartbeatMillis`和`ExecutorExpireMillis`，不扩大Handler或Worker容量。宿主应先停止上游新通知并报告DRAINING，保持监督直到已有业务真实退出，再停止心跳、显式注销及关闭借用订阅。

监督器不自动Open、Close、Register、Unregister、重连、扫描持久ready、处理receipt/watch或核对Unknown，也不自动聚合普通及Fanout执行域。完整节点装配仍由宿主承担；同身份不能并行运行两个独立Registry推进心跳。业务外部写入继续需要原token的fencing与幂等。

## Fanout受管信号循环

`consumer.NewSignalLoop(supervisor, workers)`将原FanoutNotificationConsumer交给固定worker驱动，supervisor须为同一个私有Registry的FanoutHeartbeatSupervisor。workers范围为1至min(MaxFanoutSignalLoopWorkers（256）, 原通知Capacity)，不扩大原Handler总容量、Worker容量或Source额度。构造只操作内存，不创建goroutine、订阅、登记或调用Handler；宿主仍拥有监督器、订阅及客户端。

宿主先完成全部订阅ACK、全部原声明ACTIVE登记，运行恢复监督器并取得至少一次完整心跳确认，再运行`loop.Run(ctx)`。原节点窗口、当前健康订阅及完整登记缺一不可；普通周期心跳仍在途时可先取得循环占用，但读取暂停到确认。一个consumer只能有一个活动loop，竞争失败和未取得owner的Stop不会关闭健康处理域。复制loop句柄共享同一单生命期；宿主应由此循环统一驱动信号队列。

读取主控仅跟随监督器已经正式采用的subscription和generation。订阅失效或恢复调用在途时暂停新读取及交接，原Handler继续节点与任务租约；候选只取得全ACK还不能被读取，只有实际ACTIVE确认并完成本地代次交接后才继续。显式永久DRAINING关闭新准入，不能由恢复或晚到回执重开。循环不构造替代订阅、调用RecoverSubscription、更新心跳inflight或运行普通任务；这些控制仍由节点宿主组合。

循环只创建固定处理worker及一个读取主控，不建立额外通知队列，不按通知派生goroutine。receipt仅计为唤醒提示并消费，不进入Handler或直接改变持久状态。notify沿原ProcessSignal执行寻址、持久接收、等待与受管业务；没有空闲worker、已知容量或重复拒绝时舍弃提示，不ACK分片或隐式重发。已知临时失效门禁且没有未决时同样舍弃旧提示。持久receipt/ready扫描及等待后的重新投递仍须宿主显式安排，单靠非持久订阅不能保证最终唤醒。

Source额度需同时容纳心跳、并行业务控制及其它共用来源的实际调用，workers不代替额度预算。Source忙可能使本条提示被舍弃，也可能使独立心跳owner停止。真实控制失败先关闭consumer及内部执行器的新准入，再交付Run结局；真正Unknown保留原Raw及消费域的独立待核对责任，不自动重发、采用或清账。只读异常关闭后续处理，但不凭异常虚构任务写入Unknown。

`loop.StopAdmission()`先永久关闭两层新准入并取消Next等待，再记录停止，保持已受理业务和自动续租。父ctx取消、监督器失权或内部异常先保护再协作取消旧业务。Run在正常排干期间仍观察父取消与原节点窗口；任何出口都等待真实RPC、Handler、defer、worker及最终诊断结束，不能强制终止不配合的goroutine。Loop不自动停止借用心跳、关闭订阅、注销节点或关闭客户端。节点宿主应先停止所有新业务并报告DRAINING，保持心跳直到旧业务实际排干，再停止心跳、关闭订阅并沿原Registry注销。

`Wait(ctx)`等待当前Run及有效Stop的真实控制和诊断退出；等待超时不解除consumer占用，不取消责任或清除原账，尚未Run时的idle不构成未来启动屏障。真正未决返回ErrFanoutSignalLoopUnsettled。正常停止后的单生命期不能重新开放，新的句柄也不能绕过已经关闭的consumer。

Snapshot的Started和Active表示生命期责任，Calling表示尚未真实返回的ProcessSignal，ControlActive覆盖Run、Stop及其拒绝诊断。Paused与SubscriptionGeneration交付本循环最近观察到的已采用状态，不提供持续授权；Notifications、Receipts、Dropped、Processed、Invoked和Finished采用饱和计数，调用返回后才统计处理及业务结果，Finished仅计完整已知OK。Unsettled也观察原消费域已发布的账，不等待慢诊断返回才显示Unknown。默认格式、结构日志和JSON保持私有绑定不透明，日志按固定原因限频。

## 普通与Fanout统一运行节点

`profile.NewRuntimeNode(bindings, subscription, ordinaryWorkers, fanoutWorkers)`把冻结的本地Handler计划装配成单生命期`RuntimeNode`，适用于普通任务、Fanout接收端以及两角色共存的进程。两角色复用一份完整Registry、唯一节点心跳及共同业务总容量；Worker容量、物理任务唯一责任、任务未决和心跳未决继续各自保留。

节点在就绪后按 `MinScanIntervalMillis` 推进原布局的普通删除、具有本地普通定义的等待、Fanout 根、回执、Ready、租约和回收。仅注册普通 Handler 的节点也参与跨槽协调。开放 Fanout 根的过期租约恢复需要对应 Worker 的执行配置，取消专用租约回收可以依据已有的取消根进行。改派候选按根冻结的 Worker、合同修订、Schema 和编码从原登记读取，并在原分派被撤销前复验当前资格。登记合同冲突时保留该分派，等待后续轮次重新观察。每个调度分片和桶使用有界调用，来源暂忙时由下一轮接续。

受管控制遇到可复验的只读故障时，在原调用完整退出后重新读取索引。60 秒滑动窗口内最多重试五次，连续退避从 100 毫秒起翻倍，单次最多 5 秒。完整成功的一轮重置连续退避，窗口内的失败仍计入预算。停止会结束退避。预算耗尽、布局或记录拒绝结束本子控制，已发送且结果未知的持久动作立即关闭节点准入并保留原责任。节点等待控制调用真实退出，再完成排干。

节点的固定信号 Worker 可以在原节点窗口内等待同一通知的当前 Ready 时刻，并有限次重新观察。等待期间不占用 Source 额度或业务许可，停止和订阅换代会阻止后续受理。领取时若同一分片的唤醒次数和持久可见点已经推进，分片身份与同槽 Ready 索引仍须完整一致，旧观察才会返回 `STALE_READY` 并保留当前分派。

构造只准备内存，不登记能力、调用Handler、启动goroutine或打开订阅。至少需要一条绑定，任务、Worker、完整身份、来源及RuntimeConfig须满足原catalog合同。缺席角色的worker数必须为零；存在角色沿各自DispatchLoop或SignalLoop的冻结容量及256上限。普通角色建立原MaintenanceLoop，持续连接调度、可见提升和到期普通租约恢复；只有Fanout角色时不创建普通维护。

`RuntimeNode` 与 `OrdinaryNode` 的受管普通维护使用冻结的 `ScanBatchSize`。每次调度和租约读取最多 4096 项。调度发布按最多 256 项的同槽批次提交，可见提升每轮最多处理 256 项。后续轮次继续处理到期待办。运行合同和指纹保持调用方的原配置。

存在Fanout绑定时，subscription必须来自同私有profile及完整身份，并在`Run(ctx)`前由宿主完成全部频道ACK；没有Fanout绑定时必须传nil。宿主先准备共享布局、定义及借用订阅，再构造节点并同步驱动Run。Run完整登记所有绑定，等待首次真实心跳确认后才开放消费与维护；任一部分启动失败都先关门、等待已发调用真正退出，再尝试撤销已触达的完整成员集合。启动及最后清理各有独立最多30秒预算，超时仍等待不配合取消的调用及日志实际退出。

`profile.NewRuntimeNodeWithSubscriptionPlan(bindings, plan, ordinaryWorkers, fanoutWorkers)` 使 Fanout 节点拥有订阅会话。构造只准备内存，`Run` 获得节点占用后才按原启动预算建立全部固定桶频道，完整 ACK 后进入登记与首心跳。业务、维护与心跳退出后，节点等待自己的订阅真实关闭，再注销原登记。关闭失败保留原会话及节点占用，宿主可以通过同一个节点的 `CleanupMetadata` 接续清理。客户端和 Source 的最终关闭由宿主管理。

节点存在Fanout角色时，两角色的新读取都跟随同一恢复监督。原订阅失效会暂停新读取，合法旧业务继续沿原节点与租约窗口续期。借用订阅的节点由宿主准备更高代次完整 ACK 会话，再通过 `node.RecoverSubscription(ctx, replacement)` 交接。服务端 ACTIVE 与正式本地采用都成立后才继续。启动中恢复拒绝 Busy，永久停止、失权和持久未决封闭后续资格。

自有订阅失联后，节点等待原登记的 DRAINING 心跳确认与旧会话真实退出，再按原计划建立更高代次。60 秒滑动窗口允许五次尝试，从 100 毫秒起指数退避，单次最多 5 秒。成功采用只重置连续退避。恢复心跳遇到来源暂忙时保留同一候选。只有全部频道 ACK、连续 ACTIVE 回执和本地正式采用都成立，两角色才恢复新读取。恢复心跳结果未知时，节点保留原心跳责任并停止，后续清理等待实际恢复和会话退出。

`StopAdmission()` 先不可逆关闭全节点新准入，并立即冻结永久 DRAINING 意图，再记录停止。正常停止保留旧业务与续租，直到全部消费、维护、业务及在途日志真正退出。排干心跳取得真实确认后才退出。父 ctx 取消、真实失权或子阶段失败时，先保护全节点，再请求旧业务协作取消。节点等待业务、恢复、心跳及原调用实际退出，最后尝试原 Registry 注销。同 profile 的其它 RuntimeNode、OrdinaryNode、独立维护和旧清理在上述责任真实结束前不能取得发布权。

`Snapshot()`提供独立有界标量。Ready表示当前完整登记、节点窗口、已采用订阅及运行资格同时成立；Paused只表示恢复等候。Inflight精确取共同域已受理业务数，不再加外层consumer重复计算。ControlActive覆盖Run、有效Stop、恢复和显式清理及其真实日志；Calling、Starting、Cleaning、Registered、CleanupPending、HeartbeatPending、Unregistered及Unsettled分别观察控制和持久责任，不授予执行权。

`Wait(ctx)`等待本节点全部有效控制及实际日志退出，等待取消不释放profile占用；尚未Run的idle也不阻止以后启动。真实idle仍有未决时返回ErrRuntimeNodeUnsettled；Wait成功仍须检查Run本次失败。`CleanupMetadata(ctx)`只在旧节点真正idle且同profile没有新发布者时显式处理原注销责任；元数据清理不能清除任务、心跳或装配控制的未决账，也不会重放未知业务。借用客户端、Source和订阅的最终关闭仍由宿主管理。

宿主通过任务入口提交新的 Fanout 创建请求。节点按持久索引接续已有根的等待、分发和恢复责任。外部业务写入继续需要原 token 的 fencing 与幂等。

### 提示期限与写入结果

每条已受理的 Fanout 提示使用接收时冻结的节点窗口。新心跳只推进节点资格和新提示的窗口。连接池等待、命令写入、读取完整回执和发送前核验均计入原调用期限。

| 现场 | 处理 |
| --- | --- |
| 原提示在只读寻址、分片投影、Ready 检查或发送前门禁先到期 | 结束该条提示，保留已经确认的接收。节点继续处理新提示，持久索引可以接续本条工作。 |
| 受管接收或领取确认普通根的等待截止已过 | 结束该条提示并保留现有分片事实。普通根的原等待索引继续驱动收尾。 |
| 接收、领取或容量延后的 `EVAL` 尚未编码，原生连接池等待先超时 | 返回 `ErrSourceBusy`，后续持久扫描可以接续。调用期限先到时按该期限的归属裁决。 |
| 独立 RPC 或 socket 截止先到、真实来源或协议故障 | 交由节点监督。迟到的错误仍保留原故障归属。 |
| 持久命令可能已经发出，完整结果无法确认 | 该操作按 Unknown 收口，关闭相关新准入并保存原请求的待核对责任。通过原持久事实和待核对入口核对结果。 |

只读 `EVAL` 和 `GET` 的独立 socket 写预算从取得连接、设置写截止时起算，独立读预算从完整写出请求、设置读截止时起算。只有能归属于原提示截止的 socket 超时才按旧提示到期处理。维护通知关闭、协议不支持维护通知，或 Cluster 主节点已在借用连接前确认自动降级且实际对端匹配时，按普通 socket 预算计算。域名主节点的证据须在原调用期限内取得，并核对当前槽路由与实际对端 IP 和端口。

### 运行观测

`Snapshot().Ready` 适合接入应用就绪判断，`Paused` 表示正在等候恢复。`Inflight` 跟踪已受理业务，`Calling` 和 `ControlActive` 反映尚未退出的调用与控制。`Unsettled`、`HeartbeatPending` 和 `CleanupPending` 分别提示待核对、心跳和注销责任。结合 `Run` 的结局与 `Wait` 判断是否可关闭借用资源。对有效的原请求使用对应的待核对入口，例如 `AcceptPending` 和 `StartPending`。日志通过 `nalog` 记录固定原因，外部观测以有界状态和错误分类为标签。 [应用运维](../../docs/operations.md#redisjob-节点)

## Fanout固定桶订阅计划

`profile.NewFanoutSubscriptionPlan(identity)`冻结同一来源、布局、完整RuntimeConfig及原`ExecutorIdentity`的订阅寻址合同。每个固定桶同时需要稳定NodeIdentity的通知频道和本次ExecutorID的回执频道；重启后通知地址保持，回执地址随StartupID变化。仅发起普通根的进程也可准备回执订阅，构造无需本地FANOUT_ONLY Handler。

`Description()`交付Runtime、Identity、PubSubMode、SubscribeCommand、BucketCount、ChannelCount及IntentDigest的独立标量快照。命令严格继承冻结模式：SHARDED对应SSUBSCRIBE，BROADCAST对应SUBSCRIBE，不按能力或错误静默改换模式。全部材料含摘要最多`MaxFanoutSubscriptionPlanBytes`（32KiB），完整运行配置和布局参与独立计划意图。

`Bucket(bucket)`只派生指定合法桶的两条原频道，Channels顺序固定为notify、receipt，两者属于同一Redis slot。方法复用原Keyspace地址规则，越界返回ErrFanoutSubscriptionPlan。计划不分配全量桶数组；BucketCount保持1至2147483647的完整布局域，ChannelCount使用uint64，最大为4294967294。支持如此大的纯寻址范围不代表已经配置或建立相应规模的实际订阅。

构造、Description及Bucket不读取时钟、借Source、访问Redis、登记或启动后台。Source忙或相关消费者已停止时仍可准备历史计划，不重新开放准入。复制wrapper共享不可变状态，修改输入wrapper、描述或频道数组不改变原计划；默认JSON、格式化和slog保持不透明，公开描述不能恢复私有来源关系。

计划提供订阅输入，不交付ACK、generation或fanoutReady。宿主可通过[实际订阅会话](#fanout实际订阅会话)完成有界连接与逐频道确认，再组合节点登记和通知处理。命令已经写出、Ping成功或客户端自动重连均不能替代完整订阅确认；持久receipt和ready索引继续承担通知丢失后的重驱责任。

## Fanout实际订阅会话

`plan.NewSubscription()`纯构造一次性`FanoutSubscription`。实际连接上限为`MaxFanoutSubscriptionBuckets`（64桶），每桶一条连接订阅同slot的notify与receipt，接收队列为max(64,4*桶数)，最多256项。更大布局可继续使用纯计划寻址，但实际会话入口拒绝。每个原RuntimeProfile同一时间只允许一个实际会话；它无需本地Fanout Handler，也不代替节点能力登记。

`subscription.Open(ctx)`使用存活且剩余不超过30秒的初始化期限，全部频道逐一收到正确模式、精确频道、唯一且计数递增的ACK后才Ready。初始化消息丢弃；成功后的连接生命周期独立于初始化ctx。Open期间占用原Source调用额度直到真实初始化返回，健康订阅不长期占用普通Source槽位。Generation在原profile内单调递增，耗尽拒绝，不能由公开材料恢复。

会话拥有专用客户端和连接，复制原来源的地址、Dialer/TLS、常规凭证提供器、数据库和OnConnect；Cluster通过原MasterForKey选取桶slot的主节点。宿主须保持借用客户端选项稳定，初始化回调须保留普通连接语义，不能自行改变订阅模式或频道。专用连接固定RESP2、关闭维护handoff、禁重试，每桶只允许一次物理拨号。SDK内部重连尝试在新网络调用前失效并拒绝，不沿用旧ACK；不静默降级SSUBSCRIBE或SUBSCRIBE。StreamingCredentialsProvider的动态重认证未纳入此连接合同，实际打开拒绝。会话不修改或关闭借用业务客户端。

线协议在交付SDK前验证完整RESP2帧，最大64KiB、128个值、八层嵌套及1024字节头行，长度超限在申请远端声明大小的内存前拒绝。订阅阶段只接受准确频道与模式的ACK、消息和健康回执；消息正文最多`MaxFanoutSignalBytes`（128字节）且须为UTF-8。通知不携带任务正文，业务仍应从持久合同核对实际记录。固定payload PING只监督已确认的同一连接，不替代初始ACK；健康窗口最多三秒且不超过原ReadTimeout，以发送前单调时刻扣除往返耗时，迟到PONG不能恢复旧窗口。

`Next(ctx)`使用同样最长30秒的等待期限，只交付当前Ready会话中的不透明`FanoutSignal`。`signal.Description()`显式返回Generation、Bucket、Receipt及Payload的独立快照；Receipt区分本次启动回执和节点通知。`signal.Current()`是原会话当前代次的瞬时观察，不证明任务状态、节点登记或租约，也不单独授予业务写权。默认JSON、格式化和slog不展开连接或信号内容。

任一断线、无及时健康回执、异常帧、意外订阅变化或队列溢出会先永久关闭本代Ready，再安排清理；旧队列和已取信号不能恢复为当前输入。业务应停止以该代次接收新提示，并依靠持久索引重驱遗漏，不能认为内存通知提供可靠投递。会话不自动登记/HB、执行Handler、扫描ready或receipt、恢复消息和重连。

`Close(ctx)`先失效，`Wait(ctx)`等待实际初始化、读取、健康监督和物理关闭责任结束。Status中的Active在这些责任结束前保持true，历史ConfirmedChannels不表示当前Ready。等待超时不释放profile独占；物理Close不确定时保留精确原连接，后续再次Close可重试，SDK已关闭自身对象不算物理关闭证据。只有旧会话真实退出后，宿主才能从计划新建并Open更高代次；原会话不能重复Open。上述控制与等待均使用最长30秒的调用预算，过期或无界输入拒绝。
