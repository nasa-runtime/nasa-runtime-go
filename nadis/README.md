# nadis

提供 Redis 批次命令、微批、锁、选主、Pub/Sub、Snowflake 编号与消息分区协调。导入 `nasa/nadis`，搜索和分区消费分别导入子包。

`RuntimeProfile.NewFanoutStartRequest`和`FanoutHandlerCatalog.NewStartRequest`沿真实原接收请求冻结原九键二十三参数，`ResolveStartRequest`保持同catalog原函数路由。构造不确认当前分片状态、取得执行权或确认消息，见[Fanout领取原请求](job/README.md#fanout领取原请求)。
`FanoutHandlerCatalog.Start`提供[首次分片持久领取](job/README.md#fanout首次持久领取)，完整当前门禁后发布fence和租约，只ACK自己的固定组并保留原消息。它返回持久事实；真实Handler调用与本地权威由宿主管理。
`catalog.NewReceivedStartRequest`提供[已接收通知的领取定位](job/README.md#已接收通知的领取定位)，从同源通知和当前RECEIVED观察冻结原领取协议；它保留原函数及参数见证，支持容量和重试历史，执行权仍由实际Start完整复验。

原接收链可继续处理[容量等待前缀](job/README.md#fanout容量等待前缀)，按当前容量证据复验后领取，并接续提前启动后的重试，核对投递与完整取消历史。 `catalog.NewCapacityDeferRequest`提供[容量延后请求](job/README.md#fanout容量延后请求)，按原三键八参数冻结CONTINUE意图，保留接收及重试历史；纯构造不发送命令或重新开放容量等待窗口。 `catalog.DeferForCapacity`提供[持久容量延后](job/README.md#fanout持久容量延后)，保持首段CONTINUE窗口并交付正常延后或超窗证据；宿主负责本地准入、在线监督和容量判断，发送后Unknown先共同停止并独立留账。 `FanoutHandlerCatalog.NewFanoutAttempt`提供[本地单次attempt](job/README.md#fanout本地attempt)，从自身真实领取结果建立保守单调窗口，支持不可逆撤权及真实在途等待；`LoadExecution`只读复验并交付绑定原owner的不可变Fanout业务上下文。 `catalog.NewRenewRequest`可从同私有来源的RUNNING观察冻结[续租定位材料](job/README.md#fanout续租请求)，构造不发送命令。 `catalog.Renew`以当前assignment、fence及正确恢复索引续期存活分片，发送后Unknown先关门留账。 `attempt.Renew(ctx)`提供[本地显式续租](job/README.md#fanout本地显式续租)，同次刷新根与唯一当前目标并在全部日志退出后复验旧窗口；DRAINING仅允许排干已有责任，过期owner不能复活。 `catalog.NewFinishRequest`提供[不可变分片完成请求](job/README.md#fanout完成请求)，保留原八键十四参数与有界结果摘要；构造不提交状态或根计数。 `catalog.Finish`提供[分片持久完成](job/README.md#fanout分片持久完成)，完整核对实际成员与根计数后提交重试或终态，最后成员发布桶结果；独立保留Unknown，普通等待根仍须另行完成。 `attempt.Finish`提供[本地单次完成](job/README.md#fanout本地单次完成)，先关闭业务安全点再提交，协作取消沿旧窗口收口，真实失权不能重新取得完成权。 原领取链可接续[规范重试前缀](job/README.md#fanout重试前缀)，递增 attempt/token，并让后续上下文、显式续租和连续投递保持同一执行身份。 连续投递还可观察[完整执行历史与早终态前缀](job/README.md#fanout执行历史与早终态前缀)，逐类核对实际终态与根计数；原消息退出只供生产端只读观察，本地执行权仍须完整原消息。
`catalog.NewHandlerExecutor()`提供[受管Fanout Handler](job/README.md#受管fanout-handler)：领取前取得总容量、Worker容量和FID/seq唯一责任，沿初始节点与租约窗口同步监督业务、真实退出及一次完成；已领取未收口保留独立待核对记录。
`catalog.NewRenewingHandlerExecutor()`提供[受管Fanout自动续租](job/README.md#受管fanout自动续租)，沿实际确认的节点及attempt窗口维持原业务责任，所有已发续租和日志真实退出后才提交完成。
`profile.NewRuntimeHandlerCatalog(bindings)`提供[普通与Fanout运行时绑定](job/README.md#普通与fanout运行时绑定)，两角色复用同一全量Registry，保留独立的任务/Worker路由、部分登记事实与注销责任；不自动启动节点或合并执行容量。

`runtimeCatalog.NewHandlerExecutor()`及`NewRenewingHandlerExecutor()`提供[普通与Fanout共同执行域](job/README.md#普通与fanout共同执行域)，显式合并两角色总容量与停止保护，保持各Worker、物理任务及未决账；实际业务、控制和诊断退出后才排干。

`runtimeExecutor.NewDispatchConsumer()`及`NewNotificationConsumer()`提供[两角色消费者共同装配](job/README.md#普通与fanout消费者共同装配)，复用原有执行器与共同业务容量，保留读取、通知、循环和日志的真实控制责任；停止后等待全部实际退出，再由宿主管理节点及借用资源。

`consumer.NewSupervisedDispatchLoop(supervisor, workers)`提供[普通消费的订阅恢复监督](job/README.md#普通消费的订阅恢复监督)，临时失联暂停新读取，完整ACTIVE确认及正式采用后继续；旧业务保留续租与排干，永久停止保持关闭。

`consumer.NewSignalLoop(supervisor, workers)`提供[受管Fanout信号循环](job/README.md#fanout受管信号循环)，固定处理worker跟随监督器已确认的当前订阅，临时失效暂停新读取，真实I/O、业务、defer和诊断结束后才交还消费责任。

## Java、Rust 和 Go 的 RedisJob 与计数互通

三端连接相同 Redis，使用来源 `primary`、命名空间 `billing`、手工任务 `wallet-sweep` 和同名 JSON schema。在去重记录有效期内，用原参数重试请求 `settle-42` 会得到同一个 Run ID。

| 端 | 提交手工任务 | Hash 字段减零 |
| --- | --- | --- |
| Java | `scheduler.triggerJson("wallet-sweep", "settle-42", params)` | `proxy.hDecrByIdempotent(key, field, 0L, nonce)` |
| Rust | `control.trigger(&definition, "settle-42", &payload).await?` | `client.h_decr_by_idempotent(key, field, 0, nonce).await?` |
| Go | `profile.ManualFire(ctx, definition, "settle-42", payload)` | `counter.HDecrBy(ctx, key, field, nonce, 0)` |

共享计数器时选择 Java 兼容协议，统一布局标识，默认来源 `primary` 对应 `redisProxy`。重复请求返回首次值。同一来源和命名空间内的 Fanout 取消与回收应交给一种兼容的协调器实现。详见[三端初始化、处理器、权限和失败语义](redis-interop.md)。 [English guide](redis-interop.en.md)

## 连接与配置

`profile.NewRuntimeNode` 和 `profile.NewRuntimeNodeWithSubscriptionPlan` 提供[普通与 Fanout 统一运行节点](job/README.md#普通与fanout统一运行节点)，共享全量 Registry、唯一心跳及业务总容量。自有订阅由节点建立、断线换代及关闭，借用订阅由宿主通过恢复入口交接。两角色在恢复时暂停新读取，永久停止后保持 Draining 直到真实排干。宿主负责准备布局和任务定义。

宿主创建 `go-redis/v9` 客户端，配置认证、TLS、连接池、I/O 期限及重试，再显式注入组件。这里没有统一的 Redis YAML 加载器或自动创建连接的应用目录。共享客户端必须有唯一关闭者，依赖它的任务真实退出后才关闭。

Snowflake 非复用账本对实际客户端有更严格的无重试要求，见 [Snowflake](SNOWFLAKE.md)。其它入口是否允许重试取决于命令幂等和未知结果的恢复协议，不能统一重放所有命令。

## 运行能力

| 能力 | 入口 | 责任边界 |
| --- | --- | --- |
| 显式 Pipeline | `NewPipeline`、`Session.Execute`、`Ticket.Result` | 先登记、再执行、最后取结果；Pipeline 不提供数据库式原子事务 |
| 自动微批 | `NewAutoPipeline`、`Submit`、`Close` | 合并网络发送，容量和停机语义以 [实现](autopipeline.go) 为准；不是持久任务 |
| 普通 Stream 发布 | `PublishStream`、`PublishStreamDefault`、`PublishStreamMany`、`Session.PublishStreamEvent` | 物理字段名是业务事件，JSON 信封仅含 `topic` 与 `data`。多事件同条目保留顺序与重复字段 |
| 普通锁 | `NewLocker`、`Acquire`、`WithLock` | 共享 holder、续租和条件释放；Redis 故障保留持有未知 |
| 选主 | `Elect`、`RunIfLeaderCancellable` | 协作取消不撤销已经提交的外部写入 |
| Pub/Sub | `Subscribe`、`PSubscribe`、`Publish` | 非持久广播，断线与接收过载可能丢失 |
| ID | `WorkerIDNamespace.AllocateManaged` | 永久消耗 workerId，受管生成器限制批量和逻辑超前 |
| 搜索 | `search.Bind[T]` | 需要 Redis Search，JSON 能力另需对应模块 |
| 分区流 | `partition.PollCoordinator` | 持有任期、PEL 恢复、业务执行与 ACK 责任分别建模 |
| RedisJob普通任务与协议 | `job.NewSources`、`job.Layout`、`job.RuntimeProfile`、`job.NewExecutorIdentity`、`job.ExecutorRegistry`、`job.OrdinaryNode`、`job.MaintenanceLoop`、`job.DispatchLoop`、`job.NewPayload` | 冻结来源、布局与运行参数确认、只读全主节点命令元数据、显式执行器身份与有界登记/单Worker能力退役/心跳/保守单调存活预算/撤权/注销、有界两阶段注册表回收与Fanout兼容能力快照、冻结普通Handler绑定、有界同步Handler调用与初始租约监督及显式自动续租、普通Dispatch单条非阻塞消费与PEL优先接管/有界元数据/真实排干、有界业务结果与普通Run冻结领取/续租/完成/过期恢复/延后请求、并行及串行持久领取与普通Run单次持久续租/完成/过期恢复/受控延后与显式attempt本地单调租约门禁与原子冻结执行上下文、Fanout根控制及分片执行材料原子投影、定义登记与定义/Run原子快照、幂等手工Run创建、有界到期扫描、本地误触发计划与单项及批量CAS触发、期望版本管理、逐分片准入、冻结IANA数字Cron及严格载荷；OrdinaryNode显式装配普通节点的登记、心跳、维护、消费与真实排干，宿主管理共享定义与未知核对，见[协议边界](job/README.md) |

普通Run还可通过`RuntimeProfile.PromoteVisible`显式提升到期可见项，保持原任务分片及Worker路由，在提交时复验删除与暂停，并在连续派发超过阈值后保留长退避恢复入口。该入口有界处理一批，不启动后台扫描或消费循环，详见[可见提升](job/README.md#普通run可见提升)。

`Layout.ScanLeasesDue`及`ScanWaitingDue`提供原分片租约和创建等待索引的有界只读候选。快照不移除索引或授予恢复权，后续状态迁移必须重新复验当前持久事实，详见[到期索引](job/README.md#租约与创建等待的到期索引)。

`RuntimeProfile.RequestCancel`请求普通Run取消：运行中及Fanout创建、等待根仅发布首次协作信号，未开始时才终态收口并处理有界串行交接。信号不代表Handler或外部副作用已经停止，Fanout桶取消与根收尾仍须显式推进，详见[显式取消](job/README.md#普通run显式取消)。

`FanoutCancelReconciliationRequest`从三类真实普通根取消完成结果冻结共同对账坐标，保留各自原私有证据链及完整确认历史。构造不写reconciledAt或开放GC，详见[取消完成对账请求](job/README.md#fanout取消完成对账请求)。

`RuntimeProfile.ReadFanoutCancelReconciliationRoot`只读复验原普通根持久完成、事件、索引退出及有界交接历史，允许后继继续运行，不重放交接或标记桶对账，详见[普通根复验](job/README.md#取消对账前的普通根复验)。

`RuntimeProfile.MarkFanoutAbsentCreationCancelReconciled`在普通根当前完成和整桶缺席终态内发布完整对账标记并沿原保留期移动watch，严格采用保留首次历史；回收通过独立入口执行，详见[整桶缺席取消持久对账](job/README.md#整桶缺席取消持久对账)。

`RuntimeProfile.MarkFanoutCreatingCancelReconciled`沿原Add计划的物理取消及独立缺席账发布完整对账标记，保留全部批次和原最终历史；部分不补、采用不清旧Unknown，详见[原Add计划创建取消持久对账](job/README.md#原add计划创建取消持久对账)。

`RuntimeProfile.MarkFanoutCancelReconciled`沿原等待或创建权威复验全量物理终态、动作及最终历史，持久标记对账并保留原到期；部分不补、采用不清旧Unknown，详见[全物理取消持久对账](job/README.md#全物理取消持久对账)。

`RuntimeProfile.NewFanoutCancelCleanupRequest`从三类真实完整对账确认冻结清理坐标、原保留历史和分批策略，构造不执行GC或清除旧Unknown，详见[取消完成清理请求](job/README.md#取消完成清理请求)。

`RuntimeProfile.ReadFanoutCancelCleanup`沿原私有链只读核对当前完整标记与冻结确认，保留原到期及当前时刻；到期观察不授予删除权，详见[取消完成清理材料的当前观察](job/README.md#取消完成清理材料的当前观察)。

`RuntimeProfile.CleanupFanoutAbsentCreationCancel`仅在真实整桶缺席取消已完整对账且原保留期到达后释放载荷，先CLEANING保护、最后CLEANED确认，保留阻止旧写的控制根；不触碰共享inbox或清旧未知，详见[整桶缺席取消的载荷回收](job/README.md#整桶缺席取消的载荷回收)。

`RuntimeProfile.NewFanoutReentryRequest`从真实已知回收及更高token的新准备冻结同身份重入材料，保留两代各自合同；构造不访问Redis或开放创建，详见[回收后显式重入请求](job/README.md#回收后显式重入请求)。

`RuntimeProfile.NewFanoutCreatingCancelReentryRequest`从原Add计划创建取消的完整末批回收确认和更高token的新准备冻结独立材料，保留49字段见证与物理、独立缺席责任。构造不访问Redis或替换控制根，`BeginFanoutAfterCreatingCancelCleanup`重新复验完整旧栅栏及当前普通根后建立新代次并继续原Add/Commit，详见[原Add计划创建取消回收后的显式重入材料](job/README.md#原add计划创建取消回收后的显式重入材料)。

`RuntimeProfile.ReapMarkedJob`从持久标记推进原分片的删除存量与串行交接余量，保持活租约及原业务终态，并交付仍需跨槽处理的Fanout坐标，详见[分片收敛](job/README.md#分片收敛标记)。

`Layout.RetireTombstone`以原删除快照让保留期已到且reaping已清的任务退出枚举与调度，持续保留定义删除修订和fencing计数，避免晚到旧消息或后续新Run失去历史保护，详见[到期删除任务退出索引](job/README.md#到期删除任务退出索引)。

`RuntimeProfile.FireDuePlansBatch`按显式片段顺序把同一调度分片的多个误触发计划提交为单次有界CAS，所有项共享Redis时刻与完整同序回执，详见[批量到期CAS](job/README.md#批量到期cas触发)。

`RuntimeProfile.NewScheduleScanner`冻结本地定义，显式ScanOnce连接到期观察、整轮计划、有界分批提交及明确重算；StopAdmission与Wait保留真实退出，未知发布关闭准入并保留未解决事实，详见[调度扫描轮次](job/README.md#调度扫描轮次)。

`ExecutorRegistry.NewHeartbeatLoop`为完整登记的普通节点提供显式周期心跳，独立监督单调截止，状态报告不替换未决请求，Unknown停止且真实调用排干后才退出，详见[普通节点受管心跳](job/README.md#普通节点受管心跳循环)。

`DispatchConsumer.NewDispatchLoop`显式轮询冻结普通Handler集合，固定worker与原容量共同限制并发，DRAINING保留当前业务和续租，未知停止且真实I/O、defer与日志退出后才排干，详见[普通受管消费轮询](job/README.md#普通受管消费轮询)。

`RuntimeProfile.NewRunRecoveryScanner`将普通到期租约候选与原Run恢复连接为有界轮次，提交时重新核对当前租约、合同和fencing，未知保护先于日志且保留前序确认计数，详见[普通到期租约恢复扫描](job/README.md#普通到期租约恢复扫描)。

`RuntimeProfile.NewMaintenanceLoop`持续连接普通分片的调度、visible提升和租约恢复，固定单周期及共享总预算，未知停止且保留前序完整计数，详见[普通持久维护循环](job/README.md#普通持久维护循环)。

`RuntimeProfile.NewOrdinaryNode`显式装配普通节点，完整登记及首次心跳后才启动业务，共同停止准入并保持DRAINING心跳直到真实排干后才注销，详见[普通节点受管装配](job/README.md#普通节点受管装配)。

`RuntimeProfile.NewFanoutRootPrepareRequest`冻结普通根attempt与原非空Fanout快照的基础准备材料，构造不写入Redis或转移完成权威，详见[Fanout根准备请求](job/README.md#fanout根准备请求)。

`RuntimeProfile.PrepareFanoutRoot`在活普通租约内持久切换创建等待；`RunAttempt.PrepareFanoutRoot`与`Execution.PrepareFanoutRoot`连接本地完成权威，已知准备或已发送Unknown先关闭普通续租与完成出口，并保留真实排干责任，详见[普通根移交](job/README.md#fanout普通根持久准备与本地移交)。跨槽批次创建及分片执行仍须另行接线。

`RuntimeProfile.NewFanoutBeginRequest`从同一原私有来源的已确认准备回执冻结桶创建请求，保留原快照Base64、根通知参数及显式失败策略，构造不创建批次或重置截止，详见[桶创建请求](job/README.md#fanout桶创建请求)。

`RuntimeProfile.BeginFanout`先只读复验普通根创建等待，再以完整冻结意图和原截止建立桶及watch；采用不补摘要、索引或重置期限，未知不自动重发，详见[桶持久创建](job/README.md#fanout桶持久创建)。分片写入、提交、投递与聚合仍须分别接线。

`RuntimeProfile.NewFanoutAddShardsRequest`从已确认创建回执冻结完整参数及有序批次，先校验成员数量、所选合同、单片与累计原始字节预算；构造不发布分片，详见[分片写入计划](job/README.md#fanout分片写入计划)。

`RuntimeProfile.AddFanoutShards`在原创建窗口内发布固定批次，先复验完整计划、全部分片字段与根账本，再共同确认本批计数和证据；未知不自动补账或重发，详见[分片批次发布](job/README.md#fanout分片批次持久发布)。提交、投递及业务执行仍须分别接线。

`RuntimeProfile.NewFanoutCommitRequest`从整个不可变分片计划冻结原提交坐标与创建截止，构造不确认分片齐全或发布提交事件，详见[Fanout提交请求](job/README.md#fanout提交请求)。

`RuntimeProfile.CommitFanout`在原创建窗口内核对全部实际分片和批次证据，先发布完成事件及watch、最后开放COMMITTED；采用须复验原事件及完整初态，详见[整批持久提交](job/README.md#fanout整批持久提交)。普通根完成与业务投递仍须显式接线。

`RuntimeProfile.NewFanoutRootWaitingRequest`从真实提交确认冻结普通根等待材料，最大等待固定以原提交时刻起算，构造不转换根或释放串行槽，详见[普通根等待请求](job/README.md#fanout普通根等待请求)。

`RuntimeProfile.MarkFanoutRootWaiting`复验当前桶提交证据及普通根控制状态，先保存证据和固定等待索引、最后开放WAITING_CHILDREN；采用同样检查当前删除取消，半发布不补齐，详见[普通根持久等待](job/README.md#fanout普通根持久等待)。等待确认不释放串行槽，也不授予投递权；已提交桶的取消仍需独立协调。

`RuntimeProfile.NewFanoutDeliveryPlan`从真实普通根等待确认冻结首次分片目标、稳定执行身份和连续批次，保持原提交截止及通知模式；构造不访问Redis或推进投递，详见[首次分片投递计划](job/README.md#fanout首次分片投递计划)。

`RuntimeProfile.DeliverFanoutBatch`显式接入原Add参数与真实连续前批，在当前普通根和桶完整复验后，先持久建立inbox/receipt、再发布游标和通知；严格采用不补写，详见[首次分片持久投递](job/README.md#fanout首次分片持久投递)。投递随pending保存[有界普通根证明](job/README.md#fanout投递的普通根证明)，后批与严格采用逐字节复验。当前仍不提供Fanout接收、业务执行或聚合闭环。

`RuntimeProfile.ParseFanoutNotification`按本私有Fanout声明与完整定向频道冻结四字段定位，保持稳定执行身份和完整uint64消息ID；构造不访问Redis或确认接收，详见[定向通知定位](job/README.md#fanout定向通知定位)。

`RuntimeProfile.NewFanoutAcceptRequest`将原通知与同私有来源的待接收观察冻结为五键十二参数及有界元数据，保留原参数摘要而不持有正文；详见[接收原请求](job/README.md#fanout接收原请求)。当前尚不执行持久接收。

`RuntimeProfile.ReadFanoutDeliveryRootProof`沿原接收请求有界读取已发布普通根合同，重新派生九坐标并保持Source到读取和日志实际退出；详见[目标端证明读取](job/README.md#目标端读取投递普通根证明)。读取不代替当前权威校验。

`RuntimeProfile.VerifyFanoutAcceptRoot`从原私有请求及证明重新核对当前桶合同，再只读复验普通根完整等待、token、串行责任与固定截止；详见[接收前当前普通根复验](job/README.md#目标接收前的当前普通根复验)。验证本身不接收或执行业务。

`DeliverFanoutBatch`可在完整已接收前缀上继续投递，精确核对接收者、规范时刻及receipt/ready互斥，不要求全部成员先投完；详见[已接收前缀与连续投递](job/README.md#fanout已接收前缀与连续投递)。
`RuntimeProfile.VerifyFanoutAcceptTarget`按完整候选预算与同Node唯一最高心跳修订检查当前目标，核对完整登记、合同及最早有效截止；详见[接收前当前登记复验](job/README.md#目标接收前的当前登记复验)。验证不代替本地Handler或业务permit。
`RuntimeProfile.NewFanoutHandlerCatalog`冻结原Fanout声明和本地函数，提供精确Worker、通知及原接收请求路由和同计划Registry；详见[Fanout本地Handler绑定](job/README.md#fanout本地handler绑定)。绑定不接收或执行业务。
`FanoutHandlerCatalog.Accept`提供[持久接收](job/README.md#fanout持久接收)，同次复验当前根、唯一目标、完整快照、参数、原消息和receipt，再原子建立RECEIVED/ready。它不调用Handler；未知结局先闭准入并保留独立待核对身份。

`RuntimeProfile.RequestFanoutCancel`先持久发布CANCELLING、再建立取消watch，关闭新执行权不依赖当前Worker或分片正文；采用保留原原因、保护时刻和合法游标，详见[桶持久取消保护](job/README.md#fanout桶持久取消保护)。保护确认不代表在跑分片已退出，不完成普通根或释放串行槽。

`RuntimeProfile.ReadFanoutCancelBatch`只读冻结当前游标范围的target、assignment与租约元数据，保留共同键参数，详见[取消批次元数据](job/README.md#fanout取消批次元数据)。不读取业务正文或创建marker；物理缺席与声明计数均不代表业务已排干，后续取消仍须当前权威门禁。

`RuntimeProfile.NewFanoutCancelBatchRequest`保留原完整观察、配置及请求摘要，详见[取消批次请求](job/README.md#fanout取消批次请求)。构造不访问Redis或重新选择目标，摘要不授予执行或自动重放权。

取消观察同时保留[动作修订与完整材料](job/README.md#取消动作修订与完整材料)，半写动作或未记录的游标进展整体拒绝。修订用于区分业务动作，历史动作记录不等于当前物理业务已经退出。

`RuntimeProfile.CancelFanoutBatch`按原精确修订复验整批控制后取消完整现有分片，RUNNING仅接收首次协作信号并保留真实租约，详见[有界持久取消](job/README.md#fanout有界持久取消)。部分动作不补写，历史采用仍须完整当前后置，原共享Stream存在时保守拒绝消息消失采用；根继续CANCELLING，最终物理收敛及普通根终态须另行协调。

`RuntimeProfile.ReadFanoutCancelFinalization`只读核对全部现有分片的持久终态、实际分类计数和控制索引退出，详见[取消终态证据](job/README.md#fanout取消终态证据)。证据不扩大普通取消批次权限，不发布根终态，也不代表所有旧Handler已经真实退出；最终副作用仍须当前复验。

`RuntimeProfile.NewFanoutCancelFinalizationRequest`从原私有全量证据固定最终坐标、完整参数和请求摘要，详见[取消最终请求](job/README.md#fanout取消最终请求)。构造不访问Redis或重新计时，不授予最终发布权，也不清除已有未知。

`RuntimeProfile.FinalizeFanoutCancel`在当前根、全部终态分片、分类计数和执行索引均匹配后，先发布完成事件与GC，再将桶根收敛为CANCELLED，详见[取消最终发布](job/README.md#fanout取消最终发布)。部分发布不补齐，历史采用须原意图、固定时刻及完整当前后置；普通根完成、对账和清理仍须显式接线。

`RuntimeProfile.NewFanoutRootCancelRequest`从原私有最终确认冻结普通根取消完成材料，详见[普通根取消完成请求](job/README.md#普通根取消完成请求)。显式业务分类及有界摘要与全部原证据绑定，构造不访问Redis、完成普通根或清除旧未知。

`RuntimeProfile.FinishFanoutRootCancel`以原私有等待请求和当前完整取消桶后置完成普通等待根，详见[普通根取消持久完成](job/README.md#普通根取消持久完成)。当前桶还须保持原真实最终确认历史，观察不得倒退；根终态先于旧串行槽释放及最多100项队首交接，余量持久委托reaper。部分发布不补齐，严格采用核对原交接后置并保留事件与TTL，对账与清理仍须独立接线。

`RuntimeProfile.FinishFanoutCreatingRootCancel`以原私有Begin请求完成尚未转换为普通等待的创建态根，详见[创建态普通根取消完成](job/README.md#创建态普通根取消完成)。固定创建截止及历史owner/token保持，部分准备或等待转换拒绝；当前要求桶全部物理成员已经完整最终取消，不能据缺席推断责任已经结束。

`RuntimeProfile.ReadFanoutCreatingPublication`在取消保护内按原私有Add计划核对全量物理控制和逐批发布账本，详见[创建计划发布只读观察](job/README.md#创建计划发布只读观察)。未确认且当前缺席只是观察，不能据此取得缺席成员的取消、终态或清理权限。

`RuntimeProfile.NewFanoutCreatingCancelBatchRequest`冻结原创建发布观察的全量预检坐标与不重叠的有界作用范围，详见[创建取消批次请求](job/README.md#创建取消批次请求)。构造不读写Redis，缺席与物理取消分别保留，持久动作仍须独立复验。

`RuntimeProfile.CancelFanoutCreatingBatch`在同次全量门禁内有界取消真实片并独立登记缺席，详见[创建取消持久有界动作](job/README.md#创建取消持久有界动作)。缺席不生成Shard stub或计入物理终态；任何部分批次阻止后续继续，根最终化与普通根完成仍须匹配的独立证据。

`RuntimeProfile.ReadFanoutCreatingCancelFinalization`以独立类型核对原计划全部取消批次、真实物理终态和独立缺席覆盖，详见[创建取消全量最终观察](job/README.md#创建取消全量最终观察)。该入口只读，不发布桶终态、完成普通根或清除未知责任。

`RuntimeProfile.NewFanoutCreatingCancelFinalizationRequest`冻结上述独立证据、全部动作、最终坐标及保留期参数，详见[创建取消最终请求](job/README.md#创建取消最终请求)。纯内存构造不取得当前最终发布权或重新计时。

`RuntimeProfile.FinalizeFanoutCreatingCancel`复验原完整创建取消证据，先发布完成事件与GC、最后收敛桶终态，详见[创建取消最终发布](job/README.md#创建取消最终发布)。部分发布保留责任，严格采用保持原事件及期限，普通根完成须继续通过独立请求及FinishFanoutCreatingCancelRoot执行。

`RuntimeProfile.NewFanoutCreatingCancelRootRequest`从独立创建取消的真实最终确认冻结普通根结果与完整意图，详见[创建取消普通根请求](job/README.md#创建取消普通根请求)。纯内存构造不完成普通根、释放串行槽或标记对账。

`RuntimeProfile.FinishFanoutCreatingCancelRoot`先只读复验独立创建取消的完整桶后置及原确认历史，再沿原Begin权威完成普通创建根和有界串行交接，详见[创建取消普通根持久完成](job/README.md#创建取消普通根持久完成)。普通根已发Unknown先保护Node，部分副作用保留责任，成功不清除旧未知或标记对账。

`RuntimeProfile.NewFanoutAbsentCreationCancelRequest`及`CancelAbsentFanoutCreation`沿原Prepare与Begin意图，为整桶缺席建立独立CANCELLING屏障，详见[整桶缺席创建取消屏障](job/README.md#整桶缺席创建取消屏障)。全量当前缺席门禁先于持久保护，保护先于watch及完整确认；屏障关闭迟到创建，保留普通根和旧未知，不生成片终态、完成事件或GC。

`RuntimeProfile.NewFanoutAbsentCreationCancelFinalizationRequest`从真实独立屏障冻结原完整意图、确认历史和最终坐标，详见[整桶缺席取消最终请求](job/README.md#整桶缺席取消最终请求)。纯构造不取得当前发布权、不重新计时或完成普通根。

`RuntimeProfile.FinalizeFanoutAbsentCreationCancel`复验原独立屏障与全部当前缺席，先发布完成事件和固定GC、最后收敛桶终态，详见[整桶缺席取消最终发布](job/README.md#整桶缺席取消最终发布)。独立缺席数不计入物理取消，部分发布保留责任，严格采用保持原历史；普通根、对账和清理仍须独立执行。

`RuntimeProfile.NewFanoutAbsentCreationCancelRootRequest`从真实独立最终确认冻结普通创建根结果、原六键十一参数与完整意图，详见[整桶缺席取消普通根请求](job/README.md#整桶缺席取消普通根请求)。纯构造不取得当前完成权、不释放串行槽或清除旧未知。

`RuntimeProfile.FinishFanoutAbsentCreationCancelRoot`只读核对原独立最终桶及确认历史，再沿原Begin权威完成普通创建根和最多100项串行交接，详见[整桶缺席取消普通根持久完成](job/README.md#整桶缺席取消普通根持久完成)。余量持久委托reaper，部分发布保留责任，成功不清除旧Unknown或标记对账。

## 锁、权威与失败

普通 `Lock.FencingToken()` 的本地编号不等同于数据源认可的持久 fence。`StillHeld` 的 Unknown 不能被解释为继续写入的授权。外部系统必须自行验证任期或使用稳定业务幂等身份。

普通锁与分区 `LockGuard` 是不同实现。后者共享持续释放责任，普通锁释放响应未知时远端占用可能直到 TTL 才消失。租期和续租不能保证进程暂停期间没有第二个持有者。

## Redis 单次脚本调用

`EvalOnce` 通过给定 Redis 客户端及实际键执行脚本。它保留 Cluster 的原键路由，遇到未知的传输回执时禁止 SDK 自动重发同一脚本。返回错误时，业务仍需考虑原操作可能已经生效。

## Redis nonce 幂等计数

`PrepareNonceCounter(ctx, client, config)` 确认所选 Redis 数据源的共享账本后返回计数入口。String、Hash 字段和 ZSet 成员在一次 Lua 调用中更新计数并保存该业务 nonce 的首次值。同一目标、字段或成员和 nonce 在保证窗口内重复提交时，返回首次精确结果，方向和金额变化也不追加计数。nonce 应来自可持久重用的业务事件标识。

从 `DefaultNonceCounterConfig()` 开始，并将 `LayoutMarkerID` 设为共享逻辑数据源标识。在 Java 混部中使用 `NonceLegacyV1`，该标识必须与 Java RedisProxy 的 qualifier 相同，账本前缀为 `rpidem`。`NonceRustV2` 对应 RustV2 标记。所有共享节点必须使用相同协议、前缀、标识、窗口、桶宽和分片数。

`NonceTTLAuto` 优先采用既有标记。首次建标时，只有所有当前 Redis 主节点都支持 `HPEXPIRE` 才选择字段过期，否则使用环形桶。选择字段过期时需保证后续主节点同样支持该命令。启用后必须保留共享标记及有效凭证。字段 TTL 从首次结算起算，环形桶可在同桶续用时延长早期凭证留存，保证窗口外的重放可能重新结算。

`IncrBy`、`DecrBy`、`HIncrBy`、`HDecrBy` 和 `ZIncrBy` 提供直发回执。`counter.Pipeline()` 提供对应批量方法，使用 `Execute` 发出剩余段，再从各 Ticket 的 `Result` 读取独立结局。整数保留完整 int64，ZSet 采用 Redis 的分数表示。明确拒绝由 `NonceCounterRejection` 报告，回执未知时应在保证窗口内提交同一 nonce。`NonceAppliedTTLMissing` 表示结算和凭证均已确认，过期设置需要关注，必须保留既有凭证。

## 普通 Redis Stream 事件

`PublishStream(ctx, client, stream, event, message)` 追加事件信封，`PublishStreamDefault` 使用 `msg` 事件。 `PublishStreamMany` 先验证和编码全部字段，再追加同一条目。返回经过校验的完整 Redis Stream ID。可选 `Session.PublishStreamEvent` 将同一信封加入显式批次，经 `Execute` 后用票据读取 ID。业务负载须能编码成非 null JSON，发送后失去回执时保留结果未知。

已有的 `Session.PublishStream` 使用固定 `data` 字段，信封内含事件名，供基于 `data` 字段的使用方继续写入。选择与消费端一致的字段协议。

`ReadStream` 从指定游标读取一次广播记录，`ReadStreamGroup` 从已存在的消费组领取新记录或读取本消费者的历史 PEL。两者保留字段原始字节、次序与重复事件名，并核对来源、数量和严格递增的条目 ID。正阻塞期限使用独占连接，可独立取消。历史 PEL 中正文已删除的记录仍返回 ID。调用 `AckStream` 可确认这些 ID，接收 Redis 确切返回的整数计数。领取或确认的回执丢失可能已改变 PEL，调用方需独立核对原消费组。

`StartStreamSubscription` 准备独占连接和起点，按事件物理字段名调用处理器。广播可从准备时的具体尾部、流头或显式 ID 起读，真实重连沿原游标继续。消费组按 `GroupStart` 创建缺失组，已有组保留原位点。Auto 在一次完整分发尝试后确认，OnSuccess 仅在该条全部已注册字段成功后确认。失败的 OnSuccess 条目留在 PEL，业务可通过历史读取或外部接管恢复。 `TypedStreamHandler` 仅解包 `topic` 与实际来源相同的信封，其它合法 JSON 直接交给类型解码。

传入 `StreamSubscriptionOptions.Activation` 时，准备完成后等待宿主关闭该频道再读取。停机先取消新读取、业务和后续确认的资格，已进入的回调应响应 context。超时同样通过 context 通知，任务仍等实际回调退出。 `Close(ctx)` 等待原连接及回调退役，观察预算耗尽后可以继续等待。 `Observation` 显示本地活动、确认及失败计数。

## Redis Proxy 发布

`PrepareProxy` 在指定 Redis 来源上准备共享 Stream 和消费组。 `ProxyStartNew` 只影响首次建组后的新消息，`ProxyStartHistory` 允许读取历史。复用已有组保持原游标和 PEL。准备阶段校验消费者并发、批量及处理期限，回收闲置阈值须大于业务期限。

`PreparedProxy.Publish(ctx, topic, event, data)` 将业务主题、事件和 JSON 内容写入共享流的固定 `data` 字段。逻辑主题可独立于物理 Stream，显式 `null` 是有效业务值。 `MaxStreamLen` 配置近似保留长度。成功返回经过校验的 Redis 条目 ID。发布结果未知意味着写入可能实际发生，再发布会分配新的 ID。

`PreparedProxy.Start` 按主题和事件绑定处理器。省略激活频道时立即启动，声明频道后等待宿主开放。多个消费者在同一组并行领取，`TypedProxyHandler` 向业务交付解码成功的同路由子集。实际失败、超时以及按配置保留的未注册条目继续留在 PEL。处理器应按业务身份幂等。

独立回收任务使用 `XAUTOCLAIM` 扫描超过 `ReclaimMinIdle` 的 PEL，并沿原服务器游标继续。重投前精确读取每个条目的实际投递次数，超过 `MaxRedeliver` 时按毒消息策略处置。 `drop` 策略只确认源条目，未取得可信计数时保留 PEL。回收发现的已删除正文单独记账。领取和回收可能在故障时产生重复或重叠的业务处理。

`dlq` 将记录写入 `<stream>:dlq`，并在该批目标写入全部返回有效 ID 后确认源 PEL。超限条目重读并核对原 ID 后转存标准信封。无法解析的信封记录原流、组、ID 和原因，其字段名和值以有序 Base64 对保存，可原样恢复重复字段和二进制内容。转存与源确认分属两个 Redis 操作，故障后目标可能已经部分写入，后续重投可能产生重复死信。

运行句柄的 `BeginShutdown` 拒绝新发布和新领取，已接纳轮次继续处理。若到达停机期限，原任务收到协作取消，`Wait` 仍等待真实回调和 Redis 操作结束。正常退出后，原子复验每个原消费者的 PEL，只删除已经确认没有待处理条目的身份。关闭报告区分实际退出、强停、存在 pending 和清理结果未知。

## 生命周期与观测

`Elect(locker, key, period)` 在原 Redis 来源的共享锁上竞选。锁的看门狗确认失权或退出时，领导权撤销并取消原任期。`RunTerm(ctx, work)` 交付同时受调用预算和当前任期约束的 context，业务结束后复验原任期。取消只能通知本地工作；远端动作仍须按原业务幂等或 fencing 合同处理。

`Leader.BeginShutdown()` 同步取消任期和后续竞选，`Leader.Close(ctx)` 等待实际解锁及看门狗退出。`Wait(ctx)` 只观察，可重复等待。`IsRunning()` 区分竞选任务存活与本地领导权。旧 `Shutdown(ctx)` 保留原兼容调用。

订阅使用 `Subscription.Close()`，微批使用 `AutoPipeline.Close()`，分区协调器使用可重复等待的 `Shutdown(ctx)`。宿主持有 Redis 客户端，应在业务与组件真实退出后关闭。

`OpenConfirmedSubscription(ctx, source, options)` 在独占 Redis Pub/Sub 连接上等待所有频道和模式逐一确认。`Next(ctx)` 交付原频道、模式与正文，最多一位读者。连接失败、超限和消息来源不符会撤销当前会话，调用者可在原来源上重新打开并确认一代连接。重连期间的消息需要业务另行处理。新会话读取完整回执后才获得消息接纳权。

宿主观察命令错误、锁持有三态、分区持有列表和消费积压；没有统一的指标或 readiness exporter。完整分区边界见 [分区消费](docs/partition.md)，搜索见 [搜索文档](search/README.md)。

## 能力边界

分区消费通过同一个 `SourceBudget` 共享记录、正文估算与确认预留，实际工作退出才归还；超量响应保护并保留 PEL。它不覆盖驱动输入、发布/管理调用或其它 Redis 组件，也不是 RSS 硬限。RedisJob子包提供显式普通任务心跳、持久维护及消费循环，OrdinaryNode连接普通节点启动与真实排干；共享定义、Fanout协调及未知核对由宿主承担。跨语言部署固定 profile、键、字段、槽与编码。


显式重入对新创建根的只读采用仅接受正常Begin/Add字段和按新成员总数限定的批次标记；旧阶段控制与未知字段拒绝且不补写，详见[新创建根的显式重入采用边界](job/README.md#新创建根的显式重入采用边界)。

`catalog.NewNotificationConsumer()`提供[Fanout显式通知处理](job/README.md#fanout显式通知处理)，同步衔接定向接收、服务器可见性提示、CONTINUE容量背压和受管自动续租业务。WAIT保留持久ready并要求宿主重新交付；Status、Pending、StopAdmission与Wait覆盖真实处理责任，宿主继续管理注册心跳、订阅generation及节点协调。
`profile.NewFanoutSubscriptionPlan(identity)`提供[固定桶订阅计划](job/README.md#fanout固定桶订阅计划)，按同一完整配置冻结通知模式、稳定节点与本次启动回执身份；Bucket惰性派生原同slot频道，构造无需本地Fanout Handler或网络操作。
`plan.NewSubscription()`提供[实际订阅会话](job/README.md#fanout实际订阅会话)：最多64桶，每桶专用连接，全部精确ACK才交付当前代次信号，失败不自动重连；Close、Wait及Status区分就绪失效与真实资源退出，不关闭借用客户端。
`consumer.ProcessSignal(ctx, signal)`将[当前真实通知](job/README.md#fanout真实信号处理)接入同一私有通知消费者：有界只读选择精确Worker后才进入原处理流程，回执、外来profile及过期代次拒绝。Resolving与Active合计受通知总容量限制，Source在交接子流程前归还。

`registry.NewFanoutHeartbeatLoop(subscription)`提供[Fanout订阅绑定心跳](job/README.md#fanout订阅绑定心跳)。原私有订阅全部ACK、同节点完整登记和旧窗口仍活才可Run；断线后新通知及受管Handler准入立即受门禁限制，后续心跳只发布DRAINING并维持已有业务排干。循环复用原Registry唯一owner和真实调用等待，不接管借用订阅或自动恢复ACTIVE。

`registry.NewFanoutHeartbeatSupervisor(subscription)`提供[更高订阅代次的恢复监督](job/README.md#fanout订阅恢复监督)。宿主完成候选订阅的真实全部ACK后，显式`RecoverSubscription`沿同一Registry连续心跳修订取得实际ACTIVE，再原子交接本地资格；FANOUT_UNREADY续期回执保持原保护和排干。Snapshot区分恢复尝试、完整回执与实际采用，显式排干、停止和未知事实不能被重连解除。

`Layout.ScanFanoutDue`返回三类分片候选与独立GC根候选。`Layout.ScanFanoutWatchDue`单独选取看门狗到期根。每组最多4096项，实际推进时须重新核对当前状态。[Fanout桶到期索引](job/README.md#fanout桶到期索引)

`RuntimeProfile.NewFanoutReceiptRetryRequest`可从同一原Layout的根与分片观察冻结[Fanout回执重发请求](job/README.md#fanout回执重发请求)，保留创建时回执策略、原目标和消息；纯构造不访问Redis或发送通知。

`RuntimeProfile.NewFanoutReadyPromotionRequest`提供[已接收分片唤醒纯请求](job/README.md#fanout已接收分片唤醒纯请求)，保留原目标、消息与接收及重试历史，使用当前Ready运行配置；构造不发布通知或取得执行权。

`RuntimeProfile.NewFanoutReadyPromoter`提供[Fanout持久Ready唤醒](job/README.md#fanout持久ready唤醒)，沿原目标和消息推进到期Ready坐标，区分容量耗尽与无响应，发送后未决独立保留。

原生Ready唤醒后的同目标历史可沿[接收后的完整执行流程](job/README.md#fanout已接收唤醒历史)继续，普通唤醒计数与真实容量等待分别处理；当前消息、可见点、fence和租约仍须完整复验。

`RuntimeProfile.NewFanoutReceiptRetrier`提供[Fanout持久回执重发](job/README.md#fanout持久回执重发)：复验当前根和原assignment后推进到期回执，按冻结策略有界退避并发布原消息通知；结果无法确认时先停止新准入并保留独立未决责任。

[Fanout接收重发历史](job/README.md#fanout接收重发历史)可贯穿同一初始分配的接收、容量等待、投递、领取、续租和完成；受管通知处理会重新读取当前记录，保持原消息与策略，独立重发未决账持续保留。
