// Package job 在显式提供的 Redis 来源上运行普通持久任务和定向 Fanout。
// 普通任务通过 Worker Stream 投递，Fanout 在兼容执行器快照上建立分片及定向 inbox。
// 回执、Ready、根等待与租约索引提供通知丢失后接续工作的持久依据。
//
// # 运行架构
//
// 宿主用 [NewSources]、[Source.NewLayout] 与 [Layout.NewRuntimeProfile] 固定来源、布局及运行参数，
// 确认持久配置并登记任务定义后，显式装配 Handler 与 [RuntimeNode]。
// 具备 Fanout 角色的节点在全部订阅确认、登记和首次心跳后接单。当前分派、owner、attempt token 与租约共同约束执行权。
// 两角色共用登记、心跳和总容量，节点以有界扫描推进已有任务，宿主发起新的 Fanout。
//
// 原提示在发送前到期时保留已确认的接收，独立来源故障交由节点监督。
// 可能已发出的写入缺少完整结果时关闭相关准入并保留原待核对责任。
// 用 [RuntimeNode.Snapshot] 观测就绪与在途责任，停止准入后等待实际排干再关闭借用客户端。
// 外部副作用仍需要业务幂等与下游数据源认可的 fencing。
//
// # 持久协议入口
//
// FinishRun在仍有效的普通attempt内提交一次持久结果，并推进重试、终态、同修订固定延迟和有界串行交接。
// RequestCancel在普通运行中及完整Fanout创建、等待根只发布首次协作信号，保留原槽位、历史租约与固定截止；部分转换拒绝，桶取消及普通根收尾仍由各自入口推进。
// NewRunRecoverRequest冻结普通过期恢复的9键10参数意图，不依赖旧owner或token，不访问Redis或取得恢复执行权。
// HandlerCatalog冻结普通绑定；HandlerExecutor在领取前保留容量与Run唯一责任，执行期间核对本地租约窗口，并在真实回调退出后提交结果。NewRenewingHandlerExecutor显式接入自动续租，DispatchConsumer提供PEL优先接管及单条同步消费。
// ScheduleScanner冻结本地定义并显式连接到期读取、整轮计划、同槽分批CAS与有界重算；未知发布在低层日志前关闭准入，StopAdmission与Wait持续保留真实责任。ReapMarkedJob推进持久收敛标记，RetireTombstone仅退出到期索引并保留删除与fencing历史。
// HeartbeatLoop显式维护完整登记的普通节点，独立于请求准备、RPC和日志监督单调截止；首次未知停止且保留请求，真实调用与日志全部退出前持续保留唯一owner。
// DispatchLoop对冻结普通bindings进行固定worker轮询，正常停止保留在跑业务与续租，取消、失权及未知按原消息责任保护并真实排干。
// RunRecoveryScanner连接普通到期租约候选、原Run投影与单次原子恢复，未知先保护并保留前序完整计数，不自动重发或授予执行权。
// MaintenanceLoop以固定单周期持续连接普通调度、可见提升和租约恢复，独立监督取消与预算，真实排干及未知责任持续保留。
// OrdinaryNode显式装配普通任务的私有登记、首次心跳确认、消费与维护，共同停止准入并保留DRAINING心跳直到真实排干后才注销。
// FanoutRootPrepareRequest冻结普通根attempt与原目标快照的基础准备意图，构造不写入Redis或转移本地完成权威。
// PrepareFanoutRoot以活普通租约持久切换创建等待；RunAttempt及Execution入口在已知准备或已发送Unknown后先移交普通完成权威，并持续保留业务、控制调用及日志的真实退出责任。
// NewFanoutBeginRequest只从同一私有来源及完整运行参数的已确认准备回执冻结桶创建材料与显式失败策略，构造不建立批次或重置原截止。
// BeginFanout先只读复验原普通根创建等待，再沿原截止发布完整桶意图与watch；采用须保持完整合同及索引，不自动补偿半写、投递分片或提交批次。
// NewFanoutAddShardsRequest从已确认创建冻结完整参数与原成员顺序，按单片及累计原始字节预算形成有界批次，构造不发布分片。
// AddFanoutShards只在原创建窗口内发布固定批次，全计划先绑定、分片全批预检、根计数与本批证据共同确认，不把未知半写计为成功或开放投递。
// NewFanoutCommitRequest从整个不可变分片计划冻结原三键一参数与创建截止，构造不确认持久分片齐全、不提交或开放投递。
// CommitFanout复验全部实际初始分片与批次证据，事件和watch之后最后开放COMMITTED；半发布不重放，采用须保完整原事件，普通根完成及投递仍须显式接线。
// NewFanoutRootWaitingRequest只从真实提交确认冻结普通根等待材料，以原CommittedAt固定最大截止，构造不转换根、不释放串行槽或投递。
// MarkFanoutRootWaiting先复验当前桶提交及普通根控制，再保存证据和索引、最后开放WAITING_CHILDREN；采用仍检查删除取消，半发布不补齐，不释放串行槽或授予投递权。
// RequestFanoutCancel不依赖当前Worker或分片正文，先持久发布CANCELLING关闭新执行权再建立watch；采用保留完整原意图和合法游标，不补半写或确认物理业务已排干。
// ReadFanoutCancelBatch只读冻结原取消范围、当前路由及租约元数据，不创建marker或读取业务正文；物理缺席不证明未发布，声明计数不替代物理终态证明。
// NewFanoutCancelBatchRequest固定同私有来源及完整配置的原观察摘要，构造不重新读取或推进取消；请求身份不替代当前权威或持久完成证据。
// 取消观察包含同次Action业务修订，仅全部动作字段缺席才接受初始零值，部分意图、完成摘要或当前游标/watch不一致整体拒绝且不补账。
// CancelFanoutBatch按原精确动作修订取消完整现有分片，RUNNING仅保留首次协作信号和真实租约；pending先副作用后完整发布，根继续CANCELLING，Unknown先保护且不补账。
// ReadFanoutCancelFinalization原子核对全部现有持久终态、五类实际计数和执行索引退出；全量历史证据不扩大普通取消批次权限，也不代表所有旧Handler真实退出或授予最终发布权。
// NewFanoutCancelFinalizationRequest保留同私有来源及完整配置的原全量证据和最终坐标，固定摘要且不重新计时，构造不发布终态或清未知。
// FinalizeFanoutCancel在同次当前全量复验后先发布完成事件与GC，最后将根收敛为CANCELLED；严格采用保留原时刻与全部后置，部分发布不补，不完成普通根或清除未知责任。
// NewFanoutRootCancelRequest只从同私有来源及完整参数的已确认取消终态冻结普通根六键十一参数，显式业务分类及有界摘要进入完整意图；构造不回填、对账、释放槽或清未知。
// FinishFanoutRootCancel以原等待请求及当前完整取消桶后置收尾普通等待根，当前桶须保持原真实确认历史且观察不倒退；根终态先于串行槽释放及最多100项队首交接，余量持久委托reaper。部分不补，采用保留原事件与期限，不标记对账或清除旧未知。
// FinishFanoutCreatingRootCancel以原Begin请求完成创建态普通根，复验历史owner/token、固定创建截止及完整准备退出，拒绝任何部分等待转换；共享有界交接与未知保护，不生成等待证明或推断缺席成员责任。
// ReadFanoutCreatingPublication在完整取消保护内按原Add计划原子核对全量物理控制及逐批发布账本；未确认且当前缺席不证明从未发布，不授予缺席取消、终态或GC权，也不清除未知责任。
// NewFanoutCreatingCancelBatchRequest固定原全量创建观察、全部预检坐标及不重叠的有界范围，缺席与物理取消分开计数；构造不访问Redis、不登记取消或发布终态，不授予无需当前复验的动作权。
// CancelFanoutCreatingBatch在同次全量门禁内有界取消真实片并独立登记缺席，不生成stub或凑物理终态计数；任一部分批次阻止继续，完整采用保留原时刻，发送后异常沿通用取消Unknown先保护Node，不最终化或完成普通根。
// ReadFanoutCreatingCancelFinalization以独立类型同次核对原计划、全部完整取消批次、真实物理终态与逐批缺席覆盖；不凭计数相加或旧全物理证明授予权威，不写终态、完成普通根或清除未知责任。
// NewFanoutCreatingCancelFinalizationRequest保留同私有来源及完整配置的原创建取消最终证据、全部动作和最终坐标，纯内存固定意图，不重新计时、发布桶终态或完成普通根。
// FinalizeFanoutCreatingCancel复验原完整物理取消与独立缺席账后，先保存最终意图、发布完成事件与GC，最后收敛CANCELLED；部分不补，严格采用保留原事件与期限，不完成普通根或清旧未知。
// NewFanoutCreatingCancelRootRequest只从独立创建取消的真实最终确认冻结普通根结果、六键十一参数及完整原意图，显式分类和UTF-8摘要受预算约束；构造不执行收尾、对账、槽释放或清未知。
// FinishFanoutCreatingCancelRoot只读核对独立创建取消的完整桶后置及原确认历史，再沿原Begin权威完成普通创建根和最多100项串行交接；部分副作用保留责任，已发Unknown先保护Node，不清旧未知或标记对账。
// NewFanoutAbsentCreationCancelRequest及CancelAbsentFanoutCreation沿原Prepare和Begin意图核对全部桶坐标缺席，先持久关闭迟到创建、再登记watch及完整屏障；保留原普通根和未知责任，不生成分片终态、完成事件或GC。
// NewFanoutAbsentCreationCancelFinalizationRequest从真实独立屏障确认冻结原完整控制材料、确认历史、最终坐标及完整意图，纯构造不重新计时、发布终态或完成普通根。
// FinalizeFanoutAbsentCreationCancel复验原独立屏障历史及全量当前缺席，先保存完成事件与GC、最后发布完整CANCELLED及独立缺席数；部分不补，严格采用保原时刻，不完成普通根或清除旧未知。
// NewFanoutAbsentCreationCancelRootRequest从真实独立最终确认冻结普通创建根六键十一参数、显式结果政策及完整原意图，纯构造不重新计时、完成普通根、释放槽或清除旧未知。
// FinishFanoutAbsentCreationCancelRoot只读核对原独立最终桶及确认历史，再沿原Begin权威完成普通创建根与有界串行交接；已发Unknown先保护Node，成功不清旧未知或标记对账。
// FanoutCancelReconciliationRequest通过三个显式构造入口保留全物理、原Add计划或整桶缺席的真实普通根完成链，纯内存冻结共同坐标、原动作意图及完整确认历史；当前不写对账标记、开放GC或清旧未知。
// ReadFanoutCancelReconciliationRoot只读复验原普通根持久完成、完整原事件、索引退出及有界交接历史，允许后继和定义合法推进，不重放交接、标记桶对账、开放GC或清旧未知。
// MarkFanoutAbsentCreationCancelReconciled在普通根当前完成及全量独立缺席终态内发布完整对账标记，先意图和证明、再reconciled及watch、最后完整结束；后续严格采用保留首次历史，部分不补且未知先保护，不执行GC或清旧未知。
// MarkFanoutCreatingCancelReconciled沿原Add计划核对完整物理与独立缺席账、原最终历史及当前普通根完成，发布完整对账后只读采用；物理与批次不重写，保留原到期，部分不补且未知先保护，不执行GC或清旧未知。
// MarkFanoutCancelReconciled保留原等待或创建权威，核对全部物理终态、原动作和最终历史及当前普通完成后持久标记对账；完整采用保留首次证明和原到期，部分不补且未知先保护，不执行GC或清旧未知。
// FanoutCancelCleanupRequest只从真实完整对账确认冻结各自原来源、原保留时刻、共同坐标与分批策略；构造不重新计时、执行GC或清旧未知，实际清理仍须当前完整门禁。
// FanoutPhysicalCancelCleanupPlan仅从真实全物理清理请求冻结完整终态与原批量，Batch派生连续成员及原shard/inbox坐标；全纯内存、独立副本、不占Source，不授予当前游标、消息或整stream删除权。
// FanoutCreatingCancelCleanupPlan保留原Add计划、全部取消账及物理与独立缺席分类，按原目标派生连续shard/inbox范围；计划与描述纯内存，不占Source、不执行删除或清旧未知。
// CleanupFanoutPhysicalCancelBatch以同计划真实已知前批推进原连续范围，先CLEANING保护、仅删本批规范shard、最后确认cursor；全部完成后保留44字段CLEANED根，共享inbox及所有group和PEL不变，部分不补且未知先保护。
// CleanupFanoutCreatingCancelBatch沿真实已知前批及逐成员原动作归属回收原创建取消范围，物理与独立缺席分别保留；先CLEANING后有界删除，最后49字段CLEANED根保留原账，共享消息和全部group/PEL不变，未知先保护且不补部分。
// ReadFanoutCancelCleanup沿原来源只读复验当前完整标记与冻结确认，到期观察不授予删除权；读取失败不产生持久Unknown，观察不清旧未知或提供自动恢复闭环。
// CleanupFanoutAbsentCreationCancel只在真实整桶缺席对账完整且原到期已到时释放载荷，先CLEANING保护、最后CLEANED确认；保留原控制根防止旧写重建，不触碰共享inbox、自动重入或清旧未知。
// FanoutPhysicalCancelReentryRequest仅冻结真实全物理回收末批和同身份更高token的新准备，完整原根见证与两原始责任保留；纯内存不占Source、不替换根或清旧未知。
// BeginFanoutAfterPhysicalCancelCleanup沿当前普通根证明和真实末批完整44栅栏建立新代次，先完整暂存再RENAME、最后watch，规范根不删除；已知采用只读，Source至实际日志退出且未知先保护，不补部分或清旧未知。
// FanoutReentryRequest将同身份真实已知回收和更高token的新准备共同冻结，新目标合同可独立选择；纯构造不访问Redis、重新计时、开放创建或清旧未知。
// BeginFanoutAfterCleanup重新取得当前普通根证明，完整复验旧回收栅栏与原截止；固定同槽暂存形成完整新根，再RENAME替换、最后发布watch。已有暂存或部分watch不自动补写，已知采用不清旧未知，成功沿原Add/Commit私有链继续。
// 共享定义及原未决操作由宿主核对。持久回执用于确认对应状态，Handler 执行许可还须通过当前权威和容量门禁，真实退出由节点排干观察。
package job
