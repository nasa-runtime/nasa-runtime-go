# nafka

`nafka` 向显式配置的 Kafka 来源发布原始记录，以 broker 确认的主题、分区和 offset 作为投递凭据。生产方占用有界队列，等待超时后仍可用同一收据查询最终结果。

## 创建生产来源

```go
producer, err := nafka.NewProducer(nafka.ProducerConfig{
    Name:    "billing",
    Brokers: []string{"kafka.example:9092"},
    Topics:  []string{"billing.events"},
})
```

`Brokers` 指定 Kafka TCP bootstrap 地址。客户端按该集群返回的 broker 拓扑投递。`Topics` 是本来源允许写入的已有 Kafka 主题。主题须在 Kafka 中创建，并由部署方控制 broker 和主题权限。`Name` 用于区分状态和 Kafka 客户端身份，省略时使用 `default`。

每个来源默认允许 10,000 条待确认记录及 64 MiB 记录数据。单条数据默认上限为 995,000 字节，可用 `MaxRecordBytes` 调整。字节额度包含 key、value、Kafka 头名和头值。按 broker 配置调整消息上限。`RequestTimeout` 默认 30 秒，`DeliveryTimeout` 默认 120 秒。

## 同一来源的独立生产 lane

使用 `NewSource(SourceConfig{Producer: config, Lanes: overrides})` 管理一个 Kafka 来源的多条生产 lane。`source.Lane(nafka.DefaultLane)` 取得默认 lane，`source.Lane("bulk")` 取得已声明的具名 lane。未知名称返回 `ErrLane`。各 lane 共用原来源的 broker、主题范围和 key 分区规则，分别持有客户端和队列。需要同分区的业务顺序时，通过同一条 lane 顺序提交。

通过 `NewKafkaTLS` 构造安全配置，并设置到 `ProducerConfig.TLS`。`KafkaTLSMaterial.CAPEM` 为 nil 时使用系统信任根，显式私有 CA 会替换系统根。需要 mTLS 时，`IdentityPEM` 提供证书链和一个与叶证书匹配的私钥。未加密私钥可使用 PKCS#8、RSA PKCS#1 或 EC SEC1。生产 lane、消费、事务、管理、观测和回放共用来源的安全配置，并验证实际拨号 broker 地址的证书主机名。TLS 来源的握手失败会终止该连接。

使用加密 PKCS#8 PEM 时，在 `KafkaTLSMaterial.KeyPassword` 提供密码。支持 PBES2、PBKDF2 和 AES-128/192/256-CBC，PBKDF2 迭代上限为 2,000,000。密码只在构造期间用于解密。密码错误、明文私钥随附密码或不匹配的证书都会使配置失败。

通过 `NewKafkaSASL` 配置 `PLAIN`、`SCRAM-SHA-256`、`SCRAM-SHA-512` 或 `GSSAPI`，再设置 `ProducerConfig.SASL`。带 SASL 的来源默认要求 TLS。仅设置 `KafkaSASLOptions.AllowPlaintext` 才能使用明文 SASL 连接。所有角色共享同一认证身份，主题、消费组和管理操作各自受 broker ACL 约束。

GSSAPI 使用 `KafkaKerberosOptions` 指定客户端 `Realm`、broker `Service` 和受信的 Kerberos `ConfigFile`。`Username` 是不带 realm 后缀的客户端 principal，配置 `KeytabFile` 或 `Password` 其中一个作为客户端凭据。认证使用实际连接的 Kafka 主机名取得服务票据，因此 bootstrap 地址与 broker 通告地址都需要匹配对应 principal 的主机名。来源在准备时读取配置和 keytab，材料变更时重新准备来源。应用可用 `NewKafkaSASLContext` 传入准备阶段的取消和期限。

每次 GSSAPI 握手使用 Kafka 客户端的认证上下文执行 KDC 拨号与票据交换。取消或期限到达时，关闭本次实际 TCP 或 UDP 套接字并结束读写。TCP KDC 响应正文最多 16 MiB。

`ProducerLaneOverride` 可覆盖记录数、字节上限、请求和投递时限以及 `Compression`。零值继承默认 lane。压缩支持 `none`、`gzip`、`snappy`、`lz4` 和 `zstd`，默认 `none`。来源全部配置有效后才返回句柄。

`source.Close(ctx)` 先停止全部已借出 lane 的准入，随后等待所有客户端真正退出。某条 lane 等待 broker 时，其余 lane 可独立继续排干。`source.Snapshot()` 按名称提供各 lane 的进度。

`NewProducerMetricsReader(lanes...)` 把选定的生产通道接入 `nametrics-core` 或 `nametrics-http`。独立生产者可调用 `Producer.MetricsReader()`。指标带固定 `source` 和 `lane` 标签，确认与未确认计数再带已声明的 `topic`。`producer_lane_in_flight` 是尚由通道持有的投递数，`producer_lane_queue_utilization` 是记录额度占用百分比。`publish_admission_rejected_total` 区分记录、字节和原生缓冲额度，`published_total` 使用 broker 的真实确认。`publish_failed_total` 记录结束时未取得的确认，实际远端结果仍未知时同时增加 `publish_delivery_unknown_total`。等待者取消只结束本次等待。采集只读本地账本，通道关闭后仍可读取累计结果。

## 显式选择 Kafka 来源

`NewSources` 接受 `map[string]SourceConfig`，每个键固定一个来源的身份、broker、允许主题及 lane。`sources.Source("billing")` 返回绑定到该来源的业务句柄。`sources.Default()` 查找显式命名为 `default` 的来源，缺失时返回 `ErrSource`。来源故障只影响向该来源提交的记录，不会把同名主题发送到另一个来源。

目录所有者可以用 `sources.ClaimSource("billing")` 把原命名来源的运行和关闭责任交给一个组件。每个来源只移交一次，沿用原有客户端、主题及 lane。关闭该来源会立即撤销同名句柄的准入，并等待其实际 Kafka 责任退出。其它来源继续工作，目录整体停止仍会同时撤销所有来源的资格并等待它们关闭。

目录拥有统一关闭权。业务句柄可选择该来源的 lane 并查看状态。`sources.Close(ctx)` 同时撤销所有来源已借出句柄的准入，等待各物理来源实际关闭。

`ObservePartition(ctx, topic, partition)` 查询显式允许的 Kafka 主题和分区，返回 broker 的集群 ID、主题 ID、分区总数、保留起点及已提交末尾 LSO。查询不加入消费组或提交位点；前后两次元数据须确认同一主题和分区代次。每个来源同一时间保留一个观测，调用已有观测时返回 `ErrObservationBusy`。

`ResolveFixedPartitions(ctx, group, starts)` 只读解析一组固定分区的实际起点。可使用保留起点、物理高水位、Unix 毫秒时间戳、明确的 offset 或稳定的组提交。时间戳没有匹配时使用观测到的高水位。缺少组提交时按 `MissingCommit` 选择最早、末尾或返回错误。全部坐标及主题代次核对后才返回完整结果。

`StartFixedConsumer(ctx, config, starts)` 在同一来源和唯一消费组内固定读取这些分区。固定协议仅向完整计划的唯一成员交付分区。确定的临时会话故障可按 `ConsumerConfig.Recovery` 接续。新成员必须重新取得完整分配，并核对原物理主题、分区范围、保留边界及稳定组提交。从第一次解析的绝对位置或原组最后一次确认提交的位置接续，等待期间的未确认记录可以再次交付。竞争性再平衡、外部位点变化、保留缺口、主题变化或未知提交会停止原组。可在核对实际状态后用 `FixedStartCommitted` 显式重开。

`TransactionIdentity.TransactionalID()` 从稳定的应用、部署槽和工作单元派生 Kafka 事务 ID。字段按原始 UTF-8 字节编码，长度各自最多 256 字节。同一工作单元崩溃重开时使用相同身份，同时活动的部署槽使用不同身份。`DefaultTransactionLimits()` 提供有界的输入、暂存输出、回调和原生操作预算。调用方可用 `Validate()` 校验自定义预算。

`VerifyTransactionPlan(ctx, plan)` 检查明确输入主题、组、输出分区和预期 Kafka 集群，返回读到的物理 TopicID 与分区数量。`VerifyAssignedTransactionPlan` 要求唯一输入主题并且该主题实际只有 0 分区。两种检查都在返回前复验全部主题身份。

`Transact(ctx, plan, missing, processor)` 处理一个组中来自多个主题和分区的输入。它在订阅前初始化稳定事务身份，再从实际分配的各分区稳定位置开始。批次共享输入数量和字节预算，每个参与分区的下一位点与该批输出一起提交。`Snapshot().Positions` 返回当前分配的各分区位置。

`StartAssignedTransaction(ctx, plan, missing)` 加入单分区事务组。同源普通组与事务组互斥，同进程同一 Kafka 集群的稳定事务 ID 只有一个持有者。候补实例保持组成员资格。收到唯一分区后，实例先重新核验物理范围和协调器分配，再初始化稳定生产者并重新读取稳定组提交。`missing` 选择缺少提交时使用保留起点或已提交末尾。`Snapshot()` 提供成员、分配、生产者资格和稳定起点。撤销分配后清空生产资格，`Close(ctx)` 等待组和生产者实际退出。

`TransactOnAssignment(ctx, plan, missing, processor)` 为同一事务组接入同步批次处理器。处理器通过 `Records()` 读取已提交输入，使用 `Send` 暂存合同允许的明确分区输出。单条输出最多含 256 个头，头名及头值合计最多 64 KiB。手动模式要求用 `Acknowledge` 确认批次中的每条输入。Kafka 同一事务提交这些输出及源组位点。调用方可以在 `Snapshot()` 读取实际提交计数及停止原因。

`DeadLetter(index, destination, reason)` 将当前输入的原始 Kafka 记录和可信来源头暂存在同一事务，并确认该条输入。目标必须属于事务允许的分区，采用 `cleanup.policy=delete`，且时间和字节保留值各自为正数或 `-1`。若任何死信目标未通过检查，整批常规输出、死信及源组位点都不能提交。

事务处理器失败、超时、确认缺失或输出超限时，整批失去提交资格。只有确认中止后才可按预算重试。Kafka 返回 fencing 或无法确认事务裁决时停止处理。关闭期间完成的原生裁决也会保留在快照中。回调须遵守给定的取消期限，关闭等待其实际退出。

`ReadCommittedPage(ctx, plan)` 按所提供的集群 ID、主题 ID 和分区数读取同一物理主题。首请求可省略 `StartOffset` 和 `EndOffset`，使用本轮保留起点和 LSO。续页须将上一页的 `NextOffset` 和 `EndOffset` 分别传为起点和固定结束位置。只有 `NextOffset == EndOffset` 才表示读完该范围。事务中止记录及控制标记不进入原文列表，已扫描到的空洞可推进继续位置。

每页同时受 `MaxRecords`、`MaxBytes` 和 `Timeout` 限制。记录保留真实 offset、时间戳、key、value 和原有顺序的 Kafka 头部。原保留位置失效返回 `ErrDataGap`，主题代次变化返回 `ErrReadIdentity`。

`ObserveReplay(ctx, topics, timestampMillis, timeout)` 对同一来源的全部所选主题执行只读查询。返回按主题和分区排序的保留起点、read_committed LSO、物理 TopicID 以及可选时间命中位置。所有分区共享同一次请求期限，整个范围通过物理复验后才交付。

`FreezeReplayPlan(observation, config)` 将起点、已提交末尾、资源代次、处理合同和预算冻结成有限计划。起点可选当前保留起点、每分区显式位点或时间定位。`ReplayObservation.TopicGenerations()` 可从实际 TopicID 生成主题代次。`Encode()`、`Fingerprint()` 与 `DecodeReplayPlan` 使用带 SHA-256 校验的 NSKRPL01 共同格式。

`InitialCheckpoint()` 从计划创建包括全部分区的初始进度，独占代次和条件更新序号均为零。`ReplayCheckpoint.Encode()` 与 `DecodeReplayCheckpoint` 使用 NSKCP001 共同格式。`ValidateResume` 要求重新查询的实际集群、主题代次、分区和历史边界与原合同相容，恢复后的下一位置和排他末尾保留原值。

在 POSIX 本地文件系统上，`NewFileCheckpointStore(root)` 以稳定任务摘要命名进度文件和任务锁。领取时先持久化新的独占代次。`Advance` 核对当前 lease、条件序号和各分区原范围，文件和目录都同步后更新已确认进度。文件或锁证据变化、写入结果未知时，本 lease 停止推进。

`NewMySQLCheckpointStore(db, database, namespace, timeout, capacity)` 在应用配置好认证、传输和默认库的 MySQL 连接池上管理共享 checkpoint。`Initialize(ctx)` 显式建立共同 InnoDB 表并核对持久设置。`Load(ctx, taskID)` 验证实际 MySQL 节点、表结构和 NSKCP001 正文后返回对应命名空间的确认进度。`Claim` 使用专用会话取得命名锁，`Advance` 在同一 SQL 中核对实际连接编号、锁归属和完整旧正文。存储适用于单一可写节点，主节点切换时由部署环境撤销旧节点写入权限。

`OpenMySQLCheckpointStore(endpoint, namespace, timeout, capacity)` 接受单个 `mysql://` TCP 端点与预建数据库。TLS 默认 `VERIFY_IDENTITY`。可通过 `ssl-ca` 指定私有 CA，并成对配置 `ssl-cert` 和 `ssl-key` 提供客户端身份。仅显式 `ssl-mode=DISABLED` 允许明文连接。完成任务并归还 lease 后调用 `Close()`，释放存储管理的连接池。

`StartReplay(ctx, plan, store, identity, processor)` 在固定范围内读取已提交原文，处理器声明的指纹必须等于冻结计划。省略 `identity` 时按实际 Kafka TopicID 核对资源代次。任务独立于线上组，按计划的限速、分区并行度和在途容量处理。只有回调成功或物理扫描确认空洞后才持久推进。目标副作用与 checkpoint 属于各自系统，回放重开时处理器应按来源物理坐标幂等处理。

使用 MySQL 共享回放进度时，先在预建数据库上执行一次 `Initialize`，再将存储传给 `StartReplay`。接手任务时使用同一数据库和命名空间，并重新提交原冻结计划。会话失去所有权时，回放停止派发，持久进度保留在 MySQL 最后确认的位置。如果目标已成功而进度写入尚未确认，接手方可能再次收到该记录。

`NewTransferTarget` 从实际 Kafka 观测固定一个目标集群、通道、主题代次及完整分区。`FreezeTransferPlan` 为冻结来源的每个分区指定目标分区，并把目标、路由、跳数和原文策略绑定到新的处理指纹。计划可通过 `Encode` 和 `DecodeTransferPlan` 归档及恢复，目标日志增长无需换计划，同名主题重建或扩分区须重新获批。

`ForwardHeaders` 沿固定路由保留原业务头并追加转发路径。`ReadTransferTrace` 从 `x-nasa-transfer` 读取原始物理坐标、稳定事件 ID 和有序路径。目标业务可用事件 ID 做幂等处理。路径检查依赖实际资源代次和 Kafka 写入权限，头部摘要用于检测内容变化。

`ReadDltEvidence` 读取死信消息报告的原主题、分区、位点、消费组、原因和失败次数。可选来源名称与集群必须同时存在。历史记录可省略这对扩展字段。部分证据、重复或非规范字段会被拒绝，原坐标的可信性依赖死信主题写权限和实际读取计划。

`FreezeDltReplayPlan` 为固定死信读取范围绑定回投路由、原消费组过滤与失败策略。路由由死信证据中的原主题和分区决定。隔离可以使用另一个已批准分区，同一集群上的输入死信主题不能作为回投或隔离输出。使用 `Encode` 和 `DecodeDltReplayPlan` 保存和恢复原计划。

`ReadDltReplayTrace` 读取首次物理死信、原失败来源、稳定事件和回投次数。原有 Transfer 路径会保留为历史证据。`ReadDltQuarantineTrace` 读取实际被隔离的死信坐标与确定原因。隔离保留原文头部，已有隔离标记的记录需要显式处置。

`StartDltReplay` 使用原批准筛选、路由和独立隔离分区执行有限回投。只有来源证据完整的记录才能按组或原坐标筛选。证据缺失、证据无效或达到回投上限可以按计划隔离。正常回投允许双 Registry 映射，隔离保留原文。目标确认后才推进来源 checkpoint，并独立报告回投、筛选和隔离数量。

`StartTransfer` 使用冻结计划指定的目标 lane 转发原文，可连接同一集群或另一集群。每次投递前重新核对目标身份和完整分区，目标 broker 确认后才推进来源 checkpoint。源和目标任一端关闭时都会停止新投递，并等待已接管的 Kafka 交付及源进度确认；回执未知时，恢复仍从最后确认的来源位置开始。

跨 Registry 转发通过 `StartTransferWithRegistries` 绑定已批准的双端名称和读取能力。两端的 schema ID、协议类别和原文 SHA-256 全部匹配后，只替换 Confluent 头中的四字节 ID。墓碑原样转发。缺少实际证据时停止当前任务并保留源进度。

`EncodeConfluent` 为业务已编码正文添加 Confluent 的五字节线路头。`DecodeConfluent` 在使用正文前核对 schema ID 白名单和正文上限，返回借用的原始 codec 字节。白名单由业务按对应 Registry 配置。Kafka 墓碑直接使用 nil，非 nil 空切片可以编码为带 schema ID 的零长度正文。

`NewConfluentSchemaRegistry` 在独立连接池上按 ID 查读 schema。远程 Registry 使用 HTTPS，回环地址可使用 HTTP。可独立设置 Basic 或 Bearer 认证、调用期限、并发和响应字节额度。查询保留部署基址路径，拒绝重定向和带外部引用的定义。用完后调用 `Close(ctx)` 等待实际请求退出。

HTTPS 可通过 `SchemaRegistryTLS` 配置私有 CA，以及包含证书链和一个未加密 PKCS#8 私钥的客户端身份。显式 CA 替换系统信任集合，每次连接仍验证服务端主机名。

Registry 对已确认的定义和 HTTP 404 分别设置 TTL，两类结果共享同一个 LRU 条目上限。同一个 ID 的并发查询共享一次实际 HTTP 请求，取消单个调用只归还它的等待额度。`PendingLookups` 统计查询等待者，`InFlight` 统计仍在执行的独立查询和控制请求。`StopAdmission` 同步拒绝新操作与迟到的缓存发布，`Close` 等待已经取得的 HTTP 责任全部退出。

`IsCompatible` 查询候选 schema 对指定正版本或 `latest` 的兼容性。只有明确开启 `AutoRegister` 才能通过 `Register` 写入候选定义。等待结束或未取得确认时，写操作可能已被 Registry 接受，结果不能用于直接重发。

`MetricsSnapshot` 读取单个 Registry 客户端累计的查询、控制操作和正负缓存占用。用 `NewSchemaRegistryMetricsReader` 把同一进程的多个客户端接入一个 `nametrics-core` 采集源。查询计数按固定 `outcome` 标签分类，控制计数还区分 `operation`，缓存占用及容量按客户端求和。取消等待会计入调用结局；合并等待者从缓存取得的结果按缓存命中计数。

通过 `Source.Admin` 或 `SourceHandle.Admin` 获取受来源管理的 Kafka 管理入口。`ClusterID` 查询实际 broker 集群身份，`ListTopics` 查询当前可见主题，`TopicExists` 用确切资源结果判定存在性。`DescribeTopic` 可以读取分区、副本和可见配置，`VerifyTopic` 在同一等待预算内核对分区、副本与所需的配置子集。只读请求禁止自动创建主题，并在来源关闭后失效。

业务可用 `ReadOnly` 将借出的 Admin 视图限制为查询。`CreateTopic` 一次提交主题及初始配置，`CreateTopicIfAbsent` 区分 broker 确认的创建与同名已存在。已存在的资源可用 `VerifyTopic` 单独核验。管理写入交付后由来源继续保留原请求直至确认或实际期限结束，调用取消可能返回 `ErrAdminOutcomeUnknown`。需要先回读实际状态，再决定是否重新提交。

`DeleteTopic` 删除明确指定的主题，删除后的数据不可恢复。`IncreasePartitions` 请求增加到指定分区总数，增加分区可能影响同一 key 的分区映射。`AlterTopicConfigs` 以原生增量协议设置指定键或以 nil 恢复该键的 broker 默认值，保留全部未声明配置。broker 不支持增量协议时拒绝修改。

`Watermarks` 查询分区的保留起点和普通日志末尾。`CommittedOffsets` 不加入消费组，读取其稳定提交位置，`CommittedLag` 计算组位置到普通日志末尾的 offset 距离。未决事务可能让普通末尾领先于回放使用的稳定末尾。没有提交历史时，提交位置和 lag 均为空。

`ObserveOffsets(ctx, OffsetObservationRequest)` 返回最多一万个分区的逐字段证据。用 `OffsetReadCommitted` 查询受未决事务限制的末尾，或用 `OffsetReadUncommitted` 查询普通末尾。可附加组名和毫秒时间戳，读取稳定提交和时间定位。字段保留实际零位点以及没有提交、没有时间匹配、资源缺席、权限拒绝或超时等各自状态。所有请求使用同一截止时间，已核实的字段会随超时报告返回。结果来自多次只读查询，跨字段和分区时可观察到不同时间的 broker 状态。

消费组的 `Readiness` 和 `WaitReady` 使用实际成员及本地分配状态判断就绪。默认要求已入组，可进一步要求最少分区数、主题覆盖或指定分区。旧分配仍在收尾、重试、死信待确认、进度已满或保护态期间暂停就绪。返回的是当次观察，业务仍须使用原消费组句柄确认每次交付的权威。

`ConsumerSnapshot.LastPollAt` 表示当前分配下最近一次正常轮询的完成时刻，即使轮询未交付记录也可能更新。重新分配后从零开始采集新证据。该时刻用于判断消费循环是否持续推进，broker 的可达性仍由来源探测验证。

`NewConsumerMetricsReader(groups...)` 可注册消费组的默认就绪、实际分配、暂停分区和活动回调指标。标签使用来源及组名，同一分区多个暂停原因只计一次。死信任务按完整来源计量，退役分配中仍未退出的业务和死信继续计量。指标抓取读取同一本地状态。

`NewConsumerRouteMetricsReader(groups...)` 导出路由回调确认计数，使用 `source`、`group` 和 `consumer_id` 标签，`consumer_id` 由冻结的 `topic/event` 组成。`consumed_total` 记录每次成功回调内取得本地确认的连续前缀。`manual_acked_total`、`manual_ack_missing_total` 和 `manual_ack_after_gap_total` 分别记录手动确认前缀、缺口后仍需处理的原文数量和其中已暂时标记的数量。Kafka 实际提交仍取决于整个分区的安全前缀，由消费组提交指标独立记录。

`handler_failed_total`、`handler_deferred_total` 和 `handler_dead_letter_total` 按实际回调累计普通失败、控制态延期和主动死信请求。主动请求的计数在目标投递前登记，目标回执继续决定源确认。`retried_total` 使用 `source`、`group` 和 `topic` 标签，累计通过分配门禁后安排重试的原文记录数。已经确认的批前缀、耗尽后未获再次重试的原文以及解码失败均不进入重试计数。

`commit_attempted_total` 在原生组位点提交通过成员门禁时计数。`commit_succeeded_total` 记录 broker 对应确认，`commit_failed_total` 记录结束后仍未获得确认的提交，包含结果未知。取消等待本身不改变提交的最终计数。

`owner_session_started_total` 和 `owner_session_restarted_total` 记录实际交给原组的原生会话。`group_ready_total`、`group_ready_timeout_total` 和 `group_ready_wait_millis` 记录明确调用 `WaitReady` 的成功、超时和最后一次成功等待耗时。

`Pause()` 暂停新的处理，等待已接纳调用结束。`Cancel()` 永久停止该次任务的准入，已经成功的调用仍完成持久确认。`Wait(ctx)` 等待实际回调、存储独占权和 Kafka 客户端全部退出。`Status()` 提供最后确认进度、错误及在途记录。

`InspectDeadLetterTarget(ctx, topic)` 查询当前死信目标的实际保留策略。目标须采用 `cleanup.policy=delete`，且 `retention.ms` 和 `retention.bytes` 均为正值或 `-1`。返回证据绑定 broker 的集群 ID 与主题 ID。

## 订阅 Kafka 消费组

`source.StartConsumer(ConsumerConfig{Group: group, Topics: topics})` 在来源允许的主题上启动一个具名消费组。每个来源对同一 group.id 保留一个实际 owner，离组后可重新启动。没有已提交位点时默认从末尾开始，可选择 `ConsumerEarliest` 或要求已有提交的 `ConsumerCommitted`。已保存的位置失效时停止该组。

普通组可用 `ReplaceSubscriptions(topics...)` 替换同一来源内的订阅，或用 `AddSubscriptions` 和 `RemoveSubscriptions` 原子更新集合。调用成功表示变更已接受，旧交付先撤销，原 owner 等待在途 Kafka 操作和回调实际退出再按最新集合入组。用 `Snapshot().Subscriptions` 查看已接受的主题，用 `WaitReady` 等待指定主题的实际分配。原路由与未匹配策略继续使用。固定分区组拒绝订阅变更。

`ClearSubscriptions()` 或提交空替换将普通组带入 `ConsumerReadyUnsubscribed`。到达该状态时旧 Kafka 成员已实际退出，业务仍可使用原句柄添加或替换订阅。原 broker 已提交位点留给重新入组时读取。

`ConsumerGroup.Pause(partitions...)` 暂停当前分配中的新交付，无参数时作用于调用当时的全部分区。已经开始的业务及提交继续，暂停期间留在队列的记录可在恢复后处理。原拉取循环保留操作方和内部保护各自的暂停原因。`Resume(partitions...)` 只解除操作方暂停，容量、重试、死信和失权保护继续生效。`Snapshot().PausedPartitions` 列出当前分配上的操作方暂停。原 owner 重新取得相同分区时保留对应暂停，新取得的其他分区按自身状态运行。

广播消费可通过 `BroadcastGroup(scope, instanceID)` 派生 `ConsumerConfig.Group`。使用相同作用域和稳定实例身份重建组时，继续读取该组已提交的位置。同一作用域下，不同实例身份使用独立组。两个输入须为 1 到 4096 字节的有效 UTF-8，无控制字符和首尾 ASCII 空格。编码保留精确字节，生成的组名至多 255 个 ASCII 字节。

普通组和固定分区组都可以在 `ConsumerConfig.Broadcast` 中声明 `ConsumerBroadcastConfig{Scope, InstanceID}`。此时 `Group` 留空。`ResolvedGroup()` 可在启动前查询实际位点归属，固定组使用该身份读取初始提交并建立原生会话。

需要默认命名组时，可在 `SourceConfig.DefaultConsumerGroup` 指定实际组名。组声明没有填写 `Group` 或 `Broadcast` 时，普通消费和固定分区消费使用该来源默认组。显式命名优先，广播声明独立派生自身身份。

省略 `InstanceID` 时，先使用来源的 `SourceConfig.BroadcastInstanceID`，然后读取 `NASA_KAFKA_BROADCAST_INSTANCE_ID`。两者均未配置时，使用同一进程内固定的临时身份。需要跨进程接续时请配置稳定实例身份。可用 `SourceConfig.ResolvedConsumerGroup(config)` 查询含来源默认配置的实际组名。实际组名在建立组之前冻结，已经建立的组继续使用自己的 Kafka 提交历史。

`ConsumerGroup.Position(partitions...)` 观察同一次分配的本地消费位置。已知的绝对起点和已经进入应用队列的原文会反映到 `NextOffset`，尚不确定的位置为空。消费位置可能领先于业务处理和提交。用 `KafkaAdmin.CommittedOffsets` 读取 broker 已确认的组位点。

`NextBatch(ctx, ConsumerBatchLimits)` 从当前队列取得同一分区已可交付的有界原文批。第一条可用时即可返回，记录数、原文字节及既有确认额度共同限制批次。首条超过本次字节额度时保留原队列。业务成功后用 `AcknowledgeBatch` 一次确认整批仍有效的原凭据，再通过 `Commit` 提交安全前缀。

`ConsumerGroup.Seek(ctx, partition, offset)` 将当前分配中的一个分区定位到已核实的绝对位置，允许保留起点和事务可见末尾。定位清除该分区旧缓冲及确认凭据，保留操作方暂停。仍有未结业务、提交、死信或内部保护时拒绝操作。定位只改变读取游标，broker 组位点仍由业务处理后明确提交。固定分区会话重新打开时会复验并采用已完成的操作方定位。

`ConsumerGroup.SeekOffsets(ctx, offsets)` 在同一 owner 和截止时间内验证一批绝对目标，然后交给原生客户端一次定位。任一目标未分配、位置越界或还有未结责任时，全批在移动前拒绝。其它分区的缓冲、回调及确认继续使用原进度。

`SeekToBeginning` 和 `SeekToEnd` 分别使用当前保留起点和事务可见末尾。`SeekToTimestamp` 使用各分区的 Unix 毫秒时间，broker 明确无匹配时定位到该分区的稳定末尾。`SeekToCommitted` 查询组已稳定提交的位点，任一目标无历史时返回 `ErrConsumerSeekCommitMissing` 并维持原位置。

`ControlPartitions(ctx, actions)` 在组句柄上接受各分区独立的暂停、恢复和定位操作。也可通过 `Source.ControlPartitions(ctx, group, actions)` 控制已由该来源持有的确切组。先验证全部声明，再在同一成员和总时限内按主题与分区顺序执行。报告分别保留已知成功、明确未应用及失权目标。先前已应用的分区保留其结论，冻结成员失权后拒绝其余目标。查询取消与本地游标发布使用同一锁，报告生成后，迟到的查询结果不能再应用。

`NewConsumerControlMetricsReader(groups...)` 以 `source`、`group` 和 `outcome` 标签导出 `control_target_total`。每个已生成报告按目标累计，应用准入或配置整体拒绝时不生成目标计数。

普通订阅组遇到确定的临时会话故障时，先撤销旧分配，等待旧会话的提交、死信和业务回调实际结束，再重建连接。原组句柄保持有效，等待期间就绪为 `ConsumerReadyRecovering`。重建优先使用 Kafka 的实际提交。使用 `ConsumerLatest` 时，首次以实际主题代次和已提交数据末尾冻结无提交分区的起点，之后没有提交仍从原位置接续，未确认记录可能再次交付。恢复预算和退避可用 `ConsumerConfig.Recovery` 配置，默认五分钟内至多十次，基准退避从三秒递增至一分钟。预算耗尽返回 `ErrConsumerRecoveryExhausted`。认证、权限、无效位点或提交结果未知会停止原组。

启用 `ConsumerRecoveryConfig.AllowOperatorRestart` 后，临时故障耗尽恢复额度会在排干后保留原组句柄。此时可调用 `Restart()` 接受一轮新的恢复预算，用 `WaitReady` 等待实际重新入组。永久错误或提交结果未知会终止原组。

`group.Next(ctx)` 返回当前 assignment 的已提交原文。队列分别受 `MaxRecords` 和 `MaxBytes` 限制，交给业务后仍受 `MaxPending` 处理记录额度约束。分区失权时释放旧缓冲。`group.Snapshot()` 返回入组状态、当前分区和分配代次。Kafka 自动提交关闭。`group.Close(ctx)` 由当前 owner 发起离组并等待原客户端真正退出。来源关闭时也会等待所拥有的消费组退出。

业务完成一条记录后用 `group.Acknowledge(record)` 本地确认。乱序确认保留在原分区，位点至多推进到首条未确认的可见记录。`group.Commit(ctx, partition)` 发起该分区的实际 Kafka 提交，用返回的收据等待协调器确认。失权后的记录不能推进新分配。提交结果未知时，该消费者停止继续提交并保留真实结果分类。

在 `ConsumerConfig.Routes` 配置 `NewRawConsumerRoute`、`NewJSONConsumerRoute` 或 `NewProtocolConsumerRoute` 生成的路由。`group.DispatchNext(ctx)` 按精确主题和事件选择处理器，再按该路由的固定类型解码。默认同一分区同一时间只运行一个回调。多个调用可并行处理不同分区，受组的记录、字节和待确认容量约束。处理中的记录拒绝手动确认和死信请求。业务成功且分配仍有效时完成本地确认，随后可通过 `Commit` 提交。无路由、解码失败或处理失败的记录保持未确认，可由调用方处理返回的交付凭据。分配撤销会取消处理上下文，同一顺序域仍由原回调占有至实际退出。关闭也等待已经开始的处理函数实际返回。

单条消费回调使用原文唯一小写 `traceparent` 建立子跨度，业务可借回调的 `context` 继续传播。原文缺少有效父节点时，按本组记录器的根采样策略建立独立链路。记录器由 `ConsumerConfig.SpanRecorder` 选择，零值时沿用分派上下文。每次实际业务尝试独立记录 `Kafka consume`。用 `ConsumerRecord.TraceContext()` 可查看原文父节点及有限错误。头重复或无效时，消费组的 `trace_invalid_total` 按 `duplicate`、`malformed` 计数，消息照常参与路由、重试和确认。

`NewPassthroughConsumerRoute` 供需要处理原有线路字节的业务使用。`DispatchNext` 校验路由头和精确主题事件，然后将独立的原始正文、key 和有序头交给回调。回调可以区分 Kafka null 与空正文，也可直接处理头部声明的 ProtocolBytes。组内所有路由须使用同一种输入方式，passthrough 路由按分区顺序运行。

passthrough 回调可返回 `ErrPassthroughSkip`，由原组在有效分配下确认明确安全的跳过，即使当前路由采用手动确认。`ErrPassthroughInvalid` 使用组的 `InvalidRecord` 策略，配置死信时须等待实际目标回执。`ErrPassthroughHalt` 保留当前记录并暂停后续同分区交付。互斥的处置同时出现时保护该分区，等待对原凭据的明确处置。

仍持有当前派发权的回调返回 `ErrPassthroughFatal` 时，只有该消费组进入失败终态。组关闭交付准入并完成退出，当前回调的临时确认失效，其它组可继续工作。已撤销分配的迟到结果失去终止权限。完成离组后，应用可用同一组名重新启动，从 Kafka 已保存的位点继续。

`NewRawBatchConsumerRoute` 登记同一分区、同一主题事件的原文批回调。配置批路由的组使用 `group.DispatchBatch(ctx, ConsumerBatchLimits)` 领取当前已可交付的连续批，也可以在同一组内按原配置处理单条分区顺序路由。批回调可区分 Kafka null 与空正文，输入采用独立原文副本。批路由保持分区顺序，含按 key 路由的配置会被拒绝。默认在整批回调成功且仍持有分区时全批确认。

`NewJSONBatchConsumerRoute` 和 `NewProtocolBatchConsumerRoute` 使用固定编码生成 `ConsumerBatchRecord[T]`，其中包含独立业务值及原文元数据。ProtocolBytes 路由按注册时指定的模式解码。单条解码失败时，先交付其之前的正常前缀，再按 `InvalidRecord` 处理该条原文，后续记录按原分区顺序留在队列。Kafka null 仍使用组的 `Tombstones` 策略，可为类型化批路由用 `WithTombstoneHandler` 声明独立处理。

单元素批用该条原文的有效父节点接续链路。多元素批建立独立消费跨度，`KafkaTraceLinksFromContext(ctx)` 提供该回调的上游链接。有效上下文按当前输入顺序保留最多 128 个，已保留的完整上下文去重，超额输入增加 `Omitted`。重试只按当次实际交付的未确认后缀建立父关系。

为批路由选择 `WithAckMode(ConsumerAckManual)` 后，回调对业务处理完成的记录调用 `record.Acknowledge()`。这些标记只在本次回调成功并保持分区时生效，从首条记录推进到第一个未标记的位置。缺口后的标记作废，已确认前缀可通过 `Commit` 提交。因缺少确认结束派发时，`DispatchBatch` 返回的错误匹配 `ErrConsumerAckMissing`。失败、取消或失权作废该回调的全部标记。当前分配中仍未确认的原凭据保护该分区，直至逐条处置、整批确认或分配撤销。

批路由可通过 `ConsumerConfig.Retry` 重试。失败按原顺序重试，已经确认的手动前缀可提交，后续回调只接收尚未确认的原文。每次尝试使用新的原文副本和临时确认槽，控制态延期增加可信投递次数，普通失败消耗重试预算。普通预算用完返回 `ErrConsumerRetryExhausted`。

回调请求 `ErrConsumerRequestDeadLetter`，或启用 `Retry.DeadLetterOnExhaustion` 且耗尽普通预算时，组先保护剩余原文，再按分区顺序逐条投递。每条源记录只由自己的实际死信回执确认。整批死信均完成时返回的错误也匹配 `ErrConsumerDeadLettered`。等待取消或投递失败后，可以从首条尚无死信回执的原凭据开始调用 `SendDeadLetter`。在必需死信完成前，普通确认和后续同分区派发保持受限。

为路由调用 `WithExecutionMode(ConsumerKeyOrdered)` 可启用按 key 派发。同分区的不同原始 key 可以并行，同 key 按 Kafka 实际顺序处理。空字节 key 是有效 key。null key、分区有序路由和无法分类的记录会等待分区中的前置记录确认，后续记录也等待该屏障确认。启用按 key 的组通过 `DispatchNext` 领取记录，并为各分区保留有界的等候容量。`Commit` 始终提交该分区已经确认的连续前缀。

为路由调用 `WithAckMode(ConsumerAckManual)` 时，回调在当前记录上调用 `record.Acknowledge()`。该操作只标记本次尝试，回调成功且实际分配仍有效时才完成本地确认。调用退出后确认槽封存，每次重试获得新槽。回调成功但缺少确认会返回 `ErrConsumerAckMissing`，并计入已启用的普通失败预算。

`ConsumerConfig.Unmatched` 决定如何处理没有注册路由的事件。零值 `ConsumerRecordReport` 返回 `ErrConsumerRoute` 并保留原凭据。`ConsumerRecordSkip` 本地确认并返回 `ErrConsumerSkipped`。`ConsumerRecordHalt` 暂停该分区，由调用方明确处置原凭据。`ConsumerRecordDeadLetter` 要求配置死信，取得实际目标回执才确认来源。

`ConsumerConfig.InvalidRecord` 对无效线路头、编解码声明错配、确定性解码失败和类型拒绝的 Kafka null 使用相同四种处置。派发结果保留原线路或解码错误，确定性输入错误不进入业务重试。转入死信的记录保留原始字节和头，原因字段为 `invalid-record`。

`ConsumerConfig.Tombstones` 处理匹配路由后的 Kafka null value。零值 `ConsumerTombstoneDeliver` 交给该处理器，类型拒绝时按 `InvalidRecord` 处置。`ConsumerTombstoneSkip` 明确确认，`ConsumerTombstoneHalt` 暂停分区，`ConsumerTombstoneDeadLetter` 按原因 `Tombstone` 原样发送，并等待实际目标回执。空字节和 JSON 文本 `null` 继续走普通编码路径。

原始字节路由可直接接收 Kafka null。其它路由可用 `WithTombstoneHandler` 注册独立的删除标记回调，仍沿用路由的确认、重试与顺序约束。Kafka null 无编码正文，选中该回调时只解释线路路由声明和原始 Kafka 元数据。

配置 `ConsumerConfig.Retry` 可让当前 `DispatchNext` 对业务失败进行有界重试。默认最多三次尝试，间隔 500ms。回调每次获得独立原文副本，`DeliveryAttempt` 与框架写入的 `X-Nasa-Delivery-Attempt` 从 1 递增。等待取消或分配失权时结束本次派发。预算用尽返回 `ErrConsumerRetryExhausted` 并保留未确认的原记录。调用方可以用取得的凭据显式提交死信，死信证据使用实际尝试次数。

遇到需要稍后再处理的业务状态，回调可返回 `ErrConsumerDeferred`。启用重试后，延期经过同一退避，并增加 `DeliveryAttempt`，普通失败预算序号 `RetryAttempt` 保持原值。它们只描述当前派发过程。调用取消和失权时仍保留原位点。

同时启用 `Retry.DeadLetterOnExhaustion` 和组的死信配置时，重试耗尽由原派发接管死信。本地源确认和实际目标回执都成功时，`DispatchNext` 的错误同时匹配 `ErrConsumerRetryExhausted` 和 `ErrConsumerDeadLettered`，该源位点随后可提交。目标拒绝或停止等待期间，后续记录继续留在原分区。死信失败后可使用返回的原记录凭据执行显式死信，实际确认后恢复该分区。等待必需死信的记录拒绝手动确认。其它分区受相同组的独立额度约束，可继续处理。

业务回调可返回 `ErrConsumerRequestDeadLetter`，让当前记录直接进入持久死信流程。成功取得回执时，派发结果同时匹配该错误与 `ErrConsumerDeadLettered`。请求立即结束普通重试，死信原因字段为 `handler-requested`。组未启用死信时返回 `ErrDeadLetterDisabled`，该记录所在分区仍受保护。

`ConsumerConfig.DeadLetter` 为组固定死信生产 lane 和目标后缀，默认后缀是 `.DLT`。将源主题和对应目标加入同一来源的允许范围。组按 `MaxEvidenceBytes` 保留待处理的原始 Kafka 记录，业务得到独立副本。

`group.SendDeadLetter(ctx, record, reason)` 使用原记录构造来源头，核验目标保留策略及当前分配后发布。收据分别提供目标 broker 回执和源记录本地确认结果。源仍处于原分配时才确认，之后通过 `Commit` 推进实际 Kafka 位点。

死信保留原记录的 `traceparent` 字节和出现顺序，包括可空或重复值，以便按原始证据排查或重新消费。

## 原始记录与真实回执

`Submit(ctx, record)` 在调用时复制已准入数据。Kafka 的 null 和显式空字节保持区别，重复的业务头按输入顺序发送。默认事件是 `DEFAULT`，由 `X-Nasa-Event` 传递。业务头不得使用框架保留字段。显式 `Partition` 固定目的分区。普通非 null key 按 Kafka murmur2 路由，无 key 时由客户端为批次选择分区。

正常发布从 `context` 读取 [W3C 追踪上下文](../natelemetry/README.md)。有父链路时派生本次写入跨度，并在 Kafka 线路写入唯一小写 `traceparent`。框架头的完整字节数占用原单条记录和在途投递预算。上下文也绑定记录器时，线路与 `Kafka publish` 跨度使用同一身份，由实际 Kafka 回执完成记录。单个等待者取消后，生产者仍持有原投递。没有父链路时这次提交不增加追踪头。

`SubmitJSON(ctx, record, value)` 编码 JSON 并发布，`record.Value` 须留空。nil 业务值写成 JSON 文本 `null`。`SubmitTombstone(ctx, record)` 将 Kafka null 写到明确提供的 key，可用显式零长度 key。删除标记取得回执后即可确认已写入 Kafka，日志压缩由 broker 处理。

`SubmitProtocolBytes(ctx, record, mode, value)` 通过业务类型的 `Encode(mode)` 生成 naws-proto 正文，自动添加 codec 和 mode，`record.Value` 须留空。正文及框架头共用原记录额度。零长度编码保留为空正文。

`ParseWireRoute` 用于解析已读取的原始 Kafka 头。事件缺失时使用 `DEFAULT`，显式事件保留有效 UTF-8 原文，发布时计入记录字节额度。重复、null 或无效 UTF-8 的保留头会被拒绝。`WireRoute.Validate` 将头部和业务已选定的编码核对。raw 可以省略声明或使用 `X-Nasa-Payload-Mode: raw`。JSON 省略 codec 和 mode。ProtocolBytes 要求 `X-Nasa-Payload-Codec: protocol-bytes`，有 mode 时须与业务模式匹配。旧消息省略 mode 时仍按业务模式核对。

`DecodeProtocolBytes` 核对线路声明后把正文副本交给业务解码器。Kafka null 返回 `ErrTombstone`，空正文由业务类型判断。解码错误返回 `ErrPayloadDecoding`，原始正文保留，失败时返回业务类型的零值。

`DecodeJSON[T]` 按精确字段名读取 JSON，拒绝重复键、无效 UTF-8 和尾随文档。可使用指针、接口或 `json.RawMessage` 接收 JSON 文本 `null`。Kafka null 返回 `ErrTombstone`。`DecodeRaw` 保留 Kafka null、空字节和任意原始正文，返回独立副本。

`Receipt.Wait(ctx)` 在 Kafka 幂等生产成功并取得全部同步副本的确认后返回实际坐标。等待的上下文取消后可继续用同一收据等待。若客户端终止投递且没有可验证的回执，收据返回 `ErrDeliveryUnknown`，记录仍有可能已存入 Kafka。来源满额会拒绝准入，`Snapshot` 可以观察当前待确认的记录数、字节数及终态计数。

`Flush(ctx)` 只等待本次捕获的在途记录，可用于单条 lane 或一个来源。来源在开始等待前先捕获全部 lane。随后接管的记录独立推进，已结束的记录仍通过各自的收据查询。等待超时不会撤回记录。冻结的记录全部结束后，任一记录交付未知时返回 `ErrDeliveryUnknown`。

`Close(ctx)` 关闭新记录准入并等待已接管记录的实际回调和客户端连接关闭。等待提前结束时可再次调用，直到同一次关闭完成。各条记录的投递结果由各自的收据提供。
