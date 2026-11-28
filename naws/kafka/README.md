# naws/kafka

导入 `nasa/naws/kafka`。这个包用于把 Kafka 原文及其 socket 路由传给宿主回调。数据主题用 `X-Nasa-Event=NAWS_PUSH` 选择消费路由，命名空间 `X-Nasa-WS-*` 描述客户端事件、端点、用户、群组和逻辑节点等选择条件。Kafka value 保持原始字节，key 由 Kafka 的分区和顺序策略使用。

用 `NewHeaderPolicy(config)` 固定路由上限、允许的消息模式及来源身份策略，再用 `policy.ConsumerRoute(topic, handle)` 声明原文路由并注册到 [nafka](../../nafka/README.md) 消费组。默认 `DefaultHeaderConfig()` 接受最多 256 个路由头，其名称和值合计不超过 16 KiB。缺省使用 `BITPACK_TLV`，也可声明 `VARINT_TLV`。接入方可明确允许 `JSON_BYTES`。

每条记录需要客户端事件，并至少指定用户、群组或端点中的一种目标。允许重复的字段保留原顺序，单值字段重复时拒绝。路由值须为非空、无控制字符的 UTF-8；如声明 payload layout，必须使用 `raw`。来源节点和非零十进制代际须成对出现，普通业务接入默认禁止来源身份。

路由无效或 Kafka value 为 null 时，原组执行自身的 `InvalidRecord` 策略。零长度正文仍可交付。宿主回调负责核实来源及实际投递权限，并按配置处理本地连接、队列背压与确认。路由解析只核对协议字段，可信 producer 应通过独立 Kafka 权限进行约束。

用 `NewPublisher(lane, policy)` 将发布入口绑定到应用选定的数据生产通道。`publisher.NewRecord(topic, payload)` 使用策略的默认模式，调用方填写客户端事件和目标。`Submit` 返回接管后的独立收据，`Publish` 等待实际 broker 回执。回执包含实际分区和 offset，端点投递由消费侧负责。等待被取消时，已接管的记录仍由原生产通道处理。

发布器生成固定的数据路由头和 `raw` 布局，原样写入非 null 正文。群组目标和用户目标不可同时声明。生产通道继续执行所属来源的主题、总记录容量和关闭门禁。

`NewLocalConsumerRoute(topic, policy, config)` 将数据路由接到本地 `Sender`。记录可指定允许接收的逻辑节点。适配器跳过本节点的回环和已失效的来源代际。入口允许来源身份时须提供 `Fence`，由宿主提供当前来源代际判断。

由同一集群服务提供数据路由时，可在绑定监听前使用 `Server.KafkaSourceFence()` 共享其节点目录。确认较新的来源代际时清空该节点旧订阅。旧代际保持原有的存活观测。

没有 sink 声明时使用默认发送器，显式 sink 只能选择启动时配置的发送器。超出本地唯一会话上限时默认保护分区，也可选择实际死信。默认 `RequireAllEnqueued` 要求本地目标全部入队，失败可按消费组重试策略重投，已入队会话可能再次收到。选择 `BestEffort` 时允许部分本地队列拒绝后继续推进。Kafka 源确认以本地队列接纳为依据，业务客户端的处理结果由应用负责。

原生协议帧超过会话的明确长度上限时，原分区保持保护，等待显式处置。`BestEffort` 只影响本地队列的入队结果。

## 控制通知

`NewKafkaNotifier(source, config)` 使用显式控制主题及通道。默认组名为 `naws-control-` 加本节点 ID，部署需保证各节点组名独立。可将通知器传给 `ServerBuilder.Cluster`。只有原生 Kafka 组实际分配控制主题后才开放发布。

控制信封使用 BITPACK_TLV ClusterEvent，按 `NAWS_CONTROL` 分派，以本节点 ID 作为 Kafka key。含业务消息的信封、无效正文及其它事件在控制组安全跳过。集群回调完成后才提交原组位点。普通 `Publish` 只表示进入生产通道，`PublishConfirmed` 等待 broker 回执。业务载荷由独立数据通道发布。

`Shutdown` 关闭新的控制发布，`Wait` 等待原消费组、同步回调以及既有 Kafka 控制通道的投递责任退出。宿主继续持有来源及其它数据通道，负责其关闭顺序。

用 `NewKafkaDataPublisher(control, topic, lane, policy)` 从同一 Kafka 来源绑定独立业务主题和生产通道，再将通知器和数据发布器交给 `ServerBuilder.Cluster` 与 `ServerBuilder.ClusterDataPublisher`。装配时核对两者的控制实例和节点名称。数据发布保留原始正文，将路由和来源写入固定头，以本节点作为 Kafka key。控制流继续使用控制主题。宿主应先让数据消费组获得所需分配，再开放跨节点业务。集群快照区分数据面满载、关闭和路由拒绝的累计次数。

`DefaultRuntimeConfig(node)` 提供独立控制组和必需的来源身份策略。`RuntimeConfig.Validate(source, contract)` 在创建 Kafka 客户端前核对控制组与数据组、各实际生产通道、主题与消息容量。空 `DataGroup` 使用数据主题、节点和来源的广播实例身份派生；稳定组应为每个节点显式分配独立名称。`DeadLetterSuffix` 启用时为控制与数据分别声明死信主题，死信可与数据共用通道。只读生产契约要求各使用的通道显式声明队列条数、字节数和单条记录上限。`KafkaQueueBudgetBytes` 核算全部来源生产队列以及每组可保留的死信证据；进程内存另受消费缓冲、协议和 SDK 开销影响。

`NewRuntime(source, config, contract)` 建立节点独占的 Kafka 来源。用 `runtime.Bind(ctx, builder, incarnation, sinks)` 装配本地发送器和来源围栏。运行体先验证实际主题，再等待控制组与数据组分别取得所配主题的全部分区，随后激活 TCP 和 WebSocket。两个节点各自使用独立组，已有稳定组继续使用其 Kafka 已提交位点。路由只有目标会话存在时才投递，无匹配会话时确认安全跳过。业务可以经 `runtime.Submit(ctx, record)` 向唯一数据主题提交原文，并等待 Kafka 回执。`runtime.Snapshot()` 可观察状态、原组分配和生产通道计数。用 `RunningServer.ShutdownGraceful` 关闭网络和受管 Kafka 责任；`runtime.Shutdown(ctx)` 也可独立等待 Kafka 来源排干。准备失败会释放监听和已取得的 Kafka 资源，已创建的主题保留在 broker。

宿主仍需准备其它依赖时，可改用 `runtime.PrepareSuspended(ctx, builder, incarnation, sinks)`。两个 Kafka 平面准备完成后，TCP 和 WebSocket 端口已经保留，宿主通过 `runtime.Activate()` 开放物理接流。若运行体已停机，激活会被拒绝。准备出错时，若同时返回运行句柄，宿主应用 `RunningServer.ShutdownContext` 确认实际退出。服务构建器须把控制及数据通道委托给同一个运行体，已有其它集群声明时装配拒绝。

宿主已经独占取得原 Kafka 来源时，可用 `NewRuntimeFromSource(source, config, contract)` 接管其物理连接及关闭责任。运行体沿用原来源的主题范围、实际通道容量和消费组规则。装配失败时原所有者继续负责关闭。成功后的停机只退役该来源及其实际消费者；命名目录中的其它来源仍可工作。

运行期间按 `ContractCheckInterval` 只读核对真实主题，默认每 30 秒复核，零关闭周期复核。确定配置漂移时立即停止 Kafka 收发；无法观测连续达到三次时也停止，成功复核会清零连续失败次数。`Snapshot` 保留最近完成时间、实际分类及连续观测失败次数。运维可以据此区分短时观测中断和已有的契约漂移。复核不会改写 broker 中的配置。

宿主已有本地长连接入口时，可调用 `StartDataOnly(ctx, sender, sinks, fence)` 独立接入 Kafka 数据。它执行同一套主题契约和周期复核，只注册和等待数据消费组。默认 Sender、可显式选择的 sink 和来源代际判断随启动冻结。已有稳定数据组从实际提交位点接续。该运行体随后保持原有装配，不能以 `Bind` 追加控制面。调用 `Shutdown` 排干 Kafka，宿主继续管理本地监听的生命周期。

## 主题契约

`TopicContract` 声明不同的控制、数据及死信主题。调用 `Enforce` 核对实际分区、副本和主题配置后，宿主才能启动相关消费组。控制主题的保留时间至少覆盖三个完整 presence 周期。所有主题必须支持记录、路由头及固定协议预算。

`ValidateOnly` 用于只读部署，要求严格读取配置、至少三个副本及两个最小同步副本。`CreateIfAbsent` 允许开发环境显式创建缺失主题，之后仍核对实际结果。已有主题继续由管理者维护。严格模式精确比较清理策略、保留时长及最小同步副本数，broker 的消息上限可以高于声明值。

运行期 `Audit` 始终只读。已证明的缺失和漂移返回 `nafka.ErrTopicContract`，管理权限和传输错误保留原分类。整个检查使用调用方的共同期限。
