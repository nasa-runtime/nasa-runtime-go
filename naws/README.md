# naws

提供原生 TCP、WebSocket、Socket.IO、端点路由、会话发送与 Redis 集群通知。导入 `nasa/naws`；消息类型来自 [naws-proto](../naws-proto/README.md)。

## 服务端装配

使用 `NewEndpointBuilder(path)` 注册 Inline/Async 事件及连接回调，Build 得到端点；`NewServerBuilder()` 设置地址、Authorize、Policy 和 Endpoint，Build 后调用 `Server.Bind()` 获得 `RunningServer`。

`Multiplex(true)` 将原生 TCP、原生 WebSocket 和 Socket.IO 开放在同一个 `LocalAddr`，按原始首字节选择协议。该配置要求 `WSAddr` 为空且 `MaxFrame` 不超过 64 MiB。分流和握手沿用接收连接时确定的鉴权期限，同一个连接只占用一套接入额度。

通过 `ProtocolHandler` 可将原始连接交给应用协议，适用于由应用完成身份验证和消息路由的服务。该模式独占连接解释，构建时拒绝同时启用内置集群。处理器可读取系统确认的对端、入口及原鉴权期限，并在完成认证后调用 `ProtocolContext.Authenticated()` 归还未认证额度。应用通过 `ProtocolContext.Spawn` 将派生任务登记到同一关闭等待中。

宿主要在端口预留后继续准备业务依赖时，可用 `Server.BindSuspended(ctx)` 取得运行句柄，全部依赖就绪后调用 `RunningServer.Activate()` 同时开放 TCP 与 WebSocket 的协议接入。暂停时操作系统仍可完成 TCP 握手。`Server.BindSuspendedOn(ctx, listener)` 接管宿主预绑定的 TCP 端口，适用于只配置一个 TCP 入口的服务。取消准备会释放移交的端口。准备完成后由运行句柄管理关闭，关闭后无法重新激活。

拥有依赖释放责任的宿主可以调用 `Server.PrepareSuspended(ctx)`。准备中途失败时，非空运行句柄代表仍须等待的内部任务。用 `RunningServer.ShutdownContext(ctx)` 等待实际连接、应用回调和集群任务退出，再释放它们使用的资源。观察超时后可继续等待同一次排干。

Authorize 是必需项；默认入站 Policy 为 DenyAll。认证回答连接身份，Policy 决定消息目标与路由，二者不能相互替代。事件回调处理 payload 前仍需业务参数和对象权限校验。端点 Replace/Unregister 会影响绑定旧代际的会话。

## 配置与背压

| 配置 | 默认与含义 |
| --- | --- |
| `Addr` / `WSAddr` | TCP 默认 127.0.0.1:9090；空 WSAddr 不开 WebSocket |
| `AuthTimeout` / `HeartbeatTimeout` | 默认 5 秒 / 60 秒 |
| `MaxConnections` | 默认 100000。TCP 与 WebSocket 共享物理连接额度，零表示不限 |
| `MaxUnauthenticated` | 默认 4096。覆盖未认证握手及连接关闭后仍在执行的鉴权，零表示不限 |
| `ClusterReadyTimeout` | 默认 5 秒；决定监听准备阶段等待集群接收入口的总时限 |
| `MaxFrame` | 默认 16 MiB，构建下限为 512 字节 |
| `MaxWSMessageBytes` | 零时自动取 4×(MaxFrame+4)，显式值至少容纳一帧 |
| `OutboxCap` / `OutboxMaxBytes` | 单队列默认 256 条 / 64 MiB |
| `Backpressure` | 默认 DropNew，宿主按业务选择策略并观察结果 |
| `MaxInflightHandlers` | Async handler 默认上限 4096 |

这些字段通过 builder 显式设置，没有 `ws.*` YAML 自动接线。连接与鉴权额度在协议处理前检查。单帧、单队列和连接额度分别生效，进程内存还受其它缓冲与业务对象影响。见 [接收容量边界](docs/receive-budget.md)。

## 客户端与发送

需要直接接管底层长度帧的宿主可以使用 [naws/transport](transport/README.md) 管理 TCP 帧、操作期限和共享接收预算。

`NewClientBuilder(addr)` 配置 Endpoint、Token、ConnectTimeout、MaxFrame 与重连，再 Build/Connect。每次 Build 冻结独立的连接设置，拨号与认证共用 1 毫秒至 365 天的单次时限；重连等待也限制在该范围内，最大值至少等于最小值。`Send`、`SendMessage` 等返回本地发送准入事实，不表示对端业务已处理；自动重连不等于可靠消息重放。

`ConnectSuspended` 完成实际认证并维持控制帧处理。宿主调用 `Activate` 后，才允许发送和交付有限暂存的业务事件。`Observation` 提供本地认证时间、当前会话最近的有效 PONG、任务数和失败分类。启用心跳时，超过两个心跳周期没有有效响应，或心跳无法进入发送队列，客户端将撤销会话并关闭套接字。`WithAuthenticatedConnection` 可在仍持有本地认证和发送权时同步发布宿主内存状态；回调须短暂，且不能重入客户端或执行网络操作。

宿主管理多条连接时，`ConnectOnActivation` 可以让它们等待同一个接流通知。只有宿主关闭该通知才允许业务收发。通知也适用于该代自动重连后的会话。

接收消息按原事件顺序交付，每个命中的出站回调取得可独立修改的消息副本。某个回调异常时记录到 `Observation` 并继续处理同条消息的其余事件。

服务端 `Sender.Send`/`SendLocal` 返回 SendReport；按会话、用户、组或端点路由仍受本地会话及队列状态约束。跨节点投递不自动提供持久业务 ACK 或全局顺序。

`Sender.SendLocalBounded` 为单条消息设置本地有效目标数上限。发送前按会话去重并应用端点、就绪与排除条件，超限时整个目标集合不入队。计数约束最终匹配的会话，候选索引查询仍随相应目标集合展开。

## Redis 集群

`NewRedisNotifier` 接收宿主 Redis client；Cluster 需要稳定 nodeID 与本次实例的 Incarnation。实例身份不能在重启后复用以掩盖旧消息；presence 不是永远有效的成员事实。ClusterDegraded 决定集群未就绪是否允许继续绑定。

Redis 通知器从真实 Stream 末尾确定首次游标，断开后沿最后读取的记录续读。`Healthy()` 同时核对近期读侧响应及写侧 Redis 观察。写侧空闲时以 `PING` 观察连接，成功的 `XADD` 也提供证据。`Publish` 的排队结果只表示本地接管。关停同步拒绝新发布，并在原读写任务结束前保留等待责任；宿主仍管理借用的 Redis client。

集群通知信封使用最多 20 位的非零 ASCII 十进制代际。接收端按数值比较，迟到的旧实例不能刷新活跃时间或恢复该节点的订阅。

观察 `ClusterStats`、Redis Notifier 的 `Dropped()`/`XaddFailed()` 和发送结果。宿主负责将集群通知器装配到应用的生命周期。

## Kafka 原文接入

[naws/kafka](kafka/README.md) 提供 `NAWS_PUSH` 的原文数据路由及 `NAWS_CONTROL` 集群控制通知器。宿主显式选择不同主题、生产通道和消费组，并协调关闭。

## 关闭

客户端 `Close()` 请求停止，`WaitClosed()` 等待真实退出，或用 `CloseAndWait()`。服务端 `Shutdown()` 发起停止，`ShutdownGraceful(duration)` 返回是否在期限内结束；false 不能作为依赖可关闭的证明。不得在回调中同步等待包含自身的关闭流程。

`Client.ConnectContext(ctx)` 让调用方为首次拨号与鉴权设置共同期限。首次认证成功后，收发与自动重连由客户端继续持有。`WaitClosedContext(ctx)` 只观察调用时持有的连接代次，等待其读写、心跳与回调实际退出，超时后仍可继续等待。

`Client.ConnectSuspended(ctx)` 在认证后保持心跳和控制帧处理，调用 `Activate()` 才允许业务发送和回调。激活前最多保留 64 条早到事件，累积正文上限为该客户端的单帧预算，超过任一额度时结束当前物理会话。激活后按原顺序交付已保留事件。`ClientBuilder.Capacity` 同时约束单帧字节及物理等待队列，`SendMessage` 的成功只表示当前连接在本地接管。

宿主协调 listener、回调、Notifier 和客户端的关闭顺序，所有 Redis 使用者退出后才关闭共享连接。连接计数为空也不能替代正在执行的业务责任判断。

[部署](../docs/deployment.md) · [安全策略](../SECURITY.md)
