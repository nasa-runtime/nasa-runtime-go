# nagrpc

`nagrpc` 装配标准生成的 gRPC 服务，统一管理 TCP 端口、激活、健康、TLS、消息和并发限制。宿主可以在依赖准备期间先占有端口，完成启动条件后再开放 HTTP/2 和业务调用。

使用 [`napp.ServiceRunner`](../napp/README.md#受管-grpc-监听器) 时，可通过 `ServiceOptions.GRPC` 把绑定、激活、就绪和停机交给应用生命周期。

分阶段装配可用 `NewServerRegistry(config)` 建立登记窗口，依次 `Register(service)`，最终 `Seal()` 取得计划。与 `NewServerPlan` 一样，目录最多容纳 64 个业务服务和 256 个业务方法。登记时复制服务描述并校验接口与名称。封口复核配置涉及的方法及反射目录，无论是否成功都永久关闭登记窗口。

明文监听默认限于回环地址。非回环和通配地址需要 TLS 或显式设置 `AllowInsecureRemote`。使用 TLS 或 mTLS 时须关闭这个明文选项。`ServerConfig.Ceilings` 设置单消息大小和一元调用时长的部署上界，对应 YAML 的 `message_size_ceiling_bytes` 和 `unary_timeout_ceiling_ms`。零值分别采用 64 MiB 和 5 分钟。部署可显式提高上界，消息上界受 gRPC 32 位帧长度和平台 `int` 范围限制，时长上界须能用正 `time.Duration` 表示。实际收发大小和一元超时须处于各自上界内，监听仍校验在途消息、连接、并发及受管内存预算。

`HTTP2Limits.MaxConcurrentStreams` 是每条连接公布的同时打开流数量，最大 65535。显式值必须覆盖每连接业务并发上限，连接窗口和传输内存按实际公布值校验。零值使用每连接业务并发与监听器总业务并发中的较小值。业务预约在解码前计入原连接，只有实际调用退出才归还。

启用 TLS 时，`Snapshot()` 提供当前新握手使用的服务身份到期时间及预警窗口。`ServerConfig.TLSCertificateWarning` 默认 30 天，最大 365 天。应用宿主可以据此发布到期前的降级状态。

`ServerConfig.Authority` 可声明注册客户端用于验证的 DNS 名或 IP。DNS 名以小写发布。正在接流的监听器通过 `DiscoveryEndpoint()` 提供实际端口、TLS 模式和验证身份。端点的 `Metadata()` 使用 `nasa.grpc.protocol`、`nasa.grpc.port`、`nasa.grpc.tls_mode` 和 `nasa.grpc.authority`。

发现提供者选定单个实例后，使用 `NewDiscoveryDialPlan(instance, options)` 验证协议、端口和 TLS 策略。可使用注册元数据，或在 `options.Protocol` 中显式声明协议并使用实例原端口。TLS 需要配置可信 authority，mTLS 还需要客户端身份。TLS 证书验证名默认跟随 authority，可通过宿主 TLS 配置的 `ServerName` 指定。 `plan.Dial(ctx)` 在 HTTP/2 握手就绪后返回标准 `grpc.ClientConn`，由调用方关闭。

`NewDiscoveryPool(options)` 收集同一拨号信任策略下的连接。默认最多 16 份连接责任，实际握手上限 5 秒。 `Use(ctx, instance, call)` 将同一实例事实的并发拨号合并，成功后借用实际通道。实例身份包含原主机、端口及最多 128 项共 64 KiB 的元数据。回调返回前应结束创建的全部 RPC 和流。 `Retire(instance)` 摘除现有连接，在途借用继续使用原通道。 `Close(ctx)` 关闭新借用和未完成握手，等待原责任真实退出。

池从实际握手就绪起算 `MaxConnectionAge`，从最后借用结束起算 `IdleTimeout`。默认分别为 5 分钟和 30 秒。到期后自动撤销新借用资格，并在实际借用归还后关闭原连接。

连接尝试失败后，池从实际拨号结束起对该实例退避。默认起始 100 毫秒、上限 5 秒，连续失败倍增，并施加 50% 至 100% 的抖动。冷却期内返回 `ErrDiscoveryBackoff`。成功连接或显式摘除时清除该实例的失败记录。

`NewDiscoveryClient(provider, service, options)` 固定逻辑服务和发现来源。 `Use(ctx, call)` 选取一个健康、启用且权重为正的实例，借用真实通道，再通过提供者的 `SubmitIfCurrent` 复验同一候选。默认最多 128 份实际调用，排队、查询、通道等待和业务共用 5 秒总期限。回调收到原预算与可传给生成客户端的连接，返回前须结束创建的流。提交后如果来源无法确认结局，返回 `ErrDiscoverySubmissionUnknown`，调用方应根据业务幂等合同处理。

`NewObservedDiscoveryClient` 直接使用一个 [`nadisc.Connection`](../nadisc/README.md)。同一发现连接可以同时服务 HTTP 与 gRPC，gRPC 保留原候选的协议元数据并在每次本地 RPC 提交前复验。原观察随调用、流及实际读写持有，关闭 gRPC 客户端只关闭自己的连接池和调用入口。

共享拨号独立持有原观察。实际握手成功后仍须复验原候选，才向池发布通道。观察失效时关闭刚建立的通道。单个等待者取消时，其它等待者可以继续借用仍具资格的同一次拨号。

共享来源读到当前完整集合时，连接池撤销已移除或换代成员的复用资格，确认空集也会撤销原成员。外部通道在发现保护范围之外关闭。已经受理的流持有原通道，直至实际 I/O 退出。

通过注册元数据拨号时，服务端需配置 `Authority` 并发布 `nasa.grpc.authority`。该值用于 HTTP/2 目标身份，明文拨号也需要。TLS 拨号同时检查客户端配置的信任范围。

`DiscoveryClient` 实现 `grpc.ClientConnInterface`，可以直接传给标准生成客户端。一元调用在返回后归还连接。流在收到最终响应或终态时归还，调用取消或期限耗尽时仍等待已经进入的读写退出。

## 绑定与激活

向 `NewServerPlan(cfg, services...)` 提供监听配置与生成代码导出的 `grpc.ServiceDesc`。每个 `Service` 携带该描述和实现其接口的实例。构造时核对服务名、方法路径、实现类型及重复注册，并冻结方法目录。显式设置 `HealthOnly` 可建立仅提供标准健康服务的监听器。

`plan.Bind(ctx)` 占有 TCP 端口，端口 `0` 由操作系统分配。绑定后的 `Snapshot()` 返回实际地址和 `Bound`。`server.Activate(ctx)` 等待监听循环进入接流后才返回成功，同时允许标准健康服务报告 `SERVING`。每个已绑定服务只允许激活一次。默认使用明文 HTTP/2，地址与传输模式由宿主显式选择。

宿主可以使用 `plan.BindWithAdmission(ctx, gate.Admit)` 共享应用准入。实际 RPC 在读取业务消息前同时取得应用和监听器资格。宿主门禁需要同步执行短本地受理动作。应用关闭后，新调用返回 `Unavailable`，已经受理的调用继续使用原期限和排干规则。

```go
cfg := nagrpc.DefaultServerConfig(netip.MustParseAddrPort("127.0.0.1:9090"))
plan, err := nagrpc.NewServerPlan(cfg, nagrpc.Service{
    Descriptor:     &ordersv1.OrderService_ServiceDesc,
    Implementation: orders,
})
if err != nil {
    return err
}
server, err := plan.Bind(ctx)
if err != nil {
    return err
}
if err := server.Activate(ctx); err != nil {
    _ = server.StopAdmission()
    return err
}
```

## TLS 与客户端身份

使用 `PrepareServerTLS(chainPEM, keyPEM, clientCAPEM, policy)` 准备同代服务端证书链和私钥。传入 `nil` 客户端 CA 启用单向 TLS，传入批准的客户端 CA 启用 mTLS。准备阶段核对 PEM、密钥匹配、服务端证书用途和有效期。每份证书集合最多 1 MiB 和 64 张证书，私钥 PEM 最多 64 KiB。`DefaultTLSLifetimePolicy()` 要求全部链证书至少还剩 24 小时，并允许生效时刻领先 5 分钟。绑定前再次检查时间。`CertificateExpiry()` 返回叶及链上中间证书的最早期限。

静态身份设置到 `ServerConfig.TLS`。需要轮换时，用 `NewTLSAcceptorOwner(initial)` 创建发布句柄并设置到 `ServerConfig.TLSOwner`。发布前先准备候选，再调用 `owner.Publish(candidate)`。新 ClientHello 读取一代证书、私钥和客户端信任根，已建立的连接继续使用原握手的身份。发布保持原认证模式，候选未达生效或剩余期门禁时保留当前快照。宿主根据证书期限准备候选并决定何时退出仍使用旧信任的连接。

加密连接最低 TLS 1.2，强制协商 ALPN `h2`，每次新连接完整验证握手。mTLS 连接由服务端使用批准的客户端 CA 验证。业务 Handler 可调用 `PeerPrincipal(ctx)` 读取真实已验证客户端叶证书的 `sha256:<hex>` 指纹，再据此决定业务权限。单向 TLS 和明文联接没有客户端证书身份。

## 服务反射

设置 `ServerConfig.Reflection` 可向标准 gRPC v1 反射客户端开放当前监听器的服务目录。计划根据生成描述核对实际路由的文件、方法和流向。查询包含标准 health、反射协议和实际注册的业务服务，保留所需消息和导入。文件、方法和扩展查找共用这个目录，同文件中没有登记的服务不公开。

默认关闭反射。仅健康服务的监听器不可同时启用反射。描述目录最多 256 个文件，序列化后最多 8 MiB，导入路径最多累计访问 4096 次。同一监听器的反射流、普通调用和其它流使用统一的消息、并发和排干限制。

## 方法准入

`ServerConfig.MethodPolicies` 使用完整生成方法路径（例如 `/orders.v1.OrderService/Reserve`）。业务、health 和已启用反射的实际方法可以配置 `MethodPolicy`。计划冻结策略，尚未装配的路径在绑定前被拒绝。

`RequirePeerIdentity` 在读取业务消息前要求当前连接已经通过 mTLS 客户端证书验证，拒绝返回 `Unauthenticated`。`MaxConcurrentRPCs` 为该方法分配独立的在途上限，零值使用监听器共享上限。单次和流式调用在消息解码前获得额度，在实际解码、Handler 及终态处理结束后归还。

`RequestsPerSecond` 和 `Burst` 同时配置，初始令牌数等于 `Burst`。速率、突发和并发只限制本次绑定的节点。只有通过开放状态、身份和容量门禁的调用才消费令牌，容量或速率不足返回 `ResourceExhausted`。

## 限制与停机

默认收发消息各为 4 MiB。每条连接最多 128 个并发流，所有连接合计最多 1024 个在途 RPC。业务单次调用和三种流式调用共享总容量。容量用尽返回 `ResourceExhausted`，已关闭的新调用返回 `Unavailable`。

`ServerConfig.RPC` 分别设置 `UnaryTimeout` 和 `MaxStreamDuration`，默认 30 秒和 1 小时。执行期限从解码前的准入开始，较短的客户端期限继续生效。过期会结束等待中的消息读写并通知 Handler。Handler 需要及时响应上下文取消以交付终态，原额度会保留到实际处理结束。超过期限的业务回复返回 `DeadlineExceeded`。

`RPC.StreamMessages` 独立限制 RPC 的接收和发送。流式调用默认每个方向最多 100 万条消息与 16 GiB 帧负载。Unary 每个方向最多一条消息，同样应用收发字节上限。累计字节使用 gRPC 帧声明的正文长度，压缩时以线上的压缩负载为准。超限消息在交付业务或写出之前拒绝，原调用返回 `ResourceExhausted`。

`RPC.MaxInflightMessageBytes` 设置本监听器共享的收发在途额度，默认 128 MiB，上限 1 GiB。接收按实际读到的消息体递增计量。收到压缩消息的最后一段时同时预留解压上限，成功解码后按实际解压字节计量。下一次读取或终态归还上一条接收权重。

单次与流式响应先核对未压缩 protobuf 大小，再按编码和压缩权重取得发送额度。流控阻塞期间保留正在发送和上一条消息的权重。新消息被底层接手后归还旧权重，终态再归还剩余额度。容量用尽立即返回 `ResourceExhausted`。`Snapshot().InflightMessageBytes` 显示当前由框架计量的收发权重。

`RPC.StreamIdleTimeout` 默认 5 分钟。完整接收或写出的消息刷新整体空闲时钟，阻塞的读和写各有独立期限。仅客户端流读到 EOF 后，业务可以在绝对期限内继续聚合。之后阻塞的响应写入仍受空闲期限约束。空闲期限到达后解除等待，客户端收到 `DeadlineExceeded`，Handler 可以通过上下文取得空闲原因。

`ServerConfig.Connections` 约束 TCP 接入和连接活动。默认最多同时持有 256 条连接，包括正在握手的连接。TLS、HTTP/2 前言和对端首个 SETTINGS 共用 10 秒握手期限。HTTP/2 建立后，30 秒内没有首个 gRPC 请求的连接关闭。已建立的连接持续空闲 5 分钟后发送 GOAWAY。已受理的 RPC 保持原执行期限。`Snapshot().OpenConnections` 包含尚未关闭的受管连接。

文件描述符等暂时资源不足时，监听保留原端口并按 10 毫秒至 1 秒退避重试。`Snapshot()` 同时提供已接纳连接数、接流失败累计数、连续失败次数和持续时间。原端口成功接流时清除连续失败状态。

`KeepaliveInterval` 和 `KeepaliveTimeout` 默认 30 秒与 10 秒，用于 HTTP/2 PING 和失联判定。`MaxAge` 默认关闭。设置为 1 分钟至 24 小时后，监听器在达到带抖动的年龄时发送 GOAWAY，旧调用最多继续执行 `EvictionGrace`。该宽限默认 15 秒，启用轮转时必须短于监听器整体排干期限。替代连接可在旧连接退出前接续新调用。

`Connections.TCP` 在协议握手前设置实际 TCP socket。默认启用 TCP_NODELAY，TCP 保活空闲 60 秒、探测间隔 10 秒，最多 3 次未应答探测。`EnableNagle` 可恢复 Nagle 算法。操作系统拒绝所需选项时关闭该连接并归还接入额度。

`ServerConfig.HTTP2` 使用静态流控窗口，默认每流 64 KiB、每连接 1 MiB。流窗口支持 1 字节至 1 MiB，连接窗口支持 1 字节至 16 MiB，并至少覆盖最多 16 个有效并发流的窗口总和。连接目标低于协议初始的 65535 字节时，监听在对端消耗初始额度后按配置补充。未压缩请求头列表默认 16 KiB，达到额度时在路由前拒绝。HPACK 动态表默认 4 KiB。

`MaxFrameSize` 限制接收帧大小，范围 16384 至 65535 字节，缺省 16384。`MaxSendBufferSize` 限制每条流待交给 HTTP/2 的正文，范围 1 至 1048576 字节，缺省 65536。对端流控额度耗尽时写入继续受该窗口约束。`MaxPendingAcceptResetStreams` 和 `MaxLocalErrorResetStreams` 分别限制接纳前取消与本端协议错误复位。两项范围均为 1 至 1024，各自缺省 20，超过每连接的对应额度时发送 GOAWAY。

`HTTP2.Control` 限制入站 SETTINGS、PING 和 RST_STREAM。默认单连接每秒 100 帧、突发 200 帧，全部连接合计每秒 10000 帧、突发 20000 帧。明文和 TLS 使用同一规则。超出任一级额度时关闭当前连接，监听器继续接入。

`ManagedMemoryBudgetBytes` 默认 768 MiB，最高 2 GiB。计划按连接、HTTP/2 窗口、发送缓冲、复位记录、流、在途 RPC 和共享消息额度计算配置权重。权重超过预算的 75% 时在绑定前拒绝，余量留给分配器及其它协议状态。`plan.ManagedMemoryBytes()` 返回冻结的配置权重，运行时内存观测由宿主负责。

`server.StopAdmission()` 关闭新 RPC、撤销健康资格并启动排干。监听先发送 GOAWAY 通告，再根据对端 PING 确认或等待期限发布最后接收的流号。已经进入的业务继续运行，健康订阅随健康资格撤销退出。默认排干期限为 20 秒，到期后取消传输并关闭仍在握手的 TCP 连接。`server.Wait(ctx)` 等待监听器、RPC 与处理器实际退出。等待取消后可用新的上下文继续等待同一服务。`Snapshot()` 的在途数包含正在退出的处理器，`Forced` 表示排干期限已触发传输取消。

`plan.RPCMethods()` 返回绑定前冻结的服务、方法和调用形状。`server.RPCSnapshot()` 一次交付这个目录中各方法的在途、已接纳、解码前拒绝和已完成结局。调用预约实际归还时只记录一次结局。框架期限、方向消息预算和连接断开都有固定分类。业务错误只按标准 gRPC 状态计数，记录不会因未知路径或错误描述增加。

宿主可调用 `server.StopAdmissionBy(deadline)` 提交绝对停机截止时间。优雅排干采用监听器自身期限与宿主期限中的较早值。后续调用只能缩短同一次排干的期限。
