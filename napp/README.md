# 应用生命周期、配置来源与受管本地任务

`napp` 让应用在所有必要组件准备完成后统一开放业务，并让执行责任真正结束后再关闭依赖。与 `nabudget`、`napart.Runner` 和 `nasched.Scheduler` 组合，可构建有界排队、可观察结果和可重复等待关闭的本地任务链。

`FileConfigSource` 为应用固定启动时的文件来源和控制字段，后续候选使用同一环境与读取权限。来源合同改变时要求重启，完整候选交给宿主准备和应用资源。`ConfigStore` 原子发布完整期望视图，业务可以固定同一份配置与目标状态，并通过有界订阅观察最新值。`FileConfigReloader` 处理显式触发的候选准备、目标生效状态和真实回收，保留尚未生效目标的最后成功配置。`FileConfigDriver` 可将固定文件来源的轮询、重扫票据、候选处理和真实停止接成自动循环。

`ServiceOptions.Notifications` 把同代通知队列接入服务启动与停机：业务登记前提供有界生产能力，全部应用屏障通过后才由后台任务投递，真实投递及清理结束后才允许依赖关闭。通知渠道由业务提供，渠道失败独立于数据库就绪状态。

`NewSocketServerComponent` 把已装配的 `naws.Server` 移交给应用独占管理。组件默认名为 `ws`，依赖组件声明该名称后，可通过 `SocketServerResource` 借用 `Handle[SocketServer]`。组件预绑定实际端口，后续依赖在 `Start` 中可查询 `Addresses`，例如登记动态分配的端口。所有应用组件启动成功后才接管 TCP、WebSocket 连接和受理 `Send`。停机先撤销推送和接流资格，等待已接管的连接、鉴权、处理和推送结束后才释放依赖。业务回调需要在取消后归还已有工作。

`NewSocketKafkaServerComponent` 通过 `SocketKafkaServerOptions.Source` 选定原应用 Kafka 来源。该来源须设置 `container.consumers: disabled`，将消费所有权委托给长连接；普通 Kafka 组不能同时使用该来源。来源组件先验证实际 broker，协议运行体再核对控制、数据和死信主题，并等待独立消费组就绪。允许开发建主题时，创建权由 `Contract.Management` 明确授予。完整应用开放前，已经准备的长连接端口保持挂起。关闭时同一应用等待连接和原 Kafka 来源真实退出。

应用以 `<组件名>.listener` 观察 Kafka 长连接健康，默认是 `ws.listener`。只有主题复核正常、控制与数据组仍持有完整分配，并在当前分配下有近期轮询时该项才显示 Ready。失去分配或契约证据会显示 Degraded；监督停止更新后，原证据失效。

`NewSocketRedisServerComponent` 将长连接绑定到 `RedisSources` 中选定的原客户端。参与广播的节点使用同一 `Notifier.StreamKey`，各自声明稳定节点及当前代际。先确定 Redis Stream 游标，再等整个应用启动完成后开放监听。`<组件名>.listener` 观察该 Stream 的实际读写健康。应用先关闭长连接和订阅读写，等任务退出后再释放 Redis 来源。

`NewSocketClientsInitializer` 为 Service 准备一组有名称的出站 TCP 客户端，可以独立于入站监听使用。每条连接必须实际完成认证；显式 `TokenSecret` 只能引用传入配置快照绑定的同代 `secret://ID` 材料。依赖初始化器通过 `LookupInitializerResource[ManagedSocketClient]` 按名称借用发送和观察能力。接流前客户端继续处理协议控制帧，业务事件受限暂存。应用开放时复验所有关键连接，成功后同时开启出站发送和事件交付。运行期 `ws-client:<名称>` 反映连接的实际认证状态；可选连接失联时服务降级，关键连接失联时暂停就绪，关键网络任务永久退出时应用停止。关闭进入保护后停止物理连接与重连，并等待已受理的回调和发送返回。

配置入口 `ConfigSnapshot.SocketClientsPlan(ctx)` 读取下面的 `ws_clients`。调用计划的 `Initializer` 将它接入 Service，并用 `SocketClientsRegistration.EventHandlers` 指定启用连接的处理器。

```yaml
ws_clients:
  upstream:
    enabled: true
    address: 127.0.0.1:19091
    endpoint: /ws
    token: secret://upstream_token
    device_id: worker
    version: "1.0"
    connect_timeout_ms: 5000
    auto_reconnect: true
    reconnect_min_ms: 200
    reconnect_max_ms: 5000
    queue_capacity: 256
    max_frame_bytes: 65536
    critical: false
```

`enabled`、`auto_reconnect` 和 `critical` 缺省均为 `false`。禁用连接不会拨号或读取凭据。计划最多 64 项，发送队列最多 4096 条，单帧最多 16 MiB，启用连接的队列条数乘以最大帧字节之和不超过 256 MiB。连接在重连时继续使用启动快照材料。使用通用文件热加载时，可在 `ConfigReloadOptions.Frozen` 以 `ConfigFreezeValue` 冻结 `ws_clients`。

`SocketClientsPlan.SecretIDs` 给出启用连接引用的凭据身份，宿主仍须在 `ConfigSecretOptions` 中显式授予身份和读取来源。用 `NewFileConfigRequestReloaderWithSocketClients` 将启动计划交给受管文件请求时，候选修改整个 `ws_clients` 段、移除活动出站凭据或改变实际凭据内容均返回 `ErrConfigReloadRestartRequired`。拒绝发生在接受来源观察和发布新请求之前。其他配置和材料仍可在原有权限内换代。

有限 Batch 可将同一个配置计划通过 `BatchResource` 装入 `NewBatch`，也可用 `NewSocketClientsBatchResource` 直接声明。业务正文用 `Lookup[ManagedSocketClient]` 按资源 owner 和客户端名称取得发送与观察能力。所有启用连接在正文前完成认证，Batch 不登记常驻事件回调或 Service 就绪项。关闭时先中断物理连接和重连，再确认原任务及已经受理的发送完成。

`ConfigSnapshot.KafkaSourcePlan` 从同一份配置读取单来源 `kafka` 或命名来源表 `kafkas`。每个来源声明 `bootstrap_servers`、允许的 `topics` 和可选 `producer`，可通过 `producer.lanes` 覆盖独立通道的容量、超时或压缩。`kafka.enabled: false` 可单独关闭；多来源以映射键作为权威名称。计划在装配前核对全部声明，`Open(ctx)` 创建可统一关闭的 Kafka 来源目录。

`security.protocol` 支持 `PLAINTEXT`、`SSL`、`SASL_SSL` 和 `SASL_PLAINTEXT`。SASL 来源指定 `sasl_mechanism` 和 `sasl_username`，PLAIN 和 SCRAM 使用 `sasl_password`。TLS 来源可用 `ssl_ca_location` 指定私有 CA。mTLS 成对声明 `ssl_certificate_location` 和 `ssl_key_location`。客户端 PEM 私钥支持未加密 PKCS#8、RSA PKCS#1 和 EC SEC1。使用支持的加密 PKCS#8 私钥时还须配置 `ssl_key_password`。材料在计划准备时从本地路径读取并冻结，`Open(ctx)` 使用原计划的安全身份。

选择 `sasl_mechanism: GSSAPI` 时，`sasl_username` 是不带 realm 后缀的 Kerberos principal。设置 `sasl_kerberos_realm`、`sasl_kerberos_service_name`、`sasl_kerberos_config`，并在 `sasl_kerberos_keytab` 和 `sasl_password` 中选择一项作为凭据。broker 服务票据使用实际连接的主机名，通告地址必须匹配对应 principal。错误的字段组合拒绝来源声明，无法读取或解析所需文件时拒绝交付来源计划。

`NewKafkaSourcesComponent` 让应用拥有 Kafka 来源的完整生命周期。准备阶段只读核对 broker 和所需主题，再登记 `KafkaSourcesResource`。依赖组件通过 `Handle[KafkaSources]` 借用资源，在共享准入开放后取得业务来源。管理视图默认只读，可通过 `AllowAdminWrite` 明确开启。关闭时目录先停止新操作，等待已经接管的 Kafka 确认和连接退出。

`KafkaSourcesOptions.Groups` 将普通消费组及各自的分配要求交给同一个 Kafka 组件。应用启动时要在同一轮检查中看到全部组满足实际要求。依赖组件通过 `KafkaConsumersResource` 获取 `Handle[KafkaConsumers]`，在业务准入开放后借用原组。消费组与来源由原组件统一停机。

已装配应用遥测时，受管 Kafka 消费组默认使用同一应用的记录器。组级 `ConsumerConfig.SpanRecorder` 优先。正在执行的单条和批回调完成后，应用再关闭导出器并发送已接纳的尾批。

由 Kafka 组件返回的 `KafkaConsumer` 可通过类型断言取得 `KafkaBatchConsumer`。原文批通过 `NextBatch` 和 `AcknowledgeBatch` 交付和确认，配置批路由的组通过 `DispatchBatch` 回调。继续使用 `Commit` 提交同一原组的安全前缀。

同一借用视图也提供 `KafkaControlledConsumer`。每次 `ControlPartitions` 都经过应用准入，再由原组执行并返回逐分区报告。即使业务仍持有此前借用的视图，应用关闭准入后也拒绝新控制。

在 `KafkaConsumerBinding.Config.Broadcast` 中声明稳定广播身份时，组件在准备前冻结实际组名。省略实例身份时，优先使用该 Kafka 来源的 `behavior.broadcast_instance_id`，然后读取环境或进程身份。就绪、重复检查和 `KafkaConsumers.Consumer` 都使用来源配置与组声明解析出的实际组名。

在 Kafka 来源配置中设置 `group_id` 可为未声明 `Group` 或 `Broadcast` 的受管组提供默认组名。组件在准备前使用该实际组名检查重复并绑定就绪条件。

每个启用的 Kafka 来源持续更新 `kafka.<来源名>` 就绪项。`Application.IsReady`、`Application.Snapshot().Ready` 和 `Application.Admit` 都核对此证据。受管消费组重新分配时，原要求全部恢复后才重新接流。消费组意外退出会触发原应用停机。只生产的来源通过独立只读连接按期查验集群元数据，也可在 `container.readiness.producer_probe_topic` 指定一个已声明主题。`container.monitor_interval_ms` 默认 500，范围 100 至 10000 毫秒，超过三个周期没有新证据时应用撤销就绪。停机取消在途探测并等待任务退出。

## 应用诊断快照

`Application.DiagnosticSnapshot(limit)`、`ServiceRunner.DiagnosticSnapshot(limit)` 和 `Batch.DiagnosticSnapshot(limit)` 在本地读取同一应用的生命周期、就绪和现有遥测状态。通过 `NewDiagnosticComponent` 接入宿主正在使用的配置发布槽、Mapper 生效策略及按来源分组的 Redis 分区执行域。采样保留同代的期望配置版本和各目标最后成功应用的版本。

每个领域和 Redis 子层的明细上限为 1 至 256，截断时仍保留整体就绪和生命周期状态。各领域分别带采样时刻。动态名称只按逻辑标识展示，聚合入口不包含配置正文、凭据、SQL、参数或原错误链，也不发起健康探测或外部请求。

## 命名 Schema Registry

`NewSchemaRegistriesInitializer` 为 Service 或有限 Batch 准备最多 64 个独立的 Confluent Registry。每个名称关联自己的基址、认证、预算和缓存。准备阶段核对配置与 TLS 材料，HTTP 请求由业务操作发起。使用 `nafka.DefaultConfluentRegistryOptions` 得到默认预算，并对确实需要注册的名称显式启用 `AutoRegister`。

Service 通过 `Application.SchemaRegistry(name)` 按确切名称取得查询与控制接口。依赖初始化器可声明 `SchemaRegistriesInitializer` 并通过 `LookupInitializerResource[nafka.SchemaRegistryClient]` 取得同代句柄，由运行期在业务准入开放后使用。停机时所有名称停止接单，应用继续等待已接受的 HTTP 请求和方法退出，包括调用人已取消等待的请求。注册未得到远端确认时，结果可能未知。[Schema Registry 客户端](../nafka/README.md)

`ConfigSnapshot.SchemaRegistriesPlan(ctx)` 从 `schema_registries` 读取同代声明。缺少 `enabled` 时保持禁用。启用项通过 `bearer` 或 `username` 加 `password` 选择认证，两个方案互斥，凭据使用 `secret://ID`。HTTPS 可通过 `tls.ca` 和 `tls.identity` 分别引用私有根证书以及 PEM 客户端证书链与 PKCS#8 私钥。

```yaml
schema_registries:
  events:
    enabled: true
    endpoint: https://registry.example.org/api
    bearer: secret://events/registry_token
    request_timeout_ms: 3000
    max_response_bytes: 1048576
    cache_capacity: 256
    max_pending_lookups: 4096
    auto_register: false
```

先根据计划的 `SecretIDs` 为启用项授权并绑定同代材料，再从绑定后的配置取得计划，以计划的 `Initializer` 接入应用。实际准备使用原代次凭据创建连接池。禁用项不读取材料。缓存容量可设置到 65536，实际 HTTP 并发同时受缓存容量和 Go HTTP 客户端的 4096 上限约束。

用 `NewFileConfigRequestReloaderWithStartupResources` 将启动 Registry 计划绑定到受管请求换代，可同时传入启动出站连接计划。候选更改 `schema_registries` 整段、移除正在使用的材料声明或解析出不同材料时要求重启。请求发布和来源观察在整组证据通过后才更新。

`Application.SchemaRegistryMetrics()` 提供该应用的聚合指标读者，可传给 `nametrics-http`。全部启用名称共用一个指标源，导出累计查读、控制结局和缓存占用及容量。标签使用固定结局域。抓取只读客户端的本地计数，应用停止后已取得的读者也会拒绝新采集。

## 多注册中心统一发现

在同一份配置的 `discovery.connections` 中按名称放入 `static`、`dns`、`nacos`、`consul` 或 `kubernetes`。每个连接只选一个同名后端段。调用 `snapshot.DiscoveryRuntimePlan(ctx)` 取得计划，再用 `plan.Component()` 将其交给 Application。必需连接在资源准备阶段确认已声明服务的真实读取权。可选连接在首次业务观察时读取。Kubernetes 可使用明确的 `kubeconfig` 及上下文，或使用 `in_cluster` 的固定 ServiceAccount 投影。

`DiscoveryRuntime.Connection(qualifier)` 取得同代来源，供 HTTP、gRPC 或普通观察共用。省略名字时使用显式的 `default_connection`，未声明时只选择 `primary`。每次 `plan.Component()` 产生一个独占组件和运行句柄。第二个应用装配同一个组件会收到 `ErrDiscoveryRuntimeOwned`。多个应用可分别调用 `plan.Component()`。

在 `discovery.registrations` 声明的 Consul HTTP 注册可由统一发现自动装配。应用须启用 `listener_ref` 指定的实际 HTTP 监听，省略引用时使用 `web`。Consul 的 `agent_addr` 用于写入，`api_addr` 用于一致性回查。HTTP 检查还需启用 `eligibility_probe`，并把原授权组件的 `DiscoveryEligibilityOwner` 指向本地资格目录，缺省为 `discovery`。TTL 检查从应用内部复验资格并定期续报。

统一发现中的 Nacos 注册通过同一配置的显式文件计划装配。HTTP 使用 `DiscoveryEligibilityPlan.NacosHTTPRegistration`，内置 gRPC 使用 `DiscoveryEligibilityPlan.NacosGRPCRegistration` 与 `ServiceOptions.NacosGRPCRegistration`。同一份发现声明中的发布者共用一个资格目录。缺少对应发布者、监听或匹配资格时拒绝装配。

所有 `startup_required` 目标必须同时具有有效的远端健康证据，应用才开放业务并完成启动。等待期间，受管监听可响应框架资格探针和健康探针，`/readyz` 返回 503，业务准入保持关闭。启动成功后，`readiness_critical` 决定各目标失效是否撤销应用就绪。停机先停止续报并注销原实例，再释放自动装配的 Consul 注册使用的发现传输池。Consul agent 完成注销后，其目录按 Consul 自身的同步机制更新。

`discovery.limits` 可设置 `max_connections`、`max_registrations`、`max_service_watches_per_connection`、`max_parallel_operations`、`max_watch_streams`、`max_transport_tasks`、`max_instances_per_service`、`max_total_instances` 和 `max_snapshot_bytes`。查询、传输和监听容量由全部连接共享，旧快照被宿主保留时继续计入实例和字节容量。停止时一次撤回全部连接的新访问资格，再等待实际任务结束。

## 命名 REST 客户端

`NewRESTClientsInitializer` 为 Service 或有限 Batch 创建一组独立的 HTTP 客户端。用 `DefaultRESTClientOptions` 初始化默认 10 秒调用预算和 2 秒连接预算，传入可选的 `Discovery` 使用服务发现。选定发现的客户端同样支持普通 HTTP(S) URL。应用只关闭自己创建的连接池。

Service 用 `Application.RESTClient(name)` 精确选择原客户端。依赖初始化器声明 `RESTClientsInitializer`，再用 `LookupInitializerResource[RESTClientBinding]` 取得绑定并在应用开放后调用。业务句柄可直接交给 `httpclient` 的类型化方法，每次调用都会复验原应用的准入。停机等待已经接纳的网络、正文和业务回调真实退出，然后才允许关闭应用依赖。[HTTP 客户端](../nabase/httpclient/README.md)

调用上下文带有有效上游链路时，普通和发现请求均以本次客户端子跨度传播。装配了应用遥测时，命名客户端使用同一应用的记录器，并持有借用直到正文、回调和出站跨度完成。停机等待这些已经接纳的跨度完成后再关闭记录器。

`ConfigSnapshot.RESTClientsPlan(ctx)` 从固定快照读取以下命名配置。省略 `enabled` 表示禁用，省略 `provider` 表示 `external`。用 `static` 选择显式实例集合，`dns` 每个服务配置一个查询主机和连接端口。TLS 协议及普通 URL 规则继承 HTTP 调用合同。配置创建计划时不查询地址，`lb://` 调用取得当前原证据后才实际发送。

```yaml
rest_clients:
  catalog:
    enabled: true
    provider: dns
    timeout_ms: 10000
    connect_timeout_ms: 2000
    max_services: 1024
    services:
      products:
        - {host: products.example.org, port: 8080}
```

通过计划的 `Initializer` 接入应用。DNS 模式可在 `RESTClientsRegistration` 提供明确的解析器，缺省使用系统解析来源。每个配置最多 64 个名称，每个本地提供者最多 256 个服务，静态每个服务最多 128 个端点。总期限和连接期限的范围为 1 至 300000 毫秒。停止后保留已受理的 HTTP，确认这些调用退出后才关闭其自有发现。[发现来源](../nadisc/README.md)

`provider: custom` 用 `provider_ref` 选择应用已经登记的发现源。宿主在 `RESTClientsRegistration.CustomProviders` 明确给出对应组件和资源名称，来源使用 `Provide[nadisc.Provider]` 登记。REST 借用这份发现能力，沿用原完整查询和变更等待，并在所有借用归还后让原组件释放来源。

某个启用名称可声明 `global_default: true`，进程通过 `DefaultRESTClient()` 使用这个明确选择。唯一属主在应用准备阶段取得位置，业务开放后才处理请求。停机归还该进程入口并独立排干旧请求，后继应用可以取得入口，仍持有的旧句柄继续服从旧应用门禁。

使用 `NewFileConfigRequestReloaderWithStartupResources` 时，将原计划传入 `FileConfigRequestStartupResources.RESTClients`。后续候选改变整个 `rest_clients` 段、provider 引用、客户端额度或默认归属时要求重启，整帧保留原请求版本和来源观察。

## 命名 HTTPS 客户端

`http_clients` 让每次请求在一个配置视图内选定目的地址、客户端证书、信任根和正文预算。可在同一名称下重载地址和材料，已经接纳的请求继续使用原代直到响应读取和连接责任实际退出。

```yaml
http_clients:
  inventory:
    enabled: true
    base_url: https://inventory.example.org/api/
    certificate: secret://inventory-cert
    private_key: secret://inventory-key
    trust: secret://inventory-ca
    request_timeout_ms: 3000
    max_body_bytes: 1048576
```

每份配置最多 64 个名称，省略 `enabled` 时保持禁用。证书与私钥必须成对声明，省略 `trust` 使用系统根。默认总期限为 10 秒，上限 300 秒。请求和响应各默认 16 MiB，可以显式配置为 1 字节至 64 MiB。用 `ConfigSnapshot.HTTPClientSecretIDs(ctx)` 得到启用配置引用的材料身份，由宿主通过 `ConfigSecretOptions` 授予确切来源。可预先授权计划内轮换所需的材料身份，文件候选不能扩大授权。

从 `FileConfigRequestReloader` 或 `ConfigRequestStore` 取得 `HTTPClientsInitializer()`，交给 Service 或 Batch 初始化计划。宿主持有发布槽并负责在应用请求排干后关闭它。可通过 `Application.HTTPClient("inventory")` 取得命名句柄，或者在声明 `HTTPClientsInitializer` 依赖的初始化阶段调用 `LookupHTTPClient(scope, "inventory")`，在应用接流后使用。调用 `Request(ctx, ManagedHTTPRequest{Method: http.MethodGet, Path: "items"})` 发起请求。相对路径按基址解析，绝对路径也必须使用同一 HTTPS 主机和端口。返回完整状态、头部、正文和本次固定的配置视图，非 2xx 状态由业务判断。客户端不跟随重定向，传输取消不能作为上游未执行的证据。

启用的名称在应用启动时固定。文件候选变更名称集合时拒绝整帧；同一名称下新地址、限额和 TLS 材料都准备成功后才一起发布。停止应用撤销其名称的业务准入并等待已接纳的请求。连接池的两代容量随受管发布槽管理，旧代没有真实退出时拒绝继续换代。[出站 TLS 材料](../nasecret-http/README.md)

请求携带有效父链路时，实际 HTTPS 调用传播同一个客户端子跨度，并在装配遥测时使用原应用记录器。配置换代期间，已接纳的请求保留各自的 TLS 材料和配置视图，应用在对应跨度完成后才关闭记录器。

## 命名对象存储

`object_stores` 把原 S3 连接、bucket、访问凭据、对象容量与就绪证据绑定到应用启动时启用的名称。

```yaml
object_stores:
  reports:
    enabled: true
    provider: s3
    endpoint: https://storage.example.org/api
    bucket: reports-private
    region: us-east-1
    access_key: secret://reports/access
    secret_key: secret://reports/key
    health_probe: head_bucket
    critical: true
```

用 `ConfigSnapshot.ObjectStoresPlan(ctx)` 获得声明。宿主用计划的 `SecretIDs` 授权确切材料来源，再从绑定同代材料的快照创建实际计划。可用 `session_token` 引用一份可选会话凭据。每份配置最多 64 个名称，省略 `enabled` 时禁用。校验摘要默认开启，请求期限默认 10 秒且最多 300 秒，单对象容量默认 16 MiB 且最多 256 MiB。

`head_bucket` 在接流前验证真实 bucket，Service 每 15 秒独立刷新一次，单次探测最多 5 秒。关键来源故障撤销应用就绪。`on_request` 供非关键来源使用，首次实际对象操作前健康状态为降级。通过计划的 `Initializer()` 配置 Service，有限 Batch 用 `BatchInitializer()` 做声明要求的首次检查。

`Application.ObjectStore(name)` 或依赖初始化器的 `LookupObjectStore(scope, name)` 只开放对象业务方法。应用停机后旧句柄拒绝新请求，已经接纳的对象操作继续使用原池。将实际计划填入 `FileConfigRequestStartupResources.ObjectStores` 时，配置段或已用材料变化需要重启，受管重载保留原发布代次。[S3 对象接口](../naobject/README.md)

`Application.ObjectStoreMetrics()` 返回当前应用全部启用对象池的一个指标源，可显式连接 [指标 HTTP 入口](../nametrics-http/README.md)。指标标签使用对象动作、固定结局和传输方向。采集不发送存储请求，应用停止后旧读者会拒绝新抓取。

## 命名 Redis 分组缓存

```yaml
grouped_caches:
  reports:
    enabled: true
    redis_ref: reporting
    backstop_ttl_secs: 86400
    clear_refs:
      "{reports}:summary": ["{reports}:details"]
```

`ConfigSnapshot.GroupedCachesPlan(ctx)` 解析启动配置，再将 `Initializer()` 交给 Service 或 Batch。默认借用 `redis` 组件的 `default` 来源。可用 `InitializerWithRedisSource` 选择其它 Redis 来源组件。正 TTL 在发布缓存前通过原 Redis 执行实际字段过期探测，零 TTL 不执行此探测。每组及字段的业务编码由调用者约定。

`Application.GroupedCache(name)` 和 `LookupGroupedCache(scope, name)` 返回绑定原应用的缓存句柄。`GetOrLoad` 优先查 Redis Hash，未命中时执行同步回源。字段失效仅删除单个字段，组失效同时删除当前组与直接关联组。Cluster 配置的同次失效目标必须位于同一 hash slot。应用停止后拒绝新缓存请求，已接纳的加载和 Redis 命令实际完成后才释放原来源。原配置段可用 `FileConfigRequestStartupResources.GroupedCaches` 固定，变更需要重启。[字段期限与并发语义](../cacheable/GROUPED_CACHE.md)

`GetOrLoadGroupedCacheJSON` 提供类型化读取与回填。与业务 JSON 类型不匹配的缓存值触发同一套单飞和回源，合法的空列表或可空值照常命中。同一 Redis 字段的使用者须约定兼容的业务类型和 JSON 表达。

## 应用受管 Hystrix

```yaml
hystrix:
  enabled: true
  max_commands: 64
  context_path: /api
  isolation:
    "/reports/":
      max_concurrent: 8
      timeout_ms: 1500
  commands:
    export:
      group: reports
      max_concurrent: 2
      timeout_ms: 800
      tps_weight: 1
```

`ConfigSnapshot.HystrixPlan(ctx)` 冻结命令、路由与进程级目录容量。使用 `Initializer()` 装配 Service，用 `BatchInitializer()` 装配有限 Batch。Service 在接流前复验原命令代次，运行期持续观察其关键就绪。停机先关闭应用准入，再等待命令正文及周期观察都真实退出。将计划填入 `FileConfigRequestStartupResources.Hystrix` 后，配置变化需要重启。

通过 `Application.HystrixCommand(name)` 得到可执行命令，用 `Run` 或 `Handler` 包装原业务。用 `Application.HystrixDispatch(next)` 按路由模板应用隔离。声明 `HystrixInitializer` 依赖的初始化器可以预先调用 `LookupHystrixCommand` 或 `LookupHystrixDispatch` 绑定同代能力，业务须等应用接流。命令和路由规则的额度共享同一个进程级目录。[Hystrix 执行边界](../hystrix/README.md)

宿主可用 `HystrixPlan.WithFallback(handler)` 从当前计划创建带终态响应回调的新计划。它只为 HTTP 并发拒绝或等待超时生成响应，并随实际运行代次一起退役。

`HystrixPlan.WithCommandSlots(slots...)` 在启动时装配宿主明确选定的代码命令。代码槽和配置命令共享目录容量，身份冲突时应用保持关闭。宿主可在应用开放后用 `slot.Get()` 取得本代实例。

## Mapper 默认 Redis L2

在 `mapper_cache` 中启用默认二级缓存，可让 MySQL、PostgreSQL 和 SQLite 的缓存查询共享原应用管理的命名 Redis 来源。MySQL 和 PostgreSQL 的事务提交后缓存失效也可以使用该默认缓存。

```yaml
mapper_cache:
  enabled: true
  redis_ref: default
```

从启动 `ConfigSnapshot` 调用 `MapperCachePlan(ctx)`，将计划的 `Initializer()` 交给 `NewServiceWithInitializers` 或 `NewBatchWithInitializers`。启用时需同时装配 `RedisSources`。省略 `redis_ref` 使用 `default`，缺少该名称时查找兼容别名 `primary`。Redis 来源组件名省略时使用 `redis`，其它名称通过 `InitializerWithRedisSource` 指定。省略配置或 `enabled` 为 `false` 时不会安装默认 L2。

在依赖 `napp.MapperCacheInitializer` 的下游初始化器中构造缓存查询和失效命令。将它们的 `Cache` 留空即可固定当前默认 L2，显式传入 `Cache` 时优先采用业务绑定。请将构造错误返回给应用，缺少默认 L2 时应用会在接流或 Batch 工作前停止。进程同时只能安装一个默认 L2，启动时验证真实 Redis Hash 字段到期且不影响整键。默认 L2 的调用与互斥字段容量各为 4096，键与值使用 Mapper 的字节上限。

将同一计划放入 `FileConfigRequestStartupResources.MapperCache`，使文件候选变更 `mapper_cache` 段时要求重启。关闭时撤下当前默认入口，旧查询及失效句柄拒绝新调用。原已接纳的同步 Redis、查询回源、回填和事务失效结束后，应用才释放缓存所借用的 Redis 来源。换代后需用新默认 L2 重新构造业务句柄。

## 命名 Redis Snowflake

`redis.snowflake` 从独立管理动作已经初始化的 Redis 账本领取永久 workerId，并在当前应用内生成本地 ID。

```yaml
redis:
  snowflake:
    orders:
      enabled: true
      redis_ref: primary
      config:
        key: ORDERS-WORKERS
        base_time: 1704038400000
        worker_id_bits: 6
        seq_bits: 6
      namespace:
        incarnation: orders-ledger
        first_worker_id: 1
        last_worker_id: 63
```

从启动快照调用 `RedisSnowflakesPlan(ctx)`，将 `Initializer()` 与原 `RedisSources` 一起装配到 Service 或 Batch。`redis_ref` 默认为 `primary`，`default` 是默认来源别名。`config` 未声明的字段采用 `nadis.DefaultSnowflakeConfig()`。实际 Redis 来源由 `redis_ref` 选择。启用项必须明确填入管理方已确认的 `namespace`。账本按 `config.key` 派生，需具备外部证明的未用编号范围和不会回退的 Redis 持久记录。

来源使用启用 `ContextTimeoutEnabled`、配置 `MaxRetries: -1` 且连接及读写预算均为正数的 go-redis 单节点客户端。每次启动领取最多等待五秒，并继承原应用启动期限。账本缺失、身份不符、耗尽或领取结果不明均阻止应用启动。应用启动不创建账本；先前已取得或结果不明的编号不得归还。Redis 源的变化不能重新授权同一编号范围。

应用开放后使用 `Application.RedisSnowflake("orders")`，或在声明 `RedisSnowflakesInitializer` 依赖的下游阶段用 `LookupRedisSnowflake(scope, "orders")` 固定句柄。`Generate(ctx)` 或 `GenerateN(ctx, count)` 只在本地发号，停机后旧句柄拒绝新调用；`WorkerID()` 仍可读取该实例的历史编号。把相同计划传给 `FileConfigRequestStartupResources.RedisSnowflakes`，运行期间改变该段需要重启。

## 命名 Redis 选主

```yaml
redis_leaders:
  scheduler:
    enabled: true
    redis_ref: primary
    key: scheduler-owner
    period_ms: 1000
```

`ConfigSnapshot.RedisLeadersPlan(ctx)` 冻结命名竞选与原 Redis 来源，`Initializer()` 将启用项装配到 Service。默认来源为 `default`，周期默认为一秒。相同来源和业务 key 的节点在同一个租约上竞选。竞选任务存活提供非关键就绪证据，尚未获得租约的节点仍可正常服务。

`Application.RedisLeader(name)` 或 `LookupRedisLeader(scope, name)` 交付原任期的业务句柄。`Run(ctx, work)` 仅在应用开放且原任期有效时进入回调。停机或失权取消当前任期，真实工作退出后才允许关闭来源。业务仍须使用稳定幂等身份或由外部系统确认 fencing。将计划填入 `FileConfigRequestStartupResources.RedisLeaders` 后，配置变更需要重启。[选主与租约](../nadis/README.md#生命周期与观测)

## 命名 Redis 消息订阅

```yaml
redis_subscriptions:
  reports:
    enabled: true
    redis_ref: primary
    channels: [report.ready, report.failed]
    max_payload_bytes: 1048576
    critical: true
```

`ConfigSnapshot.RedisSubscriptionsPlan(ctx)` 冻结启动计划。`Initializer(handlers)` 接收按名称提供的回调，每个启用项须有一个处理器。Service 在全部频道实际确认后才开放。回调顺序处理同一订阅的消息，收到取消后应结束实际工作。普通断线时撤销当前连接的证据，退避后在同一来源重新确认。Redis Pub/Sub 不补回断线期间的消息。

订阅临时断线时依赖状态为降级，Service 保持接流，完整重订阅后恢复原状态。处理器失败或收到超限正文时结束该订阅，关键任务随后关闭应用准入。应用停机等待实际消息工作和物理连接退出，再释放来源。将启动计划填入 `FileConfigRequestStartupResources.RedisSubscriptions` 后，配置变化需要重启。

## 命名普通 Redis Stream

```yaml
redis_streams:
  reports:
    enabled: true
    redis_ref: primary
    stream: reports-events
    config:
      mode:
        group:
          group: reports-workers
          consumer: reports-01
          start: history
      batch_size: 100
      block_ms: 500
      handler_timeout_ms: 30000
      ack_policy: on_success
    critical: true
```

`ConfigSnapshot.RedisStreamsPlan(ctx)` 读取固定计划。将业务处理器按计划名和物理事件字段名传入 `Initializer(handlers)`，每个启用计划需要一至 256 个处理器。省略来源时使用 `default`，缺少该名称时使用 `primary`。普通消费只运行在 Service。失去一个关键任务会撤销应用准入，可选任务只贡献降级。 `Application.RedisStream(name)` 提供原任务的只读活动观察。

`config.mode` 可设为 `broadcast`，起点选择 `now`、`beginning` 或 `after` 加具体条目 ID。 `group` 模式使用组名称及消费者身份，`start` 只控制首次建组。组中失败的 `on_success` 条目保留在 PEL，原任务只继续领取新消息。原消费者在 Service 共同开放后才能读；停机取消实际回调并等待它真实结束。普通 Stream 与 Proxy 必须使用不同的消费组域。将启动计划填入 `FileConfigRequestStartupResources.RedisStreams` 后，配置变化需要重启。[普通 Stream 事件与确认](../nadis/README.md#普通-redis-stream-事件)

## 命名 Redis Proxy

```yaml
redis_proxies:
  jobs:
    enabled: true
    redis_ref: primary
    stream: service-jobs
    group: service-workers
    start_offset: history
    config:
      consumers: 2
      max_redeliver: 5
      poison: dlq
      handler_timeout_ms: 10000
      reclaim_min_idle_ms: 30000
    critical: true
```

`ConfigSnapshot.RedisProxiesPlan(ctx)` 冻结启动声明。 `Initializer(handlers)` 为每个启用计划绑定一至 256 个 `nadis.ProxyRoute` 处理器，只用于 Service。组在准备期创建，消费者和回收任务等待应用共同开闸。 `start_offset` 允许 `new` 和 `history`，仅决定首次建组时的位置。普通 Stream 与 Proxy 必须使用独立的消费组域。

`Application.RedisProxy(name)` 返回本代发布及只读观察句柄。已声明依赖的初始化器可通过 `LookupRedisProxy` 预先绑定。应用开放后 `Publish` 发送到原共享流。关键任务失效会撤销应用准入，可选任务失效贡献降级。停机停止接纳新发布和领取，实际处理、写入与清理完成后才释放原 Redis 来源。将计划填入 `FileConfigRequestStartupResources.RedisProxies` 后，配置变化需要重启。[Proxy 信封、回收与退出](../nadis/README.md#redis-proxy-发布)

## 命名 Redis 自动微批

```yaml
redis_pipelines:
  counters:
    enabled: true
    redis_ref: primary
    window_ms: 1
    max_batch: 1000
    queue_capacity: 4096
    max_command_bytes: 4096
    max_batch_bytes: 1048576
    critical: true
```

`ConfigSnapshot.RedisPipelinesPlan(ctx)` 冻结命名微批配置。Service 使用 `Initializer()` 与 `NewRedisSourcesComponent`，Batch 使用 `BatchInitializer()` 与 `NewRedisSourcesBatchResource`。来源默认查找 `default`，缺少该名称时使用 `primary`。窗口默认 1 毫秒，允许零至 60000 毫秒。单批条数默认 1000，队列条数默认 4096，最大均为 65536。启用项须显式声明单命令参数上限和批参数软上限，分别最多 16 MiB 和 64 MiB。各启用队列的条数与单命令参数上限乘积之和最多 256 MiB，额度仅统计命令参数。

通过 `Application.RedisPipeline(name)` 获取开放后的业务句柄。声明初始化器依赖后可用 `LookupRedisPipeline(scope, name)` 提前绑定句柄。 `Execute` 等待单条回执，`Enqueue` 成功表示原队列已接纳，`Barrier` 等待前序批次完成处理并返回本次 PING 回执。命令可能已执行时以结果未知报告。队列已满时调用方可取消等待。Service 的关键任务失效会撤销接流，非关键任务贡献降级。停机关闭新准入，保留 Redis 来源直到真实批次退出。将计划填入 `FileConfigRequestStartupResources.RedisPipelines` 后，配置变化需要重启。

## 单副本客户端令牌桶

`NewLocalRateLimit` 按实际客户端 IP 限制单个 HTTP 副本的突发与持续速率。通过 `Middleware` 在读取业务正文前消费令牌。通常直接使用连接来源，仅 `TrustedProxies` 允许的对端可以提交转发链。可信对端提交非法链时返回 400，令牌不足返回 429 和以秒为单位的 `Retry-After`。

默认记录至多 100,000 个客户端，每隔至少 60 秒按请求触发清扫，只清除已经回满的桶。表满时对尚未登记的客户端继续放行，本层保留已登记地址的约束。`Snapshot` 只报告表大小和容量放行次数。各副本独立持有令牌，可与后续共享 Redis 配额组合，外层拒绝时不会计入共享配额。

## 单副本 HTTP 并发保护

`NewHTTPLoadShed` 为可共享的 HTTP 路由冻结正的处理并发额度。`Middleware` 在进入下游前立即争取额度。满额时返回 503 及配置的 `Retry-After`，不等待或读取请求正文。额度随 Go HTTP 处理函数实际返回而释放，包括同步响应写入和取消后的清理。连接升级后交给独立 owner 的工作由该 owner 管理。`Snapshot` 提供当前在途与累计过载拒绝数。

## HTTP 请求总期限

`NewHTTPRequestBudget` 为挂载的 HTTP 处理链限制同一个总时长，并继承上游更早的期限。处理函数可以用 `HTTPRequestBudgetFromContext` 取得原绝对期限供下游和重试使用。请求处理和响应体共同消耗这段时间。最终响应头提交前到期时返回 504 和 `Retry-After: 1`。已提交的响应保留原状态，过期正文停止交付。

在支持 `http.ResponseController` 截止点的宿主中，同一预算也限制请求读取和响应传输。提前返回 504 时，HTTP/1 连接停止复用。已发送响应头的 HTTP/1 流会拒绝新的正文写入，连接在处理函数退出时收口。正常结束时保留已声明的 trailer。应将单副本并发保护等生命周期门禁包在总期限外侧，使超时后的实际处理和清理仍持有原额度。需转交连接所有权的路由单独挂载和管理。

## 浏览器跨域访问

通过 `NewHTTPCORS` 冻结 `HTTPCORSOptions` 后，将 `Middleware` 挂载在认证及业务之前。`AllowedOrigins` 精确比较原始来源，`AllowedMethods` 和 `AllowedHeaders` 使用逗号分隔的 HTTP 标识。通配来源 `*` 与 `AllowCredentials` 不能同时启用。需要凭据时应明确列出允许的来源。

带预检方法头的 `OPTIONS` 返回空 204。只有来源、方法及全部请求头都获准时才附加允许头，预检缓存按照 `MaxAgeSeconds` 设置，并按来源、方法和头名单区分。实际请求仍由业务链认证及授权，带来源的响应按 `Origin` 区分缓存，只有策略获准的来源和方法会获得本层浏览器许可头。

## API 响应安全缺省头

`APISecurityHeaders` 为普通 API 补齐 `X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY` 及 `Referrer-Policy: no-referrer`。处理链显式提供的同名字段优先，HTTP 状态、正文与已声明的 trailer 保持原语义。业务需要不同的页面安全策略时，应按对应路由声明。将其挂载在请求总期限外侧可以覆盖该层返回的 504。

## HTTP 请求关联标识

`HTTPRequestID` 接受单个 1 至 128 字节的 `X-Request-Id`。允许 ASCII 字母、数字、连字符、下划线和点，缺失、重复或非法时生成独立的 128 位标识。原处理链通过 `RequestIDFromContext` 读取已经选择的标识，最终响应带同一 `X-Request-Id`。将入口挂载在跨域预检和总期限外侧可关联预检及超时响应。分布式链路仍通过独立的 W3C `Traceparent` 传播。

## HTTP 响应 gzip

使用 `HTTPGzip` 为指定 HTTP 处理链启用 gzip，配置 0 至 65535 字节的最小明文大小。客户端通过 `Accept-Encoding` 协商，合规的文本、JSON、XML、JavaScript、NDJSON、RSS、Atom 和 SVG 响应可按协商结果编码，缓存按 `Accept-Encoding` 区分。无已知长度的实体达到阈值后开始编码，显式刷新会立即选择传输方式；正常结束时保留已声明的 trailer。

带现有 `Content-Encoding` 或 `Cache-Control: no-transform` 的响应保持原表示。密文及固定密码错误响应由原路由明确声明禁压。范围响应、HEAD、连接接管及无正文状态保留原传输语义。

## HTTP 处理异常

`HTTPPanicBoundary` 在最终状态提交前丢弃未发布的业务头，返回固定 500 和 `application/problem+json` 正文。已经选择最终状态时中止后续传输。诊断只记录固定类型与限频计数。将关联标识及 API 安全缺省头挂在本边界外侧，可以让固定错误继续携带该组响应头。宿主传输中止继续沿原边界处理。

## Redis 共享固定窗口配额

`NewRedisRateLimitProvider` 从调用方明确选择的 Redis 客户端和 `RedisRateLimitOptions.Namespace` 建立共享配额。多个副本使用同一物理 Redis、命名空间和主体时共用同一个窗口。`Check` 从首次命中开启窗口，拒绝请求同样计数。超额时携带剩余等待建议。主体应由宿主验证，API 密钥等敏感凭据在调用前应摘要。

受管组件在准备期通过 `LookupRedisRateLimitProvider` 指定所依赖的 `RedisSources` 组件及其确切来源。启动前和停机后拒绝新计量，原 Redis 调用退出前保留来源借用。运行中的后端故障和原应用门禁分别裁决。

默认 `RateLimitFailOpen` 在计量失败时放行，`RateLimitFailClosed` 在相同情形下拒绝并提供保守等待建议。脚本回包失去后可能已计数，SDK 不自动重发这类脚本。每次调用独立计量，不提供请求去重或退款。`Snapshot` 提供当前实例的后端故障和无效配置计数，不访问 Redis。到期后下一次命中创建新窗口。

`NewDistributedRateLimit` 将提供方与窗口、上限和固定 HTTP 主体绑定。默认以实际连接 IP 计量。只有 `TrustedProxies` 授权的连接可以提交转发链，其余连接直接使用对端地址。`QuotaPrincipal` 和 `QuotaTenant` 应挂在认证之后，使用已经验证的主体与租户。`QuotaHeader` 需要唯一、至多 8 KiB 的可见 ASCII 凭据值，进入提供方前按头名和原值摘要。每个来源独立选择缺席时放行或拒绝，缺席拒绝返回 403，超额返回 429 且 `Retry-After` 按整秒向上取整。

通过 `Middleware` 将边界放在原业务正文之前。受管授权路由使用 `RouteAdmission()` 绑定 `AuthorizedRoute.Admission`，在身份和路由权限确认后计量，超额请求不会读取密码正文或写入幂等状态。配额已计量而原请求到期时保留计数，并停止进入业务。HTTP `Snapshot` 独立提供放行、拒绝与主体缺席计数。

在同一应用准备期调用 `RegisterRateLimitMetrics` 登记实际使用的配额门禁。统一 Prometheus、Remote Write 和 OTLP 出口导出 `napp_rate_limit_events_total`，固定 `event` 值为 `allowed`、`denied`、`backend_error`、`invalid_config` 和 `missing_subject`。多个门禁共用的 Redis 提供方只采集一份故障数。OTLP 尾批从原应用内存读取已确认计数，无需连接 Redis。

## 命名持久幂等存储

`idempotency_stores` 为业务提供固定命名的持久首次执行、响应重放、并行冲突及执行权释放。每个启用名称明确绑定 MySQL、PostgreSQL 或 Redis 来源，启动时验证真实存储。

```yaml
idempotency_stores:
  payments:
    enabled: true
    driver: pgsql
    source: payments-db
```

使用 `ConfigSnapshot.IdempotencyStoresPlan(ctx)` 验证整组声明，再把计划的 `Initializer()` 交给应用。最多 64 个名称，省略 `enabled` 时禁用。SQL 配置省略 `source` 时使用名为 `default` 的原组件。应用通过 `Application.IdempotencyStore(name)` 取得同一资源，也可在显式声明依赖的初始化器中调用 `LookupIdempotencyStore(scope, name)`。

使用 `driver: redis` 时，`source` 从原 Redis 来源组件选择确切名称。默认组件名为 `redis`，也可通过 `InitializerWithRedisSource` 选择宿主登记的组件。无显式来源时优先查 `default`，该名称缺失时查 `primary`。支持单节点和 Cluster，实际节点必须关闭命令自动重试并启用有限的上下文 I/O 期限。在途记录保留 5 分钟，完成记录保留 24 小时。

设置 `web_default: true` 为受管 Web 授权组件选择一个默认存储。应用须装配 `NewAuthorizationComponent`。同一应用只接受一个默认存储，也可以通过 `AuthorizationOptions.IdempotencyStore` 显式提供。重复选择或缺少 Web 组件时启动失败。经过认证和路由授权的请求才可使用幂等键。声明 `AuthorizedRoute.Encrypted` 的路由拒绝带幂等键的请求，以保护端点密文。没有安装默认存储时，业务路由按原流程处理。

`Begin` 只有返回首次执行时才授权业务写。只有匹配原指纹及执行令牌的请求能调用 `Complete` 保存重放响应，或者通过 `Abort` 放弃确认不会再执行的占位。重放正文最多 1 MiB，接受 Content-Type、Location、ETag、Retry-After、Cache-Control 和 Vary。停机后拒绝新操作并等待已经接纳的存储责任。把实际计划传入 `FileConfigRequestStartupResources.IdempotencyStores`，受管文件换代将保留整段连接身份。[幂等裁决](../naidempotency/README.md)

## 命名事务审计

`audit_sinks` 将业务选定的审计事件写入原 SQL 事务的 Outbox。每个启用名称固定一个同源事务组件，准备阶段验证实际 Outbox 表结构和写入约束。

```yaml
audit_sinks:
  accounts:
    enabled: true
    driver: pgsql
    source: accounts-db
```

使用 `ConfigSnapshot.AuditSinksPlan(ctx)` 读取计划并把 `Initializer()` 加入应用。每份配置最多 64 个名称，省略 `enabled` 表示禁用。驱动可为 `mysql` 或 `pgsql`，省略 `source` 使用名为 `default` 的 SQL 事务组件。业务通过 `Application.AuditSink(name)` 明确选择审计能力，也可在声明 `AuditSinksInitializer` 依赖的初始化阶段调用 `LookupAuditSink(scope, name)`。

在原来源的业务事务内调用 `RecordTransactional`，或用 `RecordTransactionalWithContext` 传入已认证的租户。成功表示审计已加入原事务，业务和审计由原事务共同提交或回滚。缺少或不匹配的事务、停止准入以及写入失败都会拒绝此次记录；已有事务的提交资格随失败撤销。该能力沿用既有表结构，无需启动独立投递器。[审计事件](../naaudit/README.md)

使用 `NewFileConfigRequestReloaderWithStartupResources` 时，将已使用的审计计划填入 `FileConfigRequestStartupResources.AuditSinks`。整段 `audit_sinks` 绑定启动应用，后续修改驱动、来源或名称时要求重启。

## Saga 参与方续租

Service 可用 `NewSagaParticipantInitializer` 管理一个 HTTP 参与方副本。传入同一副本的 `HTTPCapability` 清单、拥有步骤的 Registry 签名身份和整轮请求期限。命令入口所在初始化器通过 `Requires` 声明 `SagaParticipantInitializer`，在准备时调用 `BindSagaParticipantCommands`，并在结束准备前将返回的处理器挂载到其 `Path()`。对外广告地址应能到达该监听器。应用核对整批声明、命令路径和各步骤所需阶段，使用同一 Service 的运行门禁与当前完整租期。停机时先撤销新请求资格，再等待已受理命令真实退出，之后释放其应用依赖。

使用自有命令入口时，在声明同一依赖的初始化器通过 `LookupSagaParticipant` 获得准入句柄，在业务开始前用 `Allows` 核对租户、流程版本、定义摘要和步骤。

所有 Service 准备阶段完成后，应用才向 Registry 登记能力。应用以全部步骤收据的最早期限作为关键就绪证据，按剩余租期三分之一续租。登记失败撤销本地执行资格，退避一秒后重试；新的完整租约可恢复就绪。停止 Service 时撤销业务准入，取消并排干实际续租，再释放本应用拥有的 Registry 连接。`InitializerReadiness` 显示 `saga-participant` 的当前状态。

## 应用资源与业务准入

通过 `Component` 显式装配资源、Runner 和 Scheduler。Redis、SQL 等资源在 Prepare 中创建并探测，在 Close 中关闭；一次性延迟、固定频率、固定延迟和 cron 任务共用 Runner 的有限执行容量。

`NewRedisSourcesComponent` 管理宿主提供的命名 Redis 客户端。各来源先完成实际 `PING`，依赖组件通过 `RedisSourcesResource` 借用 `RedisSources` 并使用 `Use` 按确切名称执行同步命令。应用开放后分别更新来源健康，单来源失败可以观察到降级。停机撤销新操作，等原回调退出后才关闭设置 `CloseClient` 的客户端。

[HTTP客户端](../nabase/httpclient/README.md)可在Prepare创建并以精确类型命名资源提供给消费者。StopAdmission永久拒绝新增HTTP，Drain调用原Client.Close等待请求、正文、业务回调与日志真实结束；自有连接池在排干后清理，借用的传输和发现后端仍由原owner负责。HTTP消费者必须声明直接依赖并在Handle.Use内同步使用，资源借用不能代替业务门禁。

`Application.Start` 在原启动正文、context回调、日志及defer实际退出后才交接逆序清理。
派生启动context时不持应用控制锁，同期停止会在派生完成后立即取消原启动。
生命周期正文的panic（包括旧nil语义）转为固定阶段失败，不展开panic材料。
Goexit或未转为阶段失败的启动栈异常保持原调用语义；独立应用同时记录ErrStartupInterrupted、保护共享Gate并继续原资源回收。
固定Service与Batch门面由各自原Run栈保存异常首因并负责收尾，内层Start不替换这些结局；
等待取消不能使仍运行的启动责任提前完成，后续Shutdown可以继续观察实际结果。

`NewOAuthComponent`将固定静态公钥、远程来源、一次性metadata发现、有期验签和实际刷新责任接入原应用。最小验证资源自行检查共享Gate，
公钥过期还在真实验签处拒绝，不用readiness观察代替访问资格；来源和监督任务真实退出后才释放依赖。
`NewAuthorizationComponent`可显式借用该最小资源完成Bearer认证，原验证、资源日志及HTTP责任结束前保留依赖。

## 受管OAuth验证

DefaultOAuthOptions提供auth名称、唯一RS256算法及[nauth-oauth](../nauth-oauth/README.md)默认串行刷新预算。
NewOAuthComponent(options)完整预检并冻结Name、最多1024项唯一直接依赖、Refresh固定来源和Policy的发行方、受众及算法。
ExpectedIssuer、ExpectedAudience以及Keys、Refresh.Source.URI、MetadataURI三种来源之一须明确填写，来源互斥。
声明复制host及算法列表、显式CA池目录，不联网或启动任务；
证书对象和约束函数仍须由宿主保持不变。一个组件描述只能由一个Application取得准备资格，同名新应用不能重用旧责任。

```go
options := napp.DefaultOAuthOptions()
options.Refresh.Source.URI = "https://issuer.example/keys"
options.Refresh.Source.AllowedHosts = []string{"issuer.example"}
options.Policy.ExpectedIssuer = "https://issuer.example"
options.Policy.ExpectedAudience = "order-api"
auth, err := napp.NewOAuthComponent(options)
if err != nil {
    return err
}
```

Keys接收宿主已确认来源且通过oauth.NewKeySet校验的固定集合；构造固定其原私有状态，公开句柄重赋不会换钥。
此路径在Prepare建立独立原验证停止域，不使用Refresh的网络及轮询预算，不创建HTTP来源、定时器或监督循环，
也不伪造远程取得证据。返回事实的KeyGeneration为静态校验器的0；换钥需要新的应用实例。
原验证域绑定同一Application.Stopping通知；共享停止一经发布，关闭日志或组件回调停顿都不能延迟交付撤权。
应用先停止原验证域再排干，资源及HTTP日志尚未退出时保留依赖，迟到的静态结果同样失去交付资格。

远程Prepare固定原应用权威，先接管独占KeyRefresher，再使用启动预算取得完整首份公钥和原单调证据。
原访问策略及可选就绪证据通过后才发布OAuthTokensResource，精确资源类型为OAuthTokens；不暴露具体oauth.Verifier、
刷新器、可变注册表、HTTP客户端或关闭权。部分准备、目录及日志失败仍有唯一停止和排干责任。
准备期间的外部观测panic或Goexit收敛为固定失败，不遗失应用启动完成与已取得来源的回收责任。

消费者声明该组件为直接依赖，通过Lookup[OAuthTokens]取得Handle，业务在Handle.Use内调用，不保存或异步泄漏原值。
Validate可在准备阶段检查元数据完整性，不能开放业务。VerifyAccessToken自行通过原Gate登记真实验证，
离开短锁后才执行密码学；Ready前返回ErrNotReady，停止后即使保留旧接口也返回ErrClosed。
now只控制token业务时间，真实有期公钥仍在验证前后检查原单调期限。返回VerifiedToken是该次事实，后续业务仍须执行scope或对象授权。
默认格式化与JSON不展开资源的发行方、来源或私有权威。

Readiness可显式传入预声明ReadinessContributor，其Component必须等于options.Name，注册表须在Start前AttachReadiness到原应用。
零值不装配动态健康项；未绑定、其它组件或其它应用的贡献者在取钥前拒绝。建议阈值为1、StaleAfter为0，
使用公钥自身绝对期限；较大恢复阈值需要后续不同成功轮次，较短StaleAfter只会进一步收紧就绪。
静态来源只在完整准备时Observe一次普通Ready，不设置远程租约或心跳；适合RecoveryThreshold为1、StaleAfter为0的声明。
初始及后续不同公钥代次只发布原ExpiresAt，不因失败、轮询或日志延后重算。内部监督以原刷新间隔与一秒中的较短间隔读取，
不另发HTTP请求；就绪更新可能落后新公钥，读取端仍独立拒绝已到期证据。
Application.IsReady/Admit合并该目录，普通Gate仅检查生命周期；受管token验证始终额外复验原公钥资格，
即使另有健康观察误标为Ready，也不能延长真实公钥期限。

内部监督属于本组件的实际责任，不要求额外静态ManagedTask。原刷新owner在应用仍开放时完成或异常，
监督会以固定ErrOAuthComponentTask调用原Application.Fail，先撤销共享业务资格并登记持续关闭，再完成报告。
监督观测panic或Goexit同样保护原应用，不输出panic、token、来源地址或底层错误正文。

停机先由应用撤销共享Gate，再无IO停止本地验证和原有期来源；Drain等待验证、真实刷新/TLS/Read/Close、
取消桥接与监督日志全部结束。观察超时保留本组件及全部依赖，完成后可再次Shutdown；重试不延长原共享停机期限。
原生Close无法证明成功时继续保留依赖。若只有固定终态观测或任务错误且原生作用域已经实际结束，
该错误保留在应用有界历史，资源可以完成退役，不把历史错误误当作仍有活跃连接。
依赖仅在真实资源Handle借用与其日志结束后关闭；本组件不停止任何远端HTTP服务或宿主CA池。

若明确填写MetadataURI，Prepare先按原ExpectedIssuer精确验证完整metadata，再把受检jwks_uri固定为该组件唯一取钥地址。
发现与取钥共用Refresh.Source的host白名单、TLS根、正文上限和超时；空host名单要求返回地址与metadata同host，端口可不同。
两个原生客户端各自拥有实际连接，metadata客户端的Read、Close及终态日志完成并实际排干后才开始取钥。
发现、发现关闭与首次取钥合计只取得一次Source.Timeout，并受更早的调用方启动期限约束；观察超时不解除尚未退出的责任。
metadata只读取一次，运行期不会重新发现，不调用token_endpoint，不从metadata取得公钥新鲜度资格。
定时刷新固定使用首次受检地址，原公钥期限始终从各次实际公钥完整正文的取得时刻计算；地址变化需要新的应用实例。
元数据失败、部分准备、真实TLS未退出或关闭无法证明时不发布OAuthTokens，仍沿同一应用保留及排干依赖。

该选项入口不自行读取YAML，不创建HTTP监听器，也不自动将资源装入Bearer路由。
HTTP调用者可显式使用验证结果形成可信主体，也可在NewAuthorizationComponent中声明OAuth资源接线；路由凭据要求仍由宿主策略决定。

## 认证配置计划

ParseOAuthPlan(ctx, resolution)从已经授权并完整求值的naml.Resolution读取auth，ConfigSnapshot.OAuthPlan(ctx)还固定原快照版本。
计划在任何宿主context或日志回调前捕获原来源；字段不会从不同配置快照混合，解析也不重新读取环境、文件或秘密。
OAuthPlan.Component(bindings)将该冻结声明装配为NewOAuthComponent，宿主提供名称、直接依赖、同应用Readiness和可选RootCAs。
空名称使用auth；组件依赖、就绪权威和CA材料由宿主显式交付，不从YAML文本获得权限。

```yaml
auth:
  issuer: https://issuer.example
  audience: order-api
  metadata_uri: https://issuer.example/.well-known/oauth-authorization-server
  allowed_algorithms: [RS256]
  leeway_secs: 60
  jwks_refresh_secs: 300
  jwks_timeout_ms: 3000
  jwks_max_bytes: 1048576
  jwks_max_keys: 128
  jwks_allowed_hosts: [issuer.example]
  jwks_stale_secs: 3600
```

```go
plan, err := snapshot.OAuthPlan(ctx)
if err != nil {
    return err
}
auth, err := plan.Component(napp.OAuthPlanBindings{})
if err != nil {
    return err
}
```

auth必须存在且是对象；未知字段、显式null、错误类型和不完整来源整体拒绝。
jwks内联标准公钥对象、jwks_uri和metadata_uri必须恰好选择一种；仅为空白的可选地址视为缺席，有效地址保留原文。
issuer和audience按原文固定，算法必须恰为单项RS256，不从token自动扩展策略。

| 字段 | 缺省 | 边界 |
| --- | --- | --- |
| issuer、audience | 必填 | 沿原TokenPolicy的文本预算与精确匹配 |
| allowed_algorithms | [RS256] | 必须恰为单项RS256 |
| leeway_secs | 60 | 原生整数，0至3600 |
| jwks_refresh_secs | 300 | 正整数，最多365天 |
| jwks_timeout_ms | 3000 | 正整数，最多60000 |
| jwks_max_bytes | 1048576 | 正整数，最多1MiB |
| jwks_max_keys | 128 | 正整数，最多128；内联集合也受此项约束 |
| jwks_allowed_hosts | 空列表 | 最多128项，全部按原精确host语法校验，重复项仍计费 |
| jwks_stale_secs | 3600 | 正整数，最多365天，并严格大于刷新间隔 |

整数不接受字符串、浮点或布尔替代；包含小数形式的1.0也不作为整数。所有声明字段完整验证，静态来源也不能保留非法网络预算。
内联jwks在受限编码后进入原严格公钥校验器：全部已知及未知字段合计最多1MiB JSON、16384节点、32层结构，
字符串转义同样消耗字节额度，任一超额不交付部分材料；naml来源自身的解析和求值预算仍独立成立。
读取、编码、完整验证及同步诊断共同使用原ctx；诊断结束后再复验取消和真实期限，日志停顿不能延长装配资格。

Fields显式返回独立的OAuthPlanFields，含SnapshotVersion、唯一Source及Options；数组和公钥句柄修改不影响原计划。
SnapshotVersion只标识声明来源，不能当作运行公钥代次或已生效证据。计划的fmt、JSON及slog默认不展开策略、地址或公钥。
解析和Component声明均不联网、不分配远程来源身份、不启动任务；真实首拉、资源发布及关闭继续由原应用生命周期承担。
准备验证INFO，非法、容量或期限WARN，取消INFO，来源或异常ERROR；六类固定事件限频，后续验证汇总抑制数，不记录原配置或错误正文。
计划不修改运行中的认证器；策略、来源或静态钥变化需要新应用实例，旧实例的实际责任仍须完成排干。

## 受管静态HTTP授权

NewAuthorizationComponent将完整静态路由、原naauthz策略登记域及可选对象provider接入同一个应用阶段。
AuthorizationOptions显式指定Name、Routes、Policies、Unmatched及Dependencies；路由裁决与覆盖语义沿[naweb](../naweb/README.md)。
可选Bearer固定已构造的naweb.BearerAuthenticator，HTTP认证先于scope及媒体，缺席凭据和无效凭据的语义沿同一认证边界。

自定义身份路由在 `AuthorizedRoute.Auth` 提供由 `naweb.AuthRuntime.Bind` 审核的原绑定。组件在声明时确认精确方法、模板和唯一身份来源，并冻结原绑定。提供方回调随同一实际请求排干。若启用 `AuthorizationOptions.OpenAPI`，文档和实际路由共享同一绑定及其凭据头、可选身份与失败响应。

`AuthorizationOptions.Interceptors` 接受全局与静态路径范围的受检拦截计划，端点可通过 `AuthorizedRoute.Interceptors` 加入原路由的局部绑定。组件随静态目录固定这些声明，在发布 HTTP 资源前完成所有路由的阶段与依赖审核。已接纳的拦截器随同一次请求保留应用依赖，回调和已开始的继续调用实际退出后才完成排干。
另一种显式选择是OAuthProviderOwner、OAuthProviderResource与1至1024的OAuthMaxInFlight；这三个字段必须完整，
并且与Bearer互斥。来源组件应使用Provide[OAuthTokens]发布精确接口；NewOAuthComponent的默认资源名为OAuthTokensResource。
授权组件自动把来源owner加入直接依赖；与对象provider属于同一owner时只记一次，显式及自动依赖合计最多1024项。
该选择只信任宿主明确指定的原资源，不按名称另找应用，不读取任意Verify之外的资源回调，也不转移关闭权。
声明阶段复制路由与依赖列表并固定原策略句柄，不执行provider、不安装覆盖合同、不打开监听器；完整路由与覆盖在Prepare验收。
同一组件描述只允许一个Application取得准备资格，不得复制描述后交给第二应用复用。

```go
authorization, err := napp.NewAuthorizationComponent(napp.AuthorizationOptions{
    Name: "authorization",
    Routes: routes,
    Policies: policyRegistry,
    Unmatched: naauthz.UnmatchedDeny,
    OAuthProviderOwner: "auth",
    OAuthProviderResource: napp.OAuthTokensResource,
    OAuthMaxInFlight: 64,
})
if err != nil {
    return err
}
```

Prepare只从原Scope目录Lookup[OAuthTokens]并构造有界可信provider，不调用Validate、试签token或发起取钥。
真实匹配路由才以原HTTP预算进入Handle.Use，并将完整token和本次原单调验证时刻传入VerifyAccessToken。
回调及资源终态日志实际返回后，认证层复验同一输入、同一时刻与交付资格；资源停止或公钥过期不能因迟到返回恢复资格。
普通凭据拒绝作为固定认证失败交还，不检查其Error、Is或Unwrap，不把正常401升级为资源操作故障；
资源借用成功只表示调用完成。panic和Goexit仍经过资源异常观测及实际defer，不能交付主体或提前归还依赖。
并发名额覆盖实际验证和provider日志，满额立即401，不排队；原预算取消或到期后不启动业务。
认证头缺席保留上游已验证主体或匿名，非法头及token固定401，未知路径和方法保留404/405，不触发取钥。

对象授权可选配置ObjectProviderOwner、ObjectProviderResource、正ObjectTimeout和1至1024的ObjectMaxInFlight。
启用时自动把provider owner加入直接依赖，并且只以Handle[naauthz.ObjectAuthorizer]取得相应资源；
provider组件应使用Provide[naauthz.ObjectAuthorizer]发布最小接口。任一对象字段单独残留、名称不合法、同名自依赖或容量无效都拒绝声明。
Dependencies列出业务handler还会借用的其它资源owner，名称须唯一且不能指向自身，输入最多1024项，实际图容量继续按应用统一门禁。
provider自身的准备、探测和物理Close仍归来源组件，授权组件不取得其关闭权。

Prepare创建独立有界对象执行域并接管其回收责任，然后验收完整HTTP树和冻结覆盖合同，最后发布AuthorizationHTTPResource，
资源精确类型仅为http.Handler。消费者显式依赖该组件后Lookup[http.Handler]，不能扩大成具体授权handler或取得其停止权限。
HTTP接口自身在原Gate.Admit内只登记短本地责任，离开锁后才执行授权及业务；Ready前、停机后或旧应用的逃逸接口均返回503。
此入口统一生命周期准入；动态依赖健康仍须宿主在相应业务入口使用Application.Admit，不自动推断handler闭包依赖。

通过 `AuthorizationOptions.HTTPGovernance` 配置同一授权入口的治理链。非空配置启用请求关联、API 安全缺省头和异常边界，并可选启用 `CORS`、`GzipMinimum`、`RequestDeadline`、`LocalRateLimit` 和 `LoadShed`。通过应用准入后先建立同一授权目录的 W3C 追踪和请求关联，再裁决预检，应用响应头与传输策略，最后在实际认证和业务前检查总期限、客户端令牌及全局并发。预检短路不进入认证和配额。实际处理在收到 504 后仍可继续排干，退出前保留原应用依赖。

`HTTPGovernanceOptions.Trace` 或 `server.trace` 打开通过外层治理的请求日志，缺省关闭。启用后以 DEBUG 记录处理与退出，以 ERROR 记录原处理返回的 5xx。日志使用固定方法、路由模板和请求 trace ID，响应前取消或连接接管会记录各自的处理结局。日志开关独立于 W3C 追踪传播与跨度采样。

`HTTPGovernanceOptions.RequestBodyLimit` 或 `server.request_body_limit_bytes` 设置缓冲提取器的单次字节上限。由 `naweb.BufferedRequestBody` 提取的正文缺省限为 2 MiB，超限返回 413。提取器在路由原身份与媒体门禁通过后读取业务正文，原始 Body 流、密码信封及幂等处理使用各自的读取合同。

受管 HTTP 治理每五秒复验已安装的授权覆盖、可用的当前密码密钥及必需的重放后端。`HTTPGovernanceOptions.MappingReadinessCritical` 或 `server.mapping_readiness_critical` 指定复验失败是否使应用报告未就绪。缺省为非关键，失败降低该项状态并保留最后审核通过的路由。`/readyz` 只读取已确认的证据。各密码请求按其线路合同复验实际处理资格。停止时取消新探测，已经运行的探测退出后才释放依赖。

设置 `HTTPGovernanceOptions.HealthProbes` 后，`AuthorizationHTTPResource` 提供 `GET` 与 `HEAD /healthz`、`/readyz`。探针共用框架关联、全局并发和传输治理，跳过业务路由认证与拦截器。在探针处理器内，存活返回空 200，就绪按应用生命周期及关键依赖证据返回空 200 或 503。启用时两个精确路径由探针独占，业务声明冲突会拒绝准备。从文件装配时 `server.health` 缺省开启，显式 `false` 可关闭。

从文件装配时，用 `ConfigSnapshot.HTTPGovernancePlan(ctx)` 读取同代的 `server` 声明。把计划的 `Options()` 交给 `AuthorizationOptions.HTTPGovernance`，并把同一计划交给 `FileConfigRequestStartupResources.HTTPGovernance`。现役治理字段变化要求重启，其他字段继续按其发布合同处理。

`server.authz_unmatched_route` 或其别名 `authz-unmatched-route` 可选 `permit`、`observe` 或 `deny`。宿主也可用 `AuthorizationOptions.Unmatched` 声明。文件装配允许双源一致，两处均省略时使用 `permit`。纯宿主装配须提供明确的 `Unmatched`。`observe` 放行并计入未命中观察，`deny` 要求启动时每条受保护路由均有覆盖，公开路由仍使用明确的公开声明。双源冲突、两种文件键并存或非法文本会拒绝装配。

```yaml
server:
  health: true
  request_deadline_ms: 5000
  max_inflight_requests: 128
  overload_retry_after_secs: 1
  trusted_proxies: [127.0.0.1, 'fd00::/64']
  rate_limit:
    enabled: true
    requests_per_second: 10
    burst: 20
  cors:
    enabled: true
    allowed_origins: ['https://ui.example']
  compression:
    enabled: true
    min_size_bytes: 1024
```

`server.enabled: false` 禁用本投影的治理装配。省略时启用关联、安全缺省和异常边界。跨域默认关闭，启用后必须明确来源；默认方法为 GET、POST、PUT、PATCH、DELETE 和 OPTIONS，允许 Content-Type 与 Authorization，预检缓存 600 秒。压缩默认关闭，启用后阈值为 1 至 65535 字节，默认 1024 字节。省略总期限及全局并发上限时不开启相应限制。可信代理列表供同代本地限流使用。

受理计数持续到HTTP正文、全部defer和同步日志实际退出。OAuth与对象provider每次调用都保留真实资源Handle.Use，
provider错误先收敛到固定失败再进入资源日志，不自动展开其错误正文或执行其错误链方法。
HTTP对象授权超时或取消之后，仍运行的provider和资源日志继续持有名额及依赖，迟到Permit不会重新放行原请求。

停机先撤销共享Gate，再无IO停止本地HTTP、文档及对象准入；Drain等待HTTP和文档真实退出后再等待对象调用和关闭日志。
任何观察超时都保留组件及其依赖，实际完成后可以再次Shutdown；不能用HTTP响应已返回代替后台provider退出。
部分准备失败也沿相同回收顺序，已取得的对象域不会因后续覆盖或资源发布失败而遗失。
授权组件不读取YAML认证配置；Bearer与OAuth资源接线均未配置时不自行启用JWT。不启动HTTP server，
也不等待业务未显式纳入handler或provider的独立goroutine。

端点密码处理通过 `AuthorizationOptions.ModernCrypto` 注入共享运行时，并在相应 `AuthorizedRoute.Crypto` 设置原密钥域、audience、租户来源和响应方向。组件冻结声明和运行时句柄，在安装授权覆盖及发布 HTTP 资源前确认原重放后端可占位。准备失败时关闭应用拥有的已准备资源。重放与密钥来源继续由宿主维护，已有请求直到实际结束才释放本组件及其依赖，停止后拒绝新请求。[端点密码合同](../naweb/README.md#web-认证加密报文)

设置 `AuthorizationOptions.CryptoMetrics` 将密码阶段指标加入同一应用的统一采集器。`RouteIDs` 为空时选择该组件的所有密码路由，也可使用 `METHOD 路由模板` 精确选择。统一出口审计完整标签域和系列预算，路由重叠或预算不足时拒绝发布。Prometheus 使用同一应用的部署身份，OTLP 尾批从已有的本地计数读取，无需重新访问密钥或重放来源。

### 应用 HTTP 监听

`NewHTTPServerComponent` 通过 `HTTPServerOptions.AuthorizationOwner` 借用明确的授权目录。组件准备时绑定实际端口，供声明依赖的消费者从 `HTTPServerAddressResource` 读取 `netip.AddrPort`。整组成功启动后才开始处理 HTTP。空 `Host` 使用回环，零 `Port` 由操作系统分配。

同一依赖可从 `HTTPServerInfoResource` 读取 `HTTPServerInfo`。快照同时提供实际绑定地址、上下文前缀、应用生命周期及稳定排序的相对路由清单。清单包含受管业务声明和启用的框架探针，显式 OpenAPI 声明附带操作 ID、成功状态及流式属性。句柄只持有只读元数据，关闭后仍可读取历史地址和清单。阶段描述应用生命周期，依赖健康由就绪探针报告。

要让注册中心查询本地接流资格，用 `NewDiscoveryEligibilityComponent` 声明原计划的注册标识，再用 `AuthorizationOptions.DiscoveryEligibilityOwner` 选定这个组件。HTTP 入口保留 `GET` 和 `HEAD /discovery/eligible/{registration}`，沿监听的同一上下文前缀和请求治理。已声明目标在应用开放且本地关键证据有效时返回空正文 200。未知目标或失去本地资格返回空正文 503。资格查询只读本地状态，跳过该发现组件自身的远端注册证据。`/readyz` 仍检查所有关键证据。资格路径及其相交业务模板由应用启动时独占校验。

从文件装配时，`ConfigSnapshot.DiscoveryEligibilityPlan(ctx)` 使用 `discovery.enabled`、`discovery.eligibility_probe` 和同一段中固定的命名注册。`Options()` 在两个开关均开启时给出本地资格组件选项。注册项引用 `qualifier` 对应的连接和该连接内的 `service_name` 别名，省略 `qualifier` 使用 `primary`。本地注册目录默认最多 64 项，可用 `discovery.limits.max_registrations` 指定 1 至 65536 项。宿主负责同代后端装配。把实际计划交给 `FileConfigRequestStartupResources.DiscoveryEligibility` 后，整个 `discovery` 段变更都要求重启，当前请求配置和资格目录继续采用原代次。

对 Consul 的受管 HTTP 注册，为资格组件的 `DiscoveryEligibilityOptions.Managed` 声明同一目标的 `StartupRequired` 和 `ReadinessCritical`，并将 `NewConsulHTTPRegistrationComponent` 交给同一 `Application`。注册依赖实际监听和同一资格目录，服务使用 Consul 目录内的固定别名。组件用真实绑定端口与上下文前缀生成原探针 URL。非通配监听默认使用绑定 IP，通配监听须显式设置 `AdvertiseIP`。`ProbeHost` 可指定 agent 可达的探针主机。

同一应用可以同时注册实际 HTTP 和 gRPC 监听。各发布者根据应用阶段及本地依赖独立取得注册资格。显式 HTTP 注册标记为 `StartupRequired` 时，与 `ServiceOptions.GRPCRegistration` 配置的 gRPC 注册共同参与启动确认。框架先授权启动探测，在全部必需确认同时有效后开放业务并完成启动。运行期间公开就绪继续按各目标的关键性及证据有效期裁决。

同一文件的 `DiscoveryEligibilityPlan.ConsulHTTPRegistration(name)` 可装配 Consul 的 `http` 或 `ttl` 检查。用文件注册计划的 `Registration()` 取得目标、连接和就绪策略，再把策略用于资格组件的 `Managed`。需要在关闭 HTTP 探针时继续执行 TTL 注册，可使用 `RegistrationEligibilityOptions()` 取得同代本地资格目录。用 `Component` 绑定该连接的 Consul agent 和一致目录。地址、数据中心、服务映射和实际资格组件的策略均须匹配原文件。显式 `ip`、`port` 和 `metadata` 用于对外登记，HTTP 检查可使用代理 URL，其路径须指向原监听和原注册目标的资格入口。

用 `NewNacosHTTPRegistrationComponent` 将同一资格目录中的受管目标绑定到实际 HTTP 监听和固定 Nacos 命名客户端。默认以真实监听地址发布临时实例，每五秒发送一次心跳。通配监听须指定 `AdvertiseIP`，可用 `AdvertisePort` 覆盖对外端口。Nacos 客户端须能读取管理接口并核验实例归属。启用持久实例时由 Nacos 进行健康管理。注册依赖本地资格目录，可独立于 HTTP 资格探针运行。

`StartupRequired` 等待原注册和远端管理健康确认，`ReadinessCritical` 控制运行中的远端证据是否影响整体就绪。管理端删除或禁用会撤销远端就绪，原监督只继续查询同一注册。失去本地资格会先关闭就绪，再摘除自有实例。首发回执未知时保持原清理责任，心跳回执未知时允许核实同一实例并续约；先前未知写入的残留风险由停机报告保留。

文件方式使用 `DiscoveryEligibilityPlan.NacosHTTPRegistration(name)`。同一配置快照中的 `qualifier`、服务别名和 `nacos.cluster_name` 决定注册目标，`ip`、`port`、`metadata`、`nacos.ephemeral` 和 `nacos.weight` 用于发布实例。用计划的 `Registration()` 配置同代资格目录，再用 `Component` 绑定宿主管理凭据与信任的 Nacos 客户端。客户端的地址集合、命名空间、分组、集群及请求期限必须匹配文件。`nacos.server_addr` 可用逗号分隔同一集群的多个入口。`eligibility_probe: false` 时仍可用 `RegistrationEligibilityOptions()` 取得本地资格目录。

`nacos.max_instances` 和 `nacos.max_response_bytes` 分别约束完整应答的实例数和字节数。用计划的 `NewClient` 时分别默认 4096 条和 4 MiB，HTTP 传输可进一步收紧字节上限。借入现有客户端时须匹配文件明确声明的限额。超限不会交付发现路由或授权首发注册。

`nacos.ca_pem` 可以指定 Nacos HTTPS 使用的私有根证书集合。用同代计划的 `NewTransport` 构造连接池，再用 `NewClient` 绑定命名权威。已提供的传输必须是使用相同根的独占 TLS 池。HTTPS 验证使用文件根及实际主机名，连接池由宿主关闭。内置 gRPC 注册使用相同的 Nacos 控制面信任配置。

用 `DiscoveryEligibilityPlan.NacosDiscoveryConnection(qualifier)` 按同一启动文件建立具名只读发现计划，`Open(ctx, transport)` 交付可借给 HTTP 和 gRPC 的共享观察连接。每个 `nacos.services` 别名有自己的可选集群范围。连接按 `request_timeout_ms`、`poll_interval_ms`、`idle_timeout_ms`、`snapshot` 和 `retry` 执行观察。必需来源在启动期限内确认完整的别名目录后才交付，暂时失败沿配置退避复验。可选来源在第一次观察需求到达后查询。关闭时先退出共享观察，再关闭宿主持有的原 Nacos 传输。

计划的 `NewClient` 可从原启动快照创建命名客户端并借用宿主提供的 HTTP 传输与服务端信任配置。`nacos.username`、`nacos.password` 同时声明时启用原生登录，登录材料和作用域随启动代固定。原生登录在首次需要凭据时执行，可与其它同代读写共享有效令牌。

监听开放且本地证据成立后，组件才提交注册。必需目标的首次健康由原 agent 和一致目录共同确认，确认前应用就绪保持关闭，超过原启动期限触发应用停止。运行期本地失权先撤销就绪，再按原实例摘流。远端权威仍有效且自有摘流确认后，可随本地资格恢复发布同一实例。远端删除、维护及首次写入应答未知会阻断重新发布。停机取消当前回查，并等待原任务和真实注销结束。

用 `TTL` 或 `ReportInterval` 可选择由应用续报自有 Consul 检查。TTL 与上报周期缺省为三十秒和五秒。续报提交沿原本地资格，远端响应经一致目录复验后才延长就绪，期限取原 TTL 和观察宽限的较早值。应答未知时保留上一次确认的期限。随后确认可恢复原实例的就绪，曾有未确认续报的实例在摘流后保留重新发布限制。使用主动 TTL 检查时，资格仍由同一应用目录发布，HTTP 探针可独立启停。

快照的 `Metrics` 记录实际 HTTP/1、h2c 请求与 TCP 连接，包括在途请求、4xx、5xx、物理容量拒绝、监听接入错误、初始协议判定失败及服务器发送的 h2c 错误 GOAWAY。单 stream 取消归还在途计数，普通连接轮转沿用正常 GOAWAY。各字段由原计数器独立读取。

统一观测出口可在 `MetricsExporterOptions.HTTPServerOwner` 指定原监听组件名。出口通过 `HTTPServerMetricsResource` 读取同一份统计，供 Prometheus 抓取、推送和 OTLP 使用。七个指标族共八条固定序列，业务维度仅含 `protocol` 或容量拒绝的 `reason`。停机尾批仍可读取最后的本地计数。

`ContextPath` 按完整路径段挂载同一业务目录及探针，原线上请求目标和查询仍可用于密码 AAD 与签名。监听缺省接纳 HTTP/1，最多同时持有 256 条 TCP 连接，请求头读取时限为 10 秒。超过连接上限时在协议解析前关闭新连接。停止先关闭监听和等候请求头的连接，再排干已接纳的请求与物理 TCP 连接。业务接管连接后须关闭原连接，应用以实际关闭为释放依赖的依据。

从同一文件装配监听与授权时，策略 ID 使用线上模板，例如 `GET /api/records/{id}`，OpenAPI 也发布此前缀下的路径。相对根路由 `/` 对应线上 `/api`。直接装配时可用 `AuthorizationOptions.PolicyContextPath` 声明相同的授权前缀。明确的授权与监听路径不一致时拒绝绑定。

提供 `HTTPServerOptions.HTTP2` 后，同一明文端口允许 h2c prior knowledge，与 HTTP/1 共用 TCP 连接容量。完整前言在连接判定期限内分流到各自的协议引擎。HTTP/2 stream 数量、初始流控、帧尺寸、头列表、HPACK 表及 PING 探活按监听配置生效。HTTP/1 使用独立的头部预算。停止时向已建立的 HTTP/2 连接发送 GOAWAY，等待已接纳的 stream 与连接退出。

可选的 `MaxConnectionAge` 从单条连接确定协议时起算。达到年龄后，HTTP/1 停止复用，h2c 发出 GOAWAY，已经接纳的请求可以完成。原监听继续接纳替代连接，所有连接仍共用原物理容量。零值关闭轮转，有效范围为一分钟至二十四小时。

`GracefulShutdownTimeout` 从该监听首次停止接入起算，与应用剩余停机时间取较短值。达到传输期限时关闭尚存的 TCP 连接，令 HTTP 请求获得取消。即使客户端已经断开，应用仍保留在执行的 Go 回调和依赖，直到真实退出。

从文件装配时调用 `ConfigSnapshot.HTTPServerPlan(ctx)`。`Options()` 缺省给出 `127.0.0.1:8080`，显式 `port: 0` 由操作系统分配，`server.enabled: false` 返回空选项，可跳过监听装配。为非空选项设置同一授权组件的 `AuthorizationOwner` 后调用 `NewHTTPServerComponent`。把同一计划交给 `FileConfigRequestStartupResources.HTTPServer`，当前监听声明变化会要求重启并保留已发布的请求视图。

```yaml
server:
  enabled: true
  host: 127.0.0.1
  port: 8080
  context_path: /api
  graceful_shutdown_timeout_ms: 3000
  http2:
    enabled: true
    max_connections: 256
    connection_handshake_timeout_ms: 10000
    max_concurrent_streams: 128
    max_send_buffer_size: 65536
    max_pending_accept_reset_streams: 20
    max_local_error_reset_streams: 20
```

`context_path` 和 `context-path` 任选其一。`http2.max_connections`、`http2.connection_handshake_timeout_ms` 和 `http2.max_connection_age_ms` 在 HTTP/1 模式同样生效，省略连接年龄或设为 `null` 时关闭轮转。启用 h2c 时，可配置 `initial_stream_window_size`、`initial_connection_window_size`、`max_frame_size`、`max_header_list_size`、`header_table_size`、`keep_alive_interval_ms` 和 `keep_alive_timeout_ms`。`http2` 对象中的未知或不受支持字段会拒绝启动计划。

`http2.max_send_buffer_size` 限制每条 HTTP/2 stream 交给协议引擎的待发送正文字节数。范围为 1 至 1048576，缺省 65536。当前额度用完时等待底层刷新，客户端的流控窗口仍约束实际发送。该字段随监听冻结。

`max_header_list_size` 接受 1 至 65536 字节，监听发送实际 SETTINGS 值。达到额度的头块会在进入业务处理之前拒绝。`initial_connection_window_size` 接受 1 至 16777216 字节。目标低于 HTTP/2 规定的 65535 字节初始窗口时，在已发送的额度消耗后按目标补充连接窗口。

`http2.max_pending_accept_reset_streams` 限制每条连接中仍留在接纳队列的对端取消记录。记录移出队列后归还额度。`http2.max_local_error_reset_streams` 限制每条连接存活期间因协议错误发出的流级复位，两者范围均为 1 至 1024，缺省均为 20。超过任一额度时发送 `GOAWAY(ENHANCE_YOUR_CALM)` 并关闭该连接。

`http2.enable_connect_protocol` 为当前监听开放 RFC 8441。请求仍由应用已声明的 CONNECT 路由授权与处理，协议字段通过 `r.Header.Get(":protocol")` 交付。宿主显式设置 `GODEBUG=http2xconnect=1` 时，可以统一为该进程的监听开放此能力。

## 受管 OpenAPI 文档

`AuthorizationOptions.OpenAPI` 显式接收 [naweb.NewOpenAPIPlan](../naweb/README.md) 已冻结的原计划。声明阶段纯预检计划与本组件完整路由的精确一致性，再复制计划句柄；零值或漂移拒绝声明，不安装原策略覆盖、不执行 handler、不宣称应用已 Ready。Prepare 将该计划交给同一个授权 handler，完整文档和路由合同通过后才发布资源。

启用时，除 `AuthorizationHTTPResource` 外，还发布 `OpenAPIDocumentResource`，精确类型为最小接口 `OpenAPIDocuments`。依赖该组件的消费者通过 `Lookup[OpenAPIDocuments]` 取得原句柄，不能扩大成具体 handler、策略表或关闭接口。未启用计划时不发布该资源。

```go
handle, err := napp.Lookup[napp.OpenAPIDocuments](scope, "authorization", napp.OpenAPIDocumentResource)
if err != nil {
    return err
}
return handle.Use(requestContext, func(documents napp.OpenAPIDocuments) error {
    document, policyGeneration, err := documents.Document(requestContext)
    if err != nil {
        return err
    }
    body, err := document.Bytes()
    if err != nil {
        return err
    }
    _ = body
    _ = policyGeneration
    return nil
})
```

`Document(ctx)` 在原共享 Gate 内只登记一次本地责任，随后锁外同步生成完整文档与终态日志；返回文档关联同一原策略快照的代次。Ready 前拒绝，停止后旧接口与旧资源稳定拒绝，不按名称绑定另一应用。成功后交付的不可变 `Document` 是历史文档快照，可由宿主继续保留，不是准入令牌。

调用开始时先固定原 `Deadline`；生成及日志结束后，重新检查原取消、捕获的真实期限及共享 Gate，再交付候选。context 后来延长期限、定时通知延迟或组件停止回调尚未执行，都不能延长原交付资格。nil context、取消、期限或停止失败不返回文档及代次；任意外部 context 错误只归为固定取消类别，不检查其 `Error`、`Is` 或 `Unwrap`。

同步生成不提供强制中断或超时后后台继续计算的包装。生成、日志、defer 或资源终态日志仍运行时，组件责任或原 `Handle.Use` 继续保留依赖；`Shutdown(ctx)` 观察超时不会提前 Close。panic 和 Goexit 保持原调用语义，并沿原 defer 归还实际责任。单次文档预算不限制总并发，宿主须限定同时读取数并保留额度到实际返回。

本组件不自动注册文档 URL、不提供 YAML 文档来源，也不猜测外层挂载前缀或动态端点。文档访问控制、HTTP 输出及已返回正文的存储由宿主负责；启用文档不改变原 Bearer、scope 或对象授权语义。

## 应用阶段

`New` 复制并冻结组件计划，拒绝重复名称、缺失依赖及依赖环，不执行外部 I/O。每个 `Application` 只启动一次；再次运行需要创建新的应用实例。

1. 按依赖顺序执行全部 `Prepare`，取得资源并完成初始化校验。
2. 执行全部 `Start`。可以启动控制循环；生命周期受理经过同一个 `Gate`，绑定动态依赖后的业务使用 `Application.Admit`；调度循环等待 `Gate.Activation()`。
3. 全部成功后一次性开放 `Gate`。任何启动失败都会保持业务关闭，逆序回收已经进入 Prepare 的组件，包括部分初始化失败的组件。
4. 关闭时首先撤销共享 Gate，再逆序调用全部 `StopAdmission`、全部 `Drain`，最后按反向依赖顺序调用 `Close`。

`Prepare`/`Start` 使用总启动 context，它会在启动返回时取消，不能作为后台工作永久 context。`StopAdmission` 必须短暂且非阻塞。`Drain` 只有在真实工作结束后才能返回 nil；后台收尾独立于等待者期限，`Shutdown(ctx)` 的 ctx 限制本次观察。正文不响应取消时，报告保留 Pending，依赖不会提前关闭。

生命周期回调必须正常返回，不能调用 `runtime.Goexit`；panic 转为阶段错误。关闭回调应可重复执行，以收敛部分关闭后的失败。`Drain` 或 `Close` 返回错误时保留尚未关闭的依赖，再次 `Shutdown` 可重试收尾；已经确认关闭的组件不会再次 Close。后续成功不会清空历史失败或计数。

每个应用最多保留 `FailureHistoryLimit = 64` 条独立失败引用：首条始终保留，其余位置保存最近的失败，重复失败也按发生次数计数。Report.Err 是本次观察的独立集合，Report.Failures 和 Report.DroppedFailures 分别给出累计失败和已省略的中间记录数，计数在 uint64 上限饱和。发生省略时，错误集合包含 `ErrFailureHistoryTruncated`；此时 `errors.Is` 未命中不能证明某个历史失败从未发生。保留的原始错误仍支持 `errors.Is/As`，成功收尾也不会移除截断标记。容量限制针对框架持有的错误引用，不限制调用方单个错误自行持有的对象图或正文大小。

关键后台任务使用 `Application.Fail(err)` 撤销业务资格并触发收尾；它不等待自身退出，避免报告失败的任务等待自己。普通下游业务失败不应直接等同于应用关键 owner 失效。

`Application.RequestStop()`提供无I/O的显式停止请求，先不可逆关闭共享Gate，再登记唯一后台收尾尝试。它只等待短内存临界区，不等待生命周期回调、同步日志或资源排干；调用后仍须使用`Shutdown(ctx)`观察实际结束。任意数量请求共享同一活动尝试，失败后再次请求或Shutdown可重试尚未释放的资源。启动之前请求停止会永久撤销该实例的启动资格，尚未进入Prepare的组件不会执行Close。

`Application.Stopping()`返回固定通知通道，首次停止意图登记时关闭。此时业务资格已经撤销，启动也会收到协作取消；该通知不等同于资源关闭。Snapshot中的StopReason保留首次登记的StopRequested、StopSignal、StopStartupFailure或StopCriticalFailure，StopNone表示尚未停止；Signal仅在首次原因为进程信号时保存类别。StopErr保留对应原错误，显式请求和正常Service信号为nil。并发请求按应用停止登记顺序裁决，后续启动取消、关键失败或清理失败只补充历史，不覆盖首因。StopErr至多额外保留一个错误引用，Report.Err仍沿64条历史边界。

首次准入关闭日志由应用后台收尾承担，输出结束后才开始原逆序清理；日志阻塞不延迟保护、停止通知或新的有期限观察。该日志panic或Goexit记录固定ErrStopObservation，独立清理仍继续，异常正文不进入日志，原停止首因保持不变。TaskSupervisor.Wait仅证明自己的任务及通知调用实际完成，应用控制面输出和资源关闭继续由Application.Shutdown及Report.Closed证明。

## 生命周期阶段观察

Application、ServiceRunner和Batch的`Lifecycle()`返回原应用的独立`LifecycleSnapshot`。Components按冻结准备顺序排列，包含进程内ComponentID、Name以及固定五阶段：prepare、start、stop_admission、drain、close。空回调也沿阶段记录成功；尚未进入的阶段为LifecyclePending、Attempts为0。最多1024个组件、每组件五个状态，不保留无限尝试历史或原始错误正文。

每次进入先记录StartedAt和Running，回调正常返回后记录CallbackFinishedAt及LifecycleSucceeded或LifecycleFailed；阶段日志仍阻塞时Running保持true，FinishedAt仍为零。原阶段栈真实退出后才清除Running并记录FinishedAt。观察异常设置ObservationFailed，已经形成的正文结局保持不变；正文未返回时为LifecycleInterrupted。Component生命周期回调仍不得使用Goexit，这个诊断状态不替代正常退出合同或授权释放依赖。

失败重试覆盖该阶段最近一次状态，并把Attempts饱和递增，计数不会回绕；每个阶段分别保存自己的最近结果。完成一次Close的阶段状态不证明其它组件已关闭，仍须检查Report.Closed或运行器ResourcesClosed。快照按各阶段短锁逐项复制，不执行日志或回调，也不构成跨组件的同一时刻事务；修改返回副本不会影响应用状态。

## 共享绝对停机期限

独立Application默认没有全局停机期限；可在Start之前调用`SetShutdownTimeout(timeout)`配置，零表示不设置期限，正值最大365天，负值或超限拒绝。启动或停止之后不能更改。ServiceRunner和Batch通过各自ShutdownTimeout设置此预算，零值选用30秒默认值。

第一次登记停止意图时才创建一个计时器，并用当前单调时钟固定ShutdownDeadline。保护日志、尚未退出的启动栈或正文、逐项StopAdmission、Drain和Close都消费同一段经过时间，不从进入下一阶段重新起算。所有Drain收到同一个原context；重试收到的仍是原期限，即使它已经过期。启动失败的内置收尾观察也受该期限限制，不能借用更长的启动预算继续等待关闭。

`Shutdown(ctx)`及运行器Wait的ctx只决定调用者本次观察窗口，不取消或延长原Drain预算。预算耗尽不能证明任务已经退出：Drain返回错误时保留当前组件及其依赖，错误进入有界历史；业务实际结束后可以再观察或重试，成功关闭也不清除历史期限错误。Drain应先核对是否已经真实完成，已经完成可以返回nil，不能把context取消当作释放仍被使用资源的证明。

StopAdmission、Close、同步日志及不遵守context的正文均没有强制中断承诺。期限耗尽后仍在执行的回调继续持有资源；完整进程退出由宿主策略负责。Report、ServiceReport和BatchReport中的ShutdownDeadline只提供原截止点的独立观察，零值表示未开始或未设置期限，不是跨进程权威。实际关闭和完成通知发布后释放计时器，原截止点仍保留在报告中。

## 一次性业务停机任务

`ServiceOptions.ShutdownTasks`和`BatchOptions.ShutdownTasks`接收最多256个`GracefulShutdownTask`。每项显式提供Name、Priority和非nil的Run(ctx)，名称使用1至128字节小写ASCII字母、数字、下划线、连字符或点，应用内唯一。构造时复制声明，按Priority升序排列，同优先级保持输入顺序；运行中不能追加或替换。

```go
options := napp.ServiceOptions{
    ShutdownTimeout: 30 * time.Second,
    ShutdownTasks: []napp.GracefulShutdownTask{
        {
            Name:     "flush-buffer",
            Priority: 10,
            Run:      flushBuffer,
        },
    },
}
```

flushBuffer由宿主提供，签名为func(context.Context) error，用于一次性业务收尾。动作可以借用仍受保护的底层资源，必须等待自己派生的工作；不能关闭由组件拥有的资源，也不能等待当前运行器或任务组自身完成。静态非空组或UserHook预留组占一个额外组件名额，`napp.shutdown.tasks`是保留名称；其依赖全部输入组件的边也计入16384条总量，初始化和Batch内部工作组件继续占各自名额。

Service先排干受管任务，再关闭initializer，随后执行业务停机任务，最后关闭显式资源；因此动作不能依赖已经由initializer.Close释放的对象。Batch先等正文及其日志真实退出，再执行业务停机任务，随后关闭initializer和显式资源。两种模式都沿依赖图保护动作所借用的显式资源。只有组Prepare实际进入才授予动作执行资格；启动前停止或更早的资源准备失败会把全部动作标为Skipped，不调用正文。

组开始时，从首次停止的原绝对期限中一次扣除尾部预留：剩余时间的十分之一，最少100毫秒、最多1秒且不超过剩余时间。每项得到当前组余量除以尚未开始项数的子期限，不重复扣除尾部预留。期限不足时，未开始项标为Abandoned；正在执行的动作会收到context取消。Go无法强制中止任意goroutine，组仍等待原正文、defer和终态日志实际结束；忽略取消的动作可能消耗后续项的全部份额，尾部预留也不保证底层Close按时完成。

动作只执行一次。普通错误、panic、Goexit和超时分别记录Failed、Panicked、Exited和TimedOut，单项失败不阻止仍有预算的后续动作；panic和Goexit只保存固定错误，不记录异常正文。错误进入应用有界次要历史，不改变Service首次停止原因或成功Batch的退出码。组真实完成后允许继续关闭资源；之后资源Close失败可重试，但动作不会重跑。观察超时仍保留原组责任，后续Wait不能延长动作期限。

`ShutdownTasks()`返回独立`GracefulShutdownReport`。Entered表示组Prepare已进入，Started表示原关闭协调器已受理，Deadline是扣除尾部预留后的组期限。Tasks包含固定ID、名称、优先级、子期限、业务结局、错误及Started/Finished。已开始项的Finished晚于真实正文、defer和终态输出；未开始项可先发布Skipped或Abandoned，组Finished仍等待汇总日志退出。Pending只计算未形成终态的项，不能替代组Finished，组Finished也不能替代应用ResourcesClosed。

日志通过nalog.For("napp")输出固定组和任务身份，不输出名称、错误正文或panic值；计划拒绝使用固定限频与恢复事件。同步输出阻塞时继续保留依赖，输出panic或Goexit记录ObservationFailed并收回真实执行责任，不遗失完成通知。

## 动态依赖就绪与业务准入

`NewReadinessRegistry`冻结最多256个依赖，`Contributor(name)`只取得已有项的更新能力，不会新增目录。组件名称沿256字节资源身份规则，依赖名全局唯一，使用1至128字节小写ASCII字母、数字、下划线、连字符或点。每项冻结是否关键、连续失败和恢复阈值，以及新鲜度窗口；两个阈值必须大于零，StaleAfter为零时不检查新鲜度，正值最大365天。

```go
readiness, err := napp.NewReadinessRegistry([]napp.ReadinessDependency{
    {
        Component: "database",
        Name:      "database-primary",
        Policy: napp.ReadinessPolicy{
            AffectsReady:      true,
            FailureThreshold:  2,
            RecoveryThreshold: 2,
            StaleAfter:        30 * time.Second,
        },
    },
})
if err != nil {
    return err
}
if err := app.AttachReadiness(readiness); err != nil {
    return err
}
primary, err := readiness.Contributor("database-primary")
if err != nil {
    return err
}
```

AttachReadiness必须在Start之前，同一个应用可重复绑定同一目录，但不能替换目录。目录一旦绑定便不能交给另一个应用，即使前一个应用已经关闭；新实例需要新的目录与贡献者。绑定不会自动创建探测任务，宿主在自己的受管监测循环中调用`primary.Observe(state, reason)`；监测必须保留实际探测及日志责任，随所属任务真实排干。

| 观测 | 发布规则 | 对聚合的影响 |
| --- | --- | --- |
| DependencyUnknown | 初始状态；主动上报时按连续失败计数 | 关键项阻止就绪，非关键项降级 |
| DependencyReady | 达到RecoveryThreshold才发布 | 允许就绪 |
| DependencyNotReady | 达到FailureThreshold才发布 | 关键项阻止就绪，非关键项降级 |
| DependencyDegraded | 立即发布并清零成功、失败连击 | 仍允许就绪，结果标记Degraded |

原因使用ReadinessUnobserved、ReadinessHealthy、ReadinessProbeTimeout、ReadinessWatchStale、ReadinessUnavailable、ReadinessDegraded固定枚举，不能传入动态错误文本。每次有效Observe以当前单调时间刷新新鲜度并替换旧租约证据；未达阈值时仍保留此前发布状态。Snapshot和业务准入每次复验新鲜度，等于或超过期限即失效。关键过期项为NotReady，非关键过期项为Degraded，原因统一为WatchStale。计数器和诊断Revision饱和，Revision不作为租约或业务顺序凭据。

`ObserveReadyUntil(deadline)`记录带绝对期限的证据。deadline必须携带由time.Now保留的Go单调时钟部分，最远365天；解析、序列化、UTC或Round等操作去掉单调部分的时刻会被拒绝。宿主传入原权威的最早失效时刻，不应在排队后重新计算一个更晚的期限。已经过期的证据立即阻止关键依赖就绪，即使尚未达到连续失败阈值。此方法只记录证据，不获取或续租外部控制权。

`app.IsReady()`与`app.Snapshot().Ready`合并生命周期和已绑定依赖；`readiness.Snapshot()`只报告依赖，空集合Ready不代表应用已启动。快照按名称排序，在同一个目录读锁和单调时刻下计算，不执行网络或日志I/O。仅观察快照不能授权稍后的副作用。

业务入口使用`app.Admit(accept)`，在生命周期Gate与依赖目录读锁内复验并登记短本地受理动作；依赖不就绪返回ErrDependenciesNotReady。accept不得执行业务正文、I/O或重入Application、Gate、ReadinessRegistry。受理后的外部动作仍须复验自己的租约、事务或权限。日志在锁外执行，不能延迟已经发布的不就绪状态。

原`Gate`仍只表达生命周期许可，Service任务监督和调度启动可以先激活健康监测；它们不会因依赖初始Unknown而永远无法启动。需要动态健康约束的具体业务入口必须显式改用Application.Admit，AttachReadiness不会自动改造现有Runner、listener或组件内部准入。动态依赖恢复可再次允许业务，普通健康失败不会自动调用Application.Fail；关键任务实际退出仍沿原Service监督合同撤销生命周期资格。

## 进程终止信号

`StartProcessSignals(ctx)`显式注册本包唯一的`SignalBroker`，完成操作系统订阅后才交付。Unix监听`SIGINT`与`SIGTERM`，其它平台监听`os.Interrupt`；实际操作系统能否发送相应信号仍受平台限制。监听独立于Service任务和Batch正文，不需要应用已经就绪。需要覆盖启动阶段时，宿主先建立信号控制面，再开始资源准备；控制面ctx应覆盖整个应用及收尾寿命。

`Next(ctx)`取得首个信号及首次重复信号，`SignalEvent.Repeated`区分两者；每个事实最多交付一次，同一时刻仅允许一个Next，竞争返回ErrSignalWaitBusy。后续信号只增加饱和的Received计数，没有逐条历史或无界队列。操作系统与os/signal可能合并或丢弃突发信号，Received只表示本控制面实际接收次数。Snapshot保留First、Repeated及计数，不消费事实，也不代表应用资源已经退出。

控制面固定使用一个读取任务和一个日志任务，原生通知缓冲为2，两份合并唤醒缓冲各为1。日志堵塞期间读取者仍可记录重复信号，Next不需要等待首条信号日志。所有诊断沿`nalog.For("napp")`输出固定信号分类及进程内owner身份，不输出原始系统对象；并发输出的物理顺序不授予业务执行顺序。

`StopAdmission()`无I/O撤销新接收资格并通知读取任务退出；父ctx取消也会停止订阅。`Wait(ctx)`只观察，`Shutdown(ctx)`先停止再观察。真实完成包括os/signal.Stop返回、构造输出、已受理Next的退出输出及控制面终态日志；等待超时不会释放本包唯一监听名额。ReaderFinished只证明读取者已经解除自身订阅，Closed才证明全部原控制责任结束；观察异常保留Failed并通过ErrSignalObserver报告。停止后Next拒绝交付，原事实仍可读取Snapshot。

包级`StartProcessSignals`只观察信号：宿主取得首个信号后调用自己的应用停止流程，并在实际收尾结束后关闭控制面，自行决定重复信号与退出码。它不调用os.Exit、不自动停止Application。所有入口都不接管其它包的信号订阅，不调用signal.Reset；唯一性仅限本包，同进程其它os/signal监听者仍各自负责生命周期。

进程入口可以显式调用`runner.StartProcessSignals(ctx)`或`batch.StartProcessSignals(ctx)`，将同一有界控制面绑定到对应运行器。绑定在读取任务启动前完成，不需要另外调用Next或转发停止请求；要覆盖启动，应先建立此控制面，再调用Run。普通Run和包级信号入口仍保持嵌入式行为。Snapshot.TargetOwnerID关联目标应用，零表示未绑定。

尚未停止时，首个信号与其它停止原因在同一个控制锁下裁决，先关闭Gate、固定StopSignal和原停机期限，再请求取消。Service的Signal记录首信号，正常信号停止ExitCode为0。Batch以正文终态发布和信号登记的先后为准：首信号先到时，报告Signal、BatchCanceled、ErrBatchInterrupted以及130（SIGINT）或143（SIGTERM）；原正文迟到返回nil也不能改成成功。正文的实际错误仍保留，WorkFinished和ResourcesClosed继续独立报告。Run之前中断Batch会永久撤销其正文资格。

应用已在停止或Batch正文已形成终态时，再收到信号就强退，包括先由RequestStop、启动失败或关键失败触发收尾的情况。一般退出码取当前信号的130或143；Batch正文已经先成功完成且没有被首信号中断时，收尾期间强退保持0。RunFinished与ResourcesClosed都已成立后，迟到信号不再触发本策略。`ShutdownSignal.ExitCode()`只计算固定信号码，不执行退出。

强退由独立读取任务执行os.Exit，不等待业务正文、defer、Close或普通日志。原日志任务会尝试输出固定signals_force_exit事件，读取者最多给10毫秒输出机会；堵塞、异常或进程调度可能使该事件未落盘，强退不保证日志完整，也不执行业务defer。ForceExit及ForceExitCode只是强退裁决的瞬时观察，不能证明资源已经关闭。此策略不因首次停机预算耗尽而自动杀进程，仍需宿主显式退出或后续信号。

绑定控制面的读取或日志任务异常会先保护目标应用并记录ErrSignalObserver；首次业务原因保持不变。Batch尚无停止原因且正文未形成终态时，控制失败成为主失败，报告BatchFailed和退出码1，迟到nil不能抹去；正文已先成功时只追加收尾错误。正常StopAdmission、Shutdown或订阅ctx取消只解除本订阅，不自动停止目标。宿主须持有broker覆盖真实收尾，不能因为Run返回Pending就撤销强退通道；确认RunFinished和ResourcesClosed后再Shutdown broker，最后关闭日志系统。不得把信号、等待期限或ReaderFinished解释为正文已经终止。

## Service 静态任务监督

`NewService(components, tasks)`返回原有Application和TaskSupervisor，在组件计划中加入依赖全部输入组件的固定任务owner。应用仍使用Start和Shutdown；任务观察器只提供Snapshot与Wait，不取得资源关闭权。组件最多1024个，输入依赖边合计最多16384，任务最多`MaxManagedTasks = 256`。组件及任务名称沿256字节资源身份规则，任务名在本集合内唯一；`napp.service.tasks`是保留的内部组件名称。计划在任何资源回调之前完整校验并复制，任务必须明确角色及非nil正文。

```go
app, supervision, err := napp.NewService(components, []napp.ManagedTask{
    {
        Name: "orders",
        Role: napp.CriticalTask,
        Run:  runOrders,
    },
    {
        Name: "warmup",
        Role: napp.BackgroundTask,
        Run:  warmCache,
    },
})
if err != nil {
    return err
}
if err := app.Start(startupContext); err != nil {
    return err
}
state := supervision.Snapshot()
```

components、两个`func(context.Context) error`正文和startupContext由宿主提供；state是有限的任务观察。正文可以使用显式组件在Prepare中取得并保留的业务句柄。任务owner自动依赖全部输入组件，因此任务真实退出之前不会关闭这些依赖。

Start只登记固定数量的执行责任，不把启动context作为任务永久预算。一次最多建立256个任务goroutine及一个激活调用；正文同时等待组启动观测和全应用Activation，再通过共享Gate与组停止状态复核准入。启动成功不保证常驻任务未来不会退出；Activating还可反映正在输出的组启动观测。任一组件启动失败时，任务正文不会取得业务资格，已经登记的责任仍须真实排干。

| 角色 | 应用运行期间退出 | 应用已经停止之后退出 |
| --- | --- | --- |
| CriticalTask | 正常返回、错误、panic或Goexit均表示常驻职责提前结束；先停止同组新正文并撤销共享准入，再登记Application.Fail及持续收尾 | 保留实际结局，不重复触发关键失败；直接返回context.Canceled记为正常取消 |
| BackgroundTask | 正常返回只记录完成；错误、panic或Goexit记录失败结果，应用继续运行 | 保留实际结局；直接返回context.Canceled记为正常取消 |

关键退出的错误包含ErrCriticalTaskExit；panic和Goexit分别使用固定ErrManagedTaskPanic及ErrManagedTaskExit，不保留panic正文。普通业务错误仍由结果Err交付宿主，默认日志只包含本地task_owner_id、task_id、角色、固定结局和关键性，不输出任务名或错误正文。任务执行失败以ERROR记录，记录级别本身不等于应用已失败。

停止首先取消任务预算。正文必须等待自己派生的子操作，goroutine没有强制终止承诺；真实Run、defer、关键故障通知及终态日志结束之前，Remaining不会减少，依赖Drain不会通过。Application.Fail自身的观测异常也会继续登记应用收尾，不能因日志异常漏掉关闭责任。后台任务的结果日志异常记录ObservationFailed，不把可降级任务提升为应用主失败。

Snapshot的Tasks是最多256项的独立结果列表，Outcome表示正文结局，Finished表示该任务的报告责任也已结束。TaskSupervisor.Closed只表示全部任务、组激活及终态日志完成；应用资源是否关闭仍看Application.Snapshot。集合只保留每个任务的一份原错误引用，不限制业务闭包或单个错误对象自身的内存。

`supervision.Wait(ctx)`不发出停止请求。它等待真实集合结束，然后返回任务业务错误及可选ErrTaskObservation；取消等待可再次观察。尚未启动且未收到组停止时返回ErrNotReady。Background任务失败可以使该Wait返回错误，同时Application仍处于可用状态；应用内部Drain只依据真实退出证明，关键主失败由Application单独保留。关闭整个Service使用`app.Shutdown(ctx)`，不能在任务正文内无限等待自身所属集合或应用排干。

这是启动前固定的任务集合，不提供动态注册、重启策略、进程信号接管或外部goroutine追踪。原Component生命周期回调的Goexit限制仍然适用；任务Run是另外受监督的执行边界。未进入Prepare便关闭的应用没有启动该任务owner，此时使用应用关闭报告，不把未启动集合当成已运行的监督器。

## Service运行入口

`NewServiceRunner(components, initializers, tasks, options)`在一个owner内组合显式资源、静态初始化屏障和受管任务。资源、依赖、initializer与任务容量沿前述工厂边界；它独占应用的单次启动和收尾，不向调用者暴露另一个Application启动入口。`Gate()`用于显式调度接线，`AttachReadiness(registry)`在Run之前绑定依赖，普通业务使用`Admit(accept)`，`TaskState()`返回有限任务结果。

```go
runner, err := napp.NewServiceRunner(components, initializers, tasks, napp.ServiceOptions{
    StartupTimeout:  30 * time.Second,
    ShutdownTimeout: 30 * time.Second,
})
if err != nil {
    return err
}
report, err := runner.Run(lifetimeContext)
```

components、initializers、tasks和lifetimeContext由宿主提供。Run在调用栈中执行资源准备和启动，所有任务按原Service规则等待全局许可。没有任务或全部Background任务已经完成时，服务仍等待停止；运行期Critical退出沿Application.Fail保护应用。Run只受理一次，并发或后续调用返回ErrStarted。

ServiceOptions两个预算均默认30秒，允许正值最大365天。启动前建立一个独立控制任务，监测服务寿命取消、启动期限与应用首次停止。启动期限覆盖资源启动及其同步输出，即使最终准入开放日志堵塞，也会先关闭Gate并登记StopStartupFailure；实际启动回调和defer仍占有屏障，资源不能提前释放。启动栈已经返回后不再应用该期限，Prepare/Start阶段context不会成为任务的永久寿命。

Run的ctx取消表示宿主请求正常停止，RequestStop也无I/O地提出相同请求。Shutdown在已运行时先请求停止再观察；在Run之前调用会永久占用运行资格、保持零资源启动并完成收尾。仅先调用RequestStop仍允许后来的一次Run观察已停止实例，但不执行资源回调。Wait不取消服务，Run与Shutdown均未受理时返回ErrNotReady。

首次停止原因按原Application规则保留。ServiceReport.StopReason及PrimaryErr表示业务首因：尚未停止的ExitCode为-1，StopRequested为0，启动或关键失败为1。LifecycleErr、Pending和ResourcesClosed独立报告资源情况；正常停止后关闭失败仍为0，但Run/Wait的error仍包含次要错误。停止引起的迟到启动取消也可能进入LifecycleErr，不能只凭返回error改写原退出码。

ShutdownTimeout从首次停止意图登记开始计时，原Run收尾使用同一个绝对期限，启动栈迟到返回不会获得新的完整预算；它不截断启动回调、任务、控制日志或Close。原Run只观察首次停止尝试，不自动重试已失败的Close。RunFinished晚于固定控制任务、当次资源观察和最终日志；它与Started均不能代替ResourcesClosed。未关闭资源保留在原owner，后续Wait或Shutdown可使用新的观察窗口，但Drain仍受原期限约束，已经释放的资源不会再次Close。

控制日志或启动栈异常使用固定ErrServicePanic、ErrServiceExit或ErrServiceObservation，不保留panic正文；异常仍先保护再登记清理，不能把主动清理取消误记为正常首因。Goexit无法返回原调用者，独立Wait仍可观察原RunFinished和资源状态。Component生命周期回调仍必须正常返回，不能以这些异常收尾措施替代其合同。

Run不自动注册进程信号、不调用os.Exit；运行期不新增任务或实现重启策略。进程宿主可显式调用runner.StartProcessSignals启用上述停止与强退策略，或使用包级StartProcessSignals自行转发RequestStop；两者都必须保留控制面至实际收尾结束。日志系统由宿主初始化，并在所有运行器和控制面输出实际结束后关闭。

## 受管 gRPC 监听器

把已经冻结的 [`nagrpc.ServerPlan`](../nagrpc/README.md) 传给 `ServiceOptions.GRPC`。运行器在初始化回调和显式组件启动成功后绑定端口，由关键任务等到应用门禁开放才开始接流。`GRPCSnapshot()` 可读取绑定地址、监听阶段和正在处理的 RPC 数量。尚未绑定或未配置时返回 `false`。

`InitializerReadiness()` 包含固定的 `napp.grpc.listener` 条目。监听器开始接流后该条目就绪，新入站 RPC 和 `ServiceRunner.Admit` 同时复验应用门禁与关键依赖。监听器意外退出时，关键任务触发应用停机。停机撤销新调用资格，在已受理的调用和传输真正退出后才释放依赖。

应用停机截止时间与监听器自身的排干截止时间，先到者触发传输取消。处理器若仍在执行，依赖继续保留，宿主可用 `Wait(ctx)` 继续观察原收尾责任。

生成服务需要在业务登记阶段装配时，传入 `ServiceOptions.GRPCConfig` 和 `UserHook`，在该回调内调用 `hook.RegisterGRPCService(nagrpc.Service{...})`。配置和固定计划二选一。业务登记关闭后，运行器在组件准备和初始化之前复核完整服务目录、方法策略及反射。登记窗口关闭、应用已请求停止或未配置分阶段 gRPC 时，调用会被拒绝。仅提供标准健康服务时，设置 `GRPCConfig.HealthOnly` 即可。

使用配置绑定的秘密材料时，调用 `snapshot.GRPCTLS(ctx, options)`，将得到的接收资源赋给 `nagrpc.ServerConfig.TLS` 后再构造监听计划。服务端 TLS 需要证书和私钥的 `secret://ID` 引用，mTLS 还需要客户端信任根引用。材料必须来自该配置绑定的同一代快照。引用、证书配对、期限或材料读取失败时返回错误。

启用 TLS 的监听器还发布 `napp.grpc.tls-certificate` 就绪条目。进入 `ServerConfig.TLSCertificateWarning` 窗口时，应用保持服务并报告降级。证书到期后，新业务立即失去准入资格，关键任务触发停机，已受理处理器按正常停机合同排干。轮换时，监督任务从新握手使用的原子身份读取到期时间。

暂时资源不足导致连续接流失败至少一秒时，监督器撤销 `napp.grpc.listener` 的就绪资格并保留原端口。受管应用用限时本机 TCP 探测促成真实接流。恢复必须由原监听成功接受连接确认，随后重新开放依赖该就绪条目的新业务。

从配置文件装配时，调用 `snapshot.GRPCServerConfig(ctx)` 读取求值后的 `grpc` 对象，提交给 `ServiceOptions.GRPCConfig`。缺失对象时返回 `nil`，空对象默认绑定 `127.0.0.1:50051`。监听地址、容量、消息、连接计时、证书和方法约束采用明确类型，时间字段以毫秒配置。反射由 `reflection.enabled` 控制。方法策略使用生成 RPC 的完整路径，配置宿主须启用 [AllowLiteralKeys](../naml/README.md#显式字面对象键) 以原样保留路径中的点。TLS 引用从本代已绑定的秘密材料准备。未知字段或当前传输无法应用的选项会导致准备失败。

`max_concurrent_streams` 设置 HTTP/2 每连接公布的流数，`concurrency_limit_per_connection` 设置每连接实际业务 RPC 并发。显式流数需覆盖业务并发上限。

`initial_stream_window_size` 和 `initial_connection_window_size` 指定静态流控目标，单位为字节。`max_frame_size` 的范围为 16384 至 65535 字节，缺省 16384。`http2_max_send_buffer_size` 的范围为 1 至 1048576 字节，缺省 65536。`http2_max_pending_accept_reset_streams` 与 `http2_max_local_error_reset_streams` 各允许 1 至 1024 条记录，缺省各 20，按每连接分别约束未接纳流的取消和本端协议错误。上述设置由绑定时的配置冻结。

受管 gRPC 的 `napp_grpc_*` 指标自动进入本应用的统一 Prometheus 与 OTLP 来源。监听指标记录运行状态、连接数、接流错误和停滞时长，TLS 监听同时记录当前证书链的最早到期时间。方法指标使用启动目录的 `service`、`method`、`rpc_type`，拒绝和完成分别附加固定 `reason` 与 `outcome`。端口绑定前审计方法目录和全部标签组合，gRPC 目录最多预留 20000 条序列，并受统一出口的总预算约束。

`grpc.authority` 可声明发现客户端验证的 DNS 名或 IP。应用和监听器都具备当前服务资格时，`GRPCDiscoveryEndpoint()` 交付用于注册的端点快照。注册提供者使用监听器实际端口，通配绑定时应按自身网络范围选择对外可达地址。

`ServiceOptions.ShutdownTimeout` 至少覆盖 gRPC 监听的 `DrainTimeout` 和 2 秒应用收尾时间。使用注册提供者时再预留 3 秒摘流，内置 Nacos 注册按 3 秒和声明的注销时长中的较大值预留。显式预算不足时构造运行器即返回 `ErrGRPCShutdownBudget`。省略时取 30 秒与最低要求中的较大值。实际排干仍受应用首次停止时固定的绝对期限约束。

`ServiceOptions.GRPCRegistration` 可以把实际 gRPC 端点交给注册提供者。注册使用原启动剩余期限，收到确认后发布 `napp.grpc.registration` 就绪。未配置 `AdvertiseHost` 时使用实际绑定的具体地址。通配监听需要指定对外主机。停机先撤销应用的新 RPC 资格，再在全局剩余期限和 3 秒中的较早期限内摘流。摘流操作退出或其期限耗尽后停止监听。注册应答缺失时仍尝试按同一实例摘流。

启动期限到达且已开放的 gRPC 传输仍缺少必需注册确认时，运行器以 `StopCriticalFailure` 停止。首因支持同时识别 `ErrGRPCRegistration` 和 `context.DeadlineExceeded`。原注册任务继续持有提供者调用和实例摘流，直到真实退出。

设置 `GRPCRegistrationOptions.Health` 后，注册提供者须同时实现 `GRPCRegistrationHealthProvider`。默认每轮结束后等待 5 秒再回查，单轮期限为 3 秒。确认实例缺席时默认标记降级，启用 `Critical` 时暂停新 RPC。查询失败标记探测降级，下一次成功可重新确认就绪。回查只观察注册事实。停机取消回查，等原调用退出后注销同一实例。

用 `NewNacosGRPCRegistration` 把 [Nacos 命名客户端](../nanacos/README.md) 接入应用。应用使用实际 gRPC 端口和固定协议元数据发布临时实例，默认每 5 秒续约。续约与健康回查各用自己的短期限，在原任务内顺序执行。续约确认实例缺席时才按同一身份重新登记。每个实例需使用独占的发布地址和端口。停机取消尚未完成的维护操作，等待原调用退出后再执行限时注销。

使用同一启动文件管理内置 gRPC 监听时，将 `listener_ref` 设为 `grpc`，调用 `DiscoveryEligibilityPlan.NacosGRPCRegistration(name)`。用计划的 `Registration()` 给本地资格组件登记同代策略，用 `NewClient` 装配命名客户端，再将 `Bind` 返回的计划交给 `ServiceOptions.NacosGRPCRegistration`。同一监听只选择一种注册策略。绑定后根据实际端口和传输身份生成协议元数据，显式公告 IP 和端口同时约束注册地址与协议端口。

受管注册只在实际 gRPC 监听开始接流后提交。远端归属和健康确认分别满足启动及运行期就绪策略。管理员删除、停用或改变归属后，原任务撤销就绪且没有重新登记权限。正常停止取消心跳并确认清理原实例，已有 RPC 由其监听器实际排干。

用 `NewConsulGRPCRegistration` 把 [Consul agent 与一致目录](../nadisc-consul/README.md) 接入同一 gRPC 计划。选择目录中已经绑定的服务别名，并在使用通配监听时显式提供发布 IP。应用用实际监听端口及 gRPC 协议元数据登记，在同一启动期限内等待 agent 与目录都确认健康。TTL 模式由应用定期上报本地资格，HTTP 模式由 agent 调度独立的业务探针。探针应依赖应用自身的服务状态，避免等待由它提供的注册就绪。

运行中，维护、已确认缺席或权限丢失会撤回注册就绪。暂时查询失败保留上一份有效证据至原截止点。本地依赖失权时先关闭业务受理，再注销原实例。只有确认完成的本地注销才可在本地资格恢复后重新提交，已经确认的远端删除或未决写入继续保留阻断。停机沿原任务的共享预算撤销同一实例。

## Service业务登记窗口

ServiceOptions的可选`UserHook`在所有显式资源Prepare之前运行一次，收到原启动context和`ServiceHook`。回调通过`RegisterInitializer(spec)`登记动态初始化声明；静态声明仍在NewServiceRunner构造时校验，动态项可以依赖静态项或随后登记的动态项。静态项需要在构造时自成完整声明集合，不能依赖尚未登记的动态名称。

```go
options := napp.ServiceOptions{
    UserHook: func(ctx context.Context, hook *napp.ServiceHook) error {
        return hook.RegisterInitializer(napp.Initializer{
            Name: "catalog",
            Factory: buildCatalogInitializer,
        })
    },
}
```

buildCatalogInitializer由业务提供，签名沿Initializer.Factory。窗口接收声明及显式业务资源移交；初始化器自己的资源获取可以放入条件工厂或阶段，并沿原实例Close、清理登记或受管资源合同移交。UserHook自身取得但未交付的外部资源仍由业务负责，登记声明不自动接管回调捕获对象的关闭权。回调须协作取消、等待自身派生操作并正常返回；不得用Goexit结束。

静态和动态初始化合计最多256项，名称全局唯一，单项模式、依赖数量及工厂互斥规则沿原初始化合同。每次登记冻结名称、依赖和回调；重复、容量或非法元数据拒绝时不修改既有集合。回调返回先永久封口，再等待已受理登记及其同步日志真实退出，旧窗口引用继续拒绝。已提交声明不会因登记日志异常而撤回，但异常仍使原启动失败，尚未执行的工厂不会因此获得运行资格。

封口后统一检查依赖存在性；没有条件工厂时也检查完整环。条件工厂在显式资源Prepare之后选择实际启用集合，再复验启用依赖及环，沿原三轮屏障执行。UserHook错误、未声明依赖或可提前判定的环会阻止显式资源Prepare；动态Hosted项继续支持任务暂存、就绪登记及初始化资源。

非nil窗口预留`napp.service.hook`、`napp.initializers`和`napp.shutdown.tasks`，并保留原任务监督组件；显式组件最多1020个。所有显式组件增加对窗口的一条依赖，新增边及初始化、任务组的边都计入原16384总量。窗口、资源、工厂与阶段共享同一个原启动预算，等待超时仍保留真实回调、defer及日志责任。窗口不支持运行期重新开放，Batch继续使用有限workload入口。

UserHook还可调用`RegisterShutdownTask(task)`，与ServiceOptions.ShutdownTasks共同构成原业务停机组。两类声明共享256项额度和canonical128名称空间，正文必须非nil；登记冻结名称、优先级和回调，旧窗口、停止或过期请求拒绝。回调返回先封口并等待全部受理日志，再按优先级升序冻结执行顺序；同优先级静态项在动态项之前，各自保持输入或实际受理顺序。

每项的ID在登记成功时固定，后续优先级排序不改动已有ID；ShutdownTasks报告在窗口开放期间可看到尚未排序的Pending项，封口后按实际执行顺序返回，终态日志的task_id始终对应同一ID。任务继续沿一次性执行、公平子预算、真实defer等待及次要错误合同，不另建执行器或预算。UserHook或更早资源Prepare失败、任务组尚未进入Prepare时，已登记动作明确为Skipped，不运行正文；预留但最终没有动作的组只等待真实终态观察完成。

`RegisterTask(task)`在当前UserHook接收ManagedTask，与静态输入及Hosted暂存任务共用同一个TaskSupervisor、名称空间和256项额度。名称沿ManagedTask的256字节规则，角色必须明确为CriticalTask或BackgroundTask，Run不能为nil；登记冻结名称、角色及正文，成功只取得名额，不开始执行。

全部初始化和组件Start成功，且原任务组及应用共同发布启动许可后，登记正文才收到独立任务寿命context并开始运行。两种角色都沿此屏障；Critical提前退出触发原应用失败，Background结局只记录在原任务报告中。资源句柄可在后续Prepare或初始化阶段完成接线，正文必须用Handle.Use保留实际借用并等待自身派生工作。停止、旧窗口、重复名称和容量超限继续拒绝登记。

窗口或更早资源准备失败时，尚未启动的原任务集合也由窗口owner停止并等待；结果明确为未Started的TaskCanceled，集合终态日志真实退出前仍保留业务资源。TaskState继续提供原固定任务ID、实际结局、Finished与Closed；观察超时不替代正文、defer或同步日志完成，也不会启动替代执行。

## Service业务资源

UserHook取得业务资源后，可通过`RegisterServiceResource(hook, name, value)`交付普通资源，或通过`RegisterManagedServiceResource(hook, name, value, close)`同时交付值和非nil关闭回调。两类资源合计最多`MaxServiceResources = 256`项，与动态初始化声明分别计数，并共享全应用16384项资源上限。名称沿256字节UTF-8规则，在业务资源内唯一；普通和受管登记不能以类型或清理方式区分同名条目。

```go
if err := napp.RegisterManagedServiceResource[CatalogReader](hook, "catalog", catalog, func(ctx context.Context, _ CatalogReader) error {
    return catalog.Close(ctx)
}); err != nil {
    return errors.Join(err, catalog.Close(startup))
}
```

hook、startup、CatalogReader及catalog由宿主提供。成功发布与逆序清理责任在同一临界区提交；之后UserHook失败或登记日志异常也不会遗失已交付资源。错误返回不发布值或动作，调用方仍负责未交付资源。普通资源仅撤销借用，不隐式调用Close；受管资源由框架独占调用close，不应由组件或Initializer.Close重复关闭。

后续组件Prepare及初始化阶段可用`LookupServiceResource[T](scope, name)`取得同代精确类型Handle。窗口已被固定为所有显式组件的前置依赖，查找继续沿Lookup的直接依赖和精确T校验，不会扩大接口或回退到其它同名来源。Handle可交给后续受管任务，在Use内按原同步借用合同访问；任务与组件收尾时业务资源仍保持存活。

Service先排干任务和初始化，再关闭业务停机任务与显式组件，最后按登记逆序退役并关闭UserHook业务资源。因此业务资源的close不能依赖后来Prepare的显式组件。每项到达自己的清理位置时先永久撤销新Use，等待既有正文、defer及日志真实退出，再调用close；失败保留当前及更早业务资源供显式重试，已成功动作不会因终态日志异常重复执行。原context不续期，忽略取消或阻塞输出继续保留真实责任。

清理panic、Goexit及终态观察异常分别使用ErrServiceResourcePanic、ErrServiceResourceExit和ErrServiceResourceObservation，原业务错误仍保留在有限生命周期历史中。正常Service停止的首因与退出码不被次要关闭失败覆盖。阶段封口、停止和过期后不允许新登记；资源不支持运行期替换，旧应用Handle不能取得同名新应用的资格。

## SQLite来源生命周期

`NewSQLiteSourceComponent(SQLiteSourceOptions)` 接管宿主已经通过
[`natxsqlite.OpenOwned`](../natx-sqlite/README.md) 准备好的独占owner，以原Source名称作为组件名。
`NewSQLiteSourceResource(options)` 使用同一协议提供BatchResource。声明阶段不打开文件或借出连接；
Owner、可选迁移计划及设置在构造时冻结，后续修改公开指针不能更换实际来源。

SQLiteSourceOptions.Owner必须为已准备且仍开放的原owner。Migration可为空，此时不隐式读取迁移历史。
配置 `SQLiteMigrationOptions{Plan, Settings, ExecutionTimeoutMS}` 后，Plan与Settings必须有效；
锁预算为1至3600000毫秒，执行预算零取30秒，其它值为1至3600000毫秒。只读来源的Apply在移交前拒绝。
三种模式及原生边界见[SQLite迁移运行门禁](../namigrate-sqlite/README.md)。

组件先核对独立SQL域及原Prepare权限，再接管关闭责任并取得外部生命周期保活，在同一原Source上运行门禁。
业务借用、环境事务或其它后端SQL域不能移交owner，拒绝会先保留原业务Root的失败，避免启动清理等待其自身事务。
原Scope、门禁或迁移失败不会发布窄资源；已经接管的owner及保活凭证仍由本组件真实回收。
构造失败、应用计划失败或独立移交资格尚未通过时，owner仍由宿主负责。
同一owner和返回的组件/资源描述只能移交一个应用，不得继续由宿主并行关闭或交给另一个应用。

门禁完成后发布 `Handle[SQLiteSource]`，资源名为 `SQLiteSourceResource`。
消费者声明来源组件为直接依赖，使用 `Lookup[SQLiteSource](scope, sourceName, SQLiteSourceResource)`，
并在Handle.Use内同步调用，不保存或异步泄漏原资源值。窄接口提供Identity、Snapshot、MigrationReport，
受检Run、同步Stream、Transaction、WithConnection、WithExecution、WithTransactionConnection，
以及AfterCommit和AfterCommitOnce；不提供原DataSource、owner、关闭、重新开放、历史写入或维护入口。
连接和行令牌仍受原Native回调作用域约束，SQL错误、真实提交及回滚证据保持，不自动重试。

MigrationReport返回启动报告及是否配置门禁，二者均为独立历史事实。Disabled明确跳过数据库，不能当作历史已经验证；
未配置时标记false。启动Apply只在全部脚本及历史共同确认COMMIT后成功，失败时不开放依赖组件或Batch正文。
已确认的DDL不会因后续组件失败撤销；多个来源不共享原子事务。

应用先关闭整体业务准入，组件StopAdmission无IO保护原Source和文件并启动Native真实关闭。
原生连接和ActiveCalls全部归零时，外部资源回调或终态日志可能仍在运行；组件保活凭证持续保留原文件权威。
Drain先撤销并真实等待全部资源借用与日志，再归还保活，最后等待Native owner.Close确认。
Shutdown观察超时不会释放这些责任，未知Native关闭继续保留原owner及Pending，不以零物理连接或取消声明完成。
Source关闭和当前快照不代替业务整体健康策略；组件不自动注册探针、指标出口、全局来源或配置文件发现。

上述Owner入口只接管明确移交的已有来源，文件打开和初始准备由宿主管理；它不解析DSN，
也不为SQLite提供Inbox、Outbox、Saga持久适配器或跨来源事务。应用整体业务开放仍使用原Gate，
Handle.Use只管理资源借用，允许在后续Prepare中完成受管接线。

### SQLite配置声明计划

`ParseSQLiteSourcePlan(ctx, resolution)` 从同一已求值naml.Resolution读取互斥的database或datasources；
ConfigSnapshot.SQLiteSourcePlan(ctx)同时保留原SnapshotVersion。根级null与缺失等价，不能同时声明两个非null根。
database使用来源名default；datasources须为1至64个唯一来源对象，按名称排序交付，名称为1至128个
ASCII字母、数字、点、下划线或连字符。所有条目必须明确 `driver: sqlite`，不静默过滤其它driver。

```yaml
datasources:
  local:
    driver: sqlite
    sqlite:
      path: ./data/local.db
      create_if_missing: true
      create_parent_directories: true
      wal_autocheckpoint_pages: 1000
    max_connections: 4
    min_connections: 1
    acquire_timeout_ms: 3000
    connect_timeout_ms: 3000
    operation_timeout_ms: 30000
    transaction_timeout_ms: 30000
    stream_idle_timeout_ms: 10000
    max_result_rows: 10000
    max_result_bytes: 16777216
    migrations:
      mode: validate
      lock_timeout_ms: 30000
      execution_timeout_ms: 30000
      allow_dirty: false
```

sqlite对象接受path、两种创建授权、read_only、journal_mode、synchronous、foreign_keys和busy_timeout_ms。
foreign_keys缺省或true；false拒绝。journal_mode只接受wal/delete；synchronous只接受normal/full/extra，
缺失或null时wal取full、delete取extra。连接数和全部Native选项遵守[natx-sqlite](../natx-sqlite/README.md)当前上限；
四种普通期限为1至60000毫秒。独立事务总期限transaction_timeout_ms缺省30000，接受1至3600000毫秒，
映射Native.TransactionTimeout，覆盖取池、BEGIN、正文及提交；每条SQL仍受operation_timeout_ms限制，嵌套不延长根期限。
min_free_bytes缺省64MiB且可为零，max_wal_bytes缺省256MiB且至少4096字节。

max_result_rows缺省10000，接受1至1000000；max_result_bytes缺省16MiB，接受1KiB至64MiB。
来源业务SQL及游标与原Statement各取更小预算，字节包含列、行结构与载荷；内部迁移历史和维护使用独立预算。
stream_idle_timeout_ms缺省10000，接受1至3600000毫秒，对应原来源的同步逐行消费窗口；
每行复制后开始，与原操作截止取早，数据库step不占闲置窗口，消费者和defer真实退出前不释放资源，不提供异步流。
wal_autocheckpoint_pages缺省或null保留Native零值，表示可写WAL采用1000页；显式接受1至2147483647页，
只允许可写WAL，DELETE或只读来源拒绝显式声明。每个实际连接均设置并回读，不代表周期维护或WAL大小硬保证。
业务语句和查询仍须显式声明自己的结果预算。url、schema、connection_topology和其它未知字段拒绝。
字符串、布尔及浮点不转换为整数预算，URI/内存路径、只读创建和只读Apply在文件动作之前拒绝。

migrations可缺席；Fields的Declared区分显式声明，缺省设置为validate、锁及执行各30秒。
显式对象只接受mode、lock_timeout_ms、execution_timeout_ms、allow_dirty；dirty覆盖始终拒绝，
锁与执行均为1至3600000毫秒，显式零值不作为默认。配置计划不包含脚本，也不读取SQL文件。

Fields只交付原版本和完整独立Sources值；修改投影不会更改计划。该入口只投影配置，
不创建工厂组件、准备端、文件、注册表或后台任务，不能把计划当作已经运行或迁移已经绑定。
宿主须先完整绑定受信代码迁移计划，再显式创建来源组件；多个来源仍没有共同DDL事务。
读取、逐节点复制及最终诊断共享首次固定期限，宿主改写公开句柄或延长Deadline不改变原计划。

### 从计划装配SQLite组件

`plan.Components(ctx, bindings)` 将完整配置计划装配成按来源名称排序的Component切片；
`plan.BatchResources(ctx, bindings)` 生成使用同一协议的BatchResource切片。
bindings为SQLiteMigrationBinding，每项以SourceName明确指定配置中的来源，Plan为已经冻结的
namigrate-sqlite.MigrationPlan。代码计划本身没有固有来源名，目标只能来自这份明确登记。

全部登记在任一工厂描述创建之前核对：名称必须属于原配置，最多64项，不重复，不接受nil或零值计划。
合法空计划仍是明确登记。显式配置migrations且mode不是disabled时，缺少登记返回ErrSQLiteMigrationBinding。
未声明migrations且没有登记时不运行门禁；有登记时使用缺省validate策略。
disabled可以没有登记；提供登记时仍验证完整代码计划，再由同源门禁记录停用报告而不执行脚本。

```go
components, err := plan.Components(ctx, []napp.SQLiteMigrationBinding{
    {SourceName: "local", Plan: businessMigrations},
})
if err != nil {
    return err
}
app, err := napp.New(components...)
if err != nil {
    return err
}
```

装配只创建纯内存描述，不打开文件、运行迁移或自动安装组件。宿主显式把返回值交给Application或Batch；
业务消费者须直接依赖对应来源，并在原Prepare中使用资源或绑定Mapper、指标。
每次装配取得独立单次描述；同一描述不能被多个应用共享。计划可再次装配，实际文件权威仍在Prepare时核验，
不能凭配置相同、名称相同或装配成功同时占用同一文件。全部代码句柄在宿主context及日志之前冻结，
交付诊断退出后再核对首次固定期限；失败不交付任何前缀。

全部来源独立执行各自迁移，后续来源失败会阻止业务开放并关闭本应用已取得的来源，
但不会撤销其它来源已经提交的DDL。装配不创建全局registry、健康探针、重载任务或跨来源事务。

### Prepare时打开SQLite来源

`NewSQLiteSourceFactoryComponent(SQLiteSourceFactoryOptions)` 声明固定文件来源，在应用Prepare中同步打开；
`NewSQLiteSourceFactoryResource(options)` 提供同一协议的Batch资源。
Name是组件与来源名称，Source使用完整的natxsqlite.DataSourceOptions，Migration沿用SQLiteMigrationOptions。
构造整体验证并冻结名称、文件和原生策略、池容量及可选迁移，不打开文件，不接受任意宿主工厂或DSN。
只读Apply在任何打开之前拒绝；同一返回描述只能用于一个应用或Batch。

工厂始终持有原DataSourcePreparation，先通过实际Prepare权限及独立SQL域门禁，再取得单次准备资格。
随后同步Open、取得原owner和外部保活，在同一来源完成可选迁移后才发布SQLiteSource。
已有环境事务、借用或其它后端SQL域先保留原失败再拒绝，不能创建文件或恢复原事务提交资格。
消费者和BindSQLiteMapper使用与已准备Owner入口相同的资源、直接依赖及身份合同。

Open尚未交付owner时发生取消、panic、Goexit或文件/原生失败，关闭端仍属于原组件；
原工厂、context、日志及defer实际退出前保持应用Pending，完成后继续真实资源和文件收尾。
Stop无IO停止原准备端及其来源；Drain先真实排干资源借用和终态日志，再归还pin，最后等待原准备Close。
未知Native或文件关闭仍保留依赖，已占用文件的拒绝不取得或关闭其它owner。
多个来源仍按依赖顺序独立准备，后续来源失败不会撤销先前已经提交的DDL。

此入口显式接收固定配置值，不解析应用YAML，不安装全局名称、自动健康探针、指标出口或持久通知适配器。
已准备Owner移交入口与工厂入口择一使用，不能同时管理同一文件owner。

### SQLite原池指标接线

`BindSQLiteConnectionPoolMetrics(ctx, scope, sourceOwners, config)` 在原Prepare中把最多64个唯一
SQLite来源组件接成natxsqlite.ConnectionPoolMetricsSource，空来源列表合法。
scope必须为本应用实际未封口对象，并直接依赖每个来源；config使用Native完整目录和标签域预算，Sources必须为空。
来源名列表和预算在宿主context或日志之前冻结；同名重复、任意Source注入、转发接口或跨应用窄资源均拒绝。
各来源的私有权威必须与原Gate、资源owner及Source身份完全一致，构造和终态复验不执行SQL。

返回值实现nametrics-core.Reader，只提供Catalog及完整Snapshot；可用
`Provide[metrics.Reader](scope, MetricsResource, reader)` 发布为指标资源，再通过BindMetricsReader及
NewMetricsHTTPComponent显式连接受管出口。读者不授Source、owner、关闭或维护权，不保活文件。
停止后原只读读者仍能观察真实物理归还及历史MaxConnections，同名新来源不能替换原统计目标；
受管MetricsBinding退役后则拒绝新的应用资源借用。

每个来源沿[Native原池指标](../natx-sqlite/README.md#原物理池指标)提供total、idle、in_use与配置上限四个gauge。
物理连接、业务ActiveCalls及文件排干是不同事实；真实游标尚未finalize时仍计原Native责任，
已经关闭的闲置C不会因为其它业务回调仍在运行而伪装成活跃连接。
跨来源快照不承诺同一时刻，不自动安装轮询、全局指标、HTTP或健康探针。

### SQLite强类型客户端接线

`BindSQLiteMapper(ctx, scope, sourceOwner, mapper.ClientConfig)` 在消费者实际Prepare窗口内绑定
`namapper-sqlite.Client`。消费者须直接依赖原SQLite来源组件，config.Source必须为空；
原Catalog及可选NativeSlowThresholds、NativeSlowLog、AlertPolicy在任何宿主context或日志之前冻结。
目录中的driver及datasource必须与原来源一致，各政策仍须通过Mapper自身的原目录和阈值校验。
此入口不解析来源配置或自动创建方法目录、通知路由。

绑定只承认本应用来源组件发布的私有权威，同时核对原Gate、资源owner、Source及进程身份。
转发包装、其它应用窄接口、同名伪造来源、值复制或封口后的Scope均不取得准备权限；
拒绝伪造接口前不会调用其Identity等宿主方法。构造及诊断在Handle.Use内保留原来源责任，
终态日志实际退出后再次复验停止和Prepare权限，避免交付迟到客户端。

返回客户端及其查询固定原Source；调用仍使用原Native执行域，包含Decode、缓存、codec、
同步消费、defer及日志的真实责任。客户端不需要每次重新查找来源；宿主仍须通过原应用Gate控制业务准入。
停止后旧client拒绝新调用，不回退到同名新owner，不取得关闭、维护或跨来源事务权限。

## 命名SQL来源组件

`NewSQLSourceComponent(options)`将一个宿主已配置的`*sql.DB`和`natx.SourceConfig`接入统一生命周期。Source.Name同时作为组件名，沿natx的1至128字节字母、数字、下划线、点和连字符规则，区分大小写。构造只校验基本绑定并冻结选项，不发起连接；Prepare使用原启动context探测池，创建独立事务代际，随后以固定`SQLTransactionsResource`名称发布事务接口；按显式容量发布独占会话和普通池连接接口。

```go
component, err := napp.NewSQLSourceComponent(napp.SQLSourceOptions{
    Source: natx.SourceConfig{
        Name: "orders",
        DB: ordersDB,
        MaxTransactions: 32,
    },
    CloseDB: true,
})
// 消费者的Dependencies需包含orders。
transactions, err := napp.Lookup[napp.SQLTransactions](scope, "orders", napp.SQLTransactionsResource)
```

ordersDB由宿主通过所选SQL驱动创建并配置连接上限、连接寿命、TLS及I/O期限；组件不解析DSN、安装全局natx默认池或推断数据库方言。SQLTransactions只提供Run、Conn、Identity和InFlight，由私有实现代理原来源，不包含Close或StopAdmission；必须使用精确接口类型查找，并在Handle.Use内同步使用，禁止保存或异步泄漏原值。长期DAO或存储适配器使用BindSQLTransactions(ctx, handle)取得SQLTransactionBinding：保存句柄与身份描述，每次Run重新借用，Conn只交付当前活跃同源事务连接。旧绑定退役后拒绝新调用，不转向同名新应用。返回的组件描述是单一所有者，不能复制给多个应用共享；新应用需重新构造组件。

Source.MaxSessions默认为0，不发布会话资源；设为1至1024时额外以固定`SQLSessionsResource`名称发布精确`SQLSessions`接口。它只提供WithSession、Identity及InFlightSessions，与事务资源使用同一个原来源代际，容量独立。启用会话要求natx支持的原生MySQL、pq或pgx驱动，以及直连数据库或固定服务端会话的代理；事务级、语句级连接池代理不能用于会话锁。完整SQL、预算、关闭与拓扑合同见[独占SQL会话](../natx/SESSION.md)。

```go
// NewSQLSourceComponent的Source配置需先显式设置MaxSessions。
handle, err := napp.Lookup[napp.SQLSessions](scope, "orders", napp.SQLSessionsResource)
sessions, err := napp.BindSQLSessions(ctx, handle)
err = sessions.WithSession(ctx, func(sessionCtx context.Context, session *natx.Session) error {
    // 会话不隐含SQL事务；保持原会话锁的原子写入使用Session.Transaction。
    var connectionID int64
    return session.Scan("SELECT CONNECTION_ID()", nil, &connectionID)
})
```

SQLSessionBinding为长期适配器保存句柄和原代际描述，每次WithSession重新借用。借用持续到闭包、SQL、Session.Transaction的完整提交或回滚、结果流关闭、实际物理退役及终态日志全部退出；禁止把Session或它的工作泄漏到未等待的后台任务。绑定不暴露Source、Raw、池关闭或来源撤权权限，退役后不转向同名新应用。会话必须传播原context，不能嵌套在普通事务或另一会话中；调用者必须处理绑定拒绝和业务错误。同会话事务不接入SQLTransactions的REQUIRED域或提交后通知。

Source.MaxConnections默认0，不发布普通连接资源；设为1至1024时以固定`SQLConnectionsResource`名称发布精确`SQLConnections`接口，与事务、独占会话共享原Source代际，容量分别计算。实际驱动须为natx支持的原生MySQL、pq或pgx。接口只含WithConnection、Identity及InFlightConnections，不交付Source、原池、Raw、事务或关闭权。

```go
// 创建NewSQLSourceComponent时在Source配置中显式设置MaxConnections。
handle, err := napp.Lookup[napp.SQLConnections](scope, "orders", napp.SQLConnectionsResource)
connections, err := napp.BindSQLConnections(ctx, handle)
err = connections.WithConnection(ctx, func(queryCtx context.Context, connection *natx.Connection) error {
    return connection.Query(queryCtx, "SELECT 1", nil, func(rows *natx.Rows) error {
        if !rows.Next() {
            return rows.Err()
        }
        var value int64
        return rows.Scan(&value)
    })
})
```

SQLConnectionBinding为长期适配器保存原句柄和代际，每次WithConnection重新进入资源借用；不会按名称选择新来源。原预算传播到取池、Prepare、参数求值、读取、宿主Scanner与实际Rows/Stmt关闭。健康完成的连接返原池，失败或异常保守退役，资源借用持续到收尾和终态日志全部退出。只提供受控prepared查询，不隐式BEGIN，不提供自动提交写命令的回滚或影响量门禁；语句可能已经产生的副作用不能因消费失败而撤销，完整边界见[普通池连接](../natx/CONNECTION.md)。

普通借用必须使用独立context，不能嵌套事务、独占会话或另一普通借用。绑定在资源借用的普通取消预检前保留原SQL作用域的拒绝；取消的事务子context也不能让被忽略的跨域调用恢复提交资格。Connection及Rows只能在原闭包内同步使用，不能把连接或子工作泄漏到未等待的后台任务。关闭旧应用后旧绑定拒绝，不转向同名新应用。

StopAdmission无I/O撤销新的外层事务、独占会话与普通借用，已有同源事务仍可嵌套完成。Drain等待取池、业务、物理提交或回滚、连接归还、全部AfterCommit通知、独占会话真实退役及普通借用收尾；观察超时不释放连接池。SQLTransactions.InFlight返回外层事务、独占会话与普通借用之和；SQLSessions.InFlightSessions与SQLConnections.InFlightConnections分别只计对应域。随后资源目录撤销新Handle.Use并等待既有借用和日志退出，最后才进入组件Close。提交未知、回滚证据及通知错误沿natx原合同，不自动重试业务或补偿外部效果。

独占会话结束始终弃置物理连接，不以显式解锁返回值推断可以复用。首次物理关闭未确认会永久停止原来源的新事务与会话，并使Drain保留ErrSessionCleanup；后续Shutdown不能把应用报告为已安全关闭或提前关闭依赖。普通连接返池或退役的首次清理未确认同样永久停止原来源准入，Drain保留ErrDriverCleanup，依赖池不得提前关闭。取消、业务返回和观察超时均不能代替实际SQL、驱动Close及其defer结束。

CloseDB默认false，池继续由宿主拥有；设为true表示池独占关闭权在Prepare进入时移交组件，包括Prepare部分失败的路径。构造失败或组件尚未进入Prepare时不会关闭池。独占池不得另有未受管使用者；Rows、Stmt和事务子操作仍须按natx合同在作用域内关闭并等待。驱动Close必须能收敛，框架始终等待实际调用及defer，不能用观察期限抢占它。

独占池只执行一次真实sql.DB.Close。首次返回错误、panic或Goexit后，组件保留未确认关闭状态，后续Shutdown不会用标准库重复Close的nil覆盖该证据；Report保持Pending，原错误仍可经errors.Is/As由授权宿主读取。panic和Goexit分别归类ErrSQLSourcePoolPanic及ErrSQLSourcePoolExit，默认错误摘要不包含驱动材料。此组件不自动建设迁移、Mapper、Outbox/Inbox或动态连接池重建。

## Mapper慢日志配置投影

ParseMapperSlowLogPolicy(ctx, resolution, catalog)和ConfigSnapshot.MapperSlowLogPolicy(ctx, catalog)
从同一份已经求值的配置冻结原静态目录的慢阈值与日志策略，返回值交给MySQL或PostgreSQL的
ClientConfig.SlowLogPolicy；不要同时声明ClientConfig.SlowThresholds。本入口不创建client、连接或后台任务。
配置缺省及空对象使用1000毫秒、启用、WARN、零冷却、不带SQL、2048字符默认值。

```yaml
sql:
  observability:
    slow_sql:
      threshold_ms: 1000
      log_enabled: true
      log_level: warn
      log_cooldown_ms: 60000
      include_sql: false
      max_sql_chars: 2048
    datasource_overrides:
      orders:
        slow_sql:
          threshold_ms: 250
    method_overrides:
      "accounts.Reader.Find":
        slow_sql:
          threshold_ms: 100
          log_level: info
```

```go
policy, err := snapshot.MapperSlowLogPolicy(ctx, catalog)
if err != nil {
    return err
}
client, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:        orders,
    Catalog:       catalog,
    SlowLogPolicy: policy,
})
if err != nil {
    return err
}
```

按全局、数据源、完整方法身份逐叶覆盖，省略与空对象都保留上层值，显式false或零冷却正常覆盖。
threshold_ms为1至300000，log_cooldown_ms为0至86400000，max_sql_chars为128至16384，
log_level只接受小写info、warn、error；布尔必须原生bool，数字必须原生整数，不做字符串或浮点转换。
停用仍验证完整声明，未知字段、null、错误类型和越界值返回ErrMapperSlowLogConfigInvalid。
覆盖只能引用catalog中已有的精确方法与数据源，不能给未参与该目录的来源预留状态。

本入口读取sql子树，规模仍受原naml预算约束；父命名空间只接受已知对象子树。
console、metrics、execution_error、acquire_wait、transaction_slot_wait、alerts、dispatcher的内容
由各自入口负责，本投影只确认它们的对象形状，不验证叶子、启用它们或承诺完整SQL观测装配。
含点完整方法名或数据源名称的覆盖，需要在来源DecodeOptions及Resolver.Options显式设置AllowLiteralKeys；
本地FileConfig还应给Overlay设置同一选择。参见[字面对象键](../naml/README.md#显式字面对象键)。
方法键始终是原目录的精确名称，不展开或改写；采用真实`::`完整标识的目录可继续使用默认严格键模式。

原Resolution、ConfigSnapshot和catalog句柄在context宿主回调前捕获，后续重赋或新快照不会改绑已经
生成的policy。取消、读取失败或异常不交付部分政策，原错误引用保持；准备及恢复INFO，结构和期限WARN，
主动取消INFO，来源或异常ERROR，固定类别限频且不输出配置值、目录名称、SQL或原错误正文。

## Mapper执行错误日志配置投影

ParseMapperErrorLogPolicy(ctx, resolution, catalog)和ConfigSnapshot.MapperErrorLogPolicy(ctx, catalog)
从同一份已求值配置投影sql.observability.execution_error，返回值显式交给MySQL或PostgreSQL的
ClientConfig.ErrorLogPolicy。它不创建client、数据库连接或后台任务，也不改变已经绑定的政策。

```yaml
sql:
  observability:
    execution_error:
      log_enabled: true
      log_level: error
      log_cooldown_ms: 60000
      include_sql: false
      include_database_code: true
      max_sql_chars: 2048
    datasource_overrides:
      orders:
        execution_error:
          log_level: warn
    method_overrides:
      "accounts.Reader.Find":
        execution_error:
          log_cooldown_ms: 0
          include_database_code: false
```

```go
errorPolicy, err := snapshot.MapperErrorLogPolicy(ctx, catalog)
if err != nil {
    return err
}
client, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:         orders,
    Catalog:        catalog,
    ErrorLogPolicy: errorPolicy,
})
if err != nil {
    return err
}
```

缺省使用启用、ERROR、零冷却、不带SQL、允许结构化数据库代码、2048字符。
全局至数据源至完整方法逐叶继承，省略和空对象不重置上层，显式false和零冷却正常覆盖。
六叶分别为log_enabled、log_level、log_cooldown_ms、include_sql、include_database_code及max_sql_chars；
级别仅小写warn或error，冷却0至86400000毫秒，字符128至16384，布尔和整数不从字符串或浮点转换。
停用仍验证完整声明，未知字段、null、错误类型或越界返回ErrMapperErrorLogConfigInvalid。

覆盖只接受原catalog内的精确方法和数据源，不为目录外名称建立隐藏状态。
含点方法名或来源名仍须为来源解码、Resolver及FileConfig的Overlay显式选择
[AllowLiteralKeys](../naml/README.md#显式字面对象键)，键不展开或改名。
本入口只解释execution_error；已知console、metrics、slow_sql、等待、通知和dispatcher子树只验证对象形状，
不取得其叶子验证或启用权限。慢政策需要独立调用前述投影，两份政策可交同一client显式绑定。

原Resolution、ConfigSnapshot版本及catalog在宿主context回调前捕获，新快照和公开句柄重赋不改绑已生成政策。
取消、读取失败或异常不交付部分结果；原错误引用保持，固定准备、拒绝和恢复日志不输出配置值、目录名、SQL或原错误文本。
实际错误优先级、分类冷却和SQL及代码权限见[核心政策](../namapper-core/README.md#固定执行错误日志许可策略)，
来源、容量、关闭及异常的保护诊断仍由适配器独立承担。


## 原来源目录的连接等待日志配置

`ParseConnectionWaitLogPlan(ctx, resolution, sources)`和
`ConfigSnapshot.ConnectionWaitLogPlan(ctx, sources)`从同一已求值配置冻结等待政策。
`sources`必须是宿主提供的完整原`[]natx.Source`目录，最多64项，空目录合法；
零值来源、重复同一原来源及超额目录整体拒绝。不同原来源同名合法，配置按名称选择叶子，
每个原来源仍有独立窗口；计划不按名称创建来源或授予连接权限，也不取得来源的关闭权。

```yaml
sql:
  observability:
    acquire_wait:
      threshold_ms: 250
      log_enabled: false
      log_level: warn
      log_cooldown_ms: 60000
    transaction_slot_wait:
      threshold_ms: 250
      log_enabled: false
    datasource_overrides:
      orders:
        acquire_wait:
          threshold_ms: 100
          log_enabled: true
```

```go
plan, err := snapshot.ConnectionWaitLogPlan(ctx, []natx.Source{
    *orders,
    *ledger,
})
if err != nil {
    return err
}
waitPolicy, err := plan.Policy(orders)
if err != nil {
    return err
}
client, err := namapper.NewClient(startupCtx, namapper.ClientConfig{
    Source:        orders,
    Catalog:       catalog,
    WaitLogPolicy: waitPolicy,
})
if err != nil {
    return err
}
```

两个等待类别分别全局至来源逐叶继承，四叶均可省略；默认停用、250毫秒、WARN、60000毫秒冷却。
空对象不重置，显式false和零冷却覆盖上层。`threshold_ms`为1至300000毫秒，
`log_cooldown_ms`为0至86400000毫秒，`log_enabled`必须原生布尔，`log_level`仅小写info或warn。
整数不从浮点或字符串转换，停用仍验证所有声明；null、未知字段、错误类型、越界及目录外来源覆盖
返回`ErrConnectionWaitLogConfigInvalid`，不交付部分计划。两个类别各自独立冷却，取池的四种用途共享取池窗口。

等待属于来源，`method_overrides`不能包含等待覆盖；该层仅接受slow_sql、execution_error和alerts对象，
本入口不验证方法是否存在。其它已知观测子树仅验证对象形状，其内部叶子由对应入口解释，
不能将这份计划当作完整SQL配置验收。含点来源名须为解码、Resolver及FileConfig的Overlay显式选择
[AllowLiteralKeys](../naml/README.md#显式字面对象键)，名称保持原文。

原Resolution、快照版本和来源值目录在宿主context回调之前固定。`plan.Policy(source)`只接受目录中的
真实原来源，复制句柄合法，同名新来源拒绝；返回独立值句柄，同一计划内该来源的窗口和累计仍共享。
新投影建立新的窗口，已有client继续使用原政策，宿主决定替换与排干顺序。
取消、读取失败或异常不交付计划，诊断只记录固定准备、拒绝与恢复事实，不输出配置、来源名或原错误正文。

政策可显式交给MySQL、PostgreSQL的`ClientConfig.WaitLogPolicy`、`Source.WithObservedConnection`、`Source.WithObservedSession`或`Source.RunObserved`。
实际取池日志保持原Source责任，见[显式等待日志](../natx/CONNECTION.md#显式等待日志)。
本计划不自动安装client或全局配置，不创建队列、监听器、事务连接槽观测、完整等待指标或通知分发器。

## 静态初始化屏障

`NewServiceWithInitializers(components, initializers, tasks)`和`NewBatchWithInitializers(resources, initializers, workload, options)`把一次性初始化放在全部显式资源Prepare之后、任何组件Start、受管任务或Batch正文之前。初始化计划在资源I/O前冻结，可使用显式条件工厂，不使用包init或运行期动态注册；Service的Hosted项可暂存受管任务。

```go
initializers := []napp.Initializer{
    {
        Name:       "catalog",
        Order:      100,
        Before:     checkCatalog,
        Initialize: loadCatalog,
        Close:      closeCatalog,
    },
    {
        Name:     "indexes",
        Requires: []string{"catalog"},
        After:    warmIndexes,
        Close:    closeIndexes,
    },
}
app, supervision, err := napp.NewServiceWithInitializers(components, initializers, tasks)
```

最多`MaxInitializers = 256`项，每项最多`MaxInitializerRequires = 32`个直接前置初始化。名称为1至128字节，仅接受小写ASCII字母、数字、下划线、连字符和点。重复、未声明依赖、自依赖全部在资源I/O前拒绝。没有条件工厂时同时检查环；含工厂时在实际启用集合上检查缺失依赖和环。依赖边优先；当前可执行节点按Order从小到大选择，同值按Name字典序，Order零值为0。每一轮使用相同排序，先全部Before，再全部Initialize，最后全部After；空回调视为无动作成功。

非空初始化计划占一个内部组件名额，输入资源或组件最多1023个；`napp.initializers`是保留名称，其依赖全部输入组件的边也计入16384条组件依赖总量。初始化之间的Requires单独受32项上限约束。传入Scope已经冻结，只能Lookup全部输入资源中的小接口，不能Provide新资源；初始化副作用使用显式Close或阶段内登记的清理动作承担撤销责任。

三轮共用所属应用的启动ctx，阶段切换不会延长期限。失败立即阻止剩余阶段和业务开放；panic转固定ErrInitializerPanic。回调必须协作取消、等待自身派生操作，不能使用Goexit或创建未受管常驻工作。首次进入某项Before之前即登记该项Close责任，因此Close必须容忍部分初始化；未进入项不执行Close。

`Initializer.Factory`允许在资源Prepare完成后按配置或已准备句柄选择实例，与同一项直接声明的Before、Initialize、After、Close互斥。所有声明先冻结并验证，工厂按Order、Name串行执行；完成全部选择之后，启用项再按依赖优先规则排序。因此工厂调用顺序不代表依赖初始化已完成，不能在工厂内依赖另一项Before的副作用。工厂收到原启动ctx和冻结Scope，不能Provide新组件资源或改变元数据。

```go
napp.Initializer{
    Name: "optional-cache",
    Factory: func(ctx context.Context, scope *napp.Scope) (*napp.InitializerInstance, error) {
        if !cacheEnabled {
            return nil, nil
        }
        return &napp.InitializerInstance{
            Initialize: warmCache,
            Close: closeCache,
        }, nil
    },
}
```

示例中的cacheEnabled及回调由业务提供。返回nil实例表示未启用；其它启用项仍Requires它时整个启动失败，不能静默删边。所有项禁用时屏障为空，但资源仍按原应用生命周期运行。任何工厂失败都会停止后续工厂和全部屏障。

非nil实例在检查工厂错误及输出日志之前移交应用，即使同时返回error，其Close仍会执行；Close必须容忍尚未进入Before的实例。返回后不得修改实例回调，框架复制回调后只使用冻结副本。工厂在返回nil、panic或未交付之前取得的部分资源仍须自行清理；工厂不能使用Goexit、创建未受管常驻任务或关闭借入组件的资源。工厂和三轮屏障共用原启动期限，超时不能截断实际回调或defer。

条件选择或启用图失败时，已交付实例按工厂交付逆序Close；进入屏障之后则按启用拓扑逆序Close，包括已经交付但尚未进入Before的实例。直接声明项仍只在进入Before后取得Close责任。全部清理均沿原应用责任链，某项关闭失败保留当前和更早项及底层资源，后续观察可以重试，不能重新执行工厂。

停止时，应用先等待真实任务和启动回调退出，完成阶段内登记的清理，再逆初始化顺序Close，最后关闭资源。某项关闭失败保留该项及更早项和资源依赖，可再次Shutdown或Batch.Wait；已成功关闭项不会重复执行，即使成功后的日志异常。等待超时仍沿原Application或Batch合同保留真实责任。该入口不自动补偿任意外部事务，也不根据名称自动建立连接或迁移数据库。

## 初始化阶段清理登记

Before、Initialize、After取得部分资源后，可调用`RegisterInitializerCleanup(scope, name, action)`立即交付独立清理责任。OneShot和Hosted均允许，Service和Batch沿相同合同。仅当次阶段Scope有权限；条件工厂、普通组件Scope、旧阶段、启动期限耗尽及停止后的登记拒绝。整个计划最多`MaxInitializerCleanups = 256`个动作；名称采用前述128字节规则，同一初始化器内唯一，不同初始化器可以同名。动作必须非nil。

```go
Initialize: func(ctx context.Context, scope *napp.Scope) error {
    connection, err := openConnection(ctx)
    if err != nil {
        return err
    }
    if err := napp.RegisterInitializerCleanup(scope, "connection", func(shutdown context.Context) error {
        return connection.Close(shutdown)
    }); err != nil {
        return errors.Join(err, connection.Close(ctx))
    }
    return prepareConnection(ctx, connection)
},
```

openConnection、prepareConnection及连接接口由宿主提供。正常错误返回表示动作未接管，调用方仍负责未交付资源；成功提交先于日志，日志panic或Goexit不会撤回已接管的责任。阶段回调返回先封口，再等待已受理登记及其日志真实退出。阶段回调及其派生工作必须按原规则正常退出。

清理按全部初始化器、全部阶段的全局登记顺序逆序执行。例如登记顺序a-before、b-before、a-after、b-after，对应清理顺序b-after、a-after、b-before、a-before；随后才调用原初始化器Close。清理动作与Close需要明确各自拥有的资源，不能重复关闭同一资源。登记动作不能等待所属应用自身关闭，必须等待自身派生操作，并能在失败后安全重试。

每个计划同时最多执行一个清理动作。动作收到首次停止固定的原shutdown context，重复观察或重试不续期。错误、panic及Goexit分别保留原错误、ErrInitializerCleanupPanic及ErrInitializerCleanupExit；终态日志异常追加ErrInitializerCleanupObservation。当前动作失败会保留它、更早登记、原Close及底层组件，后续显式Shutdown或Wait可重试；已成功动作先保存完成事实，日志异常后的重试也不重复执行。动作忽略取消、defer或日志阻塞时，真实责任继续保留，等待超时不能强制释放依赖。

## 初始化器的类型化资源

当次Before、Initialize、After可用`RegisterInitializerResource(scope, name, value)`发布普通资源，或用`RegisterManagedInitializerResource(scope, name, value, close)`原子交付值与非nil关闭回调。两种模式和两类初始化器均可使用；工厂、普通组件Scope、旧阶段、停止及过期拒绝。普通资源只撤销借用，物理关闭仍由业务显式安排；受管资源由原计划独占调用close，不应再由Initializer.Close重复关闭。

资源名沿256字节UTF-8规则，在同一初始化器内唯一，普通和受管登记共用名称空间；不同初始化器可以同名。初始化资源与组件资源使用独立目录，仍共享全应用16384项上限。每个资源还占一个清理动作名额，与独立RegisterInitializerCleanup合计最多256项。任何容量或重复拒绝都不发布部分资源，也不调用本次传入的close；未交付资源仍由调用方负责。

`LookupInitializerResource[T](scope, initializer, name)`只能在当前阶段取得自身或Requires直接声明的初始化器资源，不能借传递依赖查找其它初始化器。未声明、尚未登记或精确类型不符都拒绝，不回退到组件目录。登记时显式选择业务小接口T，不能用具体类型查找取回接口未交付的关闭权。

```go
err := napp.RegisterManagedInitializerResource[CatalogReader](scope, "catalog", catalog, func(ctx context.Context, _ CatalogReader) error {
    return catalog.Close(ctx)
})
if err != nil {
    return errors.Join(err, catalog.Close(ctx))
}
// 后续初始化器的Requires需直接声明资源所有者。
reader, err := napp.LookupInitializerResource[CatalogReader](scope, "catalog-loader", "catalog")
```

CatalogReader、catalog和对应初始化器由宿主提供。成功取得的Handle可以交给后续受管任务或Batch正文，Use沿原同步借用合同，禁止保存或异步泄漏原值。每项资源在自己的全局逆序清理位置先撤销新Use，再等既有正文、defer及日志真实退出，随后才调用close；等待超时不会释放依赖。独立清理动作需要借用该资源时，应在资源登记之后登记，使动作先于资源退役执行。close失败保留当前及更早责任，原Handle仍永久拒绝新借用，显式重试直接使用原关闭回调。

普通组件资源仍使用Provide和Lookup，初始化登记不会扩展被冻结的组件目录。资源不支持运行期替换；同名新应用拥有独立身份，旧Handle不能取得新代资格。


## Hosted初始化器的受管任务

`Initializer.Kind`零值`OneShotInitializer`只允许有限初始化。显式`HostedInitializer`仅允许Service；Batch在调用任何条件工厂或资源回调之前拒绝Hosted声明，即使工厂可能返回nil。未知Kind也拒绝。

Hosted的Before、Initialize、After通过`StageInitializerTask(scope, task)`暂存`InitializerTask`。Factory阶段不能登记任务。每个阶段获得独立Scope登记权限，阶段回调返回后立即封口，早先保存的Scope不能借后续阶段继续登记。登记与应用停止共用Gate保护；已经受理的登记及其日志真实退出之前，当前阶段继续保留资源责任。

```go
napp.Initializer{
    Name: "cache-monitor",
    Kind: napp.HostedInitializer,
    Initialize: func(ctx context.Context, scope *napp.Scope) error {
        return napp.StageInitializerTask(scope, napp.InitializerTask{
            Name: "cache-monitor-loop",
            Role: napp.BackgroundTask,
            Factory: func(startup context.Context) (func(context.Context) error, error) {
                return monitorLoop, nil
            },
        })
    },
}
```

示例中的monitorLoop由业务提供。任务名沿现有ManagedTask的256字节规则，在所有显式任务和Hosted任务中全局唯一；不会自动添加初始化器前缀。两类任务合计最多256项，角色必须明确为CriticalTask或BackgroundTask。成功登记只取得名额，尚未调用工厂、创建任务goroutine或运行正文。

全部初始化和其它组件Start成功后，原TaskSupervisor按登记顺序串行调用暂存工厂；已有显式任务排在前面。工厂收到原启动ctx，必须返回非nil正文，不能提前启动永久工作，取得的资源仍由所属initializer.Close负责。工厂错误、panic或启动期限耗尽都阻止整组任务运行；错误保留在对应结果的FactoryFailed和Err中，panic分类为ErrTaskFactoryPanic。Goexit不属于合法工厂行为；ServiceRunner仍保留真实栈退出后的收尾责任，独立Application生命周期回调继续禁止Goexit。

全部构造与最终检查成功后，显式任务和Hosted任务同组等待应用Gate及任务组许可。正文收到独立的任务生命周期ctx，不沿用启动ctx。任务工厂和阶段回调必须等自身派生操作返回；期限不能截断阻塞调用或defer。Critical提前退出、Background结果、真实完成与日志责任沿TaskSupervisor规则。初始化提前失败时，尚未进入任务组件的暂存集合也会收回，并等终态输出结束后才释放初始化资源。

任务只执行一次，不支持运行期新登记、替代执行或自动重启。Hosted任务可使用宿主预先AttachReadiness的贡献者，或在初始化阶段登记同代就绪贡献项。Scope继续禁止Provide新组件资源，任务工厂的资源不能脱离初始化器或组件的已有关闭责任。


## Hosted就绪贡献项

Hosted的Before、Initialize、After可调用`RegisterInitializerReadiness(scope, name, policy)`，返回原`ReadinessContributor`，继续使用Observe和ObserveReadyUntil。条件工厂、OneShot、旧阶段Scope及停止后的请求全部拒绝。声明一经受理便以Unknown进入本代私有目录，先于日志生效；回调返回后封住阶段权限，已受理调用及日志完成前仍保留资源责任。

名称采用1至128字节canonical规则，在全部Hosted项和宿主AttachReadiness目录中全局唯一，不自动添加前缀。两份目录合计最多256项，阈值、StaleAfter及单调期限沿原readiness规则。每项的Component固定为`initializer.`加初始化器名称，重复或超限不改变已有证据。策略冻结，不能在运行期添加目录项或重新绑定应用。

```go
contributor, err := napp.RegisterInitializerReadiness(scope, "cache-health", napp.ReadinessPolicy{
    AffectsReady: true,
    FailureThreshold: 2,
    RecoveryThreshold: 1,
})
if err != nil {
    return err
}
```

scope来自当前Hosted回调。业务可将contributor交给同阶段暂存的监测任务。关键项Unknown阻止业务Admit，但监测任务仍经生命周期Gate激活，以便产生第一份健康证据；单项NotReady不会自动使应用Fail。非关键失败只使目录Degraded。注册失败时业务应返回错误以阻止启动；框架不会把被业务忽略的拒绝解释为成功登记。

Application和ServiceRunner的`InitializerReadiness()`只返回Hosted目录的独立快照，按名称排序；Ready表示该目录的当前证据，不代表应用已开放。IsReady、Report.Ready和Admit同时检查外部及Hosted目录。Admit在应用绑定锁、Gate和两份目录读锁内使用同一单调时刻复验并执行短本地受理动作，动作不得I/O、阻塞或重入这些对象。普通快照仍只是读取时的观察，不能替代后续准入或外部副作用自己的权威复验。

已有贡献者固定指向本代条目，不因后续登记、排序或另一应用的同名条目而改变。停止后更新旧贡献者也不能重新开放Gate。目录不创建探测、定时器或自动续租，监测任务和日志的真实退出继续由原任务组及资源owner承担。

## Batch 有限工作负载

`NewBatch(resources, workload, options)`准备显式资源，执行一次有限正文，再按真实责任排干和关闭依赖。Batch不提供Service Ready或常驻任务注册；BatchResource只有Prepare、StopAdmission、Drain、Close，不包含Start。资源最多1024个、输入依赖边合计最多16384，名称沿256字节身份规则；`napp.batch.work`为内部保留名称。准备失败时正文不会执行，部分初始化仍沿原Component合同回收。

```go
batch, err := napp.NewBatch(resources, func(ctx context.Context, scope *napp.Scope) error {
    handle, err := napp.Lookup[JobStore](scope, "database", "jobs")
    if err != nil {
        return err
    }
    return handle.Use(ctx, func(store JobStore) error {
        return store.ProcessPending(ctx)
    })
}, napp.BatchOptions{
    StartupTimeout:  30 * time.Second,
    ShutdownTimeout: 30 * time.Second,
})
if err != nil {
    return err
}
report, err := batch.Run(ctx)
```

正文收到的Scope声明全部输入资源为直接依赖，且已经冻结：可以Lookup已有句柄，不能Provide。Scope.Gate表示资源准备后允许出站业务的准入，不是Service对外就绪承诺；Handle.Use仍只管理资源借用。正文必须等待自身派生操作，资源回调必须管理自己启动的内部责任，不能把未登记goroutine视为已受管。

Run同步承担实际准备、正文、defer及日志，不因ctx到期提前返回。启动默认30秒、最大365天，启动预算结束不取消正文；正文另沿调用者ctx协作取消。调用者取消ctx只通知业务，显式Shutdown还撤销共享准入并取消正文。正文进入前复验取消和门禁，实际退出后先停止准入，再输出终态，最后允许依赖排干。Go panic转固定首因；正文调用Goexit时仍执行收尾并允许其它调用者Wait，但Run无法返回该goroutine。资源生命周期回调沿原合同，不得使用Goexit。

ShutdownTimeout默认30秒、最大365天，从首次停止起算，Drain和原Run收尾共享同一绝对期限。正文形成终态后先登记停止，再输出正文终态日志，因此输出堵塞也会消费原停机预算；真实关闭继续由原Application承担。原Run只观察首次停止尝试，不自动重试失败关闭。`Wait(ctx)`等待原Run及其终态日志，再观察或重试未关闭资源，不请求正文取消，也不重置原Drain期限；尚未Run且未请求停止返回ErrNotReady。`Shutdown(ctx)`停止并等待同一责任，在Run前调用会永久撤销运行资格。不得在正文或资源回调中无限等待自身Batch完成。

`RequestStop()`无I/O撤销正文资格，先关闭应用Gate并登记后台收尾，再请求正文协作取消。它不等待启动回调、正文、defer、日志或Close，适合由独立信号接收者调用；重复信号仍可由同一控制面继续观察。正文和同步输出实际结束之前，workDone不会放行依赖关闭。已经形成BatchCompleted的业务成功不会被后续停止请求改写；正在运行的正文仍按实际返回值决定结局。

在Run之前调用RequestStop会永久占用运行资格并记录BatchStopped及ErrClosed，后续Run返回ErrStarted。此时WorkFinished与RunFinished只表示没有已受理的正文或运行栈，未进入Prepare的资源不执行Close；ResourcesClosed仍须等待应用控制输出及实际收尾。已经受理Run后才停止时，原执行及其日志仍按正常责任边界结束。RequestStop不注册操作系统监听，也不决定宿主是否强退。

BatchReport分别报告Outcome、PrimaryErr、Signal、ExitCode，以及LifecycleErr、Pending、ResourcesClosed。正常正文先完成的ExitCode为0，即使随后关闭失败；显式进程策略先中断正文时为130或143，其它终态为1，尚未终止为-1。Run和Wait的error仍包含业务、观察、生命周期及本次等待错误，宿主必须另查ResourcesClosed决定资源是否已退出。WorkFinished晚于正文及终态日志，RunFinished晚于本次收尾观察及最终日志，两者都不能代替ResourcesClosed。生命周期历史包括启动与关闭失败，后续成功关闭不清除历史。普通失败不自动重跑正文，也不自动安装组件或开放动态任务入口；信号策略必须显式调用batch.StartProcessSignals。

## 生命周期日志

应用通过统一 nalog 入口记录关键阶段，宿主应先配置日志，并在应用收尾之后关闭日志资源。每个 Application 的 `Report.OwnerID` 是进程内实例身份；日志带 `component=napp`、`owner_id`、稳定 `operation` 和组件 `source`，同名组件的新实例不会混为同一 owner。

启动、全部准备成功后的准入开放、准入撤销、组件阶段完成和实际关闭完成使用 INFO。非法计划、重复启动、关闭观察超时和失败历史截断使用 WARN。Prepare/Start/StopAdmission/Drain/Close 的回调失败或 panic，以及关键后台 owner 失败使用 ERROR。日志只记录有限原因分类，保留范围内的原始错误通过返回值与 Report.Err 交给调用者，不自动输出原始错误或 panic 正文。

准入状态在日志 I/O 之前改变，`state_sequence` 记录本实例门禁的变化顺序；准备作用域也在阶段完成日志前冻结。关闭超时包含当前 Pending 数量，不表示依赖已经释放。成功排干后记录结束，并汇总等待期间被抑制的重复次数；关闭阶段错误恢复后仍保留历史错误。

同一组件阶段、关键故障、关闭等待和历史截断分别使用固定限频状态。重复失败默认 30 秒内不重复刷屏，恢复时包含 Suppressed 和实例内事件序号；最终关闭还汇总关键故障/历史截断的剩余抑制次数与失败/省略计数。历史截断不会因后续阶段成功而报告恢复。观测状态只与冻结的组件计划成比例，不按历史请求或任务键增长。普通阶段成功只记录首次，重试中的恢复单独记录。

## 命名资源

资源通过 `Provide[T](scope, name, value)` 在 Prepare 中登记，消费者通过 `Lookup[T](scope, owner, name)` 取得固定句柄。只能访问自身或显式声明的直接依赖，缺失及类型不符都会拒绝，不回退到其它同名资源。登记与查找必须使用同一个 `T`，不能将登记的小接口扩大为带 Close 的具体类型；`T` 应选择只包含业务方法的小接口，关闭权限保留给资源组件。

名称必须是非空且无首尾空白、ASCII 控制字符的 UTF-8 字符串，最多 `MaxResourceNameBytes = 256` 字节；nil 或 typed nil 资源值不能登记，普通数值零值合法。每组件最多 `MaxResourcesPerComponent = 1024` 个资源，全应用最多 `MaxApplicationResources = 16384` 个资源。限制针对登记引用与名称，不估算 client 自身的内存、连接或后台工作；底层预算仍由资源 owner 负责。登记失败不接管传入资源，调用方负责释放候选。`ErrResourceInvalid`、`ErrResourceExists`、`ErrResourceCapacity` 和 `ErrResourceRegistrationClosed` 区分非法声明、重名、容量与阶段关闭；Lookup 使用 `ErrResourceDependency`、`ErrResourceMissing`、`ErrResourceType` 或退役的 `ErrClosed`，不在错误文本中携带原始名称。

`Handle.Use(ctx, action)` 在整个同步回调及结果日志期间保留资源责任。组件真实排干后，框架撤销新借用、等待已有 Use 结束，再调用 Close。空 context 或 action 返回 `ErrResourceUseInvalid`；进入前已取消不执行正文。原业务 error、panic 和 Goexit 保持返回或退出语义，后两者也会归还真实借用责任；这不改变组件生命周期回调禁止 Goexit 的要求。旧句柄不会指向新一代同名资源，退役后稳定返回 `ErrClosed`。

资源终态诊断不调用任意业务错误的Error、Is或Unwrap方法，只在有界的标准库及原事务包装中读取明确取消事实。
context.Canceled记为INFO，context.DeadlineExceeded记为WARN；未知包装、未确认提交、清理失败及panic只记录固定业务失败类别，
不展开原因。原错误仍原样返回，业务可以显式检查自己的错误链。

资源句柄不授予业务准入；新任务仍通过 Gate，已受理任务可以在排干期间继续使用依赖。回调不得保存原始 client、启动未接管的后台借用、自行 Close，或同步等待包含自身借用的关闭完成；Go 类型系统不能阻止调用方主动泄漏回调参数。

`Handle.Identity()` 返回进程内 ApplicationID、ComponentID、ResourceID，可分别关联日志的 owner_id、resource_owner_id、resource_id；它不授予业务权限。登记、退役和真实借用排干 INFO；容量、登记关闭、退役拒绝及期限 WARN；非法声明、依赖/类型/缺失和执行失败 ERROR；正常取消 INFO。每个固定组件 owner 只有 15 类故障状态，不按失败输入建立历史表；后续健康操作 INFO 只表示该 owner 内一次操作成功，不表示历史业务已补偿。事件不输出资源名称、值、原始错误或 panic。状态撤权先于日志，日志不持作用域、目录或资源锁；同步日志阻塞时调用仍有真实责任。

## 调度

`NewSchedulingComponent` 将显式声明的 `ScheduledTask` 及独立分区 Runner 交给应用管理。每项任务声明 `Name`、`Key`、`nasched.Schedule` 和接收上下文的 `Run`。用 `Partitions` 和 `Capacity` 限制并行分区、排队与执行总量；同一分区按 Runner 的受理顺序执行。无任务时不启动执行器。

调度器完成注册后等待应用的共享开放通知。每次任务交给 Runner 时复验应用当前就绪，拒绝或预先取消的任务不进入正文。应用启用遥测时，实际任务使用同代记录器。依赖组件可通过 `SchedulingResource` 借用 `*SchedulingRuntime`，读取任务和 Runner 的快照。停机先停止触发和新受理，再等已开始的正文与结果观察真正退出，随后释放应用依赖及遥测出口。

通过 `SchedulingOptions.Recorder` 接收本代任务的开始、结束和跳过事实。事件携带已配置的 `node_id` 和原计划触发时刻，便于关联各阶段。记录函数需要及时返回，应用按实际退出等待已接纳的观察责任。

`ScheduledTask.Timeout` 可以给单项正文设置独立期限。等待应用开放或在 Runner 排队的时间不占此期限。任务须使用收到的上下文处理取消，应用在实际退出后才归还对应工作和依赖。

通过 `ConfigSnapshot.SchedulingPlan(ctx)` 读取 `scheduling`，将计划传给 `SchedulingOptions.Plan`。默认模式为 `local`。使用 `cluster: leader` 时必须提供 `leader_key`，`leader_period_ms` 默认 1000，`redis_ref` 默认 `default`。可指定 `SchedulingOptions.RedisOwner` 选择已经装配的 Redis 组件。可选 `node_id` 用于识别当前运行快照。把计划放入 `FileConfigRequestStartupResources.Scheduling` 后，修改该段配置需要重启应用。

把 `ScheduledTask.Leader` 设为 true 可要求当前本地租约才执行。普通任务仍按本地计划运行。选主复用指定来源及共享锁前缀，新实例可以在等待租约时启动。停止时先撤销调度受理，已开始的任务真实退出后再退位并归还原 Redis 来源。跨节点同拍去重和排他写需要独立的持久权威。

为需要跨节点同拍去重的 leader cron 设置 `ScheduledTask.Misfire` 为 `nasched.MisfireClaimOnly`，并在 `SchedulingOptions.FireLog` 提供共享账本。需要巡检补偿最近错过的一个拍点时选择 `nasched.MisfireFireOnce`。定义、锁来源和账本在该调度启动时固定。

## 应用遥测

应用可从同一启动 `ConfigSnapshot` 取得 `TelemetryPlan(ctx)`。在 Service 使用 `Initializer`，在 Batch 使用 `BatchInitializer`。应用实际装配初始化器时才建立遥测任务。

```yaml
telemetry:
  enabled: true
  service_name: orders
  queue_capacity: 2048
  root_sample_ratio: 1
  otlp_encoding: protobuf
  otlp_endpoint: https://collector.example/v1/traces
  otlp_metrics_endpoint: https://collector.example/v1/metrics
  metrics_interval_ms: 10000
```

缺省使用 JSON、完整新根采样率和 2048 条队列。未配置跨度端点时，已采样跨度通过本地关联日志导出。`enabled: false` 停用整个管道。配置指标端点时，默认接入以同一配置快照装配的唯一指标导出组件。`NewMetricsExporterComponent` 和 `BatchOptions.MetricsExporter` 均支持该接入方式。OTLP 可单独启用，也可与 Prometheus 抓取及 Remote Write 共享固定指标目录及采集并发上限。部署身份作为 OTLP 资源属性发送。使用独立业务来源时，组件通过 `MetricsResource` 发布 `nametrics-core.Reader`，并用 `TelemetryStartupOptions.MetricsOwner` 选定其名称。未显式指定且没有同代统一指标组件时，使用名为 `metrics` 的组件。指标周期为 1000 至 300000 毫秒。`TelemetryStartupOptions.Transport` 可借用宿主已有 HTTP 传输，否则应用拥有独立 Collector 连接池。

两个端点使用同一启动身份。已有 `grafana.observability.identity` 时，两处服务及实例声明须一致，部署环境、集群、地域和制品版本也从该身份投影。默认服务采用 `TelemetryStartupOptions.ApplicationName` 或 `nasa-runtime-go`，实例由本次应用启动生成。把同一计划放进 `FileConfigRequestStartupResources.Telemetry`，使这两段变更都要求重启。

Service 使用 `Application.Telemetry()` 取得记录器与状态。使用 `LookupTelemetry(scope)` 时，初始化器声明对 `TelemetryInitializer` 的依赖，Batch 工作负载使用该初始化器已绑定的句柄。启用管道后，应用托管的授权 HTTP 路由自动在原请求 `context` 绑定记录器，业务将同一 `context` 传给 HTTP 客户端即可记录上下游跨度。`Recorder()` 的跨度调用及队列规则见 [natelemetry](../natelemetry/README.md)。两个出口分别报告非关键状态。指标任务在原应用成功开放后开始周期采集，采集失败时可沿同一来源最后确认的整份快照送出。停机先等待已接纳的 HTTP 路由完成跨度，再停止新跨度和周期任务。统一指标尾批读取原生本地累计值和业务来源最近确认的快照，尚未采集的业务来源留空。已成功开放的短 Batch 也可发送原生指标尾批。独立来源可在原资源受应用保护时执行最终采集。实际采集和 HTTP 责任退出后释放依赖。

## 受管指标读者

指标来源以 `Provide[nametrics_core.Reader](scope, napp.MetricsResource, reader)` 在自己的 Prepare 中登记。
消费者声明该组件为直接依赖，取得精确 Reader 句柄后用 BindMetricsReader 固定原应用身份：

```go
handle, err := napp.Lookup[nametrics_core.Reader](scope, "observations", napp.MetricsResource)
if err != nil {
    return err
}
reader, err := napp.BindMetricsReader(ctx, handle, nametrics_core.DefaultGroupLimits())
if err != nil {
    return err
}
httpConfig := nametrics_http.DefaultConfig()
httpConfig.Reader = reader
handler, err := nametrics_http.NewHandler(httpConfig)
if err != nil {
    return err
}
// 宿主在自己的路由和连接期限内挂载handler，并在依赖关闭前排干HTTP责任。
```

MetricsBinding 实现 [nametrics-core.Reader](../nametrics-core/README.md)，可直接交给 Collector、IdentityReader
或 [nametrics-http.Handler](../nametrics-http/README.md)。准备只读取一次来源元数据，要求全部族绑定固定标签域，
完整审计目录、最坏序列和每族域预算，不调用数据采集。绑定持有原 Handle 和独立目标目录，
不交付原读者或关闭权限，也不自动创建监听器、采集调度或业务准入。

每次 Snapshot 都重新进入原 Handle.Use，实际来源仍收到调用方原 context。借用覆盖来源正文、defer、
原目录资格复验、整批合并及资源终态日志；取消和调用者等待超时不能提前释放这段责任。
只有准备时的原来源目录快照才能通过，同名或同内容的新目录不能替代它；全部样本和标签值预算整批生效，
不交付部分成功。来源错误原样交还，资源观察不会调用其 Is、As、Unwrap 或原始 Error 方法，
panic 和 Goexit 保持原栈语义。被动指标读取不增加 SQL 事务或独立连接约束。

Catalog 返回固定目标合同的独立句柄，Identity 返回原进程内 ResourceIdentity；即使应用已退役，
这两个观察也不授予再次采集资格。退役后 Snapshot 返回 ErrClosed，不按名称寻找新应用资源。
框架等待真实借用退出后才允许组件 Close，来源的实际关闭仍由原组件负责。
绑定本身没有并发槽，宿主使用 Collector 或 Handler 约束并发，并负责停止 HTTP 等消费者、
排干其编码与传输责任，再允许关闭来源依赖；来源借用在 Snapshot 和资源日志结束时归还，
不自动延伸到调用者随后的网络写入。
使用 nametrics-http.Handler 时，将 handler.StopAdmission 接入消费者的 StopAdmission，
将 handler.Wait 接入 Drain；Wait 包含停止前全部响应的编码、写入、defer及生命周期日志。
宿主另行撤销路由或监听准入，停止后的503拒绝写入不加入处理器已经封口的排干集合。

## 受管指标HTTP路由

由 `NewHTTPServerComponent` 接管 Web 监听时，把同一 `ConfigSnapshot.MetricsScrape` 计划交给 `AuthorizationOptions.MetricsScrape`，再安装同代 `NewMetricsExporterComponent`。只有启用且选择 `listener: web` 的抓取计划占用相对路径。应用准备后确认唯一的真实同代出口，才能开放监听。出口可用 `HTTPServerOwner` 采集这个监听的实际连接与请求指标。

精确匹配的 GET 和 HEAD 使用抓取计划的独立认证，并经过同一 Web 入口的公共治理。业务 JWT 继续保护业务路由。抓取地址随 `ContextPath` 挂载，与已启用的框架探针或同路径业务路由冲突时拒绝启动。入口缺失、多个同代出口或原材料身份不一致时也拒绝启动。

将已经构造的指标处理器以 `Provide[http.Handler](scope, napp.MetricsHTTPResource, handler)`
登记为独立组件资源，Web消费者只借用精确http.Handler。通过 BindMetricsHTTP 得到可直接挂载的固定绑定：

```go
handle, err := napp.Lookup[http.Handler](scope, "metrics-exporter", napp.MetricsHTTPResource)
if err != nil {
    return err
}
route, err := napp.BindMetricsHTTP(ctx, handle)
if err != nil {
    return err
}
mux.Handle("/metrics", route)
```

MetricsHTTPBinding 每次请求重新进入原 Handle.Use，直到原路由响应、defer和资源终态日志都退出后才归还借用。
它不保存借用回调中取出的路由，不公开原Handler、读者、停止或关闭权，也不自行监听、安装路由或开放业务Gate。
Identity 返回原进程内 ResourceIdentity，公开绑定重赋或同名新应用不会改变已经进入的请求目标。
请求context原样传给原路由；任意context错误不会通过资源分类触发外部错误方法。

组件退役、入口已取消、零值绑定或无效请求均不进入原路由，交付固定503、no-store和完整错误长度，
HEAD不写正文。原路由panic或Goexit沿原栈退出，不追加第二个响应；拒绝响应的短写、错误与异常使用固定限频ERROR，
后续正常拒绝响应记录INFO和抑制数，日志不展开错误、路径、头或凭据，保留显式任务关联。

内层 Handler.StopAdmission 与 Wait 负责停止前请求的排干；外层路由资源借用还覆盖此后已经取得资源借用的拒绝响应。
因此内层已Drained时，外层仍在写入或输出资源日志，框架也会等待它真实归还才关闭路由组件及来源依赖。
退役之后未获借用的503响应不再属于资源排干集合，宿主须先撤销路由或监听准入，并管理连接期限和服务器真实停机。

## 受管指标出口装配

NewMetricsHTTPComponent 将原Reader资源、可选固定部署身份和HTTP处理器接入同一应用依赖图：

```go
options := napp.DefaultMetricsHTTPOptions()
options.ReaderOwner = "observations"
options.Identity = identity
options.HTTP.AccessToken = accessToken
component, err := napp.NewMetricsHTTPComponent(options)
if err != nil {
    return err
}
// 将component加入应用；Web组件声明对metrics-exporter的直接依赖。
```

默认组件名metrics-exporter，来源资源名metrics，发布资源名固定metrics_http。
ReaderOwner必须显式给出，不能依赖自身；名称沿命名资源的256字节与控制字符门禁。
options.HTTP沿 nametrics-http.Config 的容量、期限和可选Bearer语义，其Reader必须为空，
来源权限只能经声明的原资源句柄取得。没有默认来源、部署身份、监听地址或路由安装。

组件声明复制设置，并固定Identity和AccessToken原私有状态；随后重赋配置或清空原公开句柄，
不能换部署身份、切换凭据或降为匿名。非nil零值身份和凭据在Prepare拒绝，不自动忽略。
HTTP静态配置、凭据和组预算先于来源元数据验证；准备只读取一次原来源元数据，不调用Snapshot。
可选部署标签使用相同目录与固定域预算，冲突或不足整体拒绝。

Prepare取得处理器后先接管停止责任，再登记只含ServeHTTP的私有路由包装。
消费者不能把它断言为原Handler以取得停止或排干控制；通过BindMetricsHTTP挂载，
请求的外层资源借用仍覆盖真实响应和资源终态日志。目录登记失败也会停止并排干已准备的处理器。
StopAdmission沿原应用撤权门禁停止新采集，Drain沿首次共享停机预算等待真实请求和生命周期日志；
超时保留依赖，来源的实际关闭仍由原来源组件负责。

每份返回的组件描述只用于一个Application，不得跨应用共享或复用。
再次Prepare返回准备失败，拒绝路径不会把原处理器改绑到新来源，也不会停止仍开放的原应用。
准备阶段沿应用生命周期回调约束，元数据回调不得以Goexit结束。
本入口不读取应用配置文件、解析secret引用、启动监听器或后台数据采样。

任意来源准备错误包装为MetricsHTTPComponentError，默认Error和GoString只提供固定摘要，
不实现自动Unwrap，避免应用阶段格式化或错误分类执行外部Error、Is、As或Unwrap。
宿主可通过errors.As找到此类型，再显式调用Cause取得原始错误引用；
原始引用可能携带来源材料，展示与进一步识别由宿主决定。
标准context取消与期限错误保留原值。声明拒绝有限WARN，后续接受INFO带抑制数；
实际准备和关闭事件沿应用与HTTP处理器的固定生命周期诊断。

## 配置中的固定部署身份

ParseMetricsIdentity 从已经求值的 naml.Resolution 读取固定的 MetricsIdentityConfigPath，
即 grafana.observability.identity。ConfigSnapshot.MetricsIdentity 从同一快照读取相同身份和遥测别名，
防止配置换代期间拼接不同来源的服务与实例归属：

```yaml
grafana:
  observability:
    identity:
      service_name: billing
      environment: production
      cluster: east
      instance_id: billing-1
      region: region-a
      zone: zone-b
      service_version: release-c
```

```go
identity, err := snapshot.MetricsIdentity(ctx, nametrics_core.IdentityDefaults{
    Application: "billing",
    LocalInstance: "local-billing",
})
if err != nil {
    return err
}
options := napp.DefaultMetricsHTTPOptions()
options.ReaderOwner = "observations"
options.Identity = identity
component, err := napp.NewMetricsHTTPComponent(options)
```

身份节点必须存在且为对象，只接受上述七个字段的原生字符串；未知字段、显式null、数字、布尔、数组和对象值拒绝，
不做隐式类型转换。缺失或空service_name使用显式Application；只有environment精确为local时，
缺失或空instance_id才使用显式LocalInstance。environment和cluster始终必填。
可选字段缺失时省略，出现时不能空，字符域和长度沿 [nametrics-core.NewIdentity](../nametrics-core/README.md) 的固定合同。
结构错误返回ErrMetricsIdentityConfigInvalid，非法标识沿核心ErrInvalid；取消和原读取错误不交付部分身份。

同根telemetry.service_name和telemetry.service_instance_id中非空字符串必须分别等于最终服务名和实例，
冲突返回核心ErrConflict。非字符串、空值或缺失的遥测别名不作为身份权威，遥测完整配置校验仍由其消费者负责。
宿主在IdentityDefaults中已有的遥测约束也必须成立。

投影只读取身份子树和两个确切遥测字段，不重新求值表达式、获取环境、推断主机名或读取secret材料。
子树副本仍受原Resolver已经冻结的结构和文本预算限制，合法身份最终最多七个有界字符串。
公开Resolution或ConfigSnapshot句柄在context回调中被清空，不改变已进入投影的原来源；
返回身份独立，后续配置发布不会重写已经准备的组件。

显式调用就要求完整身份，不判断出口enabled，也不解析监听、传输或平台配置。
未启用出口时由宿主不调用和不装配相应组件；运行期改变部署归属需由宿主停止旧出口并准备新组件。
准备与恢复INFO，结构、身份冲突及期限WARN，读取与异常ERROR，正常取消INFO；
固定故障门禁分别限频，日志只记录操作和配置期望版本，不输出身份值、路径、遥测正文或来源错误。

## 通知复用完整观测身份

`ParseNotificationIdentityFromMetrics(ctx, resolution, defaults)`与
`ConfigSnapshot.NotificationIdentityFromMetrics(ctx, defaults)`沿上述完整身份规则，从同一份原配置读取身份、
两个确切telemetry别名及宿主显式缺省，交付[有界通知身份](../nanotify-core/README.md#冻结部署身份)。
字段映射如下，指标和通知保持相同部署归属：

| 已冻结的指标标签 | 通知字段 |
| --- | --- |
| service_name | Service |
| service_instance_id | Instance |
| deployment_environment | Environment |
| cluster | Cluster |

Environment和Cluster在这条完整身份路径下均有值。region、zone、service_version仍参与完整观测身份校验，
不附加到通知。指标字段的ASCII与字节预算已不大于通知字符预算，合法字段原值保留。
同根或宿主telemetry归属冲突返回核心ErrConflict，身份缺失、类型非法、取消或异常不交付部分值。
返回值独立，公开配置、指标身份或字段副本改变不重写后续事件归属；请求任务标识只关联诊断日志。

`ParseSQLNotificationPlanWithMetricsIdentity`及`ConfigSnapshot.SQLNotificationPlanWithMetricsIdentity`
在同一入口捕获原配置、版本、池目录、方法目录及显式缺省，再依次冻结完整身份与三类SQL通知规则。
宿主可直接使用返回计划的Notifications、AcquireAlerts、Thresholds和BindMapperAlerts，
不需要分开读取身份与规则；原显式NotificationIdentity参数入口仍可使用。

```go
defaults := nametrics_core.IdentityDefaults{
    Application: "billing",
    LocalInstance: "local-billing",
}
plan, err := snapshot.SQLNotificationPlanWithMetricsIdentity(startupCtx, sources, catalog, defaults)
if err != nil {
    return err
}
```

这些入口显式要求完整指标身份，不判断出口enabled，不生成PID、主机名、环境变量或请求任务标识缺省。
没有完整观测身份时，宿主可使用nanotify_core.NewNotificationIdentity明确提供部署归属；
本入口不包含应用启动身份自动生成、通知服务安装、SQL连接或渠道任务。
准备与恢复INFO，身份冲突或非法及期限WARN，正常取消INFO，读取及异常ERROR；固定门禁限频，日志不输出身份值。

## 通知启动缺省

没有使用完整观测身份的应用，可在准备配置前调用一次`NewNotificationStartup(application)`，
固定应用名与`PID-启动纪元纳秒`实例，然后在同一次应用启动的配置准备中复用返回值。
应用名去除首尾空白后必须非空；实例时刻是该构造调用捕获的墙钟时间，之后的时钟校正或配置换代不会改写它。
早于Unix纪元的时刻按零纳秒处理，纪元纳秒编码不受int64纳秒范围限制。这是部署归属，不是跨主机唯一标识或资源权限。

`ParseNotificationIdentityWithStartup(ctx, resolution, startup)`与
`ConfigSnapshot.NotificationIdentityWithStartup(ctx, startup)`从同份原配置读取四项独立覆盖：

| grafana.observability.identity字段 | 非空字符串 | 缺失、空字符串或其它类型 |
| --- | --- | --- |
| service_name | 服务覆盖值 | 原应用名 |
| instance_id | 实例覆盖值 | 原PID与启动时刻 |
| environment | 有值的可选环境 | nil |
| cluster | 有值的可选集群 | nil |

覆盖值不做trim，沿通知核心128字符预算清理控制字符与方向覆盖字符，超长以省略号收尾；
可选字符串的显式存在性在清理后保留。只选择这四项，未知字段、其它标签及telemetry不参与本路径。
源配置和启动缺省在宿主context回调前捕获，返回身份独立于公开句柄、可选字段副本及后续配置更新。

`ParseSQLNotificationPlanWithStartupIdentity`和`ConfigSnapshot.SQLNotificationPlanWithStartupIdentity`
把原启动缺省、配置版本、池目录和方法目录在同一入口捕获，再冻结身份与完整SQL通知计划：

```go
startup, err := napp.NewNotificationStartup("billing")
if err != nil {
    return err
}
plan, err := snapshot.SQLNotificationPlanWithStartupIdentity(startupCtx, sources, catalog, startup)
if err != nil {
    return err
}
```

宿主在准备前明确选择身份模式：使用完整观测身份的装配应使用FromMetrics及WithMetricsIdentity入口，
其中的非法或冲突不能通过捕获错误后切换启动缺省来绕过。启动入口不根据出口enabled自动判断模式，
不读取环境、主机名或任务标识，不新建Application、连接池、队列或投递任务。
零启动句柄、零快照、取消、期限或读取失败不交付身份或部分计划；启动句柄普通格式化和结构化日志不展开身份材料。
准备、拒绝、恢复沿通知身份的固定日志门禁，诊断保留context任务标识，未命名任务不打印占位文本。

## 同代材料的指标Bearer验证

ConfigSnapshot.MetricsAccessToken 从本配置已经绑定的同代材料构造固定HTTP验证资格：

```go
access, err := snapshot.MetricsAccessToken(ctx, "secret://metrics/bearer")
if err != nil {
    return err
}
options := napp.DefaultMetricsHTTPOptions()
options.ReaderOwner = "observations"
options.HTTP.AccessToken = access
component, err := napp.NewMetricsHTTPComponent(options)
```

snapshot须通过WithSecrets或配置材料准备链绑定同代集合，方法复验配置期望版本与材料代号一致且当前可读。
reference必须是精确小写secret://加合法材料ID：总长1至128字节的ASCII分段，
拒绝空段、单独.或..、空白、查询参数、百分号编码或其它来源协议，不做trim、解码和名称回退。
本入口不读取配置中的启用或auth模式，不解析外部来源，只消费已被宿主授权并准备好的材料集合。

未绑定、代号不符或当前观察已销毁返回ErrConfigSecretBinding；引用或context非法返回ErrMetricsAccessTokenInput，
材料缺失返回ErrMetricsAccessTokenMissing。底层复制错误原样交还，非法Bearer字节沿nametrics-http.ErrInvalid。
所有失败都不交付验证器，不提供匿名回退。材料须是1至4096字节ASCII可见非空白token，
副本读取仍受原nasecret材料预算约束，验证器不会自动解码、裁剪或拼接材料。

入口在context执行宿主代码前固定原配置和材料句柄，公开变量重赋不能切换凭据代际。
读取取得的独立字节只用于同步校验和SHA256，不生成额外凭据字符串；成功、错误、取消或异常退出，
该副本都在本入口终态日志及返回前clear。原集合仍由宿主管理，方法不取得销毁权或额外来源权限。
这不承诺运行环境级强擦除，也不销毁调用方或材料源已有的其它副本。

验证器只保存固定摘要和长度，材料集合随后销毁不会自动撤销已构造的验证器。
凭据轮换由宿主准备并切换新Handler或组件，再按真实责任排干旧出口。
准备与恢复INFO，输入、缺失及期限WARN，绑定、读取和异常ERROR，取消INFO；
固定故障来源限频，事件不输出材料ID、引用、字节、摘要或原错误，保留显式任务关联。

## 固定抓取配置计划

ConfigSnapshot.MetricsScrape 冻结同一快照的观测启用状态、Prometheus传输声明和抓取设置，
只准备计划，不读取凭据、安装路由或建立监听器：

```yaml
grafana:
  observability:
    enabled: true
    prometheus:
      export_mode: scrape
      scrape:
        listener: web
        path: /metrics
        max_concurrent_requests: 4
        request_timeout_ms: 2000
        auth:
          mode: bearer
          token: secret://metrics/bearer
```

`enabled` 缺失时停用，只接受布尔值。`export_mode` 支持 `scrape`、`remote_write` 和 `both`，默认 `scrape`。启用后，`remote_write` 仅推送，`both` 同时开放抓取和推送。抓取和推送计划共同校验整份出口配置，任一启用的出口配置无效时整份计划拒绝。
缺失观测段得到停用默认计划。出口声明拒绝显式空值、错误容器和未知字段。`identity` 与 `provisioning` 的业务规则由对应消费者验证。

`ConfigSnapshot.MetricsCollectors` 读取 `grafana.observability.collectors` 的资源采样声明。采样默认停用，可以独立于指标出口声明启用。普通采样周期默认 5000 毫秒，文件系统默认 30000 毫秒，每轮默认超时 1000 毫秒，普通样本默认保留 15000 毫秒。`filesystems`、`network_interfaces`、`io_devices` 各最多 16 个固定别名，分别指向 Unix 绝对路径、接口名和 `major:minor`。源值不得重复。配置解析只验证声明和预算。

`ConfigSnapshot.MetricsRemoteWrite` 固定同一配置代的 `prometheus.remote_write` 声明。启用时 `endpoint` 必填，必须使用 HTTPS。本地环境 `identity.environment: local` 允许 IPv4 回环或 `localhost` 使用 HTTP。地址禁止内联凭据、查询和片段。`auth` 支持 `none` 或 `bearer`。启用 Bearer 时，`Writer` 在准备阶段读取同代的 `secret://` 引用以确认可用，并在每次请求时继续读取原代的凭据副本。

`Schedule` 返回推送运行预算。`interval_ms`、`request_timeout_ms`、`queue_capacity`、`max_batch_samples`、`retry_max_attempts`、`retry_backoff_ms` 与 `shutdown_drain_timeout_ms` 默认分别为 10000、3000、8、5000、1、500 和 3000。请求超时必须短于周期。采集期限沿用 `scrape.request_timeout_ms`。`Writer` 借用宿主 HTTP 客户端，宿主可把 `Schedule` 和同一指标 Reader 交给 `RemoteWriter.Start`。

应用统一装配可使用 `NewMetricsExporterComponent`。在 `DefaultMetricsExporterOptions` 上填写 `Config` 和必要的 `IdentityDefaults`，并按需指定 `ReaderOwner`。两个出口共享业务指标和系统资源缓存的固定目录、采集额度、部署标签及 `napp_process_id`。应用启动阶段校验已预留的完整序列可以放入一个推送批次。共享准入开放后，出口开始推送和响应抓取。推送失败可通过 `metrics_remote_write` 资源的 `MetricsRemoteWriteStatus` 观察。

有限 Batch 通过 `BatchOptions.MetricsExporter` 使用同一出口配置。先完成全部资源及初始化，校验完整观测目录，再开放采集和任务正文。正文可以通过原 `Scope` 查找 `metrics_scrape_address` 或 `metrics_remote_write`。退出时关闭新采样和抓取，并在共享停机预算内排干已受理的请求及已采样的推送批次。

启用 `collectors` 可独立运行系统采样。`metrics_system` 交付只读 `Reader`，应用关闭外部指标出口时仍可以读取本进程的资源缓存。应用关停时等待已开始的系统调用真实结束，再释放采集资源。

同代配置启用 `hystrix` 时，`metrics_interfaces` 提供原应用的只读接口指标。出口先按 `hystrix.max_commands` 预留完整序列，经过初始化屏障后挂接本应用已登记的 Hystrix 命令代次。抓取和推送共享请求结局、真实并发和延迟快照，通过 `command`、`group` 和已绑定的路由模板定位调用。应用使用实际命令代次执行，未登记受管命令时只读目录为空。

通过 `MetricsExporterOptions.SQLSourceOwners` 声明实际参与观测的命名 SQL 或 SQLite 来源。`metrics_sql` 交付只读池及真实连接获取指标。MySQL 和 PostgreSQL 的事务槽等待和执行前拒绝多维统计与原来源共享，SQLite 获取以 `direct` 归类。相同的来源指标可在本地读取，并随已启用的出口发布到统一部署身份。采集读取现有池状态与累计值，无需执行额外数据库查询。

Mapper 组件在 `Prepare` 阶段通过 `ProvideSQLMapperMetrics(ctx, scope, client)` 登记 MySQL 和 PostgreSQL，或通过 `ProvideSQLiteMapperMetrics(ctx, scope, client)` 登记 SQLite。把登记组件名列入 `MetricsExporterOptions.SQLMapperOwners`。各客户端必须绑定本应用有直接借用权的原数据源。同一组件可登记多个驱动，`metrics_sql` 和两个出口共享真实方法、数据库尝试与结果流指标。`sql.observability.metrics.record_rows` 默认开启，设为 `false` 时关闭确认行数系列。重叠的方法标签或超出完整容量的目录会阻止应用启动。

`ServiceOptions.Notifications` 配置的原通知队列会自动进入应用的抓取和推送出口。启动时预留全部渠道的队列和投递序列，启动后按原队列累计入队、丢弃、投递结局及时长。未启用通知引用时省略这些指标。业务组件仍可通过 `LookupNotificationMetrics` 读取同一原队列的中立快照。

应用 Schema Registry 初始化器准备的原客户端组会自动加入统一出口。初始化完成后，抓取与推送共用 Registry 查读、控制请求和缓存的固定指标目录，并在开放流量前核对整份序列预算。没有配置原 Registry 时省略这些指标，采集期间不访问远端 Registry。

`object_stores` 准备的原对象存储池也会自动加入统一出口。请求结局、实际成功字节和操作时延保持同一固定目录与进程身份，采集不触发对象请求或健康探测。

观测出口随每个快照生成 `napp_instance_info` 和 `napp_observability_heartbeat_unixtime_seconds`，与业务指标使用同一部署及进程标签。`napp_observability_scrapes_total` 按请求结果累计，`napp_observability_remote_write_total` 记录已确认批次、失败、队列挤出和停机丢弃。平台可用这些实际发出的样本核对外部提供的期望实例清单。

`listener: web` 发布 `metrics_http` 资源，由宿主挂载到实际 Web 路径。`listener: dedicated` 在准备阶段占有专用监听，并通过 `metrics_scrape_address` 交付实际地址。地址未声明时默认 `127.0.0.1:9464`，平台模式默认 `0.0.0.0:9464`。应用停机后先停止抓取和新采样，并等待已有请求和推送真正退出，再关闭原连接和来源。

Endpoint交付独立元数据，包含Listener、可选Bind、Path、MaxConcurrentRequests、ReadTimeout和Authentication。
listener只接受dedicated或web，默认dedicated；Bind省略为nil，出现时必须是IPv4或带方括号IPv6的字面IP:port，
允许端口0，不支持DNS或IPv6 zone，不清洗或规范化原文。
本计划不决定实际监听地址、平台曝光策略、Web端口或context_path前缀；这些仍由宿主复验和装配。

path默认/metrics，必须以/开头、最多128个UTF-8字节，拒绝..、?、#、{、}、*及控制字符。
校验保持字面路径，不解码百分号或替宿主执行实际路由匹配。
max_concurrent_requests默认4，严格整数1至32；request_timeout_ms默认2000，严格整数100至10000。
字符串或浮点数不做隐式转换。这些配置范围用于抓取声明，HTTPConfig的ReadTimeout仍只约束读者与编码，
网络连接和实际写入期限沿HTTP宿主合同。

```go
plan, err := snapshot.MetricsScrape(ctx)
if err != nil {
    return err
}
enabled, err := plan.Enabled()
if err != nil {
    return err
}
if !enabled {
    return nil
}
httpConfig, err := plan.HTTPConfig(ctx, nametrics_http.DefaultConfig())
if err != nil {
    return err
}
options := napp.DefaultMetricsHTTPOptions()
options.ReaderOwner = "observations"
options.HTTP = httpConfig
```

HTTPConfig保留宿主读者以及目录、快照、文本预算，只应用本计划的请求并发、期限和认证。
不调用读者元数据或数据读取；输出可交给NewHandler，也可置入MetricsHTTPOptions后由应用准备。
base.AccessToken必须为空，防止已有显式认证被配置覆盖。
停用计划返回ErrMetricsScrapeDisabled，不因调用装配而启用或读取材料。

auth.mode默认none，只接受none或bearer；token出现时始终要求原生字符串，显式null拒绝。
启用的bearer必须声明合法secret://引用，HTTPConfig沿计划捕获的原快照调用MetricsAccessToken，
因此配置换代不会把旧路径和新材料拼接。缺失或销毁材料、非法字节及取消返回零配置，不提供匿名回退。
none不读取闲置token字段。计划借用原材料集合，宿主须在实际准备期间维持其存活。

Enabled与Endpoint不授予监听或关闭权；Endpoint.Bind修改不会改变计划，默认及结构化格式化保持配置和引用私有。
宿主用同一快照准备部署Identity，将组件和Web消费者接入依赖图，再按Endpoint.Path挂载BindMetricsHTTP返回的路由。
本入口不提供remote-write、平台controller或自动资源采样。
计划与HTTP配置准备分别使用固定故障门禁，准备/恢复INFO、结构/停用/不支持/期限WARN、来源和异常ERROR，
取消INFO；不输出路径、地址、引用或外部错误，保留显式任务关联。

## 执行、调度与容量

`nabudget.New(capacity)` 建立正的固定容量，`TryAcquire` 满载立即拒绝。许可在真实工作结束后 Release，值副本共享一次释放状态。Close 仅停止新许可，Wait 可以在取消后重新调用。

`nabudget.NewRequest(parent, total)` 冻结请求的总 deadline。`Child` 只能缩短期限，继承父取消，取消子预算不取消父预算；`OperationTimeout` 取局部上限和总剩余时间的较小值。排队、重试、退避、网络和响应正文应传递同一个预算 Context；这些接口不承诺强制终止忽略 context 的驱动或函数。

`napart.NewRunner` 创建固定 worker 和总容量。`TrySubmit` 将排队与运行合计计费，同分区按成功受理顺序串行；不同 key 可能落到同一分区。没有内部等待提交队列。`Submission.Wait` 的 context 只影响观察，`Outcome.Err` 才是业务结果。排队时取消的任务在出队时形成未执行终态，容量在此之前仍保留。任务 panic 形成可观察失败；worker 非正常退出会停止新受理，并明确结束无人执行的队列责任。

`nasched.NewScheduler` 接受一个外部 Runner 和有限的任务注册容量。它不关闭 Runner；应用依赖顺序应为资源、Runner、Scheduler。注册完成后不可修改计划：

| 调度 | 首次与后续触发 | 过载处理 |
| --- | --- | --- |
| OneShot | 开放后等待 Delay，仅触发一次 | 拒绝记账，不自动重试 |
| FixedRate | 开放后等待 InitialDelay，之后按固定周期推进 | 跳过错过的周期；受 MaxInFlight 和 Runner 总容量约束，零 MaxInFlight 仍受总容量约束 |
| FixedDelay | 开放后等待 InitialDelay，真实完成后再等 Delay | 不重叠；受理被拒后等待一个 Delay 再尝试 |
| Cron | 按指定时区的六字段表达式计算下一时刻；空时区为 UTC，`-` 禁用 | 单任务最多一个已受理执行，拒绝和错过的触发不补跑 |

受管 Register 接受调度结构体的值形式，拒绝可变指针。Cron 表达式不接受内嵌时区前缀，时区统一由 Zone 指定。每个 Scheduler 的已受理执行与尚未收尾的结果观察合计不超过 Runner 总容量；这不增加共享 Runner 的执行容量。任务停止会收到协作取消，但不响应取消的正文仍保留 Runner 容量。`Snapshot` 提供有限任务集合的 Accepted、Rejected、Active、Completed、Failed；这些是进程内事实，不是持久账本。

旧 `napart.Executor` 与包级 `nasched.Register/Start` 继续保留原接口。需要上述生命周期和受理凭据时使用实例化入口，不应从旧入口的同名能力推导这些保证。

## 冻结文件配置来源

先用 [naml](../naml/README.md) 构造 `FileConfigLoader`，固定借入的 `os.Root`、主文件、profile、环境快照、imports 权限和各阶段容量，再建立应用的来源实例：

```go
source, initial, err := napp.NewFileConfigSource(ctx, loader)
if err != nil {
    return err
}
// initial.Config() 提供完整值、来源指纹及观察计划，宿主显式准备资源。
if err := source.Revalidate(ctx, initial); err != nil {
    return err
}

candidate, err := source.Load(ctx)
if err != nil {
    return err
}
// 候选绑定和资源准备完成后、进入应用发布锁之前，再检查来源证据。
if err := source.Revalidate(ctx, candidate); err != nil {
    return err
}
```

构造先读取主文件及活动 profile，判定provider启用状态并保护停用字段，再选择已经声明的 `yml`、`nacos`、`secret_providers` 及其依赖，冻结求值后的控制树和有序 imports，最后完成同次引导证据的完整装配。任何失败都不交付来源实例或初始候选。后续 Load 重新读取引导并比较两份合同，全部相同才允许 Finish 读取导入正文；合法声明改变返回 `ErrConfigSourceRestartRequired`，无效声明或读取失败保留 naml 或provider声明错误。拒绝不会改变启动合同，下次仍沿原合同判断。

比较保留合法控制结构中的缺失与显式 null、整数与浮点、数组顺序和声明位置；对象键顺序不影响相等，非负有符号/无符号整数等值，浮点正负零等值。表达式写法或依赖可以变化，但求值后的控制字段必须相同。环境字符串的字面量身份保留，不因比较再次求值。全部控制段都冻结，包括停用provider原样保留的字段；这些字段原文改变同样要求重启。本入口不创建Nacos或密钥provider客户端。

secret_providers缺失或为空对象时不增加字段策略；提供时必须为最多16项的对象，每个条目也必须为对象，名称采用1至64字节ASCII字母数字`-_.`。先只选择每项的enabled及其实际依赖，缺失表示false；已求值值只接受布尔值或精确字符串`"true"`/`"false"`，null、数字、其它文本和容器拒绝。已有宿主提示和环境权限仍作用于这次启用判定，不为了取得布尔值绕过原LiteralHint或关闭的环境回退。

启用判定完成后，enabled采用ScalarHint进入最终候选，保持布尔类型；停用条目的其它直接字段及其所有后代通过Prepared.Protect保持原值，不执行表达式或String/Scalar/JSON/Resolve子提示。enabled显式引用的依赖仍会被求值，不能把这种明确依赖解释成无需读取的停用材料。追加提示与宿主原提示共用4096项/2MiB上限，停用保护根同样受4096项/2MiB约束；非法启用状态或目录超额在导入正文读取前拒绝。

该来源阶段只确认目录形状、启用语义和冻结边界，不替代ParseSecretProviderDeclarations对七字段、kind、bootstrap引用和数值上限的完整校验，也不读取token或建立adapter。裸naml.FileConfigLoader不会自动应用这些provider专属规则；其它字面量需求仍由宿主显式指定Hints或Protect。

每次从新来源重新装配，删除字段、可选文件或通配命中不会保留旧值。固定通配规则内的命中变化和可选 profile 候选变化仍按 naml 的缺失、歧义与预算合同处理；新路径规则、模式和信任材料不能通过 Load 获得权限。同值文件变化可以改变 `Config().SourceFingerprint()`，与业务值身份分开。候选不可变，显式 getter 返回的容器副本不会改变来源合同。

`FileConfigCandidate` 私有关联来源实例。Revalidate 拒绝 nil、未初始化及跨实例候选，即使两个来源共享同一 loader；完整复验成功也不构成文件系统事务。资源准备后应在发布锁外复验，再由应用的发布门禁处理停止和并发资格。`Config()` 可交给 `naml.FileWatcher.Reconcile` 更新观察基线；观察确认、候选接受和组件应用是不同动作，FileConfigSource 不自动完成其中任何发布。

每轮沿 loader 的输入、解析、选择、完整求值与来源预算，控制树比较在各节点检查取消，不重新执行表达式。实例保留固定 loader、启动控制树、声明列表和最近一次来源观察摘要，没有候选历史、定时器或内部工作队列。可并发调用，但各调用预算独立，宿主需约束总并发；真实文件读取和同步日志返回前仍占有调用责任，panic/Goexit 保持原语义并执行已有句柄清理。借入根由宿主在所有调用和 watcher 真正结束后关闭。

来源启动、完整候选、复验成功和恢复记录 INFO；控制变化、容量或期限记录 WARN；读取、结构及异常退出记录 ERROR，正常取消 INFO。日志使用 `component=napp`、独立 `owner_id` 和固定 `config_source_start/load/revalidate` 操作，每阶段只有8类故障门禁，不按路径或输入增长。事件不输出路径、环境名称、正文、凭据、摘要或原始错误，正常返回的原始错误仍交给调用者。日志成功仅表示该阶段完整结束。

## 来源观察序号

`source.Observation()` 返回 `ConfigObservation` 副本：OwnerID 关联来源实例，Revision 关联已受理来源身份，Resolve 和 Watch 提供安全规模。初始完整候选的 Revision 为1；nil 或未初始化来源返回零报告。Load 和普通 Revalidate 不改变这个记录，失败也不覆盖最近成功事实。

```go
expected := source.Observation().Revision
candidate, err := source.Load(ctx)
if err != nil {
    return err
}
observation, sourceChanged, err := source.AcceptObservation(ctx, candidate, expected)
if err != nil {
    return err
}
_ = observation
_ = sourceChanged
```

AcceptObservation 先检查候选属于同一实例及期望序号仍有效，在锁外完整复验来源，最后在控制锁内重新比较序号并接受记录。已知过期轮次在读取前返回 `ErrConfigObservationStale`；读取期间其它轮次推进后也返回此错误。调用者应重新观察并重扫，不能把旧序号当作强制覆盖许可。无文件系统事务保证，读取完成后仍可能发生新变化，持续观察由 watcher 和宿主协调。

来源指纹不同才递增 Revision，即使最终业务值相同；来源身份相同则保留序号并返回 `sourceChanged=false`。达到 uint64 上限后，相同身份仍可确认，不同身份返回 `ErrConfigObservationExhausted`，保留旧记录，必须创建新来源实例；序号不回绕。它不代表业务配置版本、组件实际应用版本、watcher 已切换或通知已确认，宿主继续独立管理这些事实。

实际复验、取消和异常退出发生在提交之前时不更新记录。复验结束并通过取消检查后进入同步提交，之后的取消不回滚观察；同次日志使用实际提交序号，即使更晚轮次已推进。状态先于日志生效，控制锁不跨来源读取或日志 I/O；日志阻塞时 Observation 和其它受理仍能继续，原调用仍等待输出完成。该受理入口应在应用发布锁外使用，宿主负责应用关闭准入和业务发布资格。

观察接受与恢复使用 INFO，过期序号和序号耗尽使用 WARN，其它错误沿来源失败分类。观察受理单独保留10类固定故障门禁，事件带 `observation_revision` 和 `changed`，不输出来源摘要或配置材料。最近报告只有规模和序号，不保留候选正文、观察历史或额外根句柄。

## provider启动声明

`ParseSecretProviderDeclarations(ctx, raw)`从已经求值的`*naml.Resolution`校验并复制`secret_providers`目录，返回不可变的`*SecretProviderDeclarations`。缺失该段得到空计划；显式null、数组或其它非对象拒绝。计划不保留完整候选，不访问环境、文件、provider或网络，不创建adapter，也不授予读取权限；`Snapshot()`只报告声明数、启用数和累计引用文本字节数。

```yaml
secret_providers:
  vault:
    enabled: true
    kind: vault_kv2
    endpoint: https://vault.example.com
    mount: secret
    token:
      env: VAULT_TOKEN
    timeout_ms: 3000
    max_response_bytes: 262144
```

目录最多16项，停用项也计数。名称沿provider注册表的1至64字节ASCII字母数字`-_.`规则，不trim或改大小写；作为naml对象键还受其结构限制，含点号的目录名在形成Resolution之前即被拒绝。每项只能包含上例的七个字段；enabled缺失时为false，提供时必须是布尔值，null拒绝。其它字段可缺失或为null，但提供的非null值必须符合字段类型，即使该项停用也不能使用未知字段、数字endpoint或无效token标签。

| 字段 | 所有条目的结构限制 | 启用时的业务限制 |
| --- | --- | --- |
| kind | 可选字符串，最多64字节 | 必须为`vault_kv2`或`openbao_kv2` |
| endpoint | 可选字符串，最多4096字节 | 必须非空、非全空白；具体URL协议、目标和TLS授权由adapter构造另行验证 |
| mount | 可选字符串，最多128字节 | 非空ASCII字母数字`-_.`，不能为`.`或`..` |
| token | 可选的单标签对象`{env: 名称}`或`{file: 路径}`，标签值必须为字符串 | 必须提供独立来源；env沿1至255字节ASCII名称规则，file沿1至4096字节规范相对路径规则 |
| timeout_ms | 可选非负整数，缺失/null为3000 | 1至10000毫秒 |
| max_response_bytes | 可选非负整数，缺失/null为262144 | 1字节至1MiB |

声明文本必须是有效UTF-8且没有控制字符；名称、kind、endpoint、mount和token引用原文合计最多64KiB，重复文本和停用项同样计费。停用项可保留未知kind、空必填字段或尚未适用的非负数值，不把这些值转换成执行期限；所有文本长度和整个目录的预算仍生效。该预算限制保留的引用，不包括上游候选、Lookup复制或整个进程内存。

启用项无论是否已有消费者，都须通过完整声明门禁。token只接受env/file引用，不接受明文token、config_path或另一个provider，从声明结构排除provider启动依赖环。声明合格不证明凭据存在、文件可读、目标受信或远端可用，来源权限仍由宿主独立授予。

本入口只处理已求值值，不重新求值字符串。FileConfigSource按前述启用规则保护停用字段，并冻结整个secret_providers控制树；其它来源须由宿主明确安排同样的求值边界。计划的默认格式化、JSON及slog均不展开目标和bootstrap引用；声明日志使用固定有界门禁，不将目录元数据写入诊断。

## 独立凭据授权与提供器集合

`NewSecretProviderBuilder(ctx, SecretProviderOptions)`固定宿主的独立引导权限。`Access`中的每个`SecretProviderAccess`同时指定`Name`、`Endpoint`、`Mount`及恰一个`TokenEnv`或`TokenFile`，按完整组合精确匹配候选，不允许跨条目拼接权限，也不使用名称、URL或目录前缀授权。最多16项，同名拒绝，五个字段原文字节累计最多64KiB；名称64字节、目标4096字节、mount128字节、环境名255字节、规范相对文件路径4096字节。省略Access明确禁止全部provider。

`Environment`必须由宿主显式提供，装配器仅保留所需TokenEnv名称的原权限子集，不捕获进程环境，不绕过原白名单；值固定在环境快照中，启动后修改进程环境或原句柄变量不会改变它。TokenFile只能在借入的`FileRoot *os.Root`中读取，宿主应在全部Build真实结束后关闭根。`RootCAs`为nil使用系统根，否则复制宿主信任池。构造只复制权限和信任，不读取token或访问网络。

```go
builder, err := napp.NewSecretProviderBuilder(ctx, napp.SecretProviderOptions{
    Access: []napp.SecretProviderAccess{{
        Name: "credentials",
        Endpoint: "https://vault.example.com",
        Mount: "secret",
        TokenEnv: "VAULT_BOOTSTRAP_TOKEN",
    }},
    Environment: environment,
    MaxInFlight: 16,
})
if err != nil {
    return err
}
plans, err := napp.ParseSecretProviderDeclarations(ctx, raw)
if err != nil {
    return err
}
providers, err := builder.Build(ctx, plans, []string{"credentials"})
if err != nil {
    return err
}
registry := providers.Registry()
```

`Build`只装配显式选择的名称，最多16个，不接受重复；空名单交付空集合，不隐式选择全部启用项。它先检查**整批**名称存在、启用、完整授权组合及文件计划元数据，再读取任何token。未选择的声明不读取token；启用项的完整schema仍由ParseSecretProviderDeclarations校验。宿主授权的endpoint也必须通过[nasecret的目标门禁](../nasecret/README.md)，该adapter校验发生在取得本地token之后、任何网络请求之前。

token从固定环境或根内普通文件原样读取，最多8192字节，不trim或补换行，不再次求值，adapter只接受非空可见ASCII。文件每次Build重新读取并真实关闭；新文件内容不会改变已有集合。每个adapter复制独立token后立即销毁临时SecretBytes；部分失败、取消、panic或Goexit都会退役已创建adapter，不交付部分集合。Build不发HTTP，环境字符串和标准库内部副本没有强擦除保证。

返回的`SecretProviderSet`拥有全部adapter，`Registry()`交付独立注册表句柄。宿主仍须通过`ConfigSecretOptions.ProviderKeys`单独授予材料消费者确切(provider,key)权限；引导权限不等于材料读取权。每个集合的`MaxInFlight`默认16、范围1至256，所有provider共享，包含已经准入但尚未进入adapter的调用、HTTP、真实响应关闭及读取日志；满额立即拒绝，不另建等待队列。候选的timeout_ms和max_response_bytes继续受声明上限约束；各adapter期限只可缩短调用方context。

宿主停止并等待完整材料解析工作后调用`providers.Close(ctx)`。Close先永久撤销整个集合的新读取资格，之前取得的注册表与绑定同样受限，再等待真实责任结束并清除所有token。等待取消不替换既有请求的期限、不转移责任到后台；最后一个真实读取会继续完成唯一退役，无须等待者重试才能清理。一个adapter的日志异常不会跳过其它adapter的关闭；异常继续传播，后续等待可见固定关闭失败。`Snapshot().Closed`表示物理清理完成，Close还等待集合最终日志；同步清理和日志不能被等待预算抢占。集合不排干Provider.Read交付后调用方继续进行的解码、快照或发布工作，也不拥有已经移交的材料。

上述装配是显式宿主入口，不自动创建ConfigSecretResolver、不安装资源、不发布配置，也不接入FileConfigReloader或材料轮换。装配的本地引导使用传入ctx；ConfigSecretResolver的15秒材料预算从其自身权限预检后开始，若宿主需要引导和材料准备共用更短期限，应给两者传入同一个总预算context。默认格式化、JSON和slog隐藏授权定位符及集合内部状态；固定有界事件记录授权拒绝、装配完成、容量、停止准入和真实退役。

## 固定业务配置视图

`ConfigSnapshot` 关联一个正的期望版本与 `naml.Resolution` 的完整不可变值；`ConfigView` 再将目标应用状态与该快照整批冻结。业务操作先取得一个 view，再从同一个 `view.Snapshot()` 读取或绑定字段，后续构造的新视图不会改变旧值和旧状态。

```go
snapshot, err := napp.NewConfigSnapshot(1, candidate.Config().Resolution())
if err != nil {
    return err
}
binder, err := naml.NewBinder(naml.BindOptions{})
if err != nil {
    return err
}
var settings map[string]any
if _, err := snapshot.Bind(ctx, binder, &settings); err != nil {
    return err
}
view, err := napp.NewConfigView(snapshot, nil)
if err != nil {
    return err
}
_ = view
```

构造快照不重新求值、读取来源、脱敏或安装资源。宿主负责在构造前完成来源合同、适用的结构校验和敏感材料边界，并在真正发布时管理版本递增；构造器本身允许独立创建相同或更小的正版本。快照只保留 Resolution，不持有 FileConfig、根句柄或全局更新入口。`Tree()` 返回容器副本，正文可能敏感；默认格式化与结构化日志只显示版本和规模。

需要显式遮蔽普通配置中的字段时，可先对已求值Resolution调用`Redact(ctx, paths)`，再把完整返回值传给NewConfigSnapshot。投影不重新执行表达式，未指定字段保持原样；原候选仍归宿主保护。FileConfigReloader和FileConfigDriver目前不会自动执行这个投影，也不会自动解析秘密声明或绑定同代材料快照；独立构造一个脱敏ConfigView不代表自动重载链已经具备该材料边界。

也可用`ParseSecretDeclarations(ctx, raw)`从同一份已求值候选解析`secrets`，再调用计划的`Redact(ctx)`取得完整投影。计划绑定解析时的不可变结果，之后替换原Resolution变量不会换掉投影正文；计划持续保留未脱敏候选，须由宿主保护。两步均不访问环境、文件或provider，不解析材料，不授予来源权限，也不发布应用状态。

```yaml
secrets:
  service_key:
    encoding: base64_after_concat
    max_bytes: 64
    fragments:
      - config_path: security.key_prefix
      - env: SERVICE_KEY_SUFFIX
```

`secrets`缺失表示空集合，显式null或非对象拒绝。每份声明必须恰好包含`encoding`、`max_bytes`和`fragments`：编码只接受`raw`、`base64_after_concat`、`hex_after_concat`；上限必须是1至16MiB的整数；分片必须有1至32项且保持顺序。材料ID为1至128字节的ASCII层级，各非空段只含字母数字`-_.`，不能是单独的`.`或`..`；此入口还受naml对象键约束，含点号的ID会在产生Resolution之前被拒绝。每个分片只能有下列一个标签，provider内部也拒绝未知字段：

| 标签 | 引用合同 |
| --- | --- |
| `config_path` | 最多512字节、128段的严格点分对象路径；无空段、ASCII空白、控制字符或数组括号，首段不能是`secrets`。不读取目标值，不验证它存在或为字符串 |
| `env` | 1至255字节，只含ASCII字母数字和下划线；不查询进程环境 |
| `file` | 1至4096字节，按当前平台校验为规范相对路径且不能是`.`；不打开文件，也不取得根目录能力 |
| `provider` | 对象`{provider: 名称, key: 引用键}`；名称1至64字节，只含ASCII字母数字`-_.`，键1至512字节；不查找或调用提供器 |

引用文本必须为有效UTF-8且无Unicode控制字符。全部声明最多256份，ID、编码名称和分片引用值累计最多1MiB，重复项照样计费；`Snapshot()`只报告这些规模。初次读取`secrets`会复制该子树，仍受原Resolution的树预算约束；1MiB约束保留的引用文本，不是进程内存上限。默认格式化、JSON和结构化日志不会展开计划正文或引用。

投影遮蔽**全部**`config_path`，与使用方是否启用无关；现存位置无论原类型都变成`<redacted>`，缺失不创建，父子重叠允许。其余配置、声明元数据及其它字段中的相同值保持原样，不再次求值表达式，不擦除原始字符串。需要对外发布时，由宿主将返回值交给`NewConfigSnapshot`。严格路径不支持用括号表达对象键或数组位置；需要其它显式路径投影时使用naml的`Resolution.Redact`。自动重载、材料来源绑定、同代材料准备及consumer轮换仍须由宿主另行协调。

使用配置字符串、宿主固定环境快照、固定根文件或显式provider时，`NewConfigSecretResolver(ctx, ConfigSecretOptions)`可以固定活动ID、确切来源权限和每代预算。其`Resolve(ctx, generation, declarations)`从绑定候选准备材料，同时返回`*ConfigSnapshot`与`*nasecret.SecretSnapshot`，两者使用同一正代号，配置快照已绑定材料的读取能力。宿主应保留原始候选的变化判断依据；构造成功不会发布ConfigStore、安装资源或自动推进代号。

下面假设`service_key`的两个分片均声明为对应的`config_path`；环境分片需另外明确配置Environment与EnvNames。

```go
policy, err := napp.NewConfigSecretResolver(ctx, napp.ConfigSecretOptions{
    IDs:   []string{"service_key"},
    Paths: []string{"security.key_prefix", "security.key_suffix"},
    Bytes: 64,
})
if err != nil {
    return err
}
declarations, err := napp.ParseSecretDeclarations(ctx, raw)
if err != nil {
    return err
}
config, materials, err := policy.Resolve(ctx, generation, declarations)
if err != nil {
    return err
}
defer materials.Destroy() // 所有实际使用者结束后才能清除这一代材料。
_ = config
```

策略复制输入列表，最多256个活动ID、8192条配置路径、4096个环境名称、8192条文件路径和8192个provider/key组合。全部文本合计最多1MiB，provider名称按每个组合重复计费，各类重复项拒绝。配置路径沿上述严格`config_path`语法，仅精确命中，没有前缀授权；空ID列表明确选择空材料集合。`Bytes`默认16MiB，最大64MiB；每次准备先按**全部活动声明的max_bytes总和**预约，即使实际正文很短也不能越过声明额度。该额度不是原始配置、环境、投影、读取缓冲、临时容器、独立快照和调用方副本的合计内存限制。

每轮完整检查活动ID是否存在、所有分片是否为已授权`config_path`、`env`、`file`或`provider`、累计预约是否足够，再进行投影与材料读取。未授权、总额不足或文件计划元数据无效时，整批在读取材料位置之前拒绝；合法的未活动声明不读材料，但它们的配置路径仍全部遮蔽。活动配置路径必须存在且是字符串，不把数字或子树转换为字节。每份材料先取得配置与环境字符串，再将它们与文件、provider按声明顺序完整拼接，只解码一次，不trim、不补换行、不再次执行字符串中的表达式。

环境分片必须同时提供`Environment *naml.Environment`和`EnvNames []string`。名称沿材料声明的1至255字节ASCII字母数字/下划线规则；省略名单禁止所有环境读取，即使Environment非nil也不会自动授权。提供非空名单但没有Environment返回`ErrConfigSecretInvalid`。构造使用`Environment.NarrowFallback`，原回退名单存在时只能取其子集，不能替换或扩大它；结构覆盖权限不提供材料读取权限。相同文本出现在Paths中也不能授权env来源。

Environment由宿主通过`naml.NewEnvironment`或明确的启动捕获创建，准备器自身绝不调用CaptureEnvironment。构造只验证名称与权限，不读取值；之后进程环境变化或宿主替换Environment变量均不影响已冻结内容。未活动声明中的非法UTF-8值不会因构造而被访问；实际读取的值缺失返回`ErrConfigSecretMissing`，非法编码沿naml返回Encoding，空字符串作为空分片保留，最终完整材料仍不能为空。固定环境值及其原始副本不承诺安全擦除。

文件分片必须同时提供`FileRoot *os.Root`和`FilePaths []string`。Root由宿主通过os.OpenRoot取得，名单沿上述规范相对路径语法，只允许精确命中；配置Paths或EnvNames中的相同文本不能授权文件。省略FilePaths禁止全部文件读取，即使FileRoot非nil也不保留根能力；非空名单但根为nil返回ErrConfigSecretInvalid。构造不检查文件存在，也不读取、枚举或监听目录；宿主须在全部Resolve实际结束后关闭Root，使用期间不能覆盖句柄。替换options.FileRoot变量或原名单不会改变已冻结权限。

每次Resolve都读取当次文件内容；文件不是环境快照的一部分，之后准备新代可取得新内容，既有材料快照保持原字节。每份活动材料的文件路径原文累计最多64KiB，重复路径按出现次数计费，平台支持与路径预算在全部材料读取之前预检。实际读取沿[nasecret的混合来源合同](../nasecret/README.md)：所有分片共享按最终编码推导的输入预算和65536次Read额度，文件必须为普通文件，读取前后复核身份及元数据，每个文件真实Close后才处理下一项，全部关闭后才统一解码。文件缺失不会跳过，打开失败、来源变化或Close失败均不交付该代，底层脱敏错误分类保持可观察。取消和日志等待不免除实际关闭责任。

根内相对符号链接允许，越界或绝对链接拒绝；硬链接、挂载点和恢复元数据的并发写入不在这层隔离保证内。多文件顺序读取不是文件系统事务，Resolve也不保存供业务发布前再次复验的文件证据；宿主需要一致来源帧或准备后的稳定内容时，须安排相应文件发布协议。只有nasecret支持的文件平台才能准备活动file声明；纯配置/环境策略保持可用。

临时材料先复制进入独立快照，再逐份实际清除；任何取消、失败或异常都不交付部分结果，已准备而未交付的快照也会销毁。清除与结果日志属于原调用，不能把超时当作这些工作已经完成。成功交付后的材料快照归宿主管理，其Destroy不影响原候选、先前或并发构造的独立代；宿主已经取得的Copy副本仍须自行清除。最终交付检查之后、成功日志等待期间发生取消，不追溯撤销已完成结果。

provider分片必须同时提供`Providers *nasecret.ProviderRegistry`和`ProviderKeys []ConfigSecretProviderKey`。每个组合包含确切Provider名称和Key，沿nasecret的64字节名称及512字节引用约束；同一key在不同provider中是不同权限，不按名称或key前缀授权。省略名单禁止全部provider读取，即使传入注册表也不保留其能力；非空名单但无注册表返回ErrConfigSecretInvalid。构造逐组合调用Bind冻结独立来源句柄，缺失来源或非法引用立即拒绝，不读取adapter；之后替换原注册表变量、options字段或名单不会改变已冻结权限。

```go
policy, err := napp.NewConfigSecretResolver(ctx, napp.ConfigSecretOptions{
    IDs:       []string{"service_key"},
    Providers: registry,
    ProviderKeys: []napp.ConfigSecretProviderKey{
        {
            Provider: "primary",
            Key:      "team/service#field",
        },
    },
})
if err != nil {
    return err
}
_ = policy
```

使用 `Providers` 时，宿主预先构造 registry 并管理 adapter 与独立信任根。adapter 须遵守[nasecret 的缓冲移交合同](../nasecret/README.md)，保护连接目标、响应、凭据和重定向，并关闭实际响应。所有 provider 分片与其它来源共享单材料编码输入及 65536 次 Read 额度，一次完整 Provider.Read 计一次。返回缓冲处理后立即清除，原始 adapter 错误统一脱敏。

在文件请求入口需要随候选装配 Vault 或 OpenBao KV v2 时，设置 `ConfigSecretOptions.ManagedProviders` 为宿主用 `NewSecretProviderBuilder` 建立的独立引导权限，并继续配置 `IDs` 及每个精确的 `ProviderKeys`。例如活动 `signing_key` 可以使用 `{Provider: "vault", Key: "team/service#key"}`。把该 resolver 传给 `NewFileConfigRequestReloader` 即可用于首代与后续 `Reload`。`ManagedProviders` 与 `Providers` 互斥。

每轮先核对所有活动材料的来源、额度和读取权限，再从同一候选的 `secret_providers` 选出这些材料实际引用的启用条目。宿主授信固定目标、mount、独立 token 来源和 TLS 信任。环境 token 取自宿主冻结快照，文件 token 从固定根在每轮重新读取。所有私有提供器在本轮快照交付前退役，请求只读取已发布材料。引导、权限、远端读取或退役失败时，入口保留之前的完整请求代。

存在活动provider时，整批权限预检之后、投影和材料准备之前建立**共同15秒总期限**，宿主context更早到期则采用更早期限，不为每个adapter或材料重新计时。未活动provider不访问，也不会单独启动这个预算。期限只阻止后续操作和未完成交付，不能抢占忽略ctx的adapter、真实Close或日志；宿主仍须等Resolve实际退出。最终交付检查后发生的取消不撤销已完成结果。默认格式化、JSON与slog不展开ConfigSecretProviderKey定位符。

这个准备器不根据组件enabled字段推断活动ID。活动选择、独立启动信任和策略生命周期由宿主控制；FileConfigReloader和FileConfigDriver不会自动调用它，具体远端adapter与consumer轮换需要相应的独立owner协议。

宿主自行准备材料时，也可对已完成适用脱敏的配置快照调用`WithSecrets(materials)`。它校验正代号一致且材料尚未销毁，返回独立的绑定句柄，捕获原配置与材料身份；替换原变量不会换掉已绑定内容。它不重新解析或脱敏配置、不复制材料正文、不取得Destroy权。单独的`NewConfigSnapshot`仍创建未绑定快照。

ConfigView和ConfigStore保留整个绑定快照；业务只需一次取得`view := store.Load()`，随后通过同一份`view.Snapshot()`读取配置和调用`CopySecret(ctx, id)`。该入口返回独立字节副本，未命中为`nil, false, nil`，未绑定返回`ErrConfigSecretBinding`，宿主已销毁时沿nasecret返回错误；不返回内部存储或销毁入口。`SecretState()`返回代号、规模、是否销毁以及是否绑定，不能把状态观察当作使用租约。两次独立的store.Load之间仍可能发生发布。

`candidate.SecretDependenciesChanged(ctx, previous, path)`判断目标的配置段是否受材料变化影响。两份配置必须各自绑定有效同代材料，通常previous来自目标最后成功使用的视图；不要求代号相邻或递增。方法先读取两份配置的同一路径，再用材料私有摘要比较新增、移除和正文变化ID，同时检查新旧子树中的字符串、数组元素与对象值。只有精确`secret://`前缀后的完整ID命中变化集合才返回true，不检查对象键，不trim、不改大小写、不做URI解码或表达式求值。删除旧引用也会检查旧段，未被所选段引用的材料变化不会影响结果；相同材料不因代号变化而视为已变。

path沿naml的4096字节、128段路径规则，空串表示根；即使材料完全相同也校验完整路径。缺失段和null没有引用，但不能用未绑定或已销毁的材料替代显式空集合。子树复制和遍历沿原Resolution的节点、文本及深度预算，变化ID最多2048个，不读取材料正文或外部来源。宿主应另行比较普通配置差异；本方法不决定ApplyFailed或RestartRequired，不安装资源、不推进版本、不销毁旧材料。材料索引捕获后的销毁不撤回历史比较结论，这不是存活租约或提交资格复验。正常比较不逐次记录日志，失败与恢复使用固定有界门禁且不输出路径、ID、原文或摘要。

Publish和ApplyPrepared都会保留候选中的材料绑定，并在同步发布或开始安装之前复核材料状态。已有绑定的链不能发布未绑定快照，返回`ErrConfigSecretRequired`；需要移除全部材料时，必须显式绑定同代空集合。材料已销毁或代号失配返回`ErrConfigSecretBinding`，不会安装目标或推进版本、订阅。ApplyPrepared的目标失败仍保留该目标最后成功版本，不能据此提前销毁它使用的旧材料。

Store关闭、订阅关闭或发布新视图均不会销毁材料。宿主须等该代所有配置读者和仍依赖旧代的真实资源结束后，再调用原材料快照的Destroy；过早销毁会使已有视图之后的材料读取失败，状态复核不能代替这种生命周期协调。原先已复制给调用方的字节也不会被Destroy追溯清除。自动FileConfigReloader会拒绝初始视图已有材料绑定的构造请求，因为它尚不承担材料准备与退役责任。

### 受管请求视图

需要明确排干旧请求时，宿主可为每一代已准备的完整视图构造一次`NewConfigViewOwner(ctx, view, options)`，之后让该代请求通过`owner.Use(ctx, action)`进入。构造要求有效的同代材料绑定，显式空集合合法，未绑定、已销毁或代号失配返回`ErrConfigSecretBinding`。它冻结配置句柄与目标状态，并通过`nasecret.SnapshotOwner`复制独立材料；构造成功后原材料可以独立销毁，Owner退役也不会改变原视图或配置发布槽。

```go
owner, err := napp.NewConfigViewOwner(ctx, view, nasecret.SnapshotOwnerOptions{
    Bytes:  4 << 20,
    Uses:   32,
    Copies: 16,
})
if err != nil {
    return err
}

err = owner.Use(ctx, func(request *napp.ConfigReadView) error {
    body, found, err := request.CopySecret(ctx, "service/signing-key")
    if err != nil {
        return err
    }
    if !found {
        return napp.ErrConfigSecretMissing
    }
    defer clear(body)
    return useSigningMaterial(body)
})
```

片段中的`view`由宿主完整准备，`useSigningMaterial`是同步业务消费函数。`ConfigReadView.Version`、`Lookup`、`BindSection`、`Status`和`Statuses`始终读取该请求固定的配置与状态；`CopySecret`只通过同一代的受管Reader复制材料。没有重新求值、自动脱敏或secret://解引用，也不暴露原始材料快照与Destroy入口。目标状态仍是构造时的实际结论，不能因请求可读取期望材料就认为所有目标已应用。

Bytes默认16MiB、范围1至64MiB；Uses与Copies分别默认16、范围1至256，全部请求共享Copies额度。容量满立即拒绝，不创建等待队列。Use保留回调错误、panic和Goexit；退出时禁止该作用域新复制，再等已进入的Copy及同步日志结束，最后归还请求名额。回调应自行等待子操作；框架不跟踪已交付字节之后的额外业务任务。

换代或停机时由宿主调用`owner.Close(waitCtx)`：先停新Use，已经受理的作用域仍可读取旧代，真正退出后清除Owner私有材料。等待取消不会抢占请求、提前清除或遗失最后读者的退役责任。Close只成功于清除及最终退役日志结束；`Snapshot().Closed`仅表示物理清除。保存ConfigReadView不会延长材料资格，Use结束后的CopySecret返回`nasecret.ErrSnapshotOwnerClosed`；普通配置与状态作为不可变历史值仍可读取。

宿主负责选择请求进入哪一代Owner，并在适当时机关闭旧代；这不是自动发布器。原`ConfigStore.Load`、Publish、ApplyPrepared和手动材料Destroy保持原语义，FileConfigReloader不会自动创建或交换Owner。普通配置与已交付字节各自保留原副本和敏感数据边界；构造Owner不清除未脱敏来源，也不关闭SQL、Redis等目标资源。

### 受管请求的原子换代

`NewConfigRequestStore(ctx, initial, options)`建立独立受管请求发布槽，initial必须是已绑定同代材料的完整ConfigView，options沿`nasecret.SnapshotOwnerOptions`。实例拥有独立材料副本；原输入视图及其材料仍归宿主。每代正文默认16MiB、最大64MiB，实际请求与Copy分别默认16、最大256。

`store.Use(ctx, action)`在同一个短门禁中选中当前代并登记责任，之后才进入底层读取作用域。即使请求停在context方法、日志或尚未调用业务回调，选中的代也不会被发布者提前清除。每代Uses额度覆盖这段准入、实际回调、已经受理的Copy和全部请求日志；满额返回`ErrConfigRequestsCapacity`，没有等待队列。当前与旧代各自受同样的Uses/Copies额度约束，两个代际共存时合计上限为每代上限的两倍。

```go
requests, err := napp.NewConfigRequestStore(ctx, initialView, nasecret.SnapshotOwnerOptions{
    Bytes:  4 << 20,
    Uses:   32,
    Copies: 16,
})
if err != nil {
    return err
}

report, err := requests.Publish(ctx, expectedVersion, nextView)
if report.Published {
    // 新请求已选中新代；后续等待失败不撤销这次发布。
    recordPublishedVersion(report.Version)
}
if err != nil {
    return err
}
```

initialView、nextView和`recordPublishedVersion`由宿主提供。宿主先完成候选来源复验、配置脱敏及真实目标应用结论，再调用Publish；发布槽不替代资源安装协议。请求通过`requests.Use(ctx, func(view *napp.ConfigReadView) error { ... })`读取固定配置、状态和材料。不要在仍使用该实例的回调内无限等待Publish或Close，因为旧代退役会等待该回调本身结束。

`Publish(ctx, expected, next)`要求当前版本仍为expected，next版本恰好加一，最大uint64拒绝继续推进。候选在锁外完整复制，提交前复核取消与关闭资格，再原子交换新请求的选代入口；已登记旧请求保持旧代。唯一准备名额贯穿候选构造、清理、发布等待及终态日志。发布槽最多拥有当前代和一份准备中或退役中的材料，旧代未完成时返回`ErrConfigRequestsBusy`，不复制第三份材料。

报告中的Published与RetirementComplete分别表示新代已经可见、旧代真实清理及退役日志已经结束。发布后的context取消可以返回错误且Published为true，此时新请求继续使用新代，旧请求退出后自行接续清理；不依赖发布者重试才能回收。若当前调用取得同步清理责任，内存清除和同步日志不会被context抢占。持有输入材料、普通配置历史副本或已交付字节的宿主仍承担自己的内存责任，这项两代限制不是进程RSS上限。

`Close(ctx)`先关闭请求和发布准入，随后等待两代读者、已受理准备以及所有退役责任真正结束。等待超时不取消原请求，不丢失最后请求或准备者的清理责任；没有后台收尾任务。首次关闭日志也在完成边界内。Snapshot分别报告当前Uses、RetiringVersion/RetiringUses、Preparing和关闭状态；Closed表示所有拥有材料已退役，Close成功还要求最终关闭日志结束。

普通准备失败保持当前代可用；发布或退役异常会停止后续请求与发布，保留已发布代号，并通过Close完成整体收尾。`ErrConfigRequestsFailed`表示该实例保留了异常事实，重复Close不会把历史失败改写为成功。业务请求自身返回error、panic或Goexit只归还本次真实责任，不自动停止整个只读发布槽。全部事件使用固定有界门禁，不输出配置、目标名、材料ID、正文或原始错误。

宿主为同一业务读取路径明确选择发布入口。配置、材料以及 `http_clients` 使用此发布槽的同一个提交点，其它目标的实际应用事实仍由宿主写入视图。

### 文件配置与材料的请求重载

`NewFileConfigRequestReloader(ctx, source, initial, resolver, options)` 把已有 FileConfigSource、初始候选和固定 ConfigSecretResolver 连接到独立请求入口。构造准备版本 1，`Use` 读取同代脱敏配置和材料，`Reload` 执行一轮完整重载，`Close` 停止并排干。声明的 `http_clients` 使用所选视图的同代连接池。此入口的通用目标状态表为空。

`NewNacosFileConfigSource(ctx, loader, connect)` 可提供同一请求入口的初始候选。加载器通过原权限授权 Nacos 导入，引导启用且本地证据有效后才调用 `connect`。宿主用收到的作用域准备客户端，并在全部来源读取结束前保留客户端。后续重载复用同一客户端和导入顺序，连接、来源合同或 `application` 启动配置发生变化时要求重启。业务校验或来源装配失败时保留上一已发布请求代次。远端正文只有格式或注释变化时可以推进来源观察序号，等值配置保留原请求代次。[Nacos 启动配置](../config-boot/README.md)

`NewNacosRPCFileConfigSource` 使用宿主借入的原生 Nacos 会话执行首拉和后续读取。`source.WatchNacos(ctx)` 重新核对本地启动权威后，在该会话上观察同一有序配置组。宿主为原生会话、观察者和配置请求入口分别承担实际关闭责任，先关闭观察者和请求入口，再关闭原生会话。

```go
requests, err := napp.NewFileConfigRequestReloader(ctx, source, initial, resolver, napp.FileConfigRequestOptions{
    Requests: nasecret.SnapshotOwnerOptions{
        Bytes:  4 << 20,
        Uses:   32,
        Copies: 16,
    },
})
if err != nil {
    return err
}
report, err := requests.Reload(ctx)
if report.Changed {
    recordPublishedVersion(report.Version)
}
if err != nil {
    return err
}
```

source、initial、resolver 和记录函数由宿主提供。来源冻结导入、profile、环境权限及 yml/nacos/secret_providers 控制合同，resolver 固定活动 ID 以及确切的 config_path、env、file 和 provider 权限。配置 `ManagedProviders` 时，每次准备按同代声明装配所用的 Vault 或 OpenBao 提供器。请求通过 `requests.Use(ctx, action)` 取得 ConfigReadView，材料只在作用域内可读。可选 Validate 在脱敏投影上校验业务结构。校验失败保留当前代，使用固定错误记录诊断。

每轮先取得唯一重载名额，再完整加载候选并复验配置文件，解析全部声明和活动材料。原候选与脱敏投影的确定JSON分别最多1MiB；前者在材料读取之前检查，后者在投影后检查。文件与provider材料每轮重读，环境来自启动时冻结的快照。比较脱敏配置和活动材料内容，相同内容不推进请求版本；仅材料变化也发布下一代。版本达到最大uint64后拒绝后续Reload，序号不回绕。

发布前完成独立材料复制，然后清除临时材料、再次完整复验配置文件并接受来源观察，最后在请求门禁内交换完整代。配置文件在准备期间发生已知变化时拒绝候选。来源观察和请求版本是两个事实：来源注释或排版变化可以只推进观察；文件/provider材料单独变化可以只推进请求版本。`Changed=true`表示新代已发布，发布后等待错误不会撤回；RetirementComplete表示旧代实际读者及退役日志已结束。同值成功时它为true。

一次最多进行一轮完整读取。旧请求尚未退役时，下一轮Reload在来源和材料读取前立即返回ErrConfigReloadBusy。请求槽沿每代Bytes/Uses/Copies额度，最多保留当前与候选或旧代两份私有材料；解析阶段另外持有受resolver预算限制的临时材料及逐项摘要复制，不能把两代额度当作整个进程的RSS上限。比较基线只保留私有摘要，不额外长期保留旧材料正文，也不公开摘要。

Close先停止后续重载、定时驱动与请求，取消正在进行的来源预算；实际provider、读取、清理和同步日志仍须真正退出。超时后，原准备调用及最后请求继续承担清理责任。Snapshot.Reloading包括准备、发布等待、临时清除和终态日志，Requests.Version取实际已发布代号；DriverID在驱动真实退出前保持非零，Closed也等待驱动。准备或发布异常永久保护入口，Close保留固定失败；正常校验拒绝或取消允许后续重试。不要在自身Use内无限等待Reload或Close。

宿主可以手动触发Reload，或显式建立下面的定时驱动；构造重载入口本身不启动后台任务。它复验配置文件证据，不声称多个外部材料来源组成原子事务，也不保证复验之后外部文件或远端值不会再次变化。文件根、来源和provider集合由宿主管理，必须在本入口真实排干后再关闭。原始候选字符串、请求交付的字节和普通配置副本仍由各自持有者负责。

### 请求材料的定时刷新

`StartFileConfigRequestDriver(ctx, requests, options)`显式启动一个串行循环，定期调用上面的完整请求重载。它不依赖配置文件变化通知，所以文件或provider材料单独变化也会被重新读取。它不建立原生文件监听、文件观察器、provider订阅或待执行任务队列。

请求入口由 `NewNacosRPCFileConfigSource` 的候选创建时，可用 `StartNacosConfigRequestDriver` 接收同一会话的原生通知。已完整读取的配置组直接进入本地权威复验、业务校验和请求换代。空闲时每 15 秒主动请求同一观察者补拉，宿主可用 `Interval` 调整。整组读取或候选验证失败时保留上一业务视图。驱动关闭时等待原生观察者退出，已采用的请求视图仍可由宿主正常排干。

宿主已登记配置中心贡献者时，可用 `StartNacosConfigRequestDriverWithReadiness` 启动同一流程。`NacosConfigReadinessPolicy()` 使用一次失败和一次恢复阈值，45 秒无新观察时降级。远端不可用、候选被拒绝或新鲜度过期时，默认策略继续允许最后成功的请求视图接流。驱动完成退出后显式撤销配置就绪证据。

原生会话中断后，驱动保留已经发布的业务视图，按退避检查本地启动权威并用原连接选项重建订阅。替代连接取得完整首组后才成为当前来源，完整候选仍须通过原发布门禁。驱动停止时结束自己建立的替代会话，启动时借入的原会话由宿主管理。

```go
driver, err := napp.StartFileConfigRequestDriver(ctx, requests, napp.FileConfigRequestDriverOptions{
    Interval:      30 * time.Second,
    ReloadTimeout: 15 * time.Second,
})
if err != nil {
    return err
}
```

requests为已准备首代的FileConfigRequestReloader。Interval默认30秒、最少10毫秒，ReloadTimeout默认30秒；两者由宿主固定，不从被刷新配置取得。首轮以及每轮读取、准备、发布等待和结果日志真正结束后，才等待完整Interval。慢调用不会积累错过的周期。单轮期限只作协作取消，不会在旧provider读取尚未返回时启动替代调用。

驱动独占该入口的重载权，从初始化日志直到最终完成日志都保留借用。期间手动Reload和第二个驱动立即返回ErrConfigReloadBusy；业务Use继续读取当前代。旧代请求未退役时，完整重载本身拒忙，驱动等待下个间隔，不继续读取材料。普通文件、材料、校验或期限失败按固定间隔重试；版本或观察序号耗尽停止驱动。事件按固定类别限频，保留抑制数与恢复事实。

`driver.StopAdmission()`无I/O地撤销新周期并取消正在进行的一轮；`Wait(ctx)`只观察真实退出；`Shutdown(ctx)`组合停止与等待。它们不关闭业务读取，正常退出并归还借用后可以手动Reload或重新建立驱动。父context取消也只请求驱动停止。`requests.Close(ctx)`则同时停止请求和驱动，并等待两者的真实责任及同步日志，再由宿主关闭来源根和provider集合。

驱动Snapshot包含饱和Attempts、InFlight、最近正常返回的LastReload及LastAttemptOK。最近报告可能落后于发布槽；判断业务当前代使用requests.Snapshot().Requests.Version。后台panic或Goexit转成固定失败终态，原始正文不会进入日志；Wait返回ErrConfigDriverExited。驱动自身日志异常不会撤销当前只读材料资格，实际重载异常仍按入口合同保护。请求入口DriverFailed保留最近驱动异常，Close也返回该固定失败；新驱动取得独占借用权后重新记录其终态。等待超时不等于退出，借用权不会提前释放。

### 固定路径与目标状态

`Lookup(ctx, path)` 只复制同一快照中的选定子树，沿用 naml 的严格字段与数组路径；空串表示根，最多4096字节和128段，不把 `/` 当作分隔符。存在的 null 与缺失分别返回 `nil, true, nil` 和 `nil, false, nil`。完整路径在遍历前校验，路径、逐节点复制和交付前均有取消边界。

`BindSection(ctx, "log", binder, &settings)` 使用显式复用的 naml Binder，仅对所选段执行独立输入与目标预算。缺失返回 `ErrConfigSectionMissing` 并保留原目标；显式 null 由目标类型判断是否接受，未知字段沿 Binder 策略处理。`Bind(ctx, binder, &settings)` 等价于绑定空路径的完整树。

绑定保留 Binder 的输入、目标存储、未知字段、取消及异常退出合同，全部成功才替换目标，表达式字面量不会再次执行。先复制选定子树，再交给绑定器冻结和构造，两个阶段的内存成本分别存在；子树复制仍受原 Resolution 的规模限制，没有并发总 RSS 保证。成功绑定不等于资源应用，旧快照绑定也不会悄悄读取较新配置。读取与绑定分别保留有限失败及恢复事件，正常可选缺失不会清除必需段绑定失败；不输出字段路径或材料，日志真实结束前调用仍有责任。

目标状态由宿主按实际结果提供：

| 状态 | AppliedVersion |
| --- | --- |
| `ReloadApplied` | 必须等于本视图的期望版本，只能在实际安装成功或宿主确认无需变化时记录 |
| `ReloadApplyFailed` | 保留最后成功版本，0 表示从未成功 |
| `ReloadRestartRequired` | 保留最后成功版本，等待宿主重启策略 |

任何目标的 AppliedVersion 都不能大于期望版本。`Statuses()` 返回独立映射，`Status(name)` 返回状态副本及是否存在；缺失目标没有成功结论。状态构造不执行安装、回滚、重试或重启，也不验证宿主声称的运行态。无关更新或同值轮询不能据此把失败状态改为成功，发布方必须保留真实历史和最后成功版本。

状态表最多 `MaxReloadTargets`（1024）个目标，名称最多 `MaxReloadTargetBytes`（256）个 UTF-8 字节，不能为空、含首尾空白或 ASCII 控制字符。全部检查成功才交付视图，未知状态、版本不一致或超限整体拒绝。状态表构造期间宿主不得修改输入，返回后修改原表或 getter 副本不影响视图。当前状态值只含有限状态和版本，不接收任意错误正文。

快照与视图准备、固定门禁恢复记录 INFO，目标容量拒绝 WARN，非法快照或状态 ERROR；这些是材料构造事件，不是组件应用事件。日志不输出目标名称或配置值。ConfigStore 可提供当前视图与更新提示，密钥 generation 和自动组件安装仍需单独的应用协调。

## 原子视图发布与最新值订阅

```go
store, err := napp.NewConfigStore(initialView, napp.ConfigStoreOptions{
    Subscribers: 64,
})
if err != nil {
    return err
}
defer store.Close()
subscription, err := store.Subscribe()
if err != nil {
    return err
}
defer subscription.Close()

// 一次业务操作持有同一视图，不在不同字段之间重新加载全局值。
view := store.Load()
_ = view
// 发布方先完成来源、结构、资源准备和应用资格，nextView 的版本须恰为当前版本加1。
if err := store.Publish(ctx, view.Snapshot().Version(), nextView); err != nil {
    return err
}
```

ConfigStore 保留初始正版本，每次 Publish 要求 `next.Version == expected+1`，并在同一控制锁下复核当前版本仍为 expected。过期返回 `ErrConfigVersionStale`，无效或跳号返回 `ErrConfigStoreInvalid`，expected 达到 uint64 上限返回 `ErrConfigVersionExhausted`；任何拒绝不替换视图。不自行比较值指纹，同值是否跳过发布由宿主决定。这个原语只交换已经准备好的视图，不执行来源读取、资源安装或补偿，也不认证宿主提供的组件应用状态。

Load 通过原子槽取得完整不可变视图，不持发布锁；持有旧 view 后不会随下一次发布改变。发布先替换读取槽，再更新全部订阅的最新值并发出非阻塞提示。Subscribe 与发布共用门禁，新订阅的初值不会落后于创建时已提交的读取槽；已有订阅与全局槽是两个读取入口，发布进行中它们可能短暂处于前后两个版本，不能将独立读取拼成同一业务快照。

`ConfigStoreOptions.Subscribers` 默认为64，最多 `MaxConfigSubscribers`（4096），负值或超过上限拒绝。每个订阅只保存最新视图、容量1的 Wake 提示和 Done 通道，没有后台 goroutine 或逐版本队列；满载返回 `ErrConfigSubscriptionCapacity`。订阅序号不复用，达到 uint64 上限后返回 `ErrConfigSubscriptionExhausted`，需要新实例。容量只限制实例持有的订阅，不限制业务自行长期保存的旧视图，也不是总 RSS 限额。

订阅创建后先 `subscription.Load()` 读取初值，Wake 初始为空。收到 Wake 后重新 Load；慢消费者可跳过中间版本，提示不代表逐版本记录、消息确认或资源应用。Wake 永不关闭；循环使用 Done 或宿主 context 退出。`subscription.Close()` 在目录锁内释放名额、关闭 Done，并保留最后视图；后续发布不会再更新它。

`store.Close()` 幂等关闭新发布与新订阅，结束全部已有订阅的 Done，并释放目录引用。关闭后 Load 仍提供最后视图，Publish/Subscribe 返回 `ErrConfigStoreClosed`；关闭不是消费者正文退出或应用资源排干的证明。Close 与发布在同一门禁上排序，关闭先成立时迟到发布不会生效。若发布先提交，随后取消或关闭不撤销已提交事实。

Publish 在进入同步提交前检查 ctx，此后的取消不把完整状态交换变成失败。视图、通知和关闭资格都先于日志生效，日志不持发布锁；日志阻塞时 Load、Subscribe、Close 及其它合法发布仍可继续，原调用等待自身输出真正返回。Close 不等待其它调用已经开始的日志。Publish 和 Close 都可能同步输出，因此不能直接作为要求非阻塞的 `Gate.Admit` 或 `StopAdmission` 回调；它们尚未与 Application 的准入自动连接。

准备、发布、订阅及通知资格关闭使用 INFO；过期版本、关闭、容量与序号耗尽 WARN；非法请求或异常退出 ERROR，正常取消 INFO、期限 WARN。发布和订阅各只有8类固定故障门禁，恢复保留抑制计数。日志只含实例、版本、订阅序号与规模，不展开视图、目标名称或配置材料，迟到输出保持本次实际提交的版本。

## 已准备目标的同步安装与发布

`store.ApplyPrepared(ctx, application.Gate(), expected, snapshot, updates)` 把短暂的资源安装与对应视图发布放进真实共享应用门禁。来源复验、结构校验、秘密准备和资源创建须由宿主先在锁外完成；本入口不加载来源或自动调用准备器。宿主始终传入所属应用的同一 Gate，不以独立 Gate 替代业务准入。

每个 `ConfigTargetUpdate` 提供 Target、State 和可选的 `PreparedConfigApply`。批次必须恰好覆盖当前视图的全部目标，无缺项、重复项或新目标，最多1024项；非法声明、带类型的 nil 候选、未开放或已关闭门禁、过期版本及取消都在安装前拒绝。snapshot 的版本必须恰为 expected 加1，版本耗尽不回绕。

| 准备结论 | 同步发布行为 |
| --- | --- |
| `ReloadApplied`，Prepared 非 nil | 按声明顺序调用 Install；成功推进最后成功版本，普通错误记 ApplyFailed 并保留该目标原成功版本 |
| `ReloadApplied`，Prepared 为 nil | 宿主已经确认当前运行态满足候选，无需安装，推进该目标成功版本 |
| `ReloadApplyFailed`，Prepared 为 nil | 准备未成功，保留最后成功版本 |
| `ReloadRestartRequired`，Prepared 为 nil | 需要重启，保留最后成功版本 |

不能仅因无关配置更新就用“无需安装”清除历史失败或重启要求。ApplyPrepared 不自行判断值是否相同、依赖材料是否变化或原运行态是否满足候选，这些准备结论由宿主提供。目标不存在于当前视图时拒绝，不默认赋予成功历史。

门禁顺序为应用排他准入、配置发布锁、再次检查版本和取消信号、逐项安装、发布完整状态视图、更新订阅提示。等待门禁时发生的取消会在安装前拒绝；进入同步安装后不再响应本次取消，避免只完成部分状态发布。新 `Gate.Admit` 受理不能穿过安装窗口，已受理业务仍须持有自己的资源代际；单独 Load 与外部资源读取不是跨资源事务。

`Install()` 必须短时、同步，不执行文件/网络 I/O、日志、等待、回收或重入 Gate/ConfigStore；普通错误必须保持该目标旧运行态。其它目标仍继续安装，最后整份期望快照和真实目标状态一起发布。返回的 ConfigApplyReport 包含期望 Version、Applied、Failed、RestartRequired 和实际 Installed 数；部分目标拒绝时返回 nil error，宿主应检查报告和同次视图，不把整批发布等同于全部生效。

panic 或 Goexit 保持原控制流，但先永久关闭应用业务准入和该 ConfigStore，结束全部订阅 Done，再在锁外记录 ERROR。此时旧视图只保留为历史，先前已成功安装的目标可能已经改变，不能声称整批回滚；宿主必须继续其关闭和故障处置流程。已受理业务不会被强制终止。

候选对象始终由宿主持有，ApplyPrepared 不接管旧资源或未安装材料的关闭权，也不自动把本次调用登记为 Application 的 Drain 责任。宿主须在组件 Drain 中等待相关调用及资源真实退出，在调用之外完成释放或继续保留尚未退出的 owner；日志真实结束前调用仍未返回。`nalog.LogManager.Apply` 包含准备、排干与同步输出，不能直接包装成这个 Install 回调。`nalog.PrepareOutputRules` 返回的纯级别/格式/pattern候选可以实现这里的Install/Release合同，保留现有文件writer；完整路径和滚动设置可由 `nalog.LogManager.Prepare` 返回文件候选；它的Release承担旧文件真实回收，新队列在旧文件退出前保留有界记录。该接口也不能从已持有 Gate 的回调中调用。

安装结果、资格拒绝、目标失败和重启要求均使用固定有限日志门禁；日志不持上述控制锁，不记录目标名称、配置正文或安装错误原文。成功批次 INFO，目标失败 ERROR、重启要求 WARN；异常保护先于输出，日志阻塞不延长业务开放窗口。ConfigStore 的底层 Publish 仍只交换视图，不承担安装或应用门禁，使用资源安装时应由同一个宿主统一调用 ApplyPrepared。

## 受管本地候选准备与回收

`FileConfigReloader` 连接固定 FileConfigSource、ConfigStore 和真实应用 Gate。宿主显式调用 Reload 触发一次加载；owner 自动处理全局校验、目标变化比较、资源准备、来源复验、同步发布及准备对象回收，不创建轮询任务。

```go
reloader, err := napp.NewFileConfigReloader(
    ctx, source, initialCandidate, store, application.Gate(),
    []napp.ConfigReloadTarget{
        {
            Name: "http",
            Path: "http",
            Prepare: prepareHTTP,
        },
        {
            Name: "database",
            Path: "database",
        },
    },
    napp.ConfigReloadOptions{},
)
if err != nil {
    return err
}
report, err := reloader.Reload(ctx)
// report.Changed 记录是否已经发布，err 也可能来自发布后的资源回收。
_ = report
return err
```

prepareHTTP 是宿主提供的函数，签名为 `func(context.Context, any, bool) (napp.ConfigPreparedResource, error)`。参数是 Path 指定节点的独立副本与是否存在，缺失和显式 null 保持区别；Path 使用 naml 严格语法，空串表示全树。它必须覆盖该目标的完整配置依赖，不能暗中依赖其它配置段或可变环境。准备不得改变当前运行态；这里的 database 没有 Prepare，配置变化只记 RestartRequired。

构造器要求 initialCandidate 属于同一来源，且它的 Resolution 就是 store 当前快照使用的结果。初始状态必须逐目标明确 Applied，成功版本等于初始期望版本；已有失败历史无法据此猜出真实有效材料，不能直接作为新 owner 的初值。目标集合在构造时复制、冻结，必须恰好覆盖初始状态，最多1024项，不允许重复或后来增加目标。构造会执行可选 Validate、检查路径并完整复验来源，不创建资源或要求 Gate 已开放；可在 Application 的 Prepare 阶段绑定已初始化的资源。

`ConfigReloadOptions.Validate` 是可选的全局候选门禁，在初值及每次完整加载后调用。返回错误时整帧拒绝，不准备或安装目标；日志和返回的 `ErrConfigReloadValidation` 不携带校验器错误正文。目标 Prepare 的普通拒绝则形成该目标的 ApplyFailed，其它目标可以继续。未声明的结构、命名连接集合和依赖引用等业务规则须由 Validate 或目标适配器明确检查，不能因通过 naml 解析就视为完整业务校验。

每次 Reload 先检查应用及发布资格，沿同一 FileConfigSource 完整加载、执行全局校验并复验来源。相同值指纹只接受最新来源观察，不推进业务版本、不重试组件、不清除历史 ApplyFailed 或 RestartRequired；来源字节或身份变化仍可能推进独立观察序号。实际值变化时，逐目标与其最后成功快照比较，未生效目标继续以旧有效材料作为基线。结构比较区分缺失/null、整数/浮点；非负 int64/uint64 和浮点正负零按值相等。

变化目标在门禁外准备，返回的每个非 nil owner 都立即登记，包括同时返回错误的对象。nil 或带类型的 nil 配合成功返回也不能冒充已准备，目标记 ApplyFailed。全部准备后再次完整来源复验并接受观察，再通过 ApplyPrepared 安装和发布。只有实际安装成功或已经等于有效材料的目标推进其有效基线；返回到真实有效配置可以解除该目标的重启要求。来源观察先于业务发布，后续应用资格失败不会抹去已经接受的来源事实，也不意味着业务已跟上观察序号。

当前期望和各目标最后成功快照分别保留，单候选确定 JSON 编码最多 `MaxReloadCandidateBytes`（1MiB）。RetainedBytes 默认为8MiB，计算不同快照的完整编码字节；准备前按全部旧快照加新候选的最坏情况检查，不能提前假定安装会成功并释放旧引用。额度不足时不调用准备器；这项保守预留也可能拒绝本可释放旧材料的候选。成功发布后只保留当前期望和仍被目标引用的有效快照。

单候选额度在 FileConfig 完整加载和指纹形成后检查，来源读取、解析及求值仍受各自 naml 预算约束。保留计数不包括宿主持有的旧 view、逐次读取副本、准备器闭包或外部资源内存，不是总 RSS 限制。使用者还须为实际连接、线程和缓冲设置资源预算。

同一 owner 最多一个在途 Reload 或回收调用，没有等待队列；并发 Reload 返回 `ErrConfigReloadBusy`。整个来源读取、准备、安装、真实 Release 和终态日志均占用这个名额。该 owner 应独占 store 的发布职责；发现外部发布改变基线时停止后续重载，避免以旧有效记录继续准备。

`ConfigPreparedResource.Release(ctx)` 在所有发布门禁之外释放未安装候选或被替换资源，必须保留当前已安装运行态。只有 nil 返回才移除对象；普通错误、panic 或 Goexit 均保留同一对象。正常候选调用使用独立 CleanupTimeout，默认整批5秒，每次 Release 前检查剩余期限，不为后续对象续时。实际 Release 不响应期限时仍等待它真实返回；最后真实成功不会仅因期限已过而被改成未完成。

回收失败会停止后续 Reload，防止累积资源。`ConfigReloadReport.Changed` 为 true 且返回错误，表示新视图已经发布但旧责任仍未释放；不能据错误重新执行安装。Prepare 异常保留此前已取得对象并停止重载，异常退出前尚未返回的资源须由准备器自己保留或回收。Install 异常沿 ApplyPrepared 先保护业务和发布门禁；Release 异常不撤销已经完成的发布。这些路径保持原 panic/Goexit 控制流，不输出原始异常材料。

`StopAdmission()` 无 I/O，永久关闭新候选并请求当前调用在安装前取消；已进入同步安装时仍完成同次状态发布。`Wait(ctx)` 只观察实际调用结束，存在未释放对象时返回 `ErrConfigReloadRelease`。`Drain(ctx)` 先停止准入、等待真实调用，再以同一上下文重试保留对象；失败可以再次 Drain，不能把等待超时当成 owner 已退出。成功排干不关闭借入文件根、ConfigStore 或当前业务资源。

在 Application 的 Prepare 中构造 reloader，在该组件的 StopAdmission 回调调用 reloader.StopAdmission，在 Drain 回调调用 reloader.Drain。文件根和日志应作为其依赖，在实际排干后才能关闭；当前业务资源仍由自己的组件 Close 负责。Snapshot 的 InFlight、PendingResources、StopRequested、Closed、Failed 和保留规模用于观察责任，Closed 只表示本 owner 已停止且无在途调用或待回收对象。其 Version 是已记入本 owner 有效基线的版本，底层发布日志仍在进行时可能暂时落后于 ConfigStore，业务读取应固定 store.Load 返回的视图。它不自行调用 Application.Fail；宿主按目标关键性决定是否扩大故障处置。

FileConfigReloader 自身不创建后台循环。需要自动触发时可使用 FileConfigDriver；驱动存活期间，直接 Reload 与第二个驱动均返回 ErrConfigReloadBusy。当前没有 secret 材料轮换及内置命名连接热替换策略，不能将同值轮询当成隐式组件重试。nalog完整候选安装成功只表示路由及新队列已发布；Release的期限或旧文件失败仍会停止reloader并保留候选，Drain幂等释放不抹除候选RetirementErr。日志manager须在reloader真正排干之后关闭。所有事件通过 nalog，来源、准备器、配置值和错误正文不会进入日志，固定门禁保留拒绝及恢复计数。

## 启动配置冻结约束

FileConfigReloader 可以通过 `ConfigReloadOptions.Frozen` 声明运行期间不可变的业务合同。例如完整冻结发现连接和信任设置，同时只冻结HTTP资源的启用名称集合：

```go
options := napp.ConfigReloadOptions{
    Frozen: []napp.ConfigFreezeRule{
        {
            Path: "discovery",
            Mode: napp.ConfigFreezeValue,
        },
        {
            Path: "trust",
            Mode: napp.ConfigFreezeValue,
        },
        {
            Path: "http_clients",
            Mode: napp.ConfigFreezeEnabledNames,
        },
    },
}
```

路径及模式在构造时复制。最多64条规则，路径文本合计最多64 KiB；每条仍遵守naml的4096字节、128段严格路径，空路径表示全树。重复的字面路径或未知模式拒绝构造；重叠路径和词法不同但指向同一节点的路径分别占额度。没有默认隐式冻结的组件路径，宿主应按实际资源owner声明；这不会自动创建或轮换SQL、Redis、HTTP等客户端。

`ConfigFreezeValue`是零值模式，比较完整已求值子树。对象次序不影响结果，数组次序有意义；缺失和null、整数和浮点不同，非负有符号与无符号整数可等值，浮点正负零等值。不会对环境字面量再次求值。

`ConfigFreezeEnabledNames`只比较对象条目中enabled恰为布尔true的名称集合。已有启用名称的参数可以变化；增加、删除或停用启用名称会被拒绝。缺失、null、非对象、缺少enabled或enabled为其它类型时不计入集合；该模式不替代结构校验，宿主应在Validate中拒绝业务不允许的形状、类型及参数。名称按原文比较，不trim、改大小写或当作路径解释。

每次候选先经过宿主Validate，再检查冻结规则，随后才复验来源、准备目标及接受观察。任何冻结差异返回 `ErrConfigReloadRestartRequired`，拒绝整帧；业务ConfigStore、目标last-success及来源已接受观察保持原状。这与某目标Prepare为nil时发布期望视图并记录该目标RestartRequired不同。拒绝不自动停止reloader或关闭业务准入；材料恢复到启动合同后可以继续，自动驱动保留待处理通知并按既有间隔重试。

所有规则始终与构造时的实际初始快照比较。即使其它目标已多次成功更新，初始基线仍计入RetainedBytes，后续最坏保留额度不足时会在资源准备前返回ErrConfigReloadCapacity；预算不能以预期更新成功后的释放抵扣。每条规则分别读取初始与候选的受限子树，不保留新的历史投影表；规则数量限制总比较次数，RetainedBytes仍不是RSS上限。

冻结拒绝使用固定WARN来源，成功恢复记录抑制数。路径、名称集合和值不进入事件。日志实际结束前仍占Reload名额，StopAdmission和状态查询不持日志I/O锁。imports、yml、nacos及secret_providers的来源权限仍由更早的FileConfigSource门禁冻结；这里约束完整求值之后的业务配置。

## 自动文件来源驱动

`StartFileConfigDriver(lifetime, reloader, baseline, options)` 独占借用一个 FileConfigReloader，拥有一个 naml.FileWatcher 和一个串行重扫循环。baseline 必须来自同一 FileConfigSource，最终值等于 reloader 当前期望值，并通过启动时的完整来源复验；可以是重新加载得到的同值来源候选。初始化失败归还借用权，已启动的观察器真实结束后才返回。驱动不会关闭来源根、ConfigStore、当前业务资源或借入 reloader。

驱动可以在 Application 的 Start 中建立，此时文件观察已经启动，重载等待同一 Gate 激活。传入应用工作寿命的 context；Prepare/Start 的阶段 context 会在启动返回时取消，不适合作为后台寿命。初始化重扫覆盖观察建立前后的变化窗口。其后由 FileWatcher 复验固定来源，只有存在待处理信号才加载候选；空闲期间的状态检查不会重复解析或调用准备器。

```go
driver, err := napp.StartFileConfigDriver(
    lifetime,
    reloader,
    initial,
    napp.ConfigDriverOptions{},
)
if err != nil {
    return err
}
```

`ConfigDriverOptions.Watcher` 使用 naml 的轮询设置，默认每轮真实完成后等待1秒，CheckTimeout 默认5秒。RetryInterval 默认1秒、至少10毫秒，每次候选处理前固定等待这一窗口；新信号不延长或提前打断窗口，失败后也不会产生无界队列或并行替代重扫。ReloadTimeout 默认30秒，覆盖加载、准备、发布前检查及观察基线复验；回收沿 reloader 独立 CleanupTimeout。系统读取、准备器、回收和同步日志不响应期限时仍须等实际返回。

每轮先取得票据，再完整处理候选。只有候选处理成功、FileWatcher.Reconcile 再次复验并切换基线成功，才尝试确认原票据。期间到达的新事件使确认失败并保留补读需求；来源变化、全局校验拒绝或超时同样保留需求。已发布候选的基线复验随后失败时，不能将它解释为发布撤销。单目标 ApplyFailed 或 RestartRequired 仍可伴随完整候选发布和票据确认；同值来源变更只更新来源观察，不重试或清除这些状态。

`Snapshot` 提供饱和的 Attempts/Acknowledged、InFlight、LastAttemptOK、LastReload、Reason 和停止状态。LastReload 仅是最近一次正常返回的重扫报告，输出阻塞或异常退出时可能落后于 Store；业务仍须固定 store.Load 返回的完整视图。LastAttemptOK 不表示所有目标已经成功应用。驱动额外保留一份完整观察基线及当前在途候选，沿 naml 的读取和树预算，不能把 reloader 的有效快照额度解释为整个进程内存限。

`StopAdmission` 无 I/O，只停止本驱动和观察器。`Shutdown(ctx)` 请求停止并等待，`Wait(ctx)` 只等待；期限返回不释放借用权。循环、观察器、当前重载及全部终态输出真实结束后，Closed 才成立并归还借用权；正常关闭后 reloader 可以再次直接使用或建立新驱动。来源错误按固定间隔重试，回收失败、重载 owner 失权、身份耗尽或后台 panic/Goexit 则停止驱动。Wait 在失败退出后返回固定 ErrConfigDriverExited，异常正文不进入日志，原回收对象继续由 reloader 保留。

宿主在组件 StopAdmission 中先停止驱动，再停止 reloader；Drain 先等待驱动及观察器，再调用 reloader.Drain，最后才能关闭当前资源、Store、来源根和日志。ErrConfigDriverExited 表示已结束但发生过运行失败；宿主应记录故障，并在 Snapshot.Closed 已确认后继续处理 reloader 的实际回收，不能用这个历史失败代替资源尚未排干的判断。关键性策略由宿主接入 Application.Fail，驱动不会自行改变应用健康；Install 异常的业务保护仍由 ApplyPrepared 执行。日志分类和来源固定有界，控制锁不跨读取、回收或输出。

## 能力边界

这些组件不提供持久任务、跨实例唯一执行、RedisJob 共享账本、Saga 或跨数据源事务。需要 RedisJob 时，宿主显式准备和驱动 `nadis/job` 节点，并在释放 Redis 连接前等待节点排干。 [RedisJob 生命周期](../nadis/job/README.md#普通与fanout统一运行节点)

FileConfigSource 提供来源候选门禁，ConfigView 固定期望值与目标状态，ConfigStore 提供原子视图交换及已准备目标的同步安装发布。FileConfigReloader 提供显式触发的本地候选准备、有效材料跟踪、同值跳过及真实回收；FileConfigDriver 提供显式接线的本地文件自动驱动；远端来源、密钥轮换和各命名资源适配器仍须单独配置与实现。本地 cron 使用当前 Go 实现的语义，不据此声明 Java/Rust/Go 的 RedisJob cron 完全互通。

`hystrix` 的通用与 HTTP 限时路径在正文真实退出后才归还并发额度。超时响应不证明外部效果未发生；它没有完整应用 owner 或断路器状态机。没有业务超时时，同步执行仍依赖正文响应传入 context。限时 HTTP 路径缓冲响应，不适用于流式输出，输出大小还需由业务入口限制。

## 接入与配置来源

导入 `nasa/napp`，当前模块以源码替换接入，见 [快速开始](../docs/quickstart.md)。配置通过本组件的 Go 构造参数和宿主依赖显式注入，不自动读取 Rust 的统一 YAML。

[组件索引](../README.md) · [架构](../docs/architecture.md) · [运维](../docs/operations.md)


## 通知声明的同代配置投影

`ParseNotificationPlan` 从已经求值的Resolution读取 `notifications` 与 `sql.observability.dispatcher`；固定ConfigSnapshot通过 `NotificationPlan` 方法绑定原快照版本。两者同时冻结宿主显式提供的启用规则引用目录，全部验证后才交付 `NotificationPlan`，不读取渠道凭据、查询全局业务实现或执行网络I/O。

```yaml
notifications:
  providers:
    operations:
      kind: custom
      enabled: true
sql:
  observability:
    dispatcher:
      queue_capacity: 512
      max_in_flight: 4
      delivery_timeout_ms: 3000
      shutdown_drain_timeout_ms: 3000
      max_attempts: 1
      retry_initial_backoff_ms: 250
      retry_max_backoff_ms: 2000
```

渠道声明最多32个，ID遵循 [nanotify-core](../nanotify-core/README.md) 的ASCII名称边界。只接受 `kind: custom`，省略enabled为true；即使未引用或停用，未知字段、非法类型、显式null、非法名称和保留名称default也拒绝。通信协议、URL、token等材料由业务的独立配置根管理，不能放入此声明。

通知配置以及sql、observability、dispatcher父节点必须是对象，空数组也拒绝。Rust serde可能把这些位置的空数组解释为缺省对象，Go保持明确的对象类型边界。

引用目录须为最多32个唯一合法ID；default无需声明，其余必须已声明且启用，缺失或停用时不回退其它渠道。没有引用时仍检查全部声明和统一预算，但计划本身不分配队列。统一预算使用nanotify-core默认值与完整范围，数字必须是原生非负整数，字符串数字、浮点、布尔和null不能替代整数；只尝试一次也不放宽退避配置。

`Fields` 交付原快照版本、完整DispatcherConfig、有序渠道声明及有序引用的独立副本，修改返回值不改写计划。准备日志只含固定操作、版本和失败分类，保留任务身份，不输出渠道ID、配置值或原始错误。准备成功只表示声明合法，不证明实现、队列或worker已经生效。

当前入口只准备通知计划，宿主负责从启用规则收集引用；它不自动发现SQL规则、不登记业务实现、不创建worker或改变数据库readiness。其它已知SQL观测直接子树仅检查对象形状，内部叶子由对应政策入口解释；不能把此入口通过视为全部SQL配置已经验收。含点的渠道ID须在配置解码和Resolution阶段显式允许字面键，并保持原样，不展开为路径。


## 命名通知实现登记与冻结目录

`NewNotificationProviderRegistry` 从原私有NotificationPlan建立独立登记域。宿主通过 `RegisterCustom` 在登记窗口提供业务 `Notifier`，再用 `Freeze` 一次封口并发布 `NotificationProviderDirectory`。登记只允许计划中已声明且启用的custom渠道，空接口、类型化nil、default、未知或停用渠道、重复登记和封口后登记均拒绝，不替换已登记实现。合法但未被规则引用的声明也可登记，目录只授予原规则引用范围内的解析资格。

登记和封口不调用通知实现，不分配队列、不发送消息，也不接管客户端关闭。所有候选和封口映射有固定数量上限；命名实现图在封口时完整发布，之后不支持替换或重新开放登记。发布状态和解除控制锁均先于日志I/O，生效日志阻塞时 `Directory` 与 `Snapshot` 仍可读取已发布事实。

`Directory` 在封口前返回 `ErrNotificationDirectoryNotReady`，封口后返回原目录的独立值句柄；重复 `Freeze` 返回 `ErrNotificationRegistrySealed`。`References` 提供原计划有序ID副本；`Resolve` 只接受这份引用目录，目录外名称返回固定错误。命名渠道返回封口时的共享实现，未提供实现为nil且无错误，由宿主忽略；不能因此回退到default。default每次读取nanotify-core进程入口，允许目录封口后由业务首次初始化进程能力；解析本身不会调用它。

`Snapshot` 交付原快照版本、声明、登记和引用数量及Sealed状态。Sealed只表示目录已发布，不证明worker已经启动、消息已经投递或业务客户端可以关闭。业务实现须支持并发调用，宿主须在全部投递及其defer真实退出后再关闭自己拥有的客户端。登记和目录对象本身没有Close或卸载进程通知实现的权限。

当前宿主仍须显式调用这些入口，独立登记域不自动接入UserHook或Prepare阶段，不创建受管worker、接收所有权或停机排干。登记与封口的固定诊断借用nalog，保留任务标识，隐藏渠道名、实现、通信材料与原始异常正文。


## 单条通知的有限同步投递

`NotificationProviderDirectory.Deliver` 由通知宿主对已领取Envelope显式调用，使用目录封口时的DispatcherConfig。它在访问宿主context前捕获原目录、唯一provider及预算，每条消息全部尝试和退避共用同一个绝对期限，并受调用方更早的期限限制。每次实际调用前和真实返回后都复验期限，计时器调度延迟不能使预算之后开始新的发送。

适配器回执Accepted为true记accepted、false记rejected；稳定失败默认只尝试一次。只有RetrySafe且未达到MaxAttempts才允许再次调用同一实现，等待取指数退避与服务要求的最小等待之较大值，指数退避受RetryMaxBackoffMilliseconds限制。最小等待不小于剩余预算时立即保留最后稳定失败，不缩短服务要求、不分配巨大计时器，也不盲重发。一次消息只累计一个最终结果和一份含退避的总时长，不按尝试重复增加投递量；回执MessageID不进入框架诊断或统计。

没有实现时通过nanotify-core的IgnoreDelivery一次消费消息处理资格，Observed为false，不制造投递失败或在途。消息副本以后不能再次投递或在default首次安装后补发。非法目录、未引用渠道或重复消息返回固定入口错误；普通渠道失败只交付固定报告，不能据此改写已确认SQL结果。

期限到达只向适配器发出协作取消，Deliver仍同步等待其I/O及全部defer真实退出，再交付timeout或shutdown；在此之前原观察域Open保持在途。原panic和Goexit沿原栈传播，真实展开后计panic，由更外层通知宿主提供异常隔离。Rust受管投递会在自己的执行边界隔离异常，当前Go同步入口不具备这一隔离层，不能把context到期或调用方结束等待解释为执行已经退出。

此入口不创建goroutine或worker，不应用QueueCapacity、MaxInFlight及ShutdownDrainTimeoutMilliseconds的全局调度责任。宿主仍须约束队列外执行数量、先停止生产、限定排干并真实等待全部投递退出，再关闭业务客户端；不能在SQL完成路径同步等待Deliver。终态诊断在原投递观察完成后输出，不占队列控制锁，但调用仍须等自身日志返回，日志阻塞不计入渠道投递耗时。


## 受管通知dispatcher

`NewNotificationDispatcher` 从原NotificationProviderDirectory冻结引用、渠道与调度预算，建立独立有界队列和唯一接收端，不创建客户端或提前启动任务。没有引用时不建立通知队列。宿主显式调用 `Start` 取得唯一运行权，或使用 `Run` 启动后同步等待真实退出；重复启动及已停止后的启动拒绝，不重新开放旧路由。

`Route` 解析原规则引用，default使用进程未安装时忽略的可选路由。`Producer` 借出同一生产端，`MetricsSource` 交付同一队列的中立Reader，不交出接收端或业务客户端关闭权。规则生产仍只做有界TrySend，不能同步等待通知I/O；在启动前已入队消息保留到显式开始，若准备失败直接Close则只清除，绝不借关闭入口发送业务通知。

全局MaxInFlight限制真实worker和正在领取消息的预留之和，领取最多一个未处理回复，不在限制之外额外预取。单条Deliver使用同代总期限和安全重试；退避也占本条worker名额，重试不会被当成另一条消息。worker名额覆盖业务I/O、全部defer及终态日志，只有真实完成凭据成立后才回收。单个适配器panic或Goexit被该受管worker隔离，其真实展开后继续处理其它消息，不把异常正文写入日志。

`StopAdmission` 无日志I/O永久关闭原队列所有旧生产路由，再请求排干。排干上界是开始停止时刻加ShutdownDrainTimeoutMilliseconds，并取宿主原绝对期限与后续Close更早期限中的最小值，重复观察不能延长。到期先请求全部在途取消、停止接收并清除未领取消息；已领取回复在原预留名额内完成shutdown或缺少实现的忽略，不遗失消息责任。原绝对上界另有固定计时器，不依赖宿主Done信号的调度及时性。

Go取消无法强制结束同步代码。适配器忽略取消或defer尚未退出时，实例继续保留实际容量并等待；不因期限到达提前宣布Done，也不会在同一名额启动替代worker。生命周期日志由另一个受管任务处理有限四条以内事件，日志输出堵塞不推迟控制端的排干计时或取消；Done仍须等日志任务真实退出。生命周期日志异常会请求停止并保留固定失败，不能留下接收或投递任务。

`Close` 先撤生产资格，再按调用方预算观察真实完成；从未Start的实例只由清理任务丢弃原队列，不调用渠道。Close或Wait观察超时不代表后台真实责任已经退出，之后可重复等待。Wait不请求停止，已完成事实优先于同时出现的观察取消。观察入口自己的限频诊断仍需同步返回，输出或宿主context方法阻塞时不承诺硬实时返回。

`Snapshot` 区分Started、OwnerClaimed、Stopping与Done：Started是显式启动已受理，OwnerClaimed也包括启动前关闭的清理权；Active包含完整worker退出，Receiving另占待领预留；Completed按处理消息累计，Ignored与Abnormal为其中的忽略和异常子集，Discarded是未领取队列清理量，DrainExpired表示排干预算已耗尽，LogFailed表示生命周期日志任务异常。Core队列Snapshot的Open仅描述实际投递动作，动作结束而终态日志仍在执行时，Core.Open可为零但dispatcher.Active仍非零。

Go从未Start的Close与已进入Ready后再调用Rust dispatcher.run不是同一生命周期阶段。Go准备期关闭保证零渠道调用并丢弃全部待处理消息，不能用其它运行阶段的已取消停止信号推断已经执行了同等的准备期清理。零排干时Go立即复验绝对上界并请求取消，不等待计时器下一次唤醒才收口。

独立 dispatcher 由宿主显式创建、启动和关闭。`ServiceOptions.Notifications` 装配应用通知运行时、UserHook 登记、共享就绪屏障和资源目录。`BatchOptions.Notifications` 支持引用 `default`，由 `nanotify-core.Init` 提供可选的进程实现。Batch 资源及正文经 `LookupNotificationRoutes` 借用生产端，经 `LookupNotificationMetrics` 读取同一队列。全部资源和初始化成功后才开始投递；启动失败时只清除已入队消息。有限任务退出后，原通知队列在共享预算内排干，在途调用及其 defer 真实结束前保留相关资源。

启用规则由宿主准备并提供引用目录。借用的 Notifier 由业务拥有，只有真实排干后才能关闭相关客户端。本组件提供进程内有界投递；独立队列的全局 gauge 各自对应一个实际队列。


通知dispatcher的入口拒绝按非法、运行权已占用、尚未启动、取消、期限和未知上下文六种固定原因独立限频。等待观察另按取消、期限和未知上下文三个固定原因隔离窗口：取消为INFO、期限及声明拒绝为WARN、未知上下文为ERROR，不调用任意错误的Error、Is或Unwrap来猜测分类。生命周期摘要保留原实例当前尚未报告的拒绝与等待抑制总数，真实完成后等待窗口以INFO报告恢复和剩余抑制数；不会因为观察取消重新开放已经占用的运行权。

拒绝事实先成立并解除控制锁，再写诊断，输出堵塞不能阻止StopAdmission撤销旧路由。context仅关闭Done但Err仍为nil时，不具备取消或真实完成证据，返回固定入口错误并保留原执行域责任；Done始终只由全部真实任务及终态日志退出后发布。


## 通知运行时的启动窗口

`NewNotificationRuntime(plan)` 将同代声明、启动期队列、登记窗口和唯一消费权组合为一个执行域。构造不创建任务或客户端；有引用时立即提供 `Producer`、`Route` 和 `MetricsSource`，这些入口始终指向同一队列。登记窗口中的通知可有界入队，尚未安装的default仍直接忽略；队列满时沿原规则丢弃新消息。

宿主按顺序调用 `RegisterCustom`、`Prepare`、`TakeDispatcher`。Prepare先永久撤销新登记资格，再等待已受理登记及其日志真正退出，最后冻结命名实现。缺失实现允许准备成功，后续忽略且不回退default。Prepare失败或异常会停止生产并禁止领取消费者，旧队列不会借关闭阶段发送。

TakeDispatcher只能在完整Prepare及其生效日志退出后领取一次；启用时交付原队列dispatcher，无引用时交付nil及false，也消耗本次领取资格。领取本身不启动任务，宿主须在自己的就绪屏障通过后调用返回执行域的Start或Run。返回句柄重赋不改变运行时保留的原执行责任。

`StopAdmission` 无I/O同时撤销登记和全部旧路由生产权。`Close(ctx)` 沿原dispatcher停止、有限排干或未启动清队列，并等待已受理登记、Prepare和领取的实际调用及日志退出；期限或取消只结束本次观察，业务实现的defer仍受原执行域管理。失败的半完成Prepare不允许重开，Close在实际清理后返回 `ErrNotificationRuntimeInterrupted`。业务仍拥有渠道客户端，只能在运行时实际全部退出后释放。

生命周期同时最多受理1024项登记或阶段调用，超出返回 `ErrNotificationRuntimeBusy`，不累计无界登记等待。Snapshot中的Operations表示仍在原栈执行的登记、封口和领取，Preparing包含封口生效日志，Prepared不单独授予领取权；Closed要求dispatcher真实完成且Operations为零。原panic与Goexit沿调用栈保留，异常封口先停止生产，不展开异常正文。

该运行时提供显式阶段组合；ServiceRunner通过ServiceOptions.Notifications提供下述受管装配，普通Application仍由宿主连接阶段。通知计划不自动解析SQL告警规则；不能用TakeDispatcher代替应用已经就绪的事实。


## Service通知生命周期装配

给 `NewServiceRunner` 的 `ServiceOptions.Notifications` 提供原NotificationPlan即可启用同代装配，nil保持未配置状态。构造只冻结声明及依赖图，不创建客户端或队列。进入启动后，内部生产owner先于UserHook准备并持有唯一回收责任；UserHook可以登记渠道及生产通知，回调失败、panic或取消时，原队列仍进入准备期清理，不能发送启动期消息。

```go
options := napp.ServiceOptions{
    Notifications: plan,
    UserHook: func(ctx context.Context, hook *napp.ServiceHook) error {
        return hook.RegisterNotificationProvider("operations", notifier)
    },
}
runner, err := napp.NewServiceRunner(components, initializers, tasks, options)
```

plan由同代配置和明确启用规则引用生成，notifier由业务提供并支持并发调用。RegisterNotificationProvider只在当前UserHook窗口有效，使用原启动context，登记及其日志真实退出前保留窗口责任。default仍通过nanotify-core的一次安装入口初始化；未配置、停用、未知、重复或已封口登记不能扩张计划。

UserHook可用 `NotificationRoute(id)` 取得原固定队列路由并TrySend，生产动作只做有界入队。回调实际退出后，内部准备屏障封口通知图，随后才执行显式组件Prepare及初始化。所有Start、初始化与任务工厂成功、共享Gate开放后，原TaskSupervisor才运行通知BackgroundTask并领取一次消费权；它与业务任务共享256项总量。无引用不建立通知队列、指标读者或后台通知任务。

显式组件自动获得内部通知owner的直接依赖，可在Prepare中用 `LookupNotificationRoutes(scope)` 取得Handle[NotificationRoutes]。窄接口仅提供Route，不含登记、停止、领取或关闭权限；在Handle.Use内装配的固定AlertRoute可供后续规则非阻塞生产，停止后所有旧路由永久拒绝新入队。`LookupNotificationMetrics(scope)` 返回同一队列的Handle[nametrics_core.Reader]，可沿BindMetricsReader连接出口，持续采集必须保留原资源借用边界。未配置或无引用时没有通知指标资源。

内部保留组件名 `napp.notifications`、`napp.notifications.prepare` 和任务名 `napp.notifications.dispatcher`；对应组件、全部依赖边和启用时的一项任务均计入原全局容量。调用方输入切片不被依赖注入修改，旧组件描述只能绑定原Gate，不能因同名新应用的失败清理停止仍运行的原实例。

停止先保护共享Gate，再由原组件和任务监督器撤生产资格及请求协作排干。全部渠道、defer、退避、终态日志和窗口责任真实退出前，应用保留依赖，不能关闭业务拥有的渠道客户端。UserHook通过RegisterManagedServiceResource移交的客户端沿原应用顺序回收；未移交的客户端仍由业务在ResourcesClosed确认后释放。停机预算结束可以返回Pending，后续Wait继续观察原责任，不延长原期限或启动替代worker。

渠道缺失忽略，普通失败、panic及Goexit在原通知worker中隔离，后续消息继续，通知BackgroundTask失败不触发数据库readiness失效。已经记录失败但实际全部退出的通知域允许依赖关闭，保留固定失败日志及原任务或启动结果；不能把失败记录当作仍有执行责任，也不能在真实退出前释放依赖。

`runner.NotificationState()` 返回配置是否存在及原运行时快照；未进入准备时仅有原计划版本，Prepared或Taken不能代替整个Service的Ready，Closed也不能代替Service.ResourcesClosed。SQL与连接告警政策仍须显式编译并绑定这些路由，本装配不创建HTTP通知协议适配器、持久送达或跨副本去重。


## SQL通知的统一配置计划

`ParseSQLNotificationPlan(ctx, resolution, sources, catalog, identity)`从同一已求值配置冻结三类SQL通知。
`ConfigSnapshot.SQLNotificationPlan`保留原快照版本。sources最多64个唯一且有效的原SourceConfig，
尚未绑定AcquireAlert；catalog为实际Mapper使用的原静态目录，最多1024项，全部方法数据源须属于sources。
构造前固定原配置、池及容量、方法目录和部署身份，不连接数据库、不建立队列或创建客户端。

`sql.observability.alerts.slow_sql`与`execution_error`各有六个叶子：enabled、provider_ref、severity、
cooldown_ms、include_sql、max_sql_chars。两路默认停用、default可选路由、不带SQL、1024字符预算；
慢通知默认为warning和60000毫秒，执行错误默认为error和30000毫秒。严重度只接受info、warning、
error、critical，冷却为0至86400000毫秒，通知模板预算为128至4096个Unicode字符。
全局、datasource_overrides、method_overrides逐叶继承，省略保留上层值，空对象不重置。
目录外覆盖、未知叶子、显式null、错误类型及停用规则中的非法预算均拒绝，整数不从字符串或浮点转换。

取池超时保持下述五叶来源规则与用途边界，方法不能声明acquire_timeout。
慢阈值沿同份slow_sql配置按全局、来源及方法继承，范围1至300000毫秒；
`Thresholds(catalog)`只向同一原目录交付独立冻结句柄，供实际client的观察及通知共用。
本入口同时验证slow_sql的现有叶子，但只交付阈值，不安装慢日志政策；其它已知SQL子树只检查对象形状。

三类最终启用规则的渠道引用统一去重，最多32个；只有原方法实际使用的慢或错误规则参与收集。
命名渠道须在同份notifications声明并启用，default不需要声明，停用规则仅验证引用语法。
完整通知声明和dispatcher预算仍须合法。`Notifications()`返回合并引用对应的唯一原NotificationPlan，
交给同一ServiceOptions.Notifications；`AcquireAlerts()`导出保持同一私有通知权威的取池子计划，
可直接提供给SQLSourceOptions.AcquireAlertPlan。两个入口不重新解析配置，公开句柄重赋不改变绑定。

```go
plan, err := snapshot.SQLNotificationPlan(startupCtx, sources, catalog, identity)
if err != nil {
    return err
}
notificationPlan, err := plan.Notifications()
if err != nil {
    return err
}
acquirePlan, err := plan.AcquireAlerts()
if err != nil {
    return err
}
thresholds, err := plan.Thresholds(catalog)
```

Fields只交付版本、方法规则及独立来源用途副本，不暴露池、SQL、部署身份或路由绑定权限。
通知计划必须来自上述同一原计划；仅版本号或字段相等不能替换准备期要求的私有身份。
配置解析本身不接线运行资源；Mapper规则可按下述准备入口绑定具体路由，
不会因解析成功就自动创建MySQL/PostgreSQL client、渠道worker或取得资源关闭权。

## Mapper通知的原准备路由绑定

`plan.BindMapperAlerts(ctx, scope, catalog)`只接受组件Prepare收到的原Scope对象及计划的原Catalog。
启用规则从原直接依赖借用NotificationRoutes，验证资源为Service提供的具体实现、
原应用Gate及原NotificationPlan私有身份均一致，再取得各方法实际启用的队列路由。
同版本新解析计划、外来应用转授的窄接口或宿主自行实现的同名接口均不授予绑定资格。

准备权限由原owner保留，阶段退出时先结束该权限再冻结Scope登记及发布阶段日志。
Scope值副本、初始化回调的另一个视图、已封口或已停止应用均拒绝；恢复旧Scope字段不能重开准备权限。
context回调后、全部规则构造后及诊断和资源借用退出后均复验原权限，输出堵塞期间发生的停止不交付新政策。
启用绑定的完整构造及终态日志在原通知资源借用内完成，真实日志或defer未退出时仍保留该资源责任。

返回MapperAlertPolicy固定原目录、同计划阈值、部署身份及具体路由，可交给
[MySQL](../namapper/README.md#真实终态通知)或[PostgreSQL](../namapper-pgsql/README.md#真实终态通知)的
ClientConfig.AlertPolicy，并配合同计划Thresholds(catalog)。全部Mapper规则停用时仍验证目录和准备权限，
但不要求通知资源存在，不创建队列或投递任务。停用规则的引用不取得隐藏路由。

绑定不会发送探测消息、调用Notifier、取得SQL连接或创建client，也不查找SQLTransactions或授予SQL来源权限；
实际client继续执行自己的原来源、真实驱动及方法数据源校验。只有后续真实数据库终态才按绑定政策尝试入队。
准备期入队消息仍等待Service共享Ready，启动失败按原通知生命周期丢弃；入队、通知成功或失败都不改写SQL结果。
固定绑定诊断保留任务标识、版本、类别及抑制事实，不输出方法、SQL、渠道声明或部署身份材料。

## 取池超时通知的同代配置计划

`ParseConnectionAcquireAlertPlan` 从一份已求值Resolution投影 `sql.observability.alerts.acquire_timeout` 及数据源覆盖，并结合宿主显式提供的NotificationIdentity、最多64个原SourceConfig生成冻结计划。固定ConfigSnapshot提供同名方法以保留原快照版本。来源名称须唯一、配置有效，且AcquireAlert尚未绑定；计划保留原池与容量，不通过配置名称创建、替换或连接数据库。

五个叶子为enabled、provider_ref、severity、cooldown_ms、purposes。默认停用、可选default路由、error严重度、60000毫秒冷却及仅mapper用途。冷却允许0至86400000，严重度为info、warning、error、critical，用途为mapper、migration、probe、direct中的1至4个唯一值。类型、范围、显式null、未知叶子和停用规则中的非法值均拒绝，不隐式转换字符串、浮点数或布尔值。

继承顺序为全局至 `datasource_overrides`，只覆盖显式叶子，空对象不恢复默认，purposes整组替换。覆盖名称只能来自原显式池目录；方法层不能声明acquire_timeout，即使其内容为空也拒绝。其它已知SQL观测子树只确认对象形状，不把本计划通过解释为慢SQL、执行错误或所有SQL配置已经生效。对象位置不接受空数组；其它实现可能将结构体位置的空数组解释为缺省对象，Go保持对象类型边界。

实际启用规则的provider_ref去重后至多32项，未指定时选择default。停用规则不要求渠道已经声明，但其引用语法仍须合法；启用的命名渠道须在同份notifications中声明且启用。完整通知声明及dispatcher预算同时验证，无启用规则也不会放过非法声明。

`Fields` 仅返回原版本与独立来源规则、用途切片，不暴露池或身份。`Notifications()` 返回本计划实际启用引用对应的原NotificationPlan值句柄，可交给ServiceOptions.Notifications；公开字段或返回句柄重赋不改变原计划，相同版本号本身不表示相同的配置或路由权威。

本入口只准备配置与引用；SQLSourceOptions.AcquireAlertPlan可把原计划显式接入下述SQL来源准备。原入口的部署身份由宿主明确冻结，也可通过上述完整观测身份复用入口取得；统一SQL计划另提供WithMetricsIdentity入口使身份与规则同次冻结。计划不读取运行期环境，不提前取池、不启动投递或取得池与客户端关闭权。


## 同一原SQLSource准备MySQL Mapper

`SQLNotificationPlan.BindMySQLMapper(ctx, scope, sourceOwner, config)`在实际组件Prepare阶段，
从其直接依赖的SQLSource资源取得原来源，为[MySQL Mapper](../namapper/README.md)构造客户端：

```go
client, err := plan.BindMySQLMapper(ctx, scope, "orders", namapper.ClientConfig{
    Catalog: catalog,
})
if err != nil {
    return err
}
```

config的Catalog必须是计划的原静态目录；Source、AlertPolicy及SlowThresholds必须为空，
由实际来源和原计划提供。ErrorLogPolicy、WaitLogPolicy及WaitObserver仍可显式传入，沿客户端原目录与来源校验；
显式SlowLogPolicy必须共用原目录的全部慢阈值，未提供时使用客户端默认日志设置及本计划阈值。
此入口不把SQL配置中的日志叶子自动装配为日志政策，宿主可从原快照投影后显式传入。

SQLSource准备时将原池、完整容量配置、原Gate、资源owner及取池通知子计划随私有资源固定。
绑定须匹配这些实际权威，不能用相同名称、版本、来源描述或任意SQLTransactions实现替代。
已启用取池通知时，SQLSourceOptions.AcquireAlertPlan须使用本计划的原AcquireAlerts子计划；
启用Mapper通知还须绑定同Gate与原渠道计划的具体Service队列。
全部通知停用时无需通知运行时，但仍要求原来源与原Prepare权限。

客户端构造与诊断在来源Handle.Use的真实借用内完成，公开计划、目录或可选政策句柄重赋不会改变已捕获材料。
Prepare封口、停止或Scope改写后拒绝交付；满日志输出不会提前归还来源或释放启动责任。
构造不再Ping、不执行SQL、不另建来源或队列。返回客户端不拥有关闭权，后续查询、事务和结果流仍计入原Source责任；
原Source停止后旧客户端拒绝新SQL，借入池是否关闭仍由SQLSourceOptions.CloseDB决定。
宿主自行发布业务需要的窄接口，并通过应用业务准入组织调用；本入口不代替Gate受理。

固定准备和恢复INFO、取消INFO、资格及期限WARN、未知和异常ERROR，固定门禁限频；
诊断保留context任务标识，不输出SQL、连接材料或部署身份。

## 同一原SQLSource准备PostgreSQL Mapper

`SQLNotificationPlan.BindPostgreSQLMapper(ctx, scope, sourceOwner, config)`沿上述原来源、Prepare、
目录、阈值及通知私有计划合同，为[PostgreSQL Mapper](../namapper-pgsql/README.md)创建客户端。
实际Source驱动须为pq或pgx的database/sql适配器，不按目录中的driver文本推断实际后端。

```go
client, err := plan.BindPostgreSQLMapper(ctx, scope, "orders", namapper_pgsql.ClientConfig{
    Catalog: catalog,
})
if err != nil {
    return err
}
```

config的Source、AlertPolicy和SlowThresholds同样由原来源与计划提供；可选日志及等待政策在宿主回调前捕获，
并沿PostgreSQL客户端原资格验证。具体资源的原池、容量、Gate、resource owner及取池通知子计划不匹配时拒绝，
任意SQLTransactions实现不能作为替代证据。构造、诊断和最终权限复验保留真实来源借用责任，
不额外Ping或执行SQL，不接管池或队列关闭；后续执行保留原SQLState分类及同源事务边界。
准备与恢复INFO、取消INFO、资格及期限WARN、未知及异常ERROR，固定门禁限频且不输出SQL或连接材料。

## SQL来源的同代取池通知绑定

给 `NewSQLSourceComponent` 的 `SQLSourceOptions.AcquireAlertPlan` 提供原ConnectionAcquireAlertPlan，并把该计划的 `Notifications()` 结果交给同一ServiceRunner的 `ServiceOptions.Notifications`。构造SQL组件时固定计划句柄，检查原SourceConfig的池指针、名称、事务容量、会话容量、普通借用容量和已有通知政策完全相同；改动任一项都会在连接之前拒绝，公开句柄重赋不改变已经声明的绑定。

进入SQL组件Prepare后，启用规则先沿原直接依赖借用NotificationRoutes，再检查资源来自原Service实现、原通知私有计划与原Gate。仅版本号、字段内容或来源名称相同不能代替这些原身份；从另一应用留存并转授的同一窄接口也因Gate不符拒绝。作用域已封口、应用已停止、计划不匹配或路由不存在时不执行SQL Ping。

全部资格成立后才从固定规则、部署身份和原队列构造natx.ConnectionAcquireAlertPolicy，写入本次SourceConfig副本并调用natx.NewSource。调用方配置保持原状，来源、队列、业务客户端的关闭权也保持各自原合同。停用规则仍要求来源配置匹配，但无需通知运行时、路由或新增队列。未提供AcquireAlertPlan时沿原显式SourceConfig行为，不隐式覆盖已提供的政策。

在初始化屏障中发生的真实取池超时可以入原队列，投递仍等待全部Start及共享Ready。准备或启动失败只清除这些消息，实际渠道、defer和终态日志退出前仍保留应用依赖。此装配不会把通知结果改写为SQL或数据库readiness结果，不自动安装任何渠道协议适配器。
