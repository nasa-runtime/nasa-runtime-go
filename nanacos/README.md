# nanacos

`nasa/nanacos` 使用 Nacos 3.x Client OpenAPI 管理临时实例。每个 `Client` 固定一个端点、命名空间、分组和集群。应用可用它查询指定服务的可用实例，或登记自身地址并保持续约。

- `New` 借用现有的 `nabase/httpclient.Client`。`Endpoint` 未声明路径时使用 `/nacos`，默认命名空间、分组和集群分别为 `public`、`DEFAULT_GROUP`、`DEFAULT`。部署开启鉴权时，用 `AccessToken` 提供当前有效的 Bearer 令牌。对外传输凭据时应使用 HTTPS。
- `Register` 提交完整临时实例，默认健康、启用且权重为 1。收到不确定结果时，原请求可能已生效。`Renew` 只续约原实例，实例或服务被删除时交付缺席类别。调用方负责按服务端租约定时续约，并决定是否重新发布。
- `Discover` 返回固定范围内健康、启用且正权重的实例。一个完整的空集或明确的服务缺席是有效查询结果。鉴权、异常响应及传输失败以错误返回，调用方可以区分撤销路由与权威暂不可用。
- `Deregister` 按同一地址和作用域摘流，明确已缺席时也返回成功。请求错误、权限拒绝或应答丢失时保留失败。

令牌获取和命名请求共享 `Timeout`，默认 10 秒。调用方期限和 HTTP 客户端的实际传输预算可以进一步收紧。默认 `User-Agent` 为 `nasa-runtime-go`，显式配置优先。HTTP 客户端的生命周期仍由调用方管理。

用 `NewProvider` 将显式服务别名绑定到同一个命名客户端，再交给 [`nadisc.NewConnection`](../nadisc/README.md) 共享查询。观察结果保留 Nacos Client OpenAPI 对该身份可见的健康、启用、权重及元数据。未绑定服务、鉴权拒绝或不完整应答会撤销旧路由资格。管理态可见性由 Nacos 权限和管理接口决定。

## 配置文档读取

`NewConfigClient` 借用原 HTTP 客户端，并冻结 Nacos 端点、命名空间、默认分组和访问预算。默认命名空间、分组为 `public`、`DEFAULT_GROUP`。用 `FetchDefaultGroup` 读取默认分组，用 `Fetch` 指定分组。结果提供服务端原文、MD5、内容格式和同次元数据。读取期限覆盖宿主令牌提供者和 HTTP 请求。

可选配置用 `FetchOptional`，只有完整应答确认文档缺席时返回空值和成功。鉴权、传输或协议失败应传给配置发布方。需要解密的配置返回 `ErrConfigEncrypted`。客户端遵循原 HTTP 池的响应容量，默认发送 `nasa-runtime-go`，显式 `UserAgent` 优先。

## 原生配置会话

`OpenConfigRPC(ctx, options)` 使用 Nacos 的 gRPC 客户端地址。地址和传输凭据由宿主显式提供，Nacos 默认 gRPC 客户端端口是 9848。建立会话时检查服务端身份和双向流注册回执，普通读取的访问令牌只用于该次调用。会话的 `FetchOptional` 保留服务器原文、MD5、类型及元数据，分组为零值时采用会话默认分组。

`ctx` 控制会话寿命，`Timeout` 分别限制握手和每次请求，缺省为 10 秒。控制流丢失后当前会话拒绝新操作，由宿主决定重建。调用 `Close` 或取消会话上下文后，可以通过 `Done` 确认真正退出。

`ListenConfigChanges(ctx, refs)` 在同一会话上等待原生批量注册回执。每个会话只保留一份活动订阅。通知与原命名空间、分组及文档标识匹配，`Changes` 将待处理通知合并成一个重新读取信号，业务正文仍由查询取得。消费时同时等待订阅的 `Done`。`Close(ctx)` 等待批量撤销回执，结果无法确认时退役原会话，避免继续持有可能残留的远端监听。

`WatchMany(ctx, refs)` 先确认该订阅并读取首个完整配置组，随后串行处理通知和全组重拉。必需文档缺席、权限或传输失败保留最后一个完整组。消费者等待 `Updates` 或 `Done`，并通过 `Snapshot` 读取当前组、最近成功观察序号和最近读取错误。观察序号反映完整读取次数，业务配置是否换代由调用方根据实际值裁决。慢消费者只保留一个通知。关闭观察者会停止读取并等待原订阅退出。

`RequestRefresh` 可将主动检查提交给同一个观察者。它同样通过 `Updates` 报告实际读取结果。

`PublishCAS` 和 `PublishCASTyped` 使用先前读取的同一配置文档 MD5，把比较和新正文一起交由 Nacos 裁决。明确摘要失配返回 `false, nil`，鉴权失败和无有效回执分别返回错误。收到 `ErrConfigWriteUnconfirmed` 时，应以原命名空间、组和文档标识核对服务器当前内容后再决定下一步。客户端对条件写入只提交一次。

`FetchMany` 按 `ConfigRef` 的原声明顺序读取多份文档，并交付最终分组、原内容、服务端摘要及条目声明的 `FileExtension`。可选缺席会从结果跳过，必需缺席或任何读取失败拒绝整个集合。集合适合按顺序合并，服务端各份文档的读取时刻可以不同。
