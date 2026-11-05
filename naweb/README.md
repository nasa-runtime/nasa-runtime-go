# naweb

为 `net/http` 和 chi 提供显式路由收集与媒体类型包装。导入 `nasa/naweb`，宿主创建 router 和 HTTP server。

## 接入与配置

`Get(path, handler, options...)` 和 `Post` 构造 Route；`Register(router, routes...)` 安装。需要分阶段收集时用 `NewRegistry().Add(...)`，最后 `Mount(router)`。`TryRegister`、`TryAdd` 和 `TryMount` 返回错误，兼容入口对相同错误 panic。其它 HTTP 方法可直接构造 `Route`；方法名称规范为大写，必须已被 chi 支持，应用自定义方法应在所有装配之前完成 chi 的全局登记。

`WithProduces` 设置响应媒体类型，`WithConsumes` 设置请求媒体类型约束；Post 默认要求 application/json。快捷构造器按全部 Option 的最终结果校验，拒绝 nil Option、空 handler、非法路径/方法或媒体声明；应在启动期间完成路由装配。

```go
router := chi.NewRouter()
naweb.Register(router, naweb.Get("/healthz", healthHandler,
    naweb.WithProduces("application/json"),
))
```

## 执行与安全边界

Consumes 在 handler 前使用 `mime.ParseMediaType` 解析 Content-Type，并精确匹配类型与子类型；`application/json-invalid` 或 `application/problem+json` 不等于 `application/json`。声明中的参数必须存在并匹配，charset 值忽略大小写，其它参数值精确比较；未声明的合法参数可以附加。请求必须恰好有一个 Content-Type 值，最多 4096 字节；缺失、多个值、非法语法或不匹配返回 415。此校验不解析请求正文，也不验证 JSON schema。

`ConsumesMiddleware` 在装配时编译最多 4096 字节的具体媒体类型，非法声明或通配类型会 panic；`TryConsumesMiddleware` 返回 `ErrInvalidMediaType` 供宿主显式处理。两者都拒绝空处理者。

`ProducesMiddleware` 同样在装配时校验具体媒体声明，拒绝空值、通配类型、非法语法、CR/LF/NUL 或超过 4096 字节的声明；`TryProducesMiddleware` 返回 `ErrInvalidResponseMediaType`。最终 WriteHeader、首次 Write 或 Flush 前应用声明；空 handler 正常返回时也补充头。普通 1xx 信息响应不会冻结最终头，101 协议切换会应用声明。业务随后直接修改已经提交的头不改变已发送内容。

Produces 仅在底层支持时暴露 Flusher、FlushError 和 Hijacker，并通过 Unwrap 保留 ResponseController 的期限与全双工操作。刷新错误可由 ResponseController 或 FlushError 获取；成功接管后连接归业务持有，中间件不再补 HTTP 头或关闭连接。无错误的短写转换为 `io.ErrShortWrite`；阻塞 Write/Flush 仍依赖宿主连接期限。响应按单 goroutine 使用，直接 Unwrap 后写入会绕过媒体策略。Produces 不缓冲或序列化正文，不验证响应与媒体声明是否一致。宿主仍需限制请求体、校验参数、认证身份、授权对象和处理错误。

Registry 每次 Add 都对已有和本批描述整体预检，失败保留原集合。每集合最多 `MaxRouteCount = 4096` 条，方法/路径/媒体声明合计最多 `MaxRouteBytes = 4 MiB`；单路径最多 4096 字节、方法最多 32 字节。路径必须是有效 UTF-8、以 `/` 开头且无 ASCII 空白或控制字符。使用实际 chi 解析器校验模板、正则与方法；同方法覆盖同一树节点会返回 `ErrRouteConflict`，包括仅参数名不同的路径。不同方法可以使用各自参数名；静态、参数和正则路由仍按 chi 的优先级匹配。容量超限为 `ErrRouteCapacity`，其它非法描述为 `ErrInvalidRoute`。

Registry 的零值可用，使用后不可复制；Add、Routes 和 Snapshot 可并发观察，Routes 返回独立描述切片，handler 闭包的状态仍由应用管理。首次开始 Mount 后永久冻结；重复 Mount 或随后 Add 返回 `ErrRegistrySealed`，空 router 返回 `ErrRouterMissing` 且仍可继续收集。所有媒体包装准备完毕才调用目标 router.Method。配置预检失败时目标没有被修改；目标调用 panic 转为 `ErrRouteInstall`，Goexit 保持原退出语义并记录失败。两者均留下 failed 状态，目标可能已有部分路由，宿主须丢弃或自行处置，不能直接开放请求或使用同一 Registry 重试。

预检只覆盖本集合，不能发现目标 router 之前或其它批次安装的冲突，也不证明不同正则的匹配集合互不重叠。宿主必须串行修改 router，在成功返回后才开放请求；Registry 不提供热更新或目标回滚。没有路由宏、自动 OpenAPI、加密策略链或统一认证 provider，也不自动发现散落的 controller。

## 生命周期与观测

无独立配置加载器、监听器或 Shutdown；HTTP 的 read/write/idle 期限、TLS、请求排干、健康端点和日志由宿主管理。接入 napp 时，listener 可在 Prepare 绑定，业务必须等待共享准入；Ready 返回仅是状态观察，实际受理仍需 Gate 或具有等价责任追踪的入口。

媒体策略通过 `nalog.For("naweb")` 记录生效准备 INFO、非法配置或空处理者 ERROR、有限请求拒绝 WARN 和后续媒体类型受理 INFO。事件使用 owner_id、有限原因和抑制数，不记录请求路径、原始头、媒体参数或正文；受理事件只表示媒体校验通过。拒绝响应先于日志输出，日志返回之前 handler 调用仍未结束。每个固定策略只有五类请求故障状态，不按请求 key 建历史表。

Produces 为写入、刷新和接管分别保留固定故障状态：底层失败 WARN，后续成功观察 INFO 并汇总抑制数，不展开原始错误。成功观察不表示客户端已完整接收，也不重试之前的操作；底层操作先执行，调用责任包含其后同步日志返回。异常退出继续交由 HTTP 宿主处理。

Registry 同样借用 `nalog.For("naweb")`：收集、准备、安装完成和有效配置观察 INFO；容量/冻结拒绝 WARN；非法描述、冲突、缺失 router 与安装异常 ERROR。七类固定状态分别限频，不记录路径、媒体参数、handler 或 panic 正文。Snapshot 的 owner_id 可关联事件；Completed 只计正常返回的 Method 调用，失败调用仍可能已有外部副作用。Installing 保留至终态日志结束，failed 保护先于日志输出，mounted 只在安装和日志真实结束后发布；所有日志都在集合锁外。

[运行示例](../docs/quickstart.md) · [部署](../docs/deployment.md)
