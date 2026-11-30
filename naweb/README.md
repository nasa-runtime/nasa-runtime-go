# naweb

为 `net/http` 和 chi 提供显式路由、媒体类型、RS256 Bearer 与应用身份认证、静态路由授权及同目录 OpenAPI 合同。导入 `nasa/naweb`，宿主管理 HTTP server。

## 下载与缓存响应头

`SetDownloadHeaders(w.Header(), filename, contentType)`接受含扩展名的UTF-8单文件名和明确具体媒体类型，在完整校验后设置Content-Disposition、Content-Type及`X-Content-Type-Options: nosniff`。标准库MIME编码处理引号、分号与Unicode文件名；路径分隔符、控制字符、点目录、空或超过255字节文件名拒绝，媒体类型最多4096字节且不接受通配类型。不根据扩展名猜测类型，不读取文件或写状态和正文。

`SetNoCacheHeaders(w.Header())`设置唯一`Cache-Control: no-store, no-cache, must-revalidate`及Pragma、Expires，覆盖大小写别名而不丢失no-store。两个入口均要求非nil且最多256字段的独占响应头，输入失败原头不变；必须在WriteHeader、Write或Flush之前调用，不能追溯更改已提交响应。它们不控制代理的实际行为，也不清理已经存储的缓存。

头声明拒绝使用两个固定来源的有限WARN，后续有效应用INFO汇总抑制数，不记录文件名或媒体参数。实际头变更先于恢复诊断，调用责任包含同步日志返回。

## 来源IP与浏览器声明

`NewProxyPolicy(trustedPrefixes, maxHops)`冻结最多256个显式可信代理网段和1至32个代理地址的解析上限。空可信集合始终采用连接来源，无隐式私网、环回或云代理信任。网段按掩码归一后去重，IPv4映射IPv6网段拒绝；IPv4请直接声明对应IPv4网段。策略可并发复用，输入切片后续修改不改变信任。

`policy.ClientIP(request)`先解析RemoteAddr，支持裸IP或IP:port；IPv6带端口须使用括号，地址zone、主机名和畸形端口拒绝。IPv4映射IPv6地址统一为IPv4。连接来源不可信时忽略所有转发头，包括畸形或伪造内容；只有可信连接才读取X-Forwarded-For。头总计最多8192字节，按头行顺序合并IP列表，从真实连接向左逐个剥离可信代理，返回首个不可信地址；不能直接采用最左的自报地址。若链内全部可信则返回最左地址，缺席头返回连接来源。

可信连接的X-Forwarded-For必须全部为无端口、无zone的IP，空项、unknown、大小写别名、超限或畸形整体返回`ErrRequestMetadata`，不猜测、不回退到Forwarded或X-Real-IP。宿主须确保可信代理按约定追加真实上游地址；把所有网络都声明可信会直接扩大自报地址的权威。提取结果只是按该代理配置解释的连接来源，不能代替认证主体或对象授权。

`RequestUserAgent(request)`返回独立UTF-8字符串，最多4096字节，缺席或显式空值返回空字符串。多个值、大小写别名、控制字符拒绝，允许水平制表符；不自动判断真实浏览器或设备，不查询地理位置。元数据入口需要解析请求头时要求最多256字段、读取期间不得并发修改；不可信连接的IP提取直接忽略头集合。

配置、来源IP及浏览器声明各有一个固定有限拒绝和恢复事件域，不以地址或User-Agent创建历史记录，不输出原RemoteAddr、代理头或浏览器字符串。

## 接入与配置

通过路由注册器安装的 handler 自动建立 [W3C 追踪上下文](../natelemetry/README.md)。唯一且有效的 `traceparent` 继承原 `trace-id` 和追踪标志，派生新的服务端跨度。请求 `context` 有记录器时，由当前记录器采样新根并记录实际处理时刻与 HTTP 状态。跨度名使用固定方法及路由模板，未取得模板时使用 `?`。没有记录器时，新根仅建立未采样传播身份。业务从 `context` 取得当前身份，对应关联头 `Trace-Id` 写入待发送的响应。`NewAuthorizedHandler` 在认证、授权和幂等处理前建立追踪上下文。纯 `net/http` 或宿主级路由器也可挂载 `TraceContextMiddleware`，同一次请求中的内层注册路由沿用已经建立的服务端身份。

宿主若在 `AuthorizedHandler` 外挂载预检、过载等 HTTP 治理，在外侧使用该目录的 `TraceIngress`。短路结果也使用同一目录解析的固定模板，进入授权目录的请求沿用已有服务端跨度。

应用自定义的身份适配器通过 `NewAuthRuntime` 登记稳定来源、可读请求头、实际并发和可选路由审计。对宿主已匹配的路由先调用 `Bind` 冻结来源、要求及错误协议，再用 `AuthBinding.Middleware` 包装该路由的授权及业务入口。provider 只读取同请求的静态路由、原转义路径及显式可读头；业务从 `VerifiedPrincipalFromContext` 和 `AuthKindFromContext` 取得其验证的身份。提供方应负责凭据有效性及外部依赖。

使用 `NewAuthorizedHandler` 或 `napp.NewAuthorizationComponent` 时，将绑定放入 `AuthorizedRoute.Auth`。绑定的 `Method` 与 `RouteID` 必须精确对应规范方法及原模板，例如 `POST /records/{id}`。同一路由只能声明一种身份边界。显式选择 `Auth` 后，该路由独立于应用的缺省 Bearer 来源。实际匹配后先认证，再按该主体与策略裁决 scope、附加准入和业务。未知路径或方法不会执行 provider。

显式匿名仅在可选路由继续，公共路由跳过提供方。缺失或无效凭据、账户禁用及后端失败按固定类别响应；Fore 兼容错误由路由显式选择。应用可生成有界明文短路响应，原链在授权和业务前结束。请求结束或达到期限时撤销迟到身份，适配器回调实际退出前仍占原来源的容量。

密码端点可在 `AuthRoute.AllowEncryptedShortCircuit` 明确允许提供方返回 `NewEncryptedAuthShortCircuit`。现代协议须启用 `ModernCryptoRoute.EncryptResponse` 并声明 `FixedTenant`，使用原方法、target、密钥、时钟窗口和重放占位。没有明确加密资格、密文无效或回执未知时发送固定失败。该能力通过授权目录装配。

历史协议须在同一路由启用响应加密。双向路由用打开原请求的同一密钥封装短路的 `BaseResponse.data`。独立响应路由固定当前活动密钥。若请求携带宿主授予的入口事实且通过已配置的 `LegacyDisableHeaderCondition`，仍按当前路由策略发送有界明文短路。短路不运行原业务。

通过 `AuthConditionRegistration` 注册可选身份条件，在静态路由用 `ConditionID` 指定。条件在提供方前执行，使用独立授权的请求头和原请求的受限视图。`TrustedIngress()` 读取宿主赋予的可信入口。必需身份可收窄为可选或公开，可选身份可收窄为公开。条件错误、超额或试图提高要求时停止当前请求。其实际执行及排干沿原请求持续。

`Get(path, handler, options...)` 和 `Post` 构造 Route；`Register(router, routes...)` 安装。需要分阶段收集时用 `NewRegistry().Add(...)`，最后 `Mount(router)`。`TryRegister`、`TryAdd` 和 `TryMount` 返回错误，兼容入口对相同错误 panic。其它 HTTP 方法可直接构造 `Route`；方法名称规范为大写，必须已被 chi 支持，应用自定义方法应在所有装配之前完成 chi 的全局登记。

## 受检路由拦截器

用 `NewInterceptorBinding` 固定拦截器 ID、阶段、依赖和处理函数。`AuthorizationConfig.Interceptors` 接受 `NewInterceptorPlan` 生成的全局及静态前缀绑定，`AuthorizedRoute.Interceptors` 指定端点绑定。前缀按完整路径段匹配。相同阶段内默认依次执行全局、外层前缀、内层前缀和端点绑定。依赖仅限同阶段同范围。重复 ID、缺失依赖和环在开放业务前拒绝。静态选择器只对匹配前缀的路由求值一次，端点绑定直接参与。

- `InterceptorEdge` 在原身份和加密门禁之外，观察原请求和最终响应。
- `InterceptorAuth` 位于固定身份来源前，只读请求元数据，始终由已有身份门禁裁决后续准入。公共或未声明身份的路由跳过公共身份拦截器，并拒绝端点显式装入的身份拦截器。
- `InterceptorPlaintext` 在授权和请求解密之后、响应加密之前运行。端点按其已审核的密码方向处理该阶段的响应。

处理者获得固定模板、绑定范围和阶段内顺序。继续函数沿用同一个原请求，并允许传入本次的响应包装器。应同步调用一次。回调退出或期限结束后，迟到的继续不能进入下游。路由和头部视图可独立读取，正文仍是原流，继续后需要正文时应保留给下游。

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

预检只覆盖本集合，不能发现目标 router 之前或其它批次安装的冲突，也不证明不同正则的匹配集合互不重叠。宿主必须串行修改 router，在成功返回后才开放请求；Registry 不提供热更新或目标回滚。OpenAPI 和受管端点密码处理使用 `NewAuthorizedHandler` 的显式声明。认证 provider 和 controller 由宿主提供。

## 显式Bearer认证

NewBearerAuthenticator(verifier)固定[nasa/nauth-oauth](../nauth-oauth/README.md)原静态或动态RS256校验器，
nil、零值或当前来源失效拒绝装配。认证器不取得公钥轮换、网络刷新或关闭权；动态校验器仍只读取原登记域的一份当前完整帧。
来自FreshKeyRegistry.Verifier的校验器会在实际验签前后核对原取得证据期限与停止状态；其失效沿固定401认证拒绝处理，
不进入业务，也不自动刷新。认证头缺席仍沿上游可信主体合同，不表示该请求经过有期公钥验证。

需要从受管资源同步借用验证能力时，显式使用NewProviderBearerAuthenticator(BearerProviderOptions)。
Provider是宿主授予的可信AccessTokenProvider，MaxInFlight必须为1至MaxBearerProviderCalls（1024）；
构造只固定接口值，不调用其方法、不建立后台任务，也不接管关闭权。宿主必须保持实现及其信任策略稳定，
回调使用收到的原context、token和单调now，并同步等待自身真实操作、资源借用和日志退出。
认证器不验证provider的来源配置；选择可信实现及其公钥策略属于宿主的明确装配责任。

并发上限覆盖实际provider回调及认证器的provider终态日志；满额立即拒绝，无等待队列、超时替代或后台继续调用。
普通错误、nil结果、panic统一拒绝，不执行外部错误的Error、Is或Unwrap；Goexit沿原HTTP栈退出，不交付主体，
真实defer和诊断结束后才归还名额。取消与真实期限在调用前后复验，迟到结果不启动业务。
回调返回后及认证恢复日志结束后，CheckRequestBinding核对原token、原验证时刻、签名声明期限、原公钥期限和停止状态；
旧调用或其它输入的VerifiedToken不能成为本次主体，日志停顿也不能延长资格。具体校验器入口同样在交付前复验。

AuthorizationConfig.Bearer配置该认证器后，只在chi已经匹配的真实路由中执行：先认证，再读取授权帧并核对scope，随后才进入媒体与业务。
未知路径和方法仍保留404/405。Bearer为nil时沿已有受信Principal context接线，不隐式启用JWT。
独立Middleware(next)也可供宿主明确安装；它在该安装位置先认证再进入next，外层安装是否覆盖404由宿主路由层决定。

Authorization头完全缺席时不新增主体，保留上游已经验证的Principal或匿名状态，后续scope授权仍可返回403。
头已经出现但重复、大小写别名歧义、非ASCII、scheme错误、token为空或验签失败，一律固定401 application/problem+json，
附加`WWW-Authenticate: Bearer error="invalid_token"`，不降级为匿名，也不回退到已有主体。
单个头最多MaxAuthorizationHeaderBytes，Bearer前缀忽略ASCII大小写，须包含原空格，token仅去除头尾ASCII空白。
其它身份头、cookie和URL参数不作为本认证器的凭据来源。

每次实际验签使用可信系统当前时间，只有签名和全部访问策略通过才写入独立已验证Principal；
token中的sub、client_id或tenant不会自动成为日志任务标识。原校验器、认证器公开句柄重赋不会切换已经装配的信任域。
配置启用只表示有凭据时执行认证，不意味着Protected字段要求token必需；Protected仍只决定覆盖与未命中豁免。

Snapshot交付Verified、Absent和Rejected三个饱和计数及ProviderInFlight实际占用；后者在具体校验器入口为零。
这些字段独立观察，不构成跨请求原子快照。Verified只证明token通过，不表示scope允许或业务完成；
Absent是认证头缺席，不证明请求没有来自其它受信认证层的主体。框架不按token、kid或主体创建观测标签。
准备INFO，配置拒绝WARN；头和token失败分两类有限WARN，只有随后真实token通过才记录恢复及抑制数，缺席不伪造恢复。
响应写入失败与后续写入另有有限观测，固定401先于诊断；同步日志未退出仍属于HTTP责任，取消后不启动新业务。
请求诊断保留nalog显式任务context，缺席或unnamed不生成线程/协程名称，不记录原头、token、claims、issuer或验签原因。
provider容量、普通失败与异常退出分别使用三个固定事件状态：前两类WARN、异常ERROR，后续候选INFO汇总抑制数；
候选返回不表示最终交付或授权成功。

### 路由专用认证与条件

`AuthorizedRoute.Bearer` 可明确声明 `BearerPublic`、`BearerOptional` 或 `BearerRequired`，并选择路由专用认证器。需要认证而省略专用认证器时使用应用的默认认证器。缺少必需凭据返回 401，提供的可选凭据也必须通过同一验证。原作用域和对象授权继续根据同一请求的已验证主体裁决。

`NewBearerRequirementCondition` 可为路由配置受信判定函数、显式可见头名、并发与等待上限。条件只读取有限请求元数据，只能收窄预先审计的身份要求。拒绝、超时和异常关闭请求。尚未退出的回调持续占用容量，`napp` 托管的原应用在回调实际退出后才关闭依赖。OpenAPI 采用冻结的静态身份要求。

`AuthorizedRoute.Admission` 可固定附加准入，例如共享配额。它在原身份及路由授权通过后运行，并先于幂等、密码与业务正文。拒绝方负责发送固定响应，允许时由原处理链继续；等待期间原请求到期则关闭当前业务资格。

## 静态路由授权边界

NewAuthorizedHandler接收AuthorizationConfig的完整Routes、原naauthz.PolicyRegistry、显式Unmatched与可选ObjectAuthorizer，
返回独立chi路由树的http.Handler，不修改外部router、不启动监听器。普通Register和Registry入口仍只装配媒体策略，
需要授权的入口应显式使用AuthorizedHandler；宿主负责上游认证、HTTP准入、连接期限和排干。

Routes中的每项AuthorizedRoute包含原Route及Protected声明。完整目录最多1024项，方法规范为大写后以`METHOD 路径模板`
构成固定策略ID，例如`GET /orders/{id}`，完整ID最多1024个UTF8字节。请求实例`/orders/42`不会产生新的策略身份。
宿主可用 `AuthorizationConfig.PolicyContextPath` 固定对外挂载前缀。策略覆盖、执行及 OpenAPI 共用这套固定模板，业务仍声明相对挂载点的路由。当前缀为 `/api` 时，相对根路由的策略 ID 为 `GET /api`。
目录、冲突、媒体及私有树准备全部完成后，才在原策略域安装一次冻结覆盖合同；Deny下保护入口缺策略、
策略指向目录外或与已安装合同不一致均拒绝构造，不交付半批handler。

Protected只决定覆盖审计及未命中豁免，不自动认证主体，也不让公开入口绕过显式策略。

`AuthorizedHandler.RouteInfo()` 返回已经装配的业务元数据副本，包含相对模板、静态媒体和认证声明。启用 OpenAPI 时同时交付该目录对应的操作 ID、成功状态和流式属性。后续策略代次仍由原授权登记表维护。
完整目录减去受保护集合生成公开入口豁免，All/Any、Permit/Observe/Deny与后续热更新都由同一naauthz快照裁决。
每个已匹配路由在媒体和业务之前读取一次完整策略帧；未匹配的HTTP路径保留404，方法不符保留405，
扫描器的任意URL不进入Observe计数。正常scope拒绝返回固定403 application/problem+json，不回显主体、scope或对象存在性。
失效授权帧及业务进入前观察到的请求取消返回固定503，不以空策略继续。

宿主可用 `AuthorizedHandler.TraceTraffic` 包装通过外层治理后的入口。日志按受检模板记录处理过程，未匹配请求使用固定模板缺省。连接接管由实际 HTTP/1 处理者持有，取消与异常沿原传输语义继续传播。

`BufferedRequestBody(fn)` 可直接作为路由的处理函数。它读取完整正文，在上限内才以 `[]byte` 调用 `fn`。缺省上限为 2 MiB，`WithRequestBodyLimit` 可为该入口设置其它正字节上限。已知长度和流入长度超过上限均返回 413。直接读取原始 `http.Request.Body` 的路由可按自身的流式合同处理。

认证层在核实token、签名、issuer、audience和业务claims后，调用ContextWithVerifiedPrincipal(ctx, principal)交付已验证主体。
本包不解析Authorization、X-Scopes或其它请求头，也不验证token。nil或缺席主体按匿名空scope处理；
VerifiedPrincipalFromContext返回独立句柄，重赋原句柄或返回值不会改写已交付的主体。

业务在已允许请求中调用SecurityFromContext(request.Context())取得同请求RequestSecurityContext；
后续路由复验和AuthorizeObject保留原主体与原策略代次，登记表更新不会让同一请求跨代。
对象授权仍由业务在读取或变更对象之前显式调用并处理拒绝，Allowed路由结果不能代替对象owner或租户授权。
对象owner由宿主创建、复用并在关闭时等待实际排干，HTTP边界不关闭借用资源或强制结束不响应取消的provider。
需要原应用共享准入及依赖排干时，使用[napp](../napp/README.md)的NewAuthorizationComponent发布最小HTTP资源。

```go
handler, err := naweb.NewAuthorizedHandler(naweb.AuthorizationConfig{
    Policies: policyRegistry,
    Unmatched: naauthz.UnmatchedDeny,
    Routes: []naweb.AuthorizedRoute{
        {
            Route: naweb.Get("/orders/{id}", orderHandler),
            Protected: true,
        },
    },
})
```

policyRegistry须已包含`GET /orders/{id}`策略，宿主在处理err后才交付handler给HTTP server，并把认证层放在其外侧。
Snapshot交付Allowed、Denied、UnmatchedObserved、UnmatchedDenied及当前完整策略帧的Generation/Coverage。
前两项只统计授权裁决，不代表业务或HTTP响应成功；Observe计数不含公开豁免，Deny完整覆盖时未命中拒绝应保持为零。
计数饱和而不回绕，与当前覆盖帧独立读取，不宣称是一个业务事务。

准备为INFO，非法完整配置为有限ERROR并在后续有效构造时记录恢复；每个固定模板首次Observe为WARN，之后仅累计数量，内存状态由1024项静态目录约束。
帧失效ERROR、未命中拒绝WARN、取消INFO分三个固定来源限频，固定拒绝响应写入失败及后续成功另有有限观测。
拒绝响应先于诊断，业务调用责任包含同步日志实际返回；Observe日志阻塞后请求已取消时不再进入业务。
日志不记录路由模板、原URL、主体、scope或错误正文；真实响应I/O退出仍依赖宿主连接期限。

## HTTP 幂等

`NewIdempotencyLayer(store)` 用明确注入的 `naidempotency.IdempotencyStore` 协调请求占位和响应重放。对需要该能力的路由使用 `Wrap(IdempotencyRoute{Method: http.MethodPost, Pattern: "/orders/{id}"}, handler)`，并在认证与路由授权之后执行包装后的业务。未携带 `Idempotency-Key` 时照常进入业务。

通过 `AuthorizationConfig.Idempotency` 可把同一 `IdempotencyBinding` 应用到一组受检路由，由宿主在首次接流前安装唯一存储。按路由声明 `AuthorizedRoute.Encrypted`。经过认证和授权后才进入幂等层，再执行媒体校验和业务处理。

幂等键须恰好出现一次，长度为 1 至 190 个 ASCII 可见字节。带键请求使用已验证的租户和原主体，用户与客户端身份分属不同命名空间。指纹覆盖方法、匹配模板、原转义路径、原始查询、Content-Type 与最多 1 MiB 的正文。同一模板的不同实际资源不会互相重放。启用了端点加密的路由拒绝带幂等键的请求。

只在存储确认首次占位后进入业务。请求执行中返回 409，复用相同键但指纹不同时返回 422，存储结果未知时返回 503。可重放的业务响应先按原租约确认，再写给真实客户端。响应正文最多 1 MiB，重放保留受限的安全头部。暂态或不支持重放的状态照常返回，原占位由存储合同保留。取消、业务异常或完成结果未知时也继续保留占位。[幂等存储](../naidempotency/README.md)

## Web 认证加密报文

`ParseModernCryptoEnvelope` 和 `EncodeModernCryptoEnvelope` 处理 `application/vnd.nasa.crypto+json;v=2` 的七字段报文。信封使用固定 `A256GCM`、有符号毫秒时间戳、无填充的规范 Base64URL 和显式字节上限。`BuildModernCryptoAAD` 保留请求 URI 的转义和查询顺序，并绑定租户、路由密钥域、audience、方法、方向、请求标识、nonce 和时间戳。响应额外绑定实际 HTTP 状态。

解析得到的字段用于重建 AAD，调用方须使用真实 HTTP target、受信租户及固定路由配置，并在密文认证后执行时间窗与重放检查。只使用报文编解码的路由仍由宿主装配密码处理和流量限制。

`ModernCryptoKeyRegistry` 按受信租户与路由密钥域选择一个最多 16 条记录的密钥环，每环恰有一个 active。`OpenRequest` 只读取信封明确指定且当前可用的 active 或 decrypt-only 密钥，`SealResponse` 使用经认证请求固定的原 `kid` 和 `rid`。主密钥须从宿主秘密来源交给 `NewModernCryptoKeyMaterial`。轮换整批发布，保留最多 4096 个历史身份的调用次数和退役状态，已有身份不能偷偷更换材料。每个 `kid` 的进程内调用上限可配置至 2³²。宿主管理跨进程及重启后的总使用额度和长期轮换。

`ModernCryptoReplayGuard` 在认证通过后按租户、路由密钥域、`kid` 和 `rid` 原子登记请求。`NewMemoryModernCryptoReplayGuard` 适用于单进程，容量达到上限时继续保留所有未过期占位。多个实例可使用 `NewRedisModernCryptoReplayGuard`，共同配置同一 Redis 主来源及 namespace。Redis 客户端需关闭命令自动重试，并开启 context 和正的拨号、读写期限。Redis 的保留、复制、故障转移和避免淘汰有效占位由部署负责。

保留时间须覆盖允许的过去、未来时钟窗口与最长请求处理时间。重复请求沿用原到期时间。占位异常或结果未知时禁止调用业务，原占位等到期后释放。Redis `Readiness` 以独立短期键探测写权限和 TTL 命令，业务 `rid` 保持原作用域。

在 `AuthorizationConfig.ModernCrypto` 安装由 `NewModernCryptoRuntime` 创建的共享运行时。使用 `AuthorizedRoute.Crypto` 声明路由的 `KeyScope` 和 `Audience`。租户来自认证已固定的主体，单租户服务可显式设置 `FixedTenant`。密码路由总是接收加密请求，只有声明 `EncryptResponse` 的路由封装响应。重放存储须显式提供。应用需在开放流量前检查运行时的 `Readiness`。

请求在认证授权之后才读取信封。只有精确的 `Content-Type: application/vnd.nasa.crypto+json;v=2` 及缺席或 `identity` 的 `Content-Encoding` 受到支持，也不能携带 `Idempotency-Key`。在读取之前按最坏大小保留进程内限额。先认证密文，再核对时钟并等待原子占位确认，最后才将 `application/json` 明文交给业务。密文错误、未知密钥和无效标签共用固定公开错误。

双向路由适用于完整有界的 JSON 响应，禁用接管和流式输出。业务退出并取得完整密文之后才发布实际绑定的 HTTP 状态，原明文的实体校验头被清除，密文禁止缓存及压缩。双向路由的取消、超时和业务异常在原密钥仍可用时返回加密 503。已进入的 Go handler 须遵守 context 并实际退出才释放配额。使用自定义 HTTP writer 的宿主需保留物理读取限时。

密码运行时通过 `nalog` 记录拒绝、容量、重放来源、响应和就绪状态，按固定事件域限频。日志不包含租户、`kid`、`rid`、目标路径、密文、业务明文或存储错误正文。重放后端的恢复以实际操作确认，日志等待超出原期限时保留已提交的占位，并阻止该请求进入业务。

`AuthorizedHandler.CryptoMetrics()` 将现代与历史密码路由交给 `nametrics-core` 的统一出口。指标包含最终 HTTP 结果、已启用方向的密码结果和各实际阶段耗时。重放占位由启用重放的现代路由报告；`ModernCryptoMetrics()` 也可单独采集现代路由。标签使用安装时固定的方法、路由模板和协议类别。可用规范的 `METHOD 路由模板` 选择出口预算内的路由。

两个协议按固定操作记录受限的故障与恢复日志。日志包含静态协议及抑制计数，省略请求内容、实际路径、密钥及后端原错误。容量恢复日志完成后，当前调用仍受原截止时间约束。

### 历史 AES 信封

`NewLegacyAESProtocol` 为旧客户端显式提供 `legacy-v1` 的 AES 信封处理。请求使用 `application/json`，包含唯一的 `data` 字段，值为标准 Base64 的历史 AES 密文。解码只尝试当前密钥和一个有效的历史密钥；响应沿用成功打开本次请求的同一密钥。

`OpenRequest` 返回完整 JSON 和用于封装本次响应的凭据。`SealResponse` 校验 `BaseResponse` 的业务码及消息字段，只加密存在且非 null 的 `data`，保持 code 与 msg 的明文合同。密钥句柄限制有效期与调用次数，协议单独限制信封、正文与密文的字节数。

使用 `NewLegacyAESRuntime` 为实际 HTTP 处理配置共享内存、并发和截止时间。在 `AuthorizedRoute.LegacyAES` 显式引用该运行时，默认解密请求，设置 `EncryptResponse` 时同时加密响应。设置 `ResponseOnly` 时保留原请求媒体和正文，授权通过后固定当前密钥，只加密响应。已接纳的业务即使超时也会持有资源到实际退出。旧加密请求支持 `application/json` 的 charset 参数。

同一目录的 OpenAPI 按声明方向公布旧 AES 的请求信封、加密的 `BaseResponse.data` 及公开失败结构。响应加密路由需要发送完整的 JSON 响应。独立响应加密路由继续使用现有请求 DTO 合同，也允许无请求正文的 GET。

`LegacyAESRuntime.ReplaceProtocol` 和 `LegacyRSARuntime.ReplaceProtocol` 接收更高配置代次及同算法、同资源限制的完整候选。运行时按规范密钥材料继承累计额度，正在处理的请求持有原快照并继续消费同一份额度。候选暂时缺席期间仍保留额度；显式退役材料永久失去新配置资格。首次代次可由 `LegacyCryptoRuntimeConfig.Generation` 设置，默认从 1 开始。

历史 AES ECB 信封没有协议级认证或重放保护。端点认证和授权由应用负责。Web 认证加密路由继续使用 modern-v2。

### 历史 RSA 信封

受控迁移可用 `NewLegacyRSAKey` 和 `NewLegacyRSAProtocol` 启用历史 RSA 或 RSA_AES 编解码。构建必须包含 `legacy_rsa_private`，密钥配置还须明确启用 `AllowPrivateOperations`。密钥采用标准 Base64 的 PKCS8 RSA 格式，模数至少 1024 位。RSA 请求只接受 `data`，RSA_AES 请求还要求有效的 `aes` 会话密钥包装。响应沿用打开请求的原私钥；RSA_AES 每次封装响应生成新的会话密钥。

HTTP 端点在 `AuthorizedRoute.LegacyRSA` 引用 `NewLegacyRSARuntime` 构造的运行时。运行时持有固定算法和共享资源预算，授权后才解码或封装。`ResponseOnly` 使用当前私钥独立封装响应，同样受构建和配置门禁约束。同一方法和路径只能声明一种密码协议。配套 OpenAPI 按实际算法描述 `data` 和 `aes`，并保留业务 DTO 引用。

### 可信历史入口

历史路由可显式设置 `DisableHeader`。宿主在公网边界剥离同名头部，在验证受控入口后调用 `ContextWithTrustedCryptoIngress`，并由该入口按需写入约定值。原授权通过且入口证明和头部摘要同时匹配时，当前请求使用明文业务链。缺少头部时继续原密码合同，有头部但验证失败时拒绝处理。匹配凭据在进入业务前移除。公开 OpenAPI 描述默认密码传输。

## 同目录 OpenAPI

`NewOpenAPIPlan(routes, config)` 使用待装配的同一组 `AuthorizedRoute`，把方法、路径、媒体和保护声明派生为 [OpenAPI 3.1 合同](../naopenapi/README.md)。`OpenAPIConfig.Operations` 必须按规范大写的 `METHOD 路径模板` 精确覆盖完整目录，每项只提供 `OpenAPIOperation` 的 ID、显式 DTO schema、query/header 参数、成功与额外响应以及流式声明，不能另传方法、路径、媒体或身份标记。`Limits` 明确设置为 `naopenapi.DefaultLimits()` 或全部为正的受限值。

密码路由的 OpenAPI `content` 使用完整 `application/vnd.nasa.crypto+json;v=2` 和七字段信封。业务提供的明文 DTO 由 `x-nasa-plaintext-request-schema` 和 `x-nasa-plaintext-response-schema` 指明。可在认证前和认证后返回的同一个 HTTP 状态可同时声明普通失败 JSON 和密码信封。路由密码声明须与计划一致，双向路由拒绝流式或无正文成功状态。

```go
plan, err := naweb.NewOpenAPIPlan(routes, naweb.OpenAPIConfig{
    Title:   "Order API",
    Version: "1.4.0",
    Limits:  naopenapi.DefaultLimits(),
    Operations: map[string]naweb.OpenAPIOperation{
        "GET /orders/{id}": {
            ID:            "orders.read",
            SuccessStatus: 204,
        },
    },
})
if err != nil {
    return err
}
handler, err := naweb.NewAuthorizedHandler(naweb.AuthorizationConfig{
    Routes:    routes,
    Policies:  policyRegistry,
    Unmatched: naauthz.UnmatchedDeny,
    OpenAPI:   plan,
})
if err != nil {
    return err
}
document, policyGeneration, err := handler.OpenAPIDocument()
_ = document
_ = policyGeneration
```

计划构造先以真实 chi 解析器检查原目录，再完整验证文档预算，并在任何日志回调前深拷贝可变 schema 指针、参数和响应切片。业务 handler 不执行，计划不持有其关闭权。`NewAuthorizedHandler` 要求计划与实际目录的顺序、规范方法、原模板、完整媒体原文和保护声明逐项一致；漂移或零值计划会在覆盖安装前拒绝。handler 闭包实现与 DTO 相符仍由业务负责。

支持普通静态路径及整段 `{name}` 参数。chi 正则、无名通配及其它不能精确对应本层合同的模板拒绝入档，不猜测其参数名或匹配语义。外层挂载前缀不会自动加入文档，宿主须在固定目录、策略 ID 与对外路径之间建立一致合同。

构造授权 handler 时，先用准备阶段捕获的策略帧验证完整文档，再准备媒体及安装覆盖。读取 `OpenAPIDocument()` 时，重新从原策略域捕获一次完整快照；文档身份标记为静态 `Protected` 或该帧存在显式 scope 策略，返回的 `policyGeneration` 标识这一帧。随后策略更新不改写已经返回的文档；下一次读取使用新帧。公开句柄重赋、原输入修改或日志期间的策略更新不会让本次结果混用材料。

通用 provider 路由启用文档时，须在 `AuthProviderRegistration.CredentialHeader` 显式声明一个已允许读取的实际凭据头。文档以 `authProvider.<ID>` 公布同一头凭据及实际 JSON 失败；Fore 响应与同状态业务响应可在相同媒体下分别保留 schema。条件允许收窄且 scope 未要求身份时公布匿名选项。加密短路状态可用 `AdditionalResponses` 声明，同一状态的明文身份短路可用 `PlaintextAuthShortCircuits` 声明。文档计划会拒绝 provider、条件、错误协议或原模板不一致的目录。

Bearer 路由的身份标记描述静态声明和 scope 要求。新策略可能增加 security 与标准响应并超过原输出预算，此时读取明确失败。未启用计划返回 `ErrOpenAPIUnavailable`。

本层不自动注册文档 URL，不扫描外部 router 或动态端点。宿主显式调用 `Document.Bytes()`、决定访问权限并安排 HTTP 输出。需要应用阶段与依赖排干时，使用 [napp](../napp/README.md) 的 `AuthorizationOptions.OpenAPI` 和最小文档资源。文档生成是同步工作，日志结束前仍未返回；宿主限制总在途生成数。计划准备 INFO、非法计划有限 ERROR；文档完成 INFO、失败有限 WARN、恢复 INFO 汇总抑制数，不记录路由、schema、业务默认值或错误正文。

## 生命周期与观测

无独立配置加载器、监听器或 Shutdown；HTTP 的 read/write/idle 期限、TLS、请求排干、健康端点和日志由宿主管理。接入 napp 时，listener 可在 Prepare 绑定，业务必须等待共享准入；Ready 返回仅是状态观察，实际受理仍需 Gate 或具有等价责任追踪的入口。

媒体策略通过 `nalog.For("naweb")` 记录生效准备 INFO、非法配置或空处理者 ERROR、有限请求拒绝 WARN 和后续媒体类型受理 INFO。事件使用 owner_id、有限原因和抑制数，不记录请求路径、原始头、媒体参数或正文；受理事件只表示媒体校验通过。拒绝响应先于日志输出，日志返回之前 handler 调用仍未结束。每个固定策略只有五类请求故障状态，不按请求 key 建历史表。

Produces 为写入、刷新和接管分别保留固定故障状态：底层失败 WARN，后续成功观察 INFO 并汇总抑制数，不展开原始错误。成功观察不表示客户端已完整接收，也不重试之前的操作；底层操作先执行，调用责任包含其后同步日志返回。异常退出继续交由 HTTP 宿主处理。

Registry 同样借用 `nalog.For("naweb")`：收集、准备、安装完成和有效配置观察 INFO；容量/冻结拒绝 WARN；非法描述、冲突、缺失 router 与安装异常 ERROR。七类固定状态分别限频，不记录路径、媒体参数、handler 或 panic 正文。Snapshot 的 owner_id 可关联事件；Completed 只计正常返回的 Method 调用，失败调用仍可能已有外部副作用。Installing 保留至终态日志结束，failed 保护先于日志输出，mounted 只在安装和日志真实结束后发布；所有日志都在集合锁外。

[运行示例](../docs/quickstart.md) · [部署](../docs/deployment.md)
