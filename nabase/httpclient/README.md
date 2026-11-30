# HTTP客户端

`nasa/nabase/httpclient` 提供共享HTTP传输、具名场景、服务发现调用和真实排干。普通远程URL与内部服务使用同一套User-Agent、总期限、容量和响应预算。没有全局客户端缓存或隐式发现运行时。

`NewObservedClient` 把已有 [`nadisc.Connection`](../../nadisc/README.md) 明确接入 HTTP。服务和 `lb://` 请求借用同一具名源，在提交前复验原成员的资格。用 `ObservationOptions.HTTPS` 指定内部实例默认协议，用 `Strict` 禁止失败后的旧证据。强制外部请求沿原 URL 直连。观察需求随原请求的正文及响应清理一同释放。

## 普通远程请求

`NewClient`借用宿主创建并关闭的Transport。业务为每次调用提供context：

```go
transport := http.DefaultTransport.(*http.Transport).Clone()
defer transport.CloseIdleConnections()
caller, err := httpclient.NewClient(httpclient.DefaultConfig(), transport)
if err != nil {
	return err
}
request, err := httpclient.NewRequest(httpclient.RequestConfig{
	URL: "https://example.com/search?language=zh",
	Query: url.Values{
		"q": {"共享客户端"},
	},
	Headers: http.Header{
		"Accept": {"application/json"},
	},
})
if err != nil {
	return err
}
response, err := caller.Do(ctx, request)
```

导入标准库`net/http`、`net/url`及`nasa/nabase/httpclient`，`ctx`为业务提供的`context.Context`。`Get(ctx, target)`走同一执行入口；其他标准方法通过`RequestConfig.Method`显式声明。请求冻结时复制Header、Query和Body，可供多个调用并发读取；构造期间不得并发修改输入。`Description()`返回独立副本，包含业务数据，应由调用方自行控制访问。

缺省`User-Agent`精确为`nasa-runtime-go`。Header名大小写不敏感，业务显式值优先；显式空值或nil值表示不发送，多个不同大小写的同名键作为歧义拒绝。不自动复制入站凭据、Cookie或其他请求头。Host和连接层字段由传输控制，不接受业务覆盖。

当调用 `context` 携带有效的 [W3C 追踪上下文](../../natelemetry/README.md) 时，普通远程请求和注册发现请求使用同一链路为本次出站调用派生新跨度，生成的 `traceparent` 替换业务声明并计入原请求头预算。上下文同时含记录器时，实际调用结束后用同一出站身份记录客户端跨度，纳入选址、真实响应正文和已知状态。没有有效上下文时沿用业务显式提供的头。可复用的原 Request 不随本次传播改变。

## JSON、表单与状态处理

`GetJSON[T](ctx, caller, target, options)`及`DoJSON[T](ctx, caller, request, options)`交付`JSONResponse[T]`：`Response`保留完整原始响应，`Decoded`只在唯一JSON值完整解码且总期限复验通过后为真，`Value`才可作为解码结果使用。JSON的`null`也是成功值，不能仅根据Value是否为零值判断成功。默认使用标准库JSON语义，不按Content-Type猜测、忽略正文或代替业务校验；未知字段按标准库规则处理。

`PostJSON[T](ctx, caller, config, payload, options)`在调用额度内编码POST并解码响应，自动设置`application/json`。编码使用标准库Encoder，正文包含结尾换行，换行也计入请求预算。`PostForm(ctx, caller, config, fields, options)`提交`url.Values`并返回原始响应，自动设置`application/x-www-form-urlencoded`；多值顺序保留、键排序，UTF-8和转义后的实际字节在编码前检查。两种POST的config.Method只能为空或POST、Body必须为空；已有Content-Type须与对应固定值完全相同，冲突不执行编码或发送。

`PostFormAdmitted` 在表单和最终请求准备完成后，使用 `ExternalAdmission` 复验显式外部目标的业务资格。资格回调只在当次传输移交时有效，并沿用 `DoAdmitted` 的单次提交和错误语义。

`CallOptions{}`保留默认仅2xx成功；`CallOptions.Status`非空时替代本次完整响应的默认状态裁决，接收本次context和状态码，返回nil表示接受，包括非2xx。回调拒绝保留原始响应但不解码；使用`DoWithOptions`也可只取得原始响应。选项按值交付，不存入共享客户端。回调的闭包状态及业务编码输入图不得被业务并发修改。

只用响应头确认请求的协议可调用 `DoHeaders`。它返回原状态和有界响应头，正文和尾部字段为空，传输仍负责实际关闭响应。响应头超限或正文关闭失败时保留已取得的状态，供调用方判断请求是否已被接收。

空或纯空白JSON正文返回`ErrEmptyResponse`，包括204；无效JSON、类型不匹配或多个顶层值返回`ErrDecode`，不发布部分Value。编码失败或编码后字节超限返回`ErrEncode`，不发送。编码、状态处理和解码均同步执行且包含在同一总期限与额度中，返回后复验取消；自定义MarshalJSON、UnmarshalJSON及状态回调的内部内存与终止能力由业务负责，context不强行中断它们。组件限制其保留和发送的编码字节，不保证标准编码器构造输出前的内部内存。已成功解码后若Body.Close失败，原始响应和Decoded事实保留，调用仍返回关闭错误。

## 注册发现与具名场景

`NewDiscoveryClient(config, transport, discovery)`借用宿主已有的`Discovery`。每次内部调用使用当前`Discover(ctx, service)`结果，从Healthy、Enabled且有限正Weight的实例中轮询；起点按客户端与服务随机分散。Weight当前用于资格判定，不按比例分配流量。实例使用独立Host、Port、HTTPS，Host只接受DNS主机或无zone的IP。

调用方式：

- 普通`https://host/path`默认直连，不查询发现后端。
- `lb://orders/path`或`RequestConfig{Service: "orders", Path: "/path"}`明确走发现。
- 明确配置`HTTPHostAsService: true`的场景将普通HTTP(S)主机解释为服务名，并保留请求中的协议。
- `RequestConfig.External: true`强制HTTP(S)直连，优先于该场景的主机规则。

服务名区分大小写；权威空集、无合格实例、畸形或重复端点、发现失败、服务目录满都直接拒绝，不尝试旧端点、DNS或另一个场景。发现实现须并发安全，返回后不再修改集合；注册、缓存新鲜度及连接资格由其原owner承担。单独的Discovery快照接口不提供读取与提交之间的原子资格保证。

发现来源同时实现`AdmissionDiscovery`时，内部调用在传输前自动执行`SubmitIfCurrent`，交付同一service及完整选定Instance。实现必须在与撤权共用的保护范围内复验资格，再同步调用submit一次；不支持保存回调或稍后调用。回调只把一次传输提交到本客户端有限责任域，不持发现锁等待网络；提交后撤权允许已提交调用继续结束，不代表物理网络已经发送或远端已经执行。普通直连和强制外部请求绕过此门禁。

未提交时的来源拒绝或空回调返回`ErrAdmission`，不进入传输；取消在提交处再次检查。重复回调不会重发，来源返回后的迟到回调失效。已提交后来源报错或重复提交，同时返回`ErrTransport`与`ErrAdmission`，不能视为未发送或安全重试。已提交工作即使来源panic、Goexit或忽略取消，仍保留到真实RoundTrip返回、两向Body关闭和日志退出；源异常不会遗失迟到响应Body。来源的注册、缓存与撤权策略须由其owner实现，此接口不创建Nacos或其他注册中心连接。

`DoExternalAdmitted` 为显式 `External` 请求使用独立的宿主提交门禁。请求准备完成后，回调可在短同步保护区里授权一次传输。释放保护区后，原调用继续等待实际网络和正文退出。拒绝、迟到提交及已提交后的错误按同一规则报告。

`DoExternalStream` 将显式外部请求的成功正文交给同步回调。回调可以在所需数据到齐时返回，调用等待正文实际关闭再释放容量。累计读取受 `MaxResponseBytes` 约束，非成功状态沿用 `Do` 的有界响应。成功响应保留状态和头部，读至 EOF 时也保留已接收的尾部。

`NewClientSet(map[string]*Client{"primary": caller}, "")`冻结最多256个场景。空默认名称只选择`primary`，也可通过第二个参数明确选择其他名称；未知名称直接返回`ErrUnknownClient`，不自动创建或回退。名称最长64个ASCII字符，首字符为字母或数字，其后可包含下划线和连字符。

## 预算与失败

`DefaultConfig()`为10秒总期限、64个实际在途调用、16MiB请求、2MiB响应、1024个服务和每次1024个实例。完整正预算必须显式提供；硬上限为24小时、4096并发、16MiB响应、65536服务和4096实例。服务轮询目录有界且不自动淘汰，长期动态服务集合应由宿主规划容量与客户端更替。

`RequestConfig.MaxResponseBytes` 可收紧冻结请求的响应上限，零值继承实际客户端。接收头部后先检查有效的声明长度，累计读取仍检查实际正文。普通响应、便利表单与 JSON 调用以及流式正文都遵守较小的请求和客户端限额。

目标最长8192字节，Header总计32KiB、128字段及256值；默认User-Agent也计入预算。查询集合最多128键、256值，原有query保留后再追加编码后的集合。正文有限且完整保留，不提供流式大文件接口。

`NewOwnedHTTPSClient` 的独占连接池只允许 HTTPS，请求和响应可分别配置至 64 MiB。用该客户端的 `NewRequest` 根据指定请求预算冻结正文，并使用合法的有界扩展 HTTP 方法。含扩展方法的意图只能交给专用 HTTPS 池。普通客户端和包级 `NewRequest` 使用原有方法集合和正文上限。

`Response`交付完整正文、状态、有限响应头和读取结束后的trailer。默认仅2xx成功；完整非2xx响应与`StatusError`同时返回。超限或未完整读取时不交付部分响应；完整响应的Close失败仍保留响应并返回`ErrBodyClose`。使用`errors.Is`区分输入、容量、发现、状态、传输、读取和关闭失败；原始原因只通过显式错误链访问，可能包含业务材料。

客户端只调用一次借用的`RoundTripper`，不跟随重定向，不提供正文重放工厂。底层传输可能自行进行协议重试；`ErrTransport`表示结局不明，不能据此自动重放业务。不会隐式使用或修改`http.DefaultClient`、`http.DefaultTransport`及全局TLS信任。

调用额度直到编码、发现回调、RoundTrip、正文Read、状态和解码回调、两个方向的Body.Close及最终日志真实退出才归还。总期限在这些边界复验；忽略context或不关闭请求Body的实现会继续占用额度，组件不新建goroutine来伪装退出。

## 停机与连接池所有权

`StopAdmission()`先永久拒绝新调用，首次返回true；它不等待日志、请求或资源关闭，也不取消已受理的业务。唯一后台过程继续承担排干与关闭，`Close(ctx)`先停止再观察它，等待超时只结束本次等待；稍后可再次Close，已经完成的结果优先于等待context取消。nil等待context拒绝且不改变准入。`Snapshot()`分别呈现AdmissionStopped、Active、Closed和OwnedTransport；同一ClientSet中的句柄共享原生命周期。

`Close`在全部受理调用及其defer和最终日志实际退出后完成，并等待停止、关闭和等待恢复日志。停止后的新拒绝诊断不属于原已受理调用。借用的RoundTripper和Discovery不被修改或关闭，宿主在客户端排干后处置它们。关闭后不能重新开放，替换配置需装配新客户端。

`NewOwnedClient(config, DefaultTransportConfig())`创建独立标准连接池；`NewOwnedDiscoveryClient`增加借用发现来源。默认2秒连接及TLS握手、90秒空闲、100总空闲连接、每主机10空闲及64总连接；正预算和各项关系在创建前验证。自有池使用系统TLS信任、启用HTTP/2、限制响应头为32KiB，不读取环境代理、不自动压缩或解压正文。需要自定义代理、CA或传输策略时使用借用入口。Close仅在真实排干后调用自有池的CloseIdleConnections，不停止远端服务。

## 应用生命周期接线

应用可通过[napp](../../napp/README.md)原有Component显式装配，HTTP基础包不依赖应用容器。以下代码放在宿主装配函数内，导入`context`、`nasa/napp`及`nasa/nabase/httpclient`：

```go
var caller *httpclient.Client
httpComponent := napp.Component{
	Name: "http",
	Prepare: func(ctx context.Context, scope *napp.Scope) error {
		var err error
		caller, err = httpclient.NewOwnedClient(
			httpclient.DefaultConfig(),
			httpclient.DefaultTransportConfig(),
		)
		if err != nil {
			return err
		}
		return napp.Provide(scope, "primary", caller)
	},
	StopAdmission: func() {
		if caller != nil {
			caller.StopAdmission()
		}
	},
	Drain: func(ctx context.Context) error {
		if caller == nil {
			return nil
		}
		return caller.Close(ctx)
	},
}
```

消费者在自己的Component.Dependencies声明`http`，准备阶段通过`napp.Lookup[*httpclient.Client](scope, "http", "primary")`取得精确类型Handle；只在`Handle.Use`同步作用域内调用，不保存或异步泄漏原值，也不自行关闭它。宿主不再单独关闭示例中的自有池，部分准备失败仍沿同一组件收尾。

资源借用不授予新业务准入。宿主必须先通过原Application或任务的门禁登记有限工作；Application.Admit的回调只进行短暂受理，不能直接执行HTTP、编码或日志I/O。关闭先停止业务生产者与HTTP准入，再等待生产者、真实请求、回调和日志，最终释放依赖。Drain等待超时继续保留资源，不能以一个取消的等待context宣告停机完成。

需要发现时在Prepare借用已声明的发现owner资源，使用NewOwnedDiscoveryClient并把该owner列为直接依赖；HTTP组件始终不关闭共享发现。具名场景可在同一owner中明确装配ClientSet，各客户端均须纳入其停止与真实排干。HTTP不会自动寻找容器中同类型的资源或从名称猜测发现环境。

`BorrowWithAdmission` 从原客户端派生共享连接池的业务句柄，每次调用先在真实调用额度内复验宿主准入。普通、发现、类型化 JSON 和流式调用共用该准入，`ClientSet` 选择后也保留它。业务借用拒绝关闭或替换准入；真正的连接池停止和排干由原客户端承担。

需要在同一次准入中暂借宿主记录器时，使用 `BorrowWithRecorderAdmission`。请求沿业务上下文已有的父链路派生客户端跨度，归还动作在网络、正文、回调和跨度完成后执行。零值记录器沿用调用上下文的记录器。

`NewOwnedObservedClient` 为共享发现连接构造独立标准连接池。每次向发现实例发送前复验原观察候选。应用先等待 HTTP 调用真实退出，再关闭自己拥有的发现连接。

`NewOwnedHTTPSClient` 固定专属 HTTPS 池，拒绝明文和服务名目标，可使用系统根或一份明确的私有信任集合及可选客户端身份。

自定义拦截逻辑通过宿主并发安全RoundTripper装配，遵守请求正文关闭和单次调用合同。跨目标传播Header须按业务显式白名单构造RequestConfig，先决定目标的信任域，再决定可传字段；不把所有入站头或凭据直接交给任意URL。拦截器及发现实现不得修改已交付请求材料或绕过调用方context启动未跟踪的业务。

服务端下载、缓存、可信代理IP及浏览器声明位于[naweb](../../naweb/README.md)，不与出站客户端共享请求状态。

事件通过`nalog.For("nabase.httpclient")`输出，固定有限失败域保留抑制数和恢复事件。日志仅包含进程内client_id、固定原因、已知状态等，不默认展开URL、query、请求/响应头、正文或原始错误。
