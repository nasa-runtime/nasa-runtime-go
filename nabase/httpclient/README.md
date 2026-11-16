# HTTP客户端

`nasa/nabase/httpclient` 提供共享HTTP传输、具名场景和服务发现调用。普通远程URL与内部服务使用同一套User-Agent、总期限、容量和响应预算。没有全局客户端缓存或隐式发现运行时。

## 普通远程请求

宿主创建并关闭Transport，客户端只借用它。业务为每次调用提供context：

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

导入标准库`context`、`net/http`、`net/url`及`nasa/nabase/httpclient`。`Get(ctx, target)`走同一执行入口；其他标准方法通过`RequestConfig.Method`显式声明。请求冻结时复制Header、Query和Body，可供多个调用并发读取；构造期间不得并发修改输入。`Description()`返回独立副本，包含业务数据，应由调用方自行控制访问。

缺省`User-Agent`精确为`nasa-runtime-go`。Header名大小写不敏感，业务显式值优先；显式空值或nil值表示不发送，多个不同大小写的同名键作为歧义拒绝。不自动复制入站凭据、Cookie或其他请求头。Host和连接层字段由传输控制，不接受业务覆盖。

## 注册发现与具名场景

`NewDiscoveryClient(config, transport, discovery)`借用宿主已有的`Discovery`。每次内部调用使用当前`Discover(ctx, service)`结果，从Healthy、Enabled且有限正Weight的实例中轮询；起点按客户端与服务随机分散。Weight当前用于资格判定，不按比例分配流量。实例使用独立Host、Port、HTTPS，Host只接受DNS主机或无zone的IP。

调用方式：

- 普通`https://host/path`默认直连，不查询发现后端。
- `lb://orders/path`或`RequestConfig{Service: "orders", Path: "/path"}`明确走发现。
- 明确配置`HTTPHostAsService: true`的场景将普通HTTP(S)主机解释为服务名，并保留请求中的协议。
- `RequestConfig.External: true`强制HTTP(S)直连，优先于该场景的主机规则。

服务名区分大小写；权威空集、无合格实例、畸形或重复端点、发现失败、服务目录满都直接拒绝，不尝试旧端点、DNS或另一个场景。发现实现须并发安全，返回后不再修改集合；注册、缓存新鲜度及连接资格由其原owner承担。当前快照接口不提供发现资格与发送提交之间的原子门禁。

`NewClientSet(map[string]*Client{"primary": caller}, "")`冻结最多256个场景。空默认名称只选择`primary`，也可通过第二个参数明确选择其他名称；未知名称直接返回`ErrUnknownClient`，不自动创建或回退。名称最长64个ASCII字符，首字符为字母或数字，其后可包含下划线和连字符。

## 预算与失败

`DefaultConfig()`为10秒总期限、64个实际在途调用、16MiB请求、2MiB响应、1024个服务和每次1024个实例。完整正预算必须显式提供；硬上限为24小时、4096并发、16MiB响应、65536服务和4096实例。服务轮询目录有界且不自动淘汰，长期动态服务集合应由宿主规划容量与客户端更替。

目标最长8192字节，Header总计32KiB、128字段及256值；默认User-Agent也计入预算。查询集合最多128键、256值，原有query保留后再追加编码后的集合。正文有限且完整保留，不提供流式大文件接口。

`Response`交付完整正文、状态、有限响应头和读取结束后的trailer。默认仅2xx成功；完整非2xx响应与`StatusError`同时返回。超限或未完整读取时不交付部分响应；完整响应的Close失败仍保留响应并返回`ErrBodyClose`。使用`errors.Is`区分输入、容量、发现、状态、传输、读取和关闭失败；原始原因只通过显式错误链访问，可能包含业务材料。

客户端只调用一次借用的`RoundTripper`，不跟随重定向，不提供正文重放工厂。底层传输可能自行进行协议重试；`ErrTransport`表示结局不明，不能据此自动重放业务。不会隐式使用或修改`http.DefaultClient`、`http.DefaultTransport`及全局TLS信任。

调用额度直到发现回调、RoundTrip、正文Read、两个方向的Body.Close及最终日志真实退出才归还。总期限在这些边界复验；忽略context或不关闭请求Body的实现会继续占用额度，组件不新建goroutine来伪装退出。当前借用客户端没有停机或资源关闭入口，宿主须等待自身调用退出后关闭资源。

事件通过`nalog.For("nabase.httpclient")`输出，固定有限失败域保留抑制数和恢复事件。日志仅包含进程内client_id、固定原因、已知状态等，不默认展开URL、query、请求/响应头、正文或原始错误。
