# nametrics-http

宿主显式挂载的Prometheus HTTP处理器。先取得完整有界快照和文本，再发布成功响应；
已受理请求的并发额度覆盖真实读者、编码、ResponseWriter写入、defer和终态日志，
取消或超时不会把仍在执行的工作当作已经退出。可选Bearer验证在申请采集额度前生效，
凭据材料不进入默认格式化、日志或响应。
StopAdmission 撤销新请求的采集资格，Wait 和 Drain 观察停止前请求与生命周期日志的实际排干。

处理器借用[nametrics-core](../nametrics-core/README.md)的固定Reader。
它不监听端口、安装全局路由、关闭读者或接管HTTP服务器生命周期。

## 构造与挂载

DefaultConfig要求显式设置Reader，默认MaxConcurrent=1、ReadTimeout=5秒，
并使用默认目录组、1MiB标签值和1MiB文本预算。
MaxConcurrent必须为1至64，ReadTimeout为1毫秒至1分钟；
标签及文本分别允许1字节至16MiB，目录和固定域预算按GroupLimits完整审计。
Reader的全部族须有固定Domain，可直接使用Recorder、MapperMetricsBridge或Collector。

```go
config := nametrics_http.DefaultConfig()
config.Reader = reader
handler, err := nametrics_http.NewHandler(config)
if err != nil {
    return err
}
mux.Handle("/metrics", handler)
```

NewHandler同步读取并冻结元数据，完整审计后才交付句柄，不在构造时调用数据Snapshot。
构造参数后续重赋不改变实例；借用读者的实际状态和关闭仍由宿主管理。
元数据错误原样返回，异常保留原栈，不展开读者错误正文到日志。
宿主管理路由、TLS、监听地址及业务访问策略，也可为抓取入口配置下述固定Bearer验证。

## 可选Bearer验证

NewAccessToken(value)接收启动期注入的1至4096字节ASCII可见非空白凭据，不裁剪或规范化。
AccessToken只保存SHA256校验值与长度，不提供原文回读；
String、GoString和LogValue均输出固定类型摘要，不展开校验值或长度。
原始输入及凭据来源由宿主管理，本接口不提供材料轮换或销毁承诺。

材料已经是可清理字节副本时，可以使用NewAccessTokenBytes，避免额外生成凭据字符串：

```go
access, err := nametrics_http.NewAccessTokenBytes(material)
clear(material)
if err != nil {
    return err
}
```

material在此示例中是调用方拥有的独立副本。构造期间须保持稳定，函数只同步验证和计算摘要，
不修改、复制保留或接管输入切片；成功后改写或清空原切片不改变固定资格。
字节入口与字符串入口采用相同的ASCII、长度和不裁剪规则，不自动解码或把非法材料降为匿名。
已经使用应用同代材料集合时，可由 napp.ConfigSnapshot.MetricsAccessToken 消费显式secret://引用，
在字节副本清除后交付固定验证器，不增加来源读取权限。

```go
access, err := nametrics_http.NewAccessToken(tokenValue)
if err != nil {
    return err
}
config.AccessToken = access
handler, err := nametrics_http.NewHandler(config)
```

AccessToken为nil时保留宿主外部访问策略；非nil零值拒绝构造，不能降为匿名。
处理器在调用借用读者元数据前固定原校验材料，
公开凭据句柄清空、重新赋值或配置改动不会取消已有处理器的验证要求。
变更凭据时由宿主构造并切换新处理器。

处理器开放时，在GET/HEAD方法门禁之后、申请采集额度之前核验Authorization。
只接受一个大小写无关的头键且仅一个值；重复键、重复值、错误前缀或超长正文均拒绝。
前缀严格为Bearer加一个空格，正文不做trim；长度与固定32字节摘要均匹配才通过，
摘要比较使用恒定时间函数。这里不声明整个HTTP处理的耗时恒定。
不符返回401、WWW-Authenticate: Bearer及固定unauthorized正文，HEAD不写正文。
未授权请求不调用Reader或占用采集额度；已有采集满载时仍先返回凭据裁决。
拒绝日志使用固定authorization类别和限频门禁，不包含Authorization或token原文。

## 协议与真实责任

GET返回完整文本，HEAD执行相同采集与编码但只交付响应头，两者Content-Length均为完整正文长度。
成功为200，Content-Type使用text/plain; version=0.0.4; charset=utf-8，
Cache-Control为no-store。其它方法返回405和Allow: GET, HEAD，不调用读者。
未授权返回401；忙、采集或编码失败返回503及固定正文metrics unavailable，
错误响应不包含原错误、请求路径、凭据或SQL。HEAD错误同样不写正文。

请求受理前检查外层并发额度，已受理额度持续到全部本地响应工作和日志真实结束。
读者通过派生context接收读取和编码期限；不创建额外后台读取或超时后提前返回的工作。
ReadTimeout不强制打断忽略预算的读者，也不为ResponseWriter安装写期限。
宿主使用HTTP服务器的连接和写入预算约束网络等待；取消后仍阻塞的正文或defer继续占用实际额度。
方法、凭据拒绝及忙时503短响应由宿主服务器约束网络写入，不计入已受理采集额度。

完整正文取得后才发布200；部分写入、短写或写错误发生后不追加第二个错误响应。
完整本地Write返回不代表客户端已收到字节，宿主服务器后续缓冲刷新也不属于处理器额度。
panic与Goexit保留原栈，真实defer和异常终态日志完成后才解除已取得的额度。
编码和数据读取只使用原固定目录及标签域，不能由请求建立新指标。

## 停止与排干

StopAdmission 不可逆关闭本实例的新请求采集入口，仅操作短内存门禁并登记唯一停止观察任务，
不等待来源、响应或同步日志。停止之后进入的所有方法都返回503，HEAD不写正文，不再调用读者。
它不取消停止之前已进入的请求；这些请求继续沿原认证、容量和预算规则处理。
重复停止不会建立新任务，也不会把原请求期限延长。

Wait(ctx) 观察停止前已进入的全部请求，不仅是取得采集额度的请求。
此前的401、405、忙拒绝等响应也保留责任，直到其真实写入、defer和终态日志结束。
Wait 还等待唯一停止观察任务及其日志真实返回；context只约束本次观察，超时后可再次Wait。
已真实排干时，完成事实优先于调用者已经取消的context。未停止返回ErrNotStopped，
nil观察预算或零值处理器返回ErrInvalid。Drain(ctx)先停止再Wait，固定同一原实例状态。

```go
// 将这两个动作分别接入宿主消费者组件的停止和排干阶段。
handler.StopAdmission()
if err := handler.Wait(ctx); err != nil {
    return err
}
```

停止与实际请求结束各记录一次INFO。观察期限超时独立计数，实际排干阶段汇总一次WARN，
等待调用不执行日志I/O。停止日志异常不跳过请求排干，其正文和defer也必须实际结束；
日志panic或Goexit隔离为ErrLifecycleObservation，Wait保留此错误，Drained仍报告实际责任是否全部退出。
最多一个停止观察任务和一个同步日志执行责任同时存在，不启动数据读取后台循环。

PendingRequests记录停止前进入并尚未退出的处理责任，InFlight仍只记录采集额度，二者含义不同。
停止后新请求的503写入不加入已经封口的排干集合，由宿主路由、监听器和连接关闭负责；
Wait不承诺未来无人再调用ServeHTTP，也不替代HTTP服务器自己的停机。
宿主先撤销路由或监听准入、停止并排干处理器，再关闭来源依赖；本包始终不关闭借用读者。

## 观测

所有日志借用nalog.For("nametrics-http")，不初始化或关闭全局日志。
准备完成、停止、实际排干与恢复INFO，容量、方法、凭据、停止拒绝及超时WARN，采集、编码、写入和异常ERROR，
正常客户端取消DEBUG，成功本地写入DEBUG。
固定故障来源限频，恢复携带抑制数；日志不带原错误、URI、SQL、标签或凭据。
原context有非unnamed任务标识时保留任务关联，没有标识时不添加空任务列。

Handler.Snapshot交付ID、Authentication、MaxConcurrent、实际InFlight、StopRequested、PendingRequests、Drained，
以及饱和累计的阶段计数：
Accepted、Rejected、Unauthorized、ResponsesWritten、BytesWritten、CollectionsFailed、EncodingsFailed、
WritesFailed、Canceled、Abnormal、StoppedRejections和ObserverTimeouts。
StoppedRejections也计入Rejected；ObserverTimeouts只记录等待阶段的标准期限错误。
ID只标识进程内实例，阶段计数可以重叠，不承诺整体同一时刻。
ResponsesWritten记录完整本地200处理，BytesWritten只累计完整GET正文，HEAD不增加正文字节。
一个来源失败后又发生错误响应写失败，会分别增加对应阶段事实。
零值处理器返回503，零值统计查询返回ErrInvalid。

固定部署身份可先通过 nametrics-core.IdentityReader 投影后作为 Reader 注入。身份冲突和新增标签字节在采集前及快照阶段分别审计。

## Prometheus Remote Write

`NewRemoteWriter` 借用宿主的 HTTP 客户端并固定绝对接收地址。`Send` 将完整冻结快照与调用方指定的 Unix 毫秒时刻编码成一个 Snappy 压缩批次，携带 Remote Write 1.0 协议头发送一次 POST。默认 `User-Agent` 为 `nasa-runtime-go`，可在构造时显式覆盖。可选 `Token` 回调为每次请求交付独立 Bearer 字节，写入器使用后清理这份字节。凭据获取失败会阻止请求。

`RemoteWriteReceipt.Accepted` 记录接收端 2xx 确认，即使随后关闭响应失败也会保留。429、5xx 和未取得应答的传输失败可由宿主按预算重试。其它状态返回明确拒绝。写入器使用固定目标，请求正文没有自动重放入口。

`RemoteWriter.Start` 借用一个 Reader，以固定周期采集并由单一发送者按顺序投递。首批立即采集。等待队列满时只丢弃最旧的等待批次。允许的重试共享一个周期预算，沿用同一批字节和时间戳。`DefaultRemoteWriteSchedule` 默认每 10 秒采集，最多保留 8 个等待批次，单批尝试一次，停机时最多继续发送 3 秒。

宿主取消运行上下文或调用 `StopAdmission` 后，出口立即撤销新采样，并在独立预算内投递已有批次。`Wait` 只在采集和发送的实际工作均已退出时成功。宿主可以通过 `Snapshot` 观察队列深度、确认、失败、丢弃与排干，并在 `Wait` 成功后关闭借用来源和 HTTP 客户端。

来源由应用组件拥有时，可以先通过 [napp.BindMetricsReader](../napp/README.md) 绑定原资源句柄再注入。
来源借用覆盖真实读取、defer、合并及资源日志；Handler 的外层额度继续覆盖编码、传输与HTTP终态日志。
宿主必须先停止并排干HTTP消费者，再关闭其来源依赖，不能用来源Snapshot已经返回替代整个请求结束。
处理器本身作为应用资源登记时，可通过 napp.BindMetricsHTTP 固定原http.Handler句柄后再挂载；
外层资源借用还包含真实响应及资源终态日志，使组件关闭等待这段责任归还。
需要显式组件装配时，可使用 napp.NewMetricsHTTPComponent 绑定Reader资源、固定身份和HTTP配置，
由应用准备、停止和排干；Web宿主仍负责监听器与路由。
抓取声明可由 napp.ConfigSnapshot.MetricsScrape 冻结为计划，用HTTPConfig准备同代认证和请求预算，
再交给本包构造；Endpoint中的监听归属与字面路径仍由宿主装配。
