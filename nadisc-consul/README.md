# nadisc-consul

`nasa/nadisc-consul` 将固定 Consul 数据中心的健康发现接入 [`nadisc.Connection`](../nadisc/README.md)。应用显式配置 API 端点、数据中心和允许读取的服务别名。`New` 借用 `nabase/httpclient.Client` 的连接、信任和请求容量。启用 ACL 的部署使用 `Token` 提供具名凭据。只有明确关闭 ACL 时才使用 `AllowAnonymous`。

查询使用 Consul 一致读，并要求完整的 `X-Consul-Index`。401、403 及明确的 ACL 过滤会撤销原发现权威。截断、作用域或记录冲突交付不完整错误。一个完整成功的空结果可以撤回原候选。

可用实例必须有节点和该服务的 passing 检查，warning、critical 或无服务检查的成员保留在观察结果中。地址优先使用服务地址，缺省使用节点地址。权重、原生及编码后的可见元数据、节点身份和实例身份一起交给观察方。

读取默认期限是 3 秒，最多接收 4096 个健康记录及 4 MiB 正文。应用与 HTTP 客户端可配置更紧的实际预算。

`ObserveIndexed` 同时返回完整一致读及该响应的索引。`WaitForChange` 使用同一别名等待索引通知，`IndexReset` 要求进行新的完整读取。`nadisc.Connection` 使用完整快照的索引自动等待变化，阻塞应答只安排回读。服务端默认等待 10 秒，客户端预算由 `ChangeWaitTimeout` 给出。需要独立等待连接和容量时，可提供 `WatchClient` 并将其超时设置到足以覆盖此预算。

`NewAgent` 为服务注册验证一个独立 agent 的节点 ID 和数据中心。`NewRegistration` 生成稳定且归该注册独占的 Service ID，`Register` 创建初始 critical 的检查。`Registered` 回查原身份，可以用于写入结果不确定后的确认。`Deregister` 在原 agent 和实例归属、实际端点均符合声明时注销，已经缺席视为完成。每次操作在同一预算内串行验证和执行。

默认使用三十秒 TTL。应用在有效期内用 `ReportTTL` 刷新本地资格，失去资格时报告 critical。也可以通过 `HTTPHealthCheck` 把探测交给 agent，指定它可达的独立健康 URL、间隔和超时。探测关闭重定向，保留 TLS 证书验证，默认使用 `nasa-runtime-go` 作为 User-Agent。调用者可显式覆盖该请求头。`CheckStatus` 回查原 agent 上自有检查的归属、模式和可读取的 HTTP 时限。

`Inspect` 以原 agent 的自有检查为前提，从显式连接的一致目录确认同一节点、Service ID、发布端点与检查模式。它区分原服务缺席、运行但不健康、维护关闭及完整健康。agent 上的 warning 或 critical 可立即撤回健康证据。目录读取错误或冲突保留错误，不交付健康状态。

把 Service ID 的写入权限交给同一所有者。身份检查和写入通过两个 Consul 请求完成，运维操作应避免并发改写同一记录。

应用可在注册声明中指定 `AdmitWrite`，在凭据和请求准备完成后同步授权服务注册与 TTL passing。宿主在资格保护区内交接一次传输任务，网络应答在保护区外等待。宿主停止授权后，critical 和注销仍可撤回原实例。
