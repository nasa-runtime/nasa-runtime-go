# nadisc-consul

`nasa/nadisc-consul` 将固定 Consul 数据中心的健康发现接入 [`nadisc.Connection`](../nadisc/README.md)。应用显式配置 API 端点、数据中心和允许读取的服务别名。`New` 借用 `nabase/httpclient.Client` 的连接、信任和请求容量。启用 ACL 的部署使用 `Token` 提供具名凭据。只有明确关闭 ACL 时才使用 `AllowAnonymous`。

查询使用 Consul 一致读，并要求完整的 `X-Consul-Index`。401、403 及明确的 ACL 过滤会撤销原发现权威。截断、作用域或记录冲突交付不完整错误。一个完整成功的空结果可以撤回原候选。

可用实例必须有节点和该服务的 passing 检查，warning、critical 或无服务检查的成员保留在观察结果中。地址优先使用服务地址，缺省使用节点地址。权重、原生及编码后的可见元数据、节点身份和实例身份一起交给观察方。

读取默认期限是 3 秒，最多接收 4096 个健康记录及 4 MiB 正文。应用与 HTTP 客户端可配置更紧的实际预算。

`NewAgent` 为服务注册验证一个独立 agent 的节点 ID 和数据中心。`NewRegistration` 生成稳定且归该注册独占的 Service ID，`Register` 创建初始 critical 的 TTL 检查。`Registered` 回查原身份，可以用于写入结果不确定后的确认。`Deregister` 在原 agent 和实例归属、实际端点均符合声明时注销，已经缺席视为完成。每次操作在同一预算内串行验证和执行。

把 Service ID 的写入权限交给同一所有者。身份检查和写入通过两个 Consul 请求完成，运维操作应避免并发改写同一记录。
