# nadisc-kubernetes

`nasa/nadisc-kubernetes` 将显式 Kubernetes 集群的 Service 和 EndpointSlice 接入 [共享发现](../nadisc/README.md)。每个逻辑别名明确指定 namespace、Service、命名 TCP 端口及地址族。组件只读取已声明的 Service 和带对应标签的 EndpointSlice。

应用提供固定 HTTPS API 客户端并配置 API server 的 TLS 信任。凭据使用 `Token` 回调提供 Bearer token，或者通过 HTTP 传输配置客户端证书并设置 `ClientCertificate`。认证选择固定在同一个 API origin。集群权限需要允许目标 namespace 内读取指定 Service、列出该服务对应的 EndpointSlice。

在支持非阻塞文件读取的 Unix 系统上，`NewFromKubeconfig` 使用显式文件路径和 context 准备独立的短查询与 watch 连接池。所选 cluster 必须声明专属 CA。所选 user 声明一个凭据来源，可使用 `token`、可轮换的 `tokenFile`，或客户端证书和私钥。相对文件从 kubeconfig 所在目录解析。作用域固定，代理、TLS 绕过和外部认证命令会被拒绝。停止共享观察后使用 `Provider.Close` 等待两个自有客户端退出。

`NewInCluster` 使用 Pod 注入的 `KUBERNETES_SERVICE_HOST` 和 `KUBERNETES_SERVICE_PORT_HTTPS`，未提供端口时使用 443。默认从 `/var/run/secrets/kubernetes.io/serviceaccount` 读取 `ca.crt` 与 `token`。宿主可以明确提供其它投影目录。CA 与 API 地址在创建时固定，每次请求重新读取同一路径的令牌。

一次观察先读取 Service，收齐相同列表 resourceVersion 的 EndpointSlice 页，再复验 Service 的 UID 与 resourceVersion。只有当前 Service 所属控制器切片的工作负载端口参加发现。健康要求明确 ready，拒绝正在终止或未提供服务的端点；启用 `publishNotReadyAddresses` 后还需要明确 serving。实例身份包含集群、Service UID、可见的 targetRef UID 和实际 TCP 端点，避免同址的对象代次替换继承旧资格。

完整空集立即撤回候选。Service 身份或命名端口失效以及权限失效同样撤回旧候选。分页未完成或同一对象在读取期间变化时保留临时失败，由原观察的期限裁决。支持由带 selector 的 Service 管理的 IPv4 和 IPv6 工作负载。默认以 3 秒完成一个完整读取，最多接收 4 MiB 分页正文和 4096 个实例地址。

使用 `nadisc.Connection` 时，完整快照的两个 resourceVersion 用来同时等待 Service 与 EndpointSlice 变化。对象通知触发完整重读，书签保留为等待进度，HTTP 410 或断流触发重新同步。每轮占用两个长等待额度，额度不足时周期读取仍会推进。使用 watch 的权限需要允许两种资源在当前 namespace 被 watch。可通过 `WatchClient` 提供独立的长流客户端，超时与容量应覆盖 `ChangeWaitTimeout` 和计划中的流数。
