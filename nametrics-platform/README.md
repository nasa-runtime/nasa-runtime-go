# nametrics-platform

独立观测控制面的平台资源计划。使用应用已冻结的服务、部署环境和集群推导稳定归属，滚动替换实例时继续使用同一平台资源。

`NewScope` 接收部署身份。`OwnerID` 为同一部署的 job、PodMonitor 及其它平台类别生成稳定 UID。`NewDiscoveryPlan` 将出口传输与发现方式一一对应。自动发现优先选择纯推送、Kubernetes Pod 或逐容器 DNS，显式发现按配置固定。

- Docker DNS 配置使用服务名的 A 记录与固定端口，Prometheus 独立抓取每个地址。Bearer 通过 Prometheus 可读的凭据文件引用配置。
- Kubernetes `PodMonitor` 按授权命名空间及应用名称选择 Pod，使用各 Pod 的 `metrics` 端口。Bearer 引用同一命名空间 Secret 的 `token` 键。
- 既有平台发现或纯推送计划交付空抓取任务集合。

生成的抓取计划会保留应用自报的指标标签，并丢弃越出已授权环境、集群或服务的样本以及缺少实例 ID 的样本。配置生成只使用传入的已冻结资源描述及引用。

`NewRulePlan` 根据主发现方式生成 Prometheus 告警规则。业务比率和延迟只聚合身份唯一且抓取有效的实例。推送场景使用平台提供的期望实例库存和该实例的最新心跳，识别完全缺席和陈旧心跳。告警同时覆盖重复部署身份、连接池、Mapper、流消费和通知。通过 `PrometheusRules` 取得独立的规则文档，供平台校验及加载。

`NewDashboardPlan` 为 Mapper、连接池和事务槽、通知及接口生成 Grafana 看板。环境和集群初始选中原部署，面板支持按业务指标维度和实例下钻。全部看板引用同一受管或既有 Prometheus 数据源 UID，通过 `Dashboards` 取得独立 JSON。原查询缺失样本时显示无数据。

Linux 和 macOS 上的控制面副本可用 `OpenFileAuthority` 竞争同一个真实锁文件。每次写入前复验原文件身份，关停时等待实际动作完成后归还锁。开启逐容器发现时，`NewPrometheusPublisher` 只向原部署归属的配置文件原子发布，之后复验所有权并调用固定的 Prometheus reload 端点。`PrometheusPublication` 分别报告已发布文件和接收端确认，便于在 reload 失败时由原 owner 重试。

`NewGrafanaReconciler` 独立接受固定 Grafana 端点、组织、凭据来源和同部署资源计划。`Reconcile` 按数据源、目录、看板和告警组顺序调和。已有数据源只按 UID 验证；受管资源以明确 owner 更新，看板使用刚回读的原版本提交。规则组保存每条规则的归属和固定数据源，实际查询缺席时保持 NoData。凭据按请求取得，用后的源缓冲会清理。

`NewKubernetesAuthority` 接受固定 API、授权命名空间及受信 TLS 客户端。`Acquire` 从真实 Lease 回执取得本实例权威，使用 `resourceVersion` 执行竞争和续约。每次平台写入都会重新查看同一 Lease、holder、owner 和剩余期限，并把操作限制在该期限内。`ReconcilePodMonitor` 仅在该命名空间创建或以原版本更新同 owner 的监控对象。失权停止提交，同一 Lease 在控制器结束后自行到期。

`NewController` 将发现计划和 Grafana 调和器绑定到同一个实际 owner。逐容器发现先发布并确认 Prometheus reload，逐 Pod 发现先确认 `PodMonitor`，既有发现和纯推送沿用外部采集。每轮在采集确认后再处理 Grafana。`Run` 启动即调和，之后按周期串行执行。`Required` 模式遇到首次失败即返回，其他模式记录故障并继续下一轮。取消后等待当轮退出，权威和客户端由调用方关闭，业务 readiness 由应用独立管理。
