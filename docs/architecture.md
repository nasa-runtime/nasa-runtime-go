# 架构说明

[中文](architecture.md) | [English](architecture.en.md)

## 核心价值与分层

Go 组件把资源装配、业务受理、真实执行与关闭责任分开：启动错误在开放前返回，等待超时不提前归还仍被工作占用的资源。组件可以独立使用，也可以通过显式 Component 组合进 napp。

| 层 | 组件与职责 |
| --- | --- |
| 应用 | napp 冻结依赖图、共享 Gate、命名资源、配置来源合同、候选准备与安装发布、文件来源自动驱动、有效材料跟踪和反向关闭 |
| 执行 | nabudget 限定时间/容量，napart.Runner 串行分区，nasched 决定触发 |
| 持久边界 | natx 管理本地 SQL 事务，nadis/partition 管理 Redis 消费确认，nadis/job 管理持久任务和执行租约 |
| 接入与性能 | naweb、naws、cacheable、hystrix；能力需分别显式装配 |
| 基础工具 | nabase、nanum、nalog、ncrypto、naimg、naobject |
| 跨服务流程 | nasaga-runtime 是已有协调服务的 HTTP client，不是 Go 协调器或参与方 |

## 生命周期与接流

```text
冻结计划 → Prepare 全部依赖 → Start 全部组件 → 打开共享 Gate
停机/关键失败 → 关闭 Gate → StopAdmission → Drain → 撤销资源借用 → Close
                                  逆依赖顺序，真实责任未结束则保留依赖
```

Prepare 获取和探测资源，Start 可启动等待准入的循环。一个组件完成 Start 不代表全应用已经就绪。组件必须主动接入 Gate；普通 goroutine、HTTP listener 和第三方客户端不会被自动纳管。

资源 Provide/Lookup 固定类型、直接依赖与应用代际，Handle.Use 在同步回调期间保留借用。业务只取得小接口，Close 由唯一 owner 持有。回调泄漏原始连接或自行派生任务会越出该合同。

## 受理、执行与确认

Runner 的成功受理、业务正文返回、远端提交和调用者收到响应是不同事实。请求取消只能缩短等待或向正文传递取消，不证明副作用未发生。容量覆盖排队与实际执行；远端协议若需要结果查证，继续保留原业务身份。

本地 Runner 的顺序域是固定分区，多个 key 可能同分区；Redis 消费还有持有任期、分桶与 ACK 边界，不能套用相同顺序口径。定时任务只产生受理尝试，不构成持久调度。

## RedisJob 运行架构

普通任务经调度分片和 Worker Stream 进入执行节点。Fanout 创建从兼容执行器快照建立分片和定向 inbox。节点先确认持久接收，再通过本地容量、当前分派和 Redis 租约取得执行业务的资格。普通与 Fanout 角色可共用同一节点的登记、心跳和总容量。持久回执、Ready、根等待和租约索引由有界扫描接续，通知只提供定位。

原提示到期时保留已确认接收，独立来源故障交由监督。可能已发出的写入若无完整结果，原待核对账继续保留。宿主负责定义、Fanout 创建和外部客户端，Handler 对下游副作用使用业务幂等及下游认可的 fencing。 [接入、结果与排干](../nadis/job/README.md#运行架构与适用边界)

## 出站HTTP与服务发现

[nabase/httpclient](../nabase/httpclient/README.md)显式复用具名HTTP传输，普通URL和服务发现调用共享总期限、有限正文和真实并发责任。缺省User-Agent为nasa-runtime-go，业务显式值优先；不隐式跟随重定向或在组件层重试。内部服务只使用选定发现来源，空集或失败不回退DNS；AdmissionDiscovery可在原撤权边界一次提交有限传输工作，提交后撤权不能抹去已受理责任。Client.Close先停止准入，再等编码、网络、解码、正文关闭和日志真实退出，只清理自有池。通过napp原Component显式接入；[naweb](../naweb/README.md)负责独立的下载、缓存和可信代理元数据边界。

## 事务、缓存与 Saga

natx 只管理一笔数据库本地事务。嵌套 REQUIRED 共用物理事务；跨来源拒绝，嵌套失败撤销提交资格。COMMIT 错误保留 Unknown，不能重放整个闭包。AfterCommit 在确认提交且连接归还后执行，通知失败不改变业务提交；通知驻内存，不是 Outbox。

缓存回源可以降级，失效不阻止旧 loader 回填。不得把未提交数据提前发布到共享缓存。GroupedCache 的原子 field TTL 约束单次回填保留，不提供强一致读取。

Saga client 冻结 Start 身份与原始 Payload，保留累计 Unknown，只有匹配的权威收据可以确认创建。`EnqueueStart` 将原意图和业务事实一起提交至同源数据库的持久 Outbox，`StartIntentPublisher` 由该源的 Dispatcher 恢复并投递原意图。服务端合同见 [Saga 接入](saga-production.md)。

## 配置、身份和观测

当前使用 Go 构造参数与宿主装配，没有 Rust 的统一 YAML/发现/秘密轮换目录。包名一致不是配置或能力等价证明。业务租户、事件身份、Redis 槽与协议字段必须显式固定。

FileConfigDriver 通过固定文件观察和合并票据串行触发 FileConfigReloader，应用 Gate 开放后才安装候选。来源观察、期望视图、各目标实际应用和重扫确认分别记录；关闭先等驱动与观察器结束，再排干 reloader 中保留的对象。

各 owner 提供自己的 Snapshot、Stats 或错误分类。宿主可将明确支持的固定域读者接入 nametrics-core，再通过 nametrics-http 挂载有界 Prometheus 端点；Mapper 也提供直接文本导出及独立缓存指标源。出口和路由由宿主显式接线，当前未提供 OTLP exporter。健康必须组合准入与关键资源事实；TCP 可连接、一个 Ping 成功或计数为零都不能单独证明全部业务就绪。

## 失败与关闭

Shutdown 的等待期限不是后台责任寿命。napp 的 Pending/Err 保留尚未结束或失败的组件，依赖不能提前释放。裸客户端、缓存全局入口和兼容任务入口保留各自生命周期；完整清单见 [受管能力](managed-capabilities.md)。

进程终止、网络分区与数据库回包丢失均可能留下未确认结果。业务恢复基于持久事实、稳定身份和明确授权，不能靠更换身份、删除账本或“超时即失败”消除不确定性。
