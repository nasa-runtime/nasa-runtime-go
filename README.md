# nasa-runtime-go

[中文](README.md) | [English](README.en.md)

**面向 Go 服务端应用的显式生命周期、有界执行与基础设施组件库。**

本项目将资源准备、业务准入、实际执行与关闭责任放进可组合的流程。启动失败在开放业务前返回；等待超时不会提前归还仍在使用的容量；任务和借用真实退出后再关闭依赖。SQL 提交未知、Redis 消费确认与 Saga 发起结果保留各自的事实边界，避免把响应超时解释成没有副作用。

**Java、Rust 和 Go 可以共享 RedisJob 任务记录和 nonce 计数凭证。** [三端接入与调用示例](nadis/redis-interop.md)介绍如何跨语言提交、重试和处理 Fanout。

Go 使用显式组件接线，提供 MySQL 与 PostgreSQL Mapper 的强类型查询、写命令、参数化缓存和观测入口。SQLite 支持固定来源的受信 SQL 构造、强类型只读行和标量集合、首行查询、缓冲或游标消费、事务内写入和 typed RETURNING，以及按来源采集的指标。Saga 使用独立协调服务。

Kafka 支持普通消费组和固定分区消费组。固定分区组可从稳定组提交或显式位置开始，重连后按已确认位点恢复。配置和结果语义见 [Kafka](nafka/README.md)。

RedisJob 让多个执行节点共享持久任务状态。普通任务通过 Worker Stream 投递，Fanout 按兼容执行器快照定向分发。统一节点在登记、首轮心跳及所需订阅确认后接单，按持久索引恢复漏掉的提示，并保留发出后尚未确认的写入责任。 [RedisJob 运行架构](#redisjob-持久任务运行时)

SQLite已准备owner可显式移交[napp来源组件](napp/README.md#sqlite来源生命周期)，在开放依赖前执行同源迁移，并在原Prepare中绑定强类型Mapper。原资源、回调、日志和文件实际排干后才确认关闭。
也可使用NewSQLiteSourceFactoryComponent或对应Batch资源声明固定文件选项，在Prepare同步打开；未交付owner的初始化异常同样由原应用保留实际收尾责任。
原池四项指标可通过BindSQLiteConnectionPoolMetrics在原Prepare中绑定为只读Reader，再显式接入受管指标出口。
SQLiteSourcePlan可整批冻结已求值配置，并在完整绑定受信迁移代码后生成Component或BatchResource；文件仍在Prepare中逐源打开。
宿主需要观察初始化失败或异常的完整收尾时，可先建立[DataSourcePreparation](natx-sqlite/README.md#可观察的来源准备)，再同步打开同一来源。

| 从哪里开始 | 中文 | English |
| --- | --- | --- |
| 运行任务服务 | [快速开始](docs/quickstart.md) | [Quickstart](docs/quickstart.en.md) |
| 理解资源、顺序和失败 | [架构说明](docs/architecture.md) | [Architecture](docs/architecture.en.md) |
| 接入现有应用 | [接入与升级](docs/migration.md) | [Integration](docs/migration.en.md) |
| 参与维护 | [贡献指南](CONTRIBUTING.md) | [Contributing](CONTRIBUTING.en.md) |

> 名称声明：本项目是独立开源项目，与美国国家航空航天局不存在隶属、赞助、认可或官方项目关系，不使用其官方视觉标识。见 [NOTICE](NOTICE)。

## Java、Rust 和 Go 的 RedisJob 与计数互通

三端连接相同 Redis，使用来源 `primary`、命名空间 `billing`、手工任务 `wallet-sweep` 和同名 JSON schema。在去重记录有效期内，用原参数重试请求 `settle-42` 会得到同一个 Run ID。

| 端 | 提交手工任务 | Hash 字段减零 |
| --- | --- | --- |
| Java | `scheduler.triggerJson("wallet-sweep", "settle-42", params)` | `proxy.hDecrByIdempotent(key, field, 0L, nonce)` |
| Rust | `control.trigger(&definition, "settle-42", &payload).await?` | `client.h_decr_by_idempotent(key, field, 0, nonce).await?` |
| Go | `profile.ManualFire(ctx, definition, "settle-42", payload)` | `counter.HDecrBy(ctx, key, field, nonce, 0)` |

共享计数器时选择 Java 兼容协议，统一布局标识，默认来源 `primary` 对应 `redisProxy`。重复请求返回首次值。同一来源和命名空间内的 Fanout 取消与回收应交给一种兼容的协调器实现。详见[三端初始化、处理器、权限和失败语义](nadis/redis-interop.md)。

## 核心价值与运行架构

```text
显式配置和依赖计划 → Prepare 资源探测 → Start 控制循环 → 共享 Gate 开放
业务提交 → 容量许可 → 排队/执行 → 真实结果 → 归还许可
停止 → 关闭准入 → 停止触发 → 真实排干 → 反向关闭依赖
```

napp 负责依赖图与资源 owner；nabudget 负责期限和容量；napart.Runner 负责固定分区顺序；nasched 负责触发。应用也可独立使用组件，此时启动门禁、连接、并发和停机顺序由宿主负责。

事务只覆盖同一数据库事务域。AfterCommit 为内存通知；缓存为可失效副本；Saga client 为外部协调服务的调用方。naidempotency的MySQL和PostgreSQL适配支持各自同事务持久幂等，进程内store不跨副本共享。其它崩溃恢复、Inbox/Outbox或数据面fencing仍须由各自持久协议提供，不能用本地锁或超时包装替代。

## RedisJob 持久任务运行时

`nasa/nadis/job` 把任务定义、投递、执行权和完成结果写到同一 Redis 来源的持久账本。普通任务按调度分片推进，经 Worker Stream 交付。Fanout 创建时冻结兼容执行器快照，按批次建立分片与定向 inbox。目标确认持久接收后再申请本地容量，以当前分派、owner、attempt token 和租约取得执行权。 [组件指南](nadis/job/README.md#运行架构与适用边界)

| 阶段 | 应用如何接入 |
| --- | --- |
| 准备 | 显式提供 Redis 客户端、来源、布局、运行配置、任务定义及 Handler。用 `Layout.Confirm`、`RuntimeProfile.Confirm` 和 `ProbeCapabilities` 核对持久配置及后端。 |
| 运行 | 用 `NewRuntimeNode` 接入已确认的借用订阅，或用 `NewRuntimeNodeWithSubscriptionPlan` 由节点持有 Fanout 订阅。两角色共用登记、心跳与总执行容量。 |
| 恢复 | 节点扫描持久回执、Ready、根等待和过期租约索引。原提示到期只结束当前处理，已确认接收保留。实际来源故障进入监督，结果未知的写入保留原意图并关闭新准入。 |
| 排干 | `StopAdmission` 停止接单。已受理任务沿有效租约排干，完成注销后由宿主关闭借用的客户端。以 `Snapshot`、`Run` 和 `Wait` 核对就绪、占用与待核对责任。 |

宿主负责发起新 Fanout、管理任务定义和核对未决意图。Handler 对外部系统的副作用须用业务幂等及由该系统验证的 fencing。跨语言部署须核对所用操作和持久布局，Go 增强的 Fanout 取消回收与显式重入应由同一协调所有者负责。 [协议、超时和恢复](nadis/job/README.md#普通与fanout统一运行节点)

## 依赖与导入

需要 Go 1.26.4 或更新版本。当前 go.mod 为 `module nasa`，源码接入在消费应用配置 `replace nasa => ../nasa-runtime-go`，完整步骤见快速开始。这里不声明已经存在可下载的版本化 GitHub module。

根 `nasa` 包仅提供模块说明，不转发全部 API；按需导入子包。`nasaga-runtime` 与 `naws-proto` 的 Go package 标识符分别为 `nasaga_runtime`、`naws_proto`，导入目录保留连字符。

## 组件索引

| 组件 | Go import | 当前能力 |
| --- | --- | --- |
| [napp](napp/README.md) | `nasa/napp` | 依赖计划、共享准入、共享绝对停机期限、一次性业务停机任务与公平子预算、Service单次运行、阶段诊断与独立收尾观察、首次停止原因与无I/O停止请求、有界进程信号及显式停止与强退策略、动态依赖就绪与期限复验、显式及统一发现注册的启动确认、Service静态任务监督、Batch有限工作负载、Service业务登记窗口、受管资源、受管任务与动态停机任务、条件初始化工厂、三轮屏障、阶段清理登记与逆序回收、初始化类型资源、Hosted任务暂存与就绪目录、命名资源、SQL事务、独占会话与普通池借用资源生命周期适配、已准备SQLite owner的显式移交、同源启动迁移与真实文件排干、固定域指标读者及HTTP路由的借用与退役绑定、受管指标出口装配、固定部署身份配置投影、通知与完整观测身份同代复用、固定应用启动通知缺省及同代规则装配、同代Bearer材料适配与固定抓取配置计划、原来源目录等待日志配置投影、同代通知渠道引用及调度预算计划、命名通知实现登记与冻结目录、单条通知统一期限及安全重试、真实并发受限的通知dispatcher与停止排干、同队列启动运行时及Service通知登记和就绪后投递、三类SQL通知的统一继承与原渠道计划及Mapper原准备作用域路由绑定及原SQLSource的MySQL与PostgreSQL客户端装配、取池超时通知同代配置及启用引用计划、SQL来源准备期的原池与原应用路由绑定、冻结来源、秘密声明、独立凭据授权与provider集合退役、受管 Vault/OpenBao 随文件请求换代、配置/固定环境/受控文件/provider同代材料准备、受管请求视图与有界原子换代、文件与材料内容重载及串行定时刷新、候选准备与原子视图、真实排干 |
| [naml](naml/README.md) | `nasa/naml` | 受控文件与证据复验、固定 profile、本地 imports、受管来源轮询、严格 JSON/YAML/TOML、有界合并、环境覆盖、类型绑定与显式脱敏投影 |
| [config-boot](config-boot/README.md) | `nasa/config-boot` | Nacos 导入身份、原声明位置、格式与实际远端原文匹配 |
| [nasecret](nasecret/README.md) | `nasa/nasecret` | 有界分片解码、Reader/固定根文件/provider混合读取、Vault/OpenBao KV v2、真实关闭与缓冲清除、同代快照、受管读取与退役、变化比较、显式消费者批次轮换及销毁 |
| [nasecret-http](nasecret-http/README.md) | `nasa/nasecret-http` | 同代 mTLS 与信任集合、专属 HTTPS 客户端、两阶段轮换与实际排干 |
| [nabudget](nabudget/README.md) | `nasa/nabudget` | 请求期限与真实工作容量 |
| [napart](napart/README.md) | `nasa/napart` | 固定本地分区、有界受理与任务结果 |
| [nasched](nasched/README.md) | `nasa/nasched` | 一次性、周期、cron 与时间轮 |
| [natx](natx/README.md) | `nasa/natx` | 本地SQL事务、命名来源、获取连接前的事务资格裁决、显式七类连接拒绝计数及事务入口真实拒绝记录与独立指标读者、既有事务连接的受管独占范围与真实槽等待观察、提交后通知、PostgreSQL提交结果证据、有界独占会话、健康返池的受控prepared查询、原连接结构化事务、pgx底层清理排干、原来源真实取池报告、完整等待统计与固定指标读者、原池诊断读者、两个固定窗口的显式等待日志、固定来源的实际取池超时非阻塞通知 |
| [namigrate-core](namigrate-core/README.md) | `nasa/namigrate-core` | 有界迁移元数据、不可变历史差异、dirty与checksum门禁、冻结运行模式与锁预算；不执行数据库迁移 |
| [namapper-core](namapper-core/README.md) | `nasa/namapper-core` | 受检分页、同步借用批次、结构化PostgreSQL/MySQL/SQLite占位符、按方言隔离的trim/where/set、白名单排序、稳定枚举序号映射与显式Ordinal JSON codec、有界缓存身份与同源规范SQL参数快照、固定一层缓存失效目录与有界整批清理、显式强类型/有界JSON codec、具名协议头、有界顺序历史读取与单次迁移裁决、有界同步二级缓存合并加载、回源缺失事实与真实排干、显式字段TTL政策的Redis Hash后端、静态目录、逻辑调用、数据库尝试、独立流观测、冻结慢阈值计数、每方法独立冷却的慢日志许可与每方法分类隔离的错误日志许可、显式慢SQL与执行错误有界通知策略、有界结构化指标源、Prometheus文本与显式中立指标桥；不拥有数据库或事务 |
| [nametrics-core](nametrics-core/README.md) | `nasa/nametrics-core` | 固定指标目录和标签域、部署身份、预分配记录器、有界快照与编码，以及显式受管的进程、文件系统、Linux 网卡和 cgroup 采样 |
| [natelemetry](natelemetry/README.md) | `nasa/natelemetry` | W3C Trace Context、链路采样标志及 Web 和 HTTP 出站传播 |
| [nametrics-http](nametrics-http/README.md) | `nasa/nametrics-http` | Prometheus GET/HEAD 抓取和固定端点 Remote Write，支持 Bearer、有界并发与正文、批次重试和真实排干 |
| [nametrics-platform](nametrics-platform/README.md) | `nasa/nametrics-platform` | 独立观测控制器、Prometheus 逐实例发现、Kubernetes Lease 和 Grafana 资源调和 |
| [nanotify-core](nanotify-core/README.md) | `nasa/nanotify-core` | 渠道中立的有界只读通知、冻结部署身份、稳定失败与显式安全重试证据、有限宿主预算、一次安装的可选进程直接入口与固定目录的有界通知队列、唯一终态观察与完整中立指标Reader；业务自行提供通知服务适配 |
| [namapper](namapper/README.md) | `nasa/namapper` | 固定MySQL来源的强类型集合/单行/标量查询、显式参数化集合、首行与标量缓存及同源UTC微秒时间、日历日期、钟面时间与受检JSON参数、原事务绕过、同步逐行结果流、auto/mandatory/never查询连接选择、mandatory写命令、显式有界提交后缓存清理与独立结果、受控Scan、无符号结果、数据库尝试、流首行/消费占用、慢执行计数与每方法冷却日志、按方法分类隔离的错误日志及结构化代码、原来源完整取池与实际事务独占槽统计和可选日志、实际资格拒绝计数与独立指标读者、真实终态的慢SQL与执行错误有界通知、结构化指标源与有界Prometheus文本、实际缓存事件只读快照及独立缓存指标和中立桥；不创建池或隐式事务 |
| [namapper-pgsql](namapper-pgsql/README.md) | `nasa/namapper-pgsql` | 固定PostgreSQL来源的强类型集合/单行/标量查询、显式参数化集合、首行与标量缓存及同源UTC微秒时间、日历日期、钟面时间与受检JSON参数、原事务绕过、同步逐行结果流及DML命令、pq/pgx驱动、auto/mandatory/never查询连接选择、mandatory写命令、显式有界提交后缓存清理与独立结果、真实prepared绑定、受控Scan、影响量门禁、数据库尝试、流首行/消费占用、慢执行计数与每方法冷却日志、按方法分类隔离的错误日志及结构化代码、原来源完整取池与实际事务独占槽统计和可选日志、实际资格拒绝计数与独立指标读者、真实终态的慢SQL与执行错误有界通知、结构化指标源与有界Prometheus文本、实际缓存事件只读快照及独立缓存指标和中立桥；不创建池或自动事务 |
| [namapper-sqlite](namapper-sqlite/README.md) | `nasa/namapper-sqlite` | 固定原SQLite来源与静态目录的受信运行期SQL构造、强类型只读行与单列查询、受检JSON参数绑定与列解码、显式日期时间文本绑定与列解码、稳定枚举绑定、解码与显式Ordinal缓存编码、必需及可缺失首行、参数化集合、原声明参数快照及集合/首行/标量JSON值与规范时间字段缓存、首行与标量缓存及同owner写窗口隔离、事务内共享缓存旁路、实际缓存事件读者及独立缓存指标与中立桥、同步缓冲、静态与受信动态的只读行流及严格单列游标消费、独立或原事务内的静态单槽拥有型流，mandatory DML命令及typed RETURNING、直接/累计影响量双门禁、原方法逻辑、原生窗口与专用流首行/活跃/消费统计、独立只读读者及独立的逻辑/原生/流Prometheus与中立指标出口、可选有界原生慢执行与错误通知，结构绑定、auto/mandatory/never查询传播，原执行域覆盖映射、缓存、codec和日志，封闭行令牌与失败撤权；不创建池或自动事务 |
| [namigrate](namigrate/README.md) | `nasa/namigrate` | 固定原生MySQL同会话迁移门禁、冻结SQLx脚本、显式Apply与dirty保护、提交未知及确认下界、有界历史与真实关闭 |
| [namigrate-pgsql](namigrate-pgsql/README.md) | `nasa/namigrate-pgsql` | 固定原生PostgreSQL会话锁迁移门禁、精确schema与事务Apply、非事务三态完成证据与单次阶段预算、确认下界及未知事实、有界历史与真实关闭 |
| [namigrate-sqlite](namigrate-sqlite/README.md) | `nasa/namigrate-sqlite` | 有界SQLite事务迁移计划、原文SQLx SHA384、冻结正序脚本与严格历史前缀、同源disabled/validate/apply运行门禁、脚本与历史整批共同提交及真实Native证据 |
| [naidempotency](naidempotency/README.md) | `nasa/naidempotency` | 请求指纹、执行租约、四种幂等裁决、有界进程内重放、固定来源MySQL/PostgreSQL同事务幂等、Redis有界TTL响应重放 |
| [naoutbox-core](naoutbox-core/README.md) | `nasa/naoutbox-core` | 稳定事件身份、受信租户归因、有界进程内队列、保序成功前缀、未知投递责任、本地提交唤醒、归档收据确认、冻结通道路由、租户配额与保留策略候选 |
| [nainbox-core](nainbox-core/README.md) | `nasa/nainbox-core` | 同事务消费去重合同、稳定复合身份、已提交首次或重复处理结果、提交未知与回滚失败的持续重投裁决、受重投视界约束的冻结保留策略 |
| [nainbox-mysql](nainbox-mysql/README.md) | `nasa/nainbox-mysql` | 原MySQL业务事务内持久消费标记、目标主键与精确锁定重复证据、提交确认后的泛型Process、按重投视界持锁保留清理与真实排干 |
| [nainbox-pgsql](nainbox-pgsql/README.md) | `nasa/nainbox-pgsql` | 原PostgreSQL业务事务内持久消费标记、命名主键冲突与精确重复证据、提交确认后的泛型Process、按重投视界持锁保留清理与真实排干 |
| [naaudit](naaudit/README.md) | `nasa/naaudit` | 不可变结构化审计事实、有界JSON、统一Outbox映射、有界同步接纳及同事务审计合同 |
| [naaudit-mysql](naaudit-mysql/README.md) | `nasa/naaudit-mysql` | 固定同源业务事务内的审计Outbox、拒绝锁存rollback-only、受信租户归因与真实退出监督 |
| [naaudit-pgsql](naaudit-pgsql/README.md) | `nasa/naaudit-pgsql` | 固定同源PostgreSQL事务的审计Outbox、拒绝锁存rollback-only、受信租户及原生提交裁决 |
| [naoutbox-mysql](naoutbox-mysql/README.md) | `nasa/naoutbox-mysql` | 固定来源MySQL同事务事件追加、租户在飞配额与原子释放、冻结lane路由与独立通道保序投递、精确前缀确认、显式死信预算、收据及批准约束的终态保留清理、持久积压观测、本地提交唤醒与未知结果证据 |
| [naoutbox-pgsql](naoutbox-pgsql/README.md) | `nasa/naoutbox-pgsql` | 固定来源PostgreSQL同事务事件追加、租户在飞配额与原子释放、冻结lane路由与精确重复核验、独立通道租约fencing、聚合根轮转与头事件顺序保护、原子前缀确认、显式死信预算、独立fencing终态保留清理、持久积压观测与本地提交唤醒 |
| [nasaga-runtime](nasaga-runtime/README.md) | `nasa/nasaga-runtime` | Saga HTTP 客户端、原始 Payload、发起、查询、审计和实例管理 |
| [nadis](nadis/README.md) | `nasa/nadis` | Redis 批次、锁、选主、编号；含 partition/search 子包 |
| [RedisJob](nadis/job/README.md) | `nasa/nadis/job` | 普通与 Fanout 持久任务、节点监督、分派租约、回执和索引恢复、未知结果留账 |
| [cacheable](cacheable/README.md) | `nasa/cacheable` | 类型化纯本地、L1/L2、受管 Hash 分组与显式失效 |
| [naauthz](naauthz/README.md) | `nasa/naauthz` | 有界路由scope与原子策略更新、冻结覆盖门禁、同请求主体/策略快照及有界失败封闭对象授权；通过naweb显式接线，不执行token认证 |
| [nauth-oauth](nauth-oauth/README.md) | `nasa/nauth-oauth` | 有界RSA公钥、固定来源串行刷新、metadata发现、同帧last-good与实际验签新鲜度门禁；通过naweb及napp显式接线 |
| [naweb](naweb/README.md) | `nasa/naweb` | 显式HTTP路由、RS256及有界可信provider Bearer认证、媒体与静态授权、下载/缓存响应头及可信代理IP提取 |
| [nagrpc](nagrpc/README.md) | `nasa/nagrpc` | gRPC 服务装配、预绑定、健康、TLS/mTLS、受限反射、共享 RPC 限制及实际排干 |
| [nagrpc-build](nagrpc-build/README.md) | `nasa/nagrpc-build` | 固定 protoc 编译、完整 protobuf 描述符审核及 gRPC 协议摘要 |
| [nafka](nafka/README.md) | `nasa/nafka` | 显式 Kafka 来源、TLS 与 SASL/GSSAPI 身份、独立生产 lane、有界原始记录发布、真实 broker 回执与排干 |
| [nanacos](nanacos/README.md) | `nasa/nanacos` | 固定命名作用域的实例查询、临时注册、续约和摘流 |
| [nadisc](nadisc/README.md) | `nasa/nadisc` | 固定来源的发现证据、有效期、撤权及发送前资格复验 |
| [nadisc-consul](nadisc-consul/README.md) | `nasa/nadisc-consul` | Consul 一致健康查询、显式数据中心和 ACL 完整性 |
| [nadisc-kubernetes](nadisc-kubernetes/README.md) | `nasa/nadisc-kubernetes` | Kubernetes Service 与 EndpointSlice 只读发现、分页和对象身份复验 |
| [naopenapi](naopenapi/README.md) | `nasa/naopenapi` | 有界确定 OpenAPI 3.1，显式 schema、参数与响应；naweb 原目录及同代策略，napp 最小受管文档资源 |
| [natx-sqlite](natx-sqlite/README.md) | `nasa/natx-sqlite` | Linux/macOS 文件权威、owner显式外部生命周期保活、有界池与原物理池中立指标、受检SQL及精确结果列数合同、环境事务、原事务连接整段独占与派生工作显式提交等待、有界提交后动作与独立结果、原生执行观察、存储压力、固定维护、同步及独立或原事务内的单槽拥有型只读流与独立行数据快照、SQLx迁移历史只读一致快照与同事务整批脚本/历史共同提交、独立备份与恢复到新文件；强类型Mapper由独立namapper-sqlite绑定 |
| [hystrix](hystrix/README.md) | `nasa/hystrix` | 并发隔离、等待超时和指标流 |
| [naws](naws/README.md) | `nasa/naws` | TCP/WebSocket/Socket.IO 与 Redis 通知 |
| [naws-proto](naws-proto/README.md) | `nasa/naws-proto` | 长连接消息和控制结构编解码、有界FAST_FIXED primitive布局计划 |
| [nabase](nabase/README.md) | `nasa/nabase` | 响应壳、日期工具与[共享HTTP/服务发现客户端](nabase/httpclient/README.md) |
| [nalog](nalog/README.md) | `nasa/nalog` | slog、按context可选的业务任务标识、文件滚动和级别配置 |
| [nanum](nanum/README.md) | `nasa/nanum` | 有界定点、Decimal 和舍入 |
| [ncrypto](ncrypto/README.md) | `nasa/ncrypto` | NC2 认证加密、只读 NC1、签名、编码与兼容协议工具 |
| [naimg](naimg/README.md) | `nasa/naimg` | 内存图片缩放、压缩与格式编码 |
| [naobject](naobject/README.md) | `nasa/naobject` | S3/本地文件、分片与视频取帧 |

分区消费的公开 handler 注册、冻结路由、跨组共享容量和关闭责任见 [分区说明](nadis/docs/partition.md)。Snowflake 使用非复用编号账本，见 [ID 合同](nadis/SNOWFLAKE.md)。分组缓存正 TTL 依赖原子字段过期，见 [缓存合同](cacheable/GROUPED_CACHE.md)。

[napp的OAuth资源接线](napp/README.md)支持同一配置快照的静态JWKS、固定远程地址或metadata发现计划，并显式交给同一应用的Bearer授权路由；真实验证、资源日志和HTTP调用退出前保留来源依赖。

统一发现为每个应用独占发现连接和注册生命周期。受管 Consul HTTP 注册从实际监听发布，必需实例经注册中心确认后应用才完成启动。Nacos 注册可用同一配置代的 HTTP 或 gRPC 文件计划装配。见 [多注册中心统一发现](napp/README.md#多注册中心统一发现)。

## 配置、安全与运行边界

宿主投影构造参数并管理凭据、外部连接和唯一关闭者。napp 支持本地候选准备、安装发布、真实回收，以及显式接线的文件来源自动驱动。宿主管理健康路由，可使用 napp 的受管观测组件统一装配业务与系统指标、抓取和推送。跨度可通过 natelemetry 的有界队列和 OTLP/HTTP Collector 入口导出。支持的 Snapshot/Stats 与所需权限在组件文档中列明。

- hystrix 提供并发隔离和超时，没有 circuit breaker 状态机。
- naws-proto的FixedPlan支持非空primitive的FastFixed布局，含引用字段的内置消息仍拒绝该模式；长连接单帧限制不是进程总内存预算。
- 普通 Redis 锁的本地编号不是远端数据源认可的 fence；消费去重仍需业务持久身份。
- 图片和对象处理需要宿主限制输入、像素、路径、并发和暂存资源。
- NC2 提供 Argon2id/AES-256-GCM 与 AAD 绑定，NC1 只读；兼容密码入口保持各自格式。KDF 为同步工作，宿主限制总在途数并负责密钥生命周期。见 [ncrypto](ncrypto/README.md)。

## 开源文档

| 文档 | 用途 |
| --- | --- |
| [受管能力](docs/managed-capabilities.md) | 哪些保证来自显式接线，哪些仍由宿主负责 |
| [部署](docs/deployment.md) | 工具链、配置、外部资源、接流和进程信号 |
| [运维](docs/operations.md) | 当前状态、容量、未知结果与停机 |
| [Saga 接入](docs/saga-production.md) | 外部协调服务、客户端身份和恢复边界 |
| [交付边界](docs/release-checklist.md) | 模块路径、文档合同、归档与公开交付条件 |
| [安全策略](SECURITY.md) | 私密报告与安全敏感面 |

## 许可证

采用 [MIT](LICENSE-MIT) 或 [Apache-2.0](LICENSE-APACHE) 双许可证，使用者可选择其一。许可说明见 [LICENSE](LICENSE)。
