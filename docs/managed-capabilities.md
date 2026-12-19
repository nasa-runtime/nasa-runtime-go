# Application 受管能力与资源边界

Go 的受管能力来自显式接线，不来自同名包、全局 Init 或配置文件。`napp.New` 只接收 Component 计划，不根据 YAML 自动安装数据库、Redis 或 listener。

## 装配与关闭责任

| 能力 | 当前入口 | 宿主必须接线的责任 |
| --- | --- | --- |
| 资源目录 | Provide/Lookup、Handle.Use | Prepare 登记小接口，唯一 owner Close，直接依赖显式声明 |
| 应用停止控制 | RequestStop、Stopping、Shutdown | 无I/O撤销资格并冻结首次停止原因，通知和等待超时不代表资源退出；应用继续承担保护日志和真实清理责任 |
| 共享停机期限 | SetShutdownTimeout、ShutdownDeadline | 首次停止固定单调绝对期限，所有Drain及重试共用原context；调用者观察窗口不延长动作预算，超时保留实际执行及依赖 |
| 业务停机任务 | GracefulShutdownTask、ShutdownTasks | 冻结优先级顺序、只执行一次；共享期限尾部预留及公平子预算，单项失败后继续，真实正文和日志退出前保留依赖 |
| 动态依赖就绪 | ReadinessRegistry、AttachReadiness、Application.Admit | 冻结有限依赖，受管监测发布证据，业务受理复验阈值与单调期限；原Gate只提供生命周期许可 |
| 进程终止信号 | StartProcessSignals、SignalBroker | 包级入口只观察；ServiceRunner/Batch显式绑定可在首信号保护、停止期间强退，成功Batch保留0；实际收尾后再Shutdown控制面，强退不保证日志或资源排干 |
| Service静态任务 | NewService、TaskSupervisor | 明确Critical/Background角色；任务等待全局启动许可，关键提前退出保护应用，真实正文、defer及日志结束后才释放全部声明组件依赖 |
| Service运行入口 | NewServiceRunner、Run、Wait、Shutdown | 单次组合资源、initializer与任务，独立监测父取消和启动期限；分别检查首次停止、退出码、RunFinished及ResourcesClosed，宿主管理信号和日志寿命 |
| 生命周期阶段诊断 | Lifecycle、LifecycleSnapshot | 每组件五阶段的最近尝试、正文及观察完成时间、重试次数；同步日志退出前保留Running，快照不授予资源释放权 |
| Service业务登记窗口 | ServiceOptions.UserHook、ServiceHook.RegisterInitializer | 显式资源Prepare前登记有限初始化声明，封口后冻结完整集合；停止及旧窗口拒绝，阶段和工厂继续共用原启动预算 |
| Service业务资源 | RegisterServiceResource、RegisterManagedServiceResource、LookupServiceResource | 窗口内原子交付精确类型与关闭责任，依赖组件排干关闭后再逆序退役；等待真实借用，失败可重试且不续期 |
| 动态业务停机登记 | ServiceHook.RegisterShutdownTask | 与静态动作共用名称、256容量和原公平停机预算；窗口封口后优先级排序保留登记ID，未进入准备的动作Skipped |
| UserHook受管任务 | ServiceHook.RegisterTask | 与静态、Hosted任务共享原监督器及256额度，全部屏障和激活后才运行；窗口早期失败也等待原集合真实终态日志再释放资源 |
| 请求预算 | NewRequest、Child、Check、OperationTimeout | 正期限最多365天，父子期限不延长、取消单向传播；无效预算保持失权，日志异常不遗留尚未交付计时器 |
| 命名SQL事务源 | NewSQLSourceComponent、SQLTransactions | 启动探测后发布无关闭权接口，先停止新事务再等待提交、回滚及通知；可选独占池关闭保留首次未确认失败证据 |
| 进程内幂等 | NewInMemoryIdempotencyStore、IdempotencyStore | 显式容量、响应白名单及独立执行租约；只在原指纹和租约匹配时完成或中止，不随请求取消删除占位，不与业务SQL原子提交 |
| MySQL持久幂等 | NewMySQLIdempotencyStore、BindSQLTransactions | 固定事务来源，迁移后只读验证字节精确schema；业务与记录同事务，存储错误撤销环境事务提交权，提交未知不自动重跑 |
| Redis响应重放 | NewRedisIdempotencyStore、RedisKey | 借用禁止命令重试的单节点客户端，完整指纹/租约Lua比较、共享原始键与二进制记录、有界读取；不与业务SQL原子提交，TTL或未知回执不证明业务未执行 |
| [RedisJob 普通任务与 Fanout](../nadis/job/README.md) | `NewSources`、`RuntimeProfile.NewRuntimeNode`、`NewRuntimeNodeWithSubscriptionPlan` | 宿主准备客户端、布局、定义和 Handler。节点持有明确的登记、订阅、心跳与运行责任，沿持久索引接续，保留未知写入并按实际退出排干。 |
| Hosted就绪目录 | RegisterInitializerReadiness、InitializerReadiness | 阶段内登记、同代贡献者；与宿主目录共用名称及256项额度，业务准入同时复验两份证据，Unknown不阻止监测任务启动 |
| Hosted任务暂存 | HostedInitializer、StageInitializerTask | Service阶段独立登记权限；与显式任务共用256名额，全部屏障及组件Start后构造，Ready后同组运行；早期失败仍保留暂存集合终态责任 |
| 初始化条件工厂与屏障 | NewServiceWithInitializers、NewBatchWithInitializers | 全部资源Prepare后选择条件实例，禁用依赖或环拒绝；启用项按稳定拓扑执行三轮，已交付实例和已进入直接项逆序Close后才释放资源 |
| 初始化清理登记 | RegisterInitializerCleanup | 当次阶段内接管有限动作，按跨阶段全局登记逆序真实清理，再关闭实例；失败保留责任供重试，成功动作不重复执行 |
| 初始化类型资源 | RegisterInitializerResource、RegisterManagedInitializerResource、LookupInitializerResource | 原子发布精确业务类型和逆序退役责任，按直接初始化依赖查找；先撤新借用并等真实责任，再关闭受管资源 |
| Batch有限工作负载 | NewBatch、Run、RequestStop、Wait、Shutdown | 准备资源后执行一次正文；独立控制面可无I/O请求停止，正文等待自身派生工作，真实defer及日志退出后再关闭依赖，业务首因与资源清理分别观察 |
| 本地配置候选 | FileConfigSource、FileConfigReloader、FileConfigDriver、ConfigStore | 固定初始应用事实和准备器，使用真实Gate，StopAdmission后Drain，候选及旧资源真实释放后再关闭根与日志 |
| 同代材料请求 | ConfigViewOwner、ConfigRequestStore | 显式固定已准备视图，Use内读取；受管发布槽最多保留两代，Close等真实请求、候选及日志，原输入材料由宿主独立管理 |
| 文件材料请求重载 | FileConfigRequestReloader、FileConfigRequestDriver | 固定来源与材料权限，手动Reload或显式串行定时驱动；配置或材料内容变化后原子换代，Close等真实驱动、准备与读者，再关闭借入的根和provider |
| 本地执行 | napart.NewRunner | 绑定共享 Gate，停止受理、Wait 真实退出 |
| 本地调度 | nasched.NewScheduler | 依赖 Runner，Start 等 Activation，先停止触发再排干 |
| 请求/容量预算 | nabudget | 同一调用链不延长期限，真实工作结束才 Release |
| 命名事务 | natx.NewSource | Prepare Ping，Close 等事务/通知，最后宿主关闭 sql.DB |
| HTTP客户端 | httpclient.NewClient、NewOwnedClient、NewDiscoveryClient、NewOwnedDiscoveryClient | 显式场景及发现来源，StopAdmission先撤权，Close等真实编码/传输/解码/Body/日志，仅清理自有池；借用发现由原owner负责，见[接线示例](../nabase/httpclient/README.md) |
| Saga client | NewHTTPClient | 独立调用预算、容量与 Close；远端事实仍由协调服务管理 |
| 分区消费 | NewWithHandlers、PollCoordinator、SourceBudget | 冻结有限路由、拒绝空计划；共享最坏记录/正文/确认预留，历史工作真实退出才归还；锁释放后关闭宿主客户端 |
| Redis L2 缓存 | TryNewCacheLayer、CacheLayer | 读取/回源/写入/删除共享有限执行，等待取消独立；真实排干后才关闭宿主 Redis |
| 两层缓存实例 | NewCacheRuntime、RegisterCacheScene | 固定类型与刷新策略，L1 退出不能代替仍在执行的 L2；先关闭订阅，再等待整个实例 |
| 全局两层缓存 | StartCacheRuntime、Init、CloseCache | Init 成功移交 L2 关闭权；两层真实排干后释放槽位，旧句柄不影响新实例 |
| 分组缓存 | NewManagedGroupedCache | 启动 field TTL 探测、执行/等待容量；StopAdmission 后 Wait，最后撤下借用依赖 |
| 纯本地缓存 | NewLocalCache、RegisterLocalScene | 固定类型/TTL，共享场景/存储/调用/回源预算；等待 loader、编码、解码与底层存储真实关闭 |
| 失效发布 | NewInvalidationPublisher | 队列与发送共同计数量/字节；停止后处理原票据，Wait 成功才撤下客户端 |
| 失效订阅 | NewInvalidationSubscriber | 派生专用客户端及原始 socket，首次确认与当前证据；先排干接收/心跳/回调，再关闭 handler 依赖 |
| 全局广播 | StartBroadcast、CloseBroadcast | 准备失败回收后重试，持续排干后才释放槽位和自有客户端；旧句柄不影响新实例 |
| HTTP/长连接 | naweb、naws | 手工监听、准入、排干和依赖关闭，不自动纳入 Gate |
| 隔离/日志/文件 | 各自入口 | 分别核对生命周期；不从 napp 推导未实现的保证 |

## 准备与资源借用

配置值在 Prepare 前或过程中验证。组件部分初始化失败也进入收尾，因此回调需要处理 nil 或部分资源。Prepare/Start 的 context 是启动预算，不用作长期后台 context。

Handle.Use 同步期间保留引用，组件先排干真实任务、再撤销新借用、等待已有借用结束，最后 Close。注册和查找必须使用同一类型，不能由小接口扩大关闭权限。新请求仍受 Gate 控制，Handle 不是新业务准入凭据。

## 时间和容量

请求预算覆盖排队、重试、退避、网络及正文；局部超时只能缩短。Runner 总容量覆盖排队和实际执行。Scheduler 的已受理结果观察有界，但不是额外执行容量。SQL Source 容量覆盖取池、事务、回滚/连接收尾和提交后通知。

组件使用不同计量单位：批次数、任务数、字节数、连接数不能互相替代。当前没有覆盖全部组件的统一来源级记录/字节预算。

CacheLayer 与 ManagedGroupedCache 的读取 context 仅控制本次等待，共享读取与回源使用 owner 的固定期限；等待者离开不释放实际执行容量。单值上限不限制 Redis 接收峰值和调用方保留的副本。全局缓存通过 CloseCache 排干两层，广播另有 owner；基础 GroupedCache 仍需宿主管理使用者。详见 [L2 合同](../cacheable/LAYER.md)、[两层实例](../cacheable/RUNTIME.md)、[分组缓存](../cacheable/GROUPED_CACHE.md)与[广播](../cacheable/BROADCAST.md)。

## 配置和健康

FileConfigReloader 支持显式触发的本地候选加载、准备、来源复验和同次安装发布，分别保留来源观察、期望版本及各目标最后成功配置。准备器提供实际安装与回收合同；同值轮询不重复安装或清除失败历史，发布后的回收失败保留原owner并停止后续重载，Drain可以重试。FileConfigDriver可串行连接本地文件观察、完整候选处理和重扫票据确认，先停止并等待驱动、再Drain reloader，最后才能关闭依赖。当前没有远端来源驱动、动态发现或TLS secret轮换，也不根据组件名称自动重建连接。不能只复用旧名称就认为旧句柄已转向新资源。

`Application.Snapshot().Ready`合并生命周期及显式AttachReadiness的依赖证据；没有接线的数据库、缓存、发现或业务权限不会自动受检。业务准入使用Application.Admit，资源外部权威仍由实际操作复验。关键任务失败使用 `Application.Fail` 撤销准入，必要的外部健康监测由宿主实现。

日志纯输出规则可由 nalog.PrepareOutputRules 锁外编译，在共享应用门禁内无I/O安装，再锁外Release记录结果；争用或基线变化拒绝且保持当时输出。该候选保留原文件writer。完整文件配置使用LogManager.Prepare，预留进程唯一候选后锁外打开文件、门禁内发布新队列、门禁外Release旧文件；新记录保持有界，实际写入等待全部旧文件真正退出。安装状态与旧文件回收失败分别观察，配置owner须先于日志manager排干。

FileConfigReloader可显式冻结启动时的完整配置段或enabled=true名称集合；规则变化在资源准备和来源观察接受前拒绝整帧，保留当前视图及目标last-success。启动基线持续计入保留预算，恢复初始合同后可继续加载。

[生命周期细节](../napp/README.md) · [组件索引](../README.md)
