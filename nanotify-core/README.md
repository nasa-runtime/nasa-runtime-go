# nanotify-core

渠道中立的离散通知合同：把数据库慢执行、执行错误与连接获取超时转换为有界只读消息，并要求业务显式声明安全重试证据。业务实现 `Notifier` 调用自己的通知微服务，自行选择协议和鉴权。

导入 `nasa/nanotify-core`，Go package 标识符为 `nanotify_core`。

## 消息与内容边界

`NewNotification` 冻结 `NotificationFields`，事件为 `slow_sql`、`execution_error`、`acquire_timeout`，严重程度为 `info`、`warning`、`error`、`critical`。输入零值的事件与严重程度分别为 `slow_sql`、`warning`；不要求非空业务标识，也不自动生成身份、时间或消息ID。`OccurredAtUnixMS` 为 Unix epoch 毫秒，`Duration` 为事件的数据库活跃时长或连接等待时长，不能包含通知排队和投递耗时。

普通文本上限128个Unicode字符、方法512个、SQL模板4096个。控制字符及方向覆盖字符U+202A至U+202E、U+2066至U+2069替为空格，超长时以省略号替代末字符。14个文本字段合计至多6144个字符。清理只限制字符与结构注入，不识别秘密：调用方必须排除凭据、绑定参数、原始错误和数据库响应，仅在明确允许时提供SQL模板。

`BoundedText` 接受0至4096的上限，零返回空串。它只读取保留前缀，拒绝其中的非法UTF-8，不扫描被截断的尾部。Go字符串可含非法UTF-8，负时长和未知事件、严重程度也会被拒绝；`time.Duration` 的范围以Go类型为准。

`Fields` 显式交付字段副本及独立的可选指针，nil与显式空串不同。构造输入、返回副本的后续修改不改变消息。`Notification` 可共享，不持有原始大尾部；零值尚未构造，读取会失败。普通格式化与slog只展示固定类型名，JSON不自动输出私有字段。需要输出到渠道时由业务通过 `Fields` 映射自己的协议，禁止把显式字段副本直接交给普通诊断日志。

## 冻结部署身份

`NewNotificationIdentity(NotificationIdentityFields)` 在政策装配时冻结Service、Instance及可选Environment、Cluster，后续事件共享同一份有界部署归属。每字段使用原消息的128个Unicode字符上限及控制字符清理，合计至多512个字符；保留前缀中的非法UTF-8拒绝，不扫描或保留大尾部。显式空输入合法，nil与可选空串保持不同；零值NotificationIdentity尚未构造，读取或创建消息会拒绝。

`identity.NewNotification(fields)` 以原冻结身份覆盖输入的四个同名字段，再沿NewNotification完整验证其它事件内容；调用方提供的同名身份字段不参与事件归属或验证。消息ID、事件、严重度、时间、驱动、数据源、用途、SQL及其它内容仍由明确的生产规则提供，不会被身份对象自动生成或推断。身份本身不读取环境、不保证跨进程唯一性，也不授予数据库来源或渠道鉴权权限。

`Fields` 显式读取值副本及独立可选指针；修改构造输入、返回字段或某条消息的字段不能改变后续事件身份。普通格式化与slog只显示固定身份类型名，JSON不隐式公开字段。构造和消息映射不调用渠道、登记全局状态、分配worker或进行日志I/O。

应用可用[napp完整观测身份投影](../napp/README.md#通知复用完整观测身份)，从同一配置快照复用指标部署归属及telemetry冲突门禁；SQL通知计划也提供同次冻结身份与规则的显式入口。核心身份构造仍独立于应用、环境和配置系统。

未使用完整观测身份时，[napp启动缺省](../napp/README.md#通知启动缺省)可一次固定应用名、PID及启动时刻，供同次启动的配置反复投影；核心不会自行选择身份模式或生成这些缺省。

## 失败与重试证据

`Notifier.Notify` 同步接收调用方context，并等待自己的I/O和defer真正结束，返回 `NotifyReceipt` 或 `NotifyError`。适配器不得自行派生失去监督的后台任务。`Accepted` 只证明下游受理，不证明最终用户收到；`MessageID` 不得包含凭据或响应正文。

错误只有 `timeout`、`unavailable`、`rate_limited`、`rejected`、`authentication`、`invalid_request`、`other` 七类，不携带原始cause或错误链。`NewNotifyError` 默认为 `RetryNever`：超时不证明下游没有受理，不能据此盲目重发。

仅在连接未发送，或服务明确拒绝并允许稍后重试时，使用 `NewRetryableNotifyError` 声明 `RetrySafe` 和可选最小等待。nil表示没有额外等待要求，零值是显式零等待，负值拒绝。声明本身不执行重试，宿主仍须限制总投递预算、尝试次数和退避，并满足服务要求的最小等待。

## 宿主预算

`DefaultDispatcherConfig` 提供有限默认值；`Validate` 检查全部声明，即使当前只尝试一次，也不能保留非法退避配置。错误只报告固定字段路径。

| 字段 | 默认 | 合法范围与含义 |
| --- | --- | --- |
| `QueueCapacity` | 512 | 1至65536，等待接收的消息数 |
| `MaxInFlight` | 4 | 1至32，真实尚未退出的投递数 |
| `DeliveryTimeoutMilliseconds` | 3000 | 100至30000，开始投递后覆盖全部尝试与退避的总预算，不含排队 |
| `ShutdownDrainTimeoutMilliseconds` | 3000 | 0至30000，停机排干预算，并受宿主剩余期限约束 |
| `MaxAttempts` | 1 | 1至5，包含首次投递 |
| `RetryInitialBackoffMilliseconds` | 250 | 50至5000 |
| `RetryMaxBackoffMilliseconds` | 2000 | 不低于初始退避且不超过10000 |

## 进程实现与直接调用

业务通过 `Init` 主动安装唯一 `Notifier`；空接口和类型化nil拒绝，首次有效安装成功，重复安装返回 `ErrAlreadyInitialized` 并保留原实现。没有替换、重置或卸载入口，业务继续拥有客户端关闭责任，不能把同一进程内某个应用停止当作卸载进程能力。实现必须自行支持并发调用。`Get` 只读取当前实现，不等待未来初始化或触发I/O；`DefaultProviderID` 为固定路由名 `default`。

`Notify` 先冻结当前实现，再同步调用。未安装时返回nil回执和nil错误；非法context或零值消息始终拒绝。已安装时传递原context和消息，返回回执或原 `NotifyError`；`Accepted=false` 的回执原样交付，不自动转成失败或重试。回执的可选消息ID指针独立复制，标识内容由业务适配器负责约束。取消只通知适配器，函数仍等其正文和defer实际退出，原panic和Goexit保持原始展开语义。

直接调用不获得队列、并发容量、自动期限、重试、指标或异常隔离；不能在SQL完成路径等待它。生效状态先于日志发布，日志I/O在控制权发布之外。安装生效、真实受理和故障恢复为INFO；固定故障分类独立限频，并在恢复时报告被抑制次数。日志通过nalog借用 `nanotify-core` 目标，保留context任务标识，不输出通知、消息ID、业务实现或原始异常正文。

## 有界队列与宿主接收责任

`NewNotificationQueue` 接受1至32个唯一渠道ID及1至65536的固定容量。ID须为1至64字节ASCII、字母开头，其余只允许字母数字、下划线、点和连字符；目录和消息环在构造时冻结，不因未知名称扩充。`Route` 在装配时解析名称，返回绑定原队列的 `AlertRoute`。

`AlertRoute.Valid` 只确认原私有队列与目录下标存在，已停止或default尚未安装仍为有效路由；它不试投消息、不改变计数，也不保证当前可以入队。

`TrySend` 只使用短控制锁、环形槽和固定计数，不等待消费者，不调用业务适配器，不进行日志I/O。满队列丢弃新消息，保留此前的FIFO顺序；非法消息或零值句柄返回 `EnqueueInvalid`。这不是无锁或绝对延迟保证，锁内没有外部回调、网络或等待接收操作。宿主从 `Snapshot` 读取完整固定域的接受及丢弃累计、深度和饱和事实，负责消费端诊断。

`DefaultRoute` 在进程实现未安装时返回 `EnqueueIgnored`，不占队列、不累计投递失败，也不在稍后安装后补发。该忽略检查先于停止门禁。显式 `Route("default")` 是不带进程安装门禁的原始目录路由，应由宿主自行接线目标，不能与 `DefaultRoute` 的可选行为混同。

生产端或接收端 `Close` 在同一控制锁内永久撤销所有旧路由的接受权，并唤醒等待中的接收者；已接受消息保留供排干。Go接收端在任一关闭后且队列排空时直接交付false。`Receive` 按context预算等待，`TryReceive` 立即检查；接收端的所有副本共享唯一接收资格，并发使用返回 `ErrReceiverBusy`。取消一次等待不关闭队列，也不丢弃尚未领取的消息。context方法的真实执行和defer未退出前仍保留接收资格。

领取 `Envelope` 后等待深度下降，消费方独占后续投递责任；`ProviderID` 和 `Message` 读取冻结路由与消息，领取不等于受理或送达。宿主须在停止时先 `Close`，等待正在进行的接收退出，再有限排干；预算耗尽或异常退出时显式调用 `DiscardRemaining`，未领取消息记录为 `shutdown_timeout` 并释放引用。重复清理交付零；接收仍执行时清理返回 `ErrReceiverBusy`，不能借此宣称责任已释放。Go不提供对象析构关闭，不应依赖GC清理队列。

计数按三个事件与 `queue_full`、`stopping`、`shutdown_timeout` 三个原因预分配，uint64饱和不回绕。容量限制的是等待消息数量，单条消息文本上限不能替代进程总内存预算，队列之外的在途消息须由宿主另设容量。`DispatcherConfig` 除队列容量外的参数尚需宿主使用，本队列不自动执行超时、重试或关闭调度。

## 完整投递观察

`ObserveDelivery` 围绕消费者已领取的 `Envelope` 同步执行宿主动作。每个消息的全部副本共享一次观察资格，重复调用返回 `ErrDeliveryObserved`；非法输入不消耗资格。动作包括本条全部有限尝试、退避和真实defer，耗时不含排队；返回值只是宿主对实际投递的声明，观察层不自行调用渠道或证明送达。

最终结果固定为 `accepted`、`timeout`、`unavailable`、`rate_limited`、`rejected`、`authentication`、`invalid_request`、`other`、`panic`、`shutdown`。未知声明归为 `other`，`DeliveryOutcomeForErrorKind` 只映射稳定错误分类。上下文已取消也不会抹去已领取消息的终态责任，由动作给出最终结果。动作未实际退出前，渠道的 `Open` 保持在途；终态和完整时长先发布，在途随后归还。原panic与Goexit沿原栈展开，全部defer退出后计为 `panic`，观察层不提供异常隔离或强制结束。

`IgnoreDelivery` 供没有业务实现时一次消费已领取消息的共享处理资格，不调用渠道、不造在途或完成失败计数。消息所有副本随后不能再观察或投递，避免稍后初始化后补发旧消息。

原队列 `Snapshot` 同时包含每渠道的真实在途、事件与结果累计、以及按结果聚合的完整时长。分布为十五个有限上界及一个无限桶，有限上界从500微秒到30秒，可由 `DeliveryLatencyBounds` 读取独立副本。次数、非累积桶及纳秒总和使用uint64饱和累计，保留显式饱和事实。队列关闭不撤销已领取消息的原观察资格。

## 中立指标出口

`NotificationProducer.MetricsSource` 从同一私有队列状态构造 `QueueMetricsSource`，直接实现 [nametrics-core](../nametrics-core/README.md) 的 `Reader`，可交给Collector及宿主显式挂载的 [nametrics-http](../nametrics-http/README.md)。没有后台采样、全局安装、网络I/O或关闭权转移。

| 名称 | 类型 | 固定标签 |
| --- | --- | --- |
| `nanotify_enqueued_total` | counter | provider、event |
| `nanotify_dropped_total` | counter | provider、event、reason |
| `nanotify_deliveries_total` | counter | provider、event、outcome |
| `nanotify_delivery_duration_seconds` | histogram | provider、outcome |
| `nanotify_queue_depth` | gauge | 无 |
| `nanotify_queue_capacity` | gauge | 无 |

每渠道52个结构样本及222条完整展开序列，另有两个队列gauge；32渠道共7106条序列。完整零值域也占预算，目录、标签域、快照复制与Prometheus正文预算独立校验，不截断后伪装完整交付。快照来自原队列同次控制锁，关闭后仍可读取，修改公开元数据或返回样本不改变原观察域。counter与桶保留完整uint64，耗时sum以纳秒总和转换为float64秒；其它实现可能先按微秒累计，不承诺跨语言亚微秒sum相同。

等待深度只包含未领取消息，真实在途保留在 `Snapshot.Providers[].Open`，六族协议没有额外在途gauge。直接 `Notify` 不自动进入队列观察或此指标源。两个队列gauge没有队列标签，同一出口应只登记一个原队列；Collector拒绝重叠指标域，不能把多个队列静默合并。

当前组件提供消息、适配接口、进程直接入口、有界队列、完整投递观察与指标Reader、失败及预算合同，不创建worker、网络连接或自动配置装配。未实现持久送达、跨副本去重或与SQL事务共同提交，通知失败不能改写已确认的数据库结果。SQL与连接生命周期见 [natx](../natx/README.md) 和 [namapper-core](../namapper-core/README.md)。

通知渠道声明和统一预算可由 [napp](../napp/README.md) 从同一配置快照投影为显式计划，并建立受控命名实现登记和冻结目录；宿主可显式组合计划、登记与运行资源，或通过ServiceOptions.Notifications接入ServiceRunner的登记窗口和共享就绪屏障。

需要受管投递时，napp提供显式notification dispatcher及可选Service生命周期装配，约束真实并发、隔离单个执行异常并等待真实排干；nanotify-core自身仍不创建worker。
