# nanotify-core

渠道中立的离散通知合同：把数据库慢执行、执行错误与连接获取超时转换为有界只读消息，并要求业务显式声明安全重试证据。业务实现 `Notifier` 调用自己的通知微服务，自行选择协议和鉴权。

导入 `nasa/nanotify-core`，Go package 标识符为 `nanotify_core`。

## 消息与内容边界

`NewNotification` 冻结 `NotificationFields`，事件为 `slow_sql`、`execution_error`、`acquire_timeout`，严重程度为 `info`、`warning`、`error`、`critical`。输入零值的事件与严重程度分别为 `slow_sql`、`warning`；不要求非空业务标识，也不自动生成身份、时间或消息ID。`OccurredAtUnixMS` 为 Unix epoch 毫秒，`Duration` 为事件的数据库活跃时长或连接等待时长，不能包含通知排队和投递耗时。

普通文本上限128个Unicode字符、方法512个、SQL模板4096个。控制字符及方向覆盖字符U+202A至U+202E、U+2066至U+2069替为空格，超长时以省略号替代末字符。14个文本字段合计至多6144个字符。清理只限制字符与结构注入，不识别秘密：调用方必须排除凭据、绑定参数、原始错误和数据库响应，仅在明确允许时提供SQL模板。

`BoundedText` 接受0至4096的上限，零返回空串。它只读取保留前缀，拒绝其中的非法UTF-8，不扫描被截断的尾部。Go字符串可含非法UTF-8，负时长和未知事件、严重程度也会被拒绝；`time.Duration` 的范围以Go类型为准。

`Fields` 显式交付字段副本及独立的可选指针，nil与显式空串不同。构造输入、返回副本的后续修改不改变消息。`Notification` 可共享，不持有原始大尾部；零值尚未构造，读取会失败。普通格式化与slog只展示固定类型名，JSON不自动输出私有字段。需要输出到渠道时由业务通过 `Fields` 映射自己的协议，禁止把显式字段副本直接交给普通诊断日志。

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

当前组件提供消息、适配接口、失败与预算合同，不创建队列、worker、进程注册表、网络连接或自动配置装配。调用方负责直接调用的期限、异常和真实退出；context取消不等于业务代码已退出。未实现持久送达、跨副本去重或与SQL事务共同提交，通知失败不能改写已确认的数据库结果。SQL与连接生命周期见 [natx](../natx/README.md) 和 [namapper-core](../namapper-core/README.md)。
