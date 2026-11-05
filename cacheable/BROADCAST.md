# 缓存失效广播

广播用于通知其它节点撤销可丢失的缓存副本。Redis Pub/Sub 不保留离线期间的消息，PUBLISH 成功也不是远端节点完成本地删除的回执；它不替代可靠 Outbox、事务提交证明或强一致缓存。

## 共享消息

频道固定为 `cacheable:invalidate`，正文为 UTF-8 JSON：

```json
{"scene":"users","key":"user:42"}
```

`InvalidationMessage`、`EncodeInvalidation` 和 `DecodeInvalidation` 使用与当前 Rust 消息类型相同的 `scene`、`key` 字段。身份保留原文，允许空字符串、Unicode 和分隔符，不执行 trim、大小写转换或 Unicode 归一化。JSON 的转义写法可以不同，接收后身份必须一致；这里没有要求正文具有唯一 canonical 编码。

scene/key 必须恰好各出现一次，且都是字符串。缺失、null、错误类型、错误大小写、重复身份字段、无效 UTF-8、孤立 UTF-16 surrogate、多个根值及非对象正文会拒绝。未知字段允许并忽略，不扩大为其它协议的默认解码规则。

Go 限制单条正文不超过 `MaxInvalidationBytes`（64 KiB），scene 与 key 原文合计不超过 `MaxInvalidationIdentityBytes`（32 KiB）。转义后的正文也检查上限。边界检查不限制 Redis 驱动在取得正文之前的响应缓冲；超限的其它语言消息不进入本地删除操作。

不识别 `scene|key` 形式。混用该形式的节点不会与 JSON 节点互相完成失效，迁移时统一编码并为过渡期间的旧缓存提供 TTL 或显式清空策略。不能猜测分隔符身份后删除可能属于另一个业务键的内容。

## 有界发布 owner

`NewInvalidationPublisher(sender, config)` 创建独立发布 owner，sender 只需提供 `Publish`，不把关闭客户端的权限交给缓存。构造仅验证本地配置，不证明连接可用、PUBLISH 权限或订阅状态。配置可从 `DefaultInvalidationPublisherConfig()` 取得：

| 配置 | 默认值 | 有效范围与含义 |
| --- | --- | --- |
| `MaxPending` | 1024 | `1..65536`，排队和实际发送共同占用 |
| `MaxPendingBytes` | 4194304 | `1..1073741824`，冻结 JSON 正文字节 |
| `PublishTimeout` | 3 秒 | 大于零且不超过一分钟，从入队起计时 |

`TryPublish(message)` 只校验并入队，返回 `InvalidationTicket`。数量或字节预算满时返回 `ErrInvalidationFull`，关闭后返回 `ErrInvalidationClosed`，不会在队列之外再启动等待 goroutine。消息在受理时编码并冻结，不因调用者随后改变输入结构而变化，也不自行执行本地失效。

`ticket.Wait(ctx)` 可以重复观察。成功返回 Redis 确认的接收者数量，零也是成功确认；它不是远端失效完成数。等待者取消不撤销发送或释放额度。发送返回错误时 `ErrInvalidationPublish` 表示失败或未确认，消息可能已经到达其它节点；发布 owner 不自动重试，底层客户端的重试和 I/O 期限仍由宿主配置。重复通知应按失效操作的幂等语义处理。

发送总期限从受理时固定，队列等待不会延长它。消息在发送前已经过期时，票据返回 `ErrInvalidationExpired`，不再调用 Redis。若客户端忽略 context，仍保留实际调用和容量到它退出；晚到的确定发布回执会按回执记录，不能用本地期限把已确认的副作用改成未发送。客户端 panic/Goexit 分别记录稳定异常，原始 panic 正文不进入票据。

`StopAdmission()` 停止新受理并处理全部已受理票据，`Wait(ctx)` 等待发送循环真实退出，`Close(ctx)` 合并两者。等待超时后可再次等待，不丢弃队列；宿主在 Wait 成功后才撤下借用的客户端。票据仍保留各自结果，owner Close 成功表示责任已全部裁决，不表示每条发布都成功。

`Snapshot()` 区分 Pending/PendingBytes、Accepted、Confirmed、Failed、Expired 和各种拒绝。正文预算不包含票据、SDK 缓冲、调用方保存的数据及单次编码临时空间；不提供整个进程的内存硬上限。独立构造不会安装全局入口，接入者应显式持有和调用该 owner。

## 独立订阅 owner

`NewInvalidationSubscriber(ctx, client, config, handler)` 只有收到精确频道的首次 SUBSCRIBE 确认且启动期限未到，才返回成功。准备失败先关闭派生连接，不记住失败，可以再次构造。传入的单节点 `*redis.Client` 只作为连接配置模板，要求启用 `ContextTimeoutEnabled` 并设置正的连接、读取和写入期限。订阅 owner 复制其 Options 并创建专用客户端，关闭时不关闭原客户端；不会继承通过 AddHook 注册的监控或命令 hook。Options 引用的拨号器、认证回调及 TLS 配置须保持有效且不可并发改写，直到订阅排干。

专用客户端禁用命令重试、空闲预建连接，真实 socket 和正在拨号共同最多占一份。原始 socket 独立登记，握手失败、传输错误及迟到拨号也必须收尾；关闭结果不只依赖驱动状态标记。socket Close 返回错误时保留失败并禁止该连接 owner 继续拨号，Wait 不把它报告为成功关闭。

配置从 `DefaultInvalidationSubscriberConfig()` 取得：

| 配置 | 默认值 | 有效范围与含义 |
| --- | --- | --- |
| `MaxPending` | 128 | `1..65536`，排队与实际回调共同计数 |
| `MaxPendingBytes` | 4194304 | `1..1073741824`，收到的 JSON 正文字节 |
| `ConnectTimeout` | 3 秒 | 正值、最多一分钟，单次准备与心跳写入预算 |
| `HeartbeatInterval` | 1 秒 | 正值、最多一分钟，专用连接 PING 周期 |
| `SilenceTimeout` | 3 秒 | 至少两倍心跳周期、最多五分钟，无实际返回证据的宽限 |
| `ReconnectDelay` | 1 秒 | 正值、最多一分钟，连接失败后的可取消固定退避 |
| `HandlerTimeout` | 3 秒 | 正值、最多一分钟，从本地接纳时起覆盖排队与回调 |

专用接收与心跳独立于串行回调。数量或字节满时丢弃新广播并增加 `DroppedFull`，无效正文增加 `Invalid`。回调使用独立 context，不继承构造 context 的值或取消；原始期限耗尽且尚未执行时记录 `Expired`。panic/Goexit 或业务错误记入 `HandlerFailed`，不重放。忽略 context 的回调仍占实际容量，直到正文和 defer 退出；回调不得派生无人接管的工作。

`Snapshot().Subscribed` 表示当前连接已经确认，且最近一次实际返回证据尚在静默宽限内。连接错误撤销该状态，重新确认后增加 `Generation`。空闲时通过 PONG 续期观察，PING 写入成功本身不算收到证据；故障发现存在配置限定的观察窗口。`Disconnects`、`ConnectFailures`、`LastObservation` 和拒绝计数用于判断降级。重连不会重放断线期间的广播，Subscribed 也不是所有节点保持一致的证明。

handler 明确选择目标存储。例如将 `local.Invalidate` 传入构造器，仅删除该 `LocalCache` 已登记场景中的精确身份。未知场景不扩展注册表，不操作全局 L1/L2，不再次发布。已登记场景遵守自己的 key 长度、操作容量与关闭门禁；失败可从订阅快照观察。它不会自动删除同 key 的其它 scene。

`StopAdmission()` 立即停止新接纳与重连，已接纳回调按原始预算收尾；`Wait(ctx)` 等待接收、心跳、派生连接关闭及实际回调全部结束，`Close(ctx)` 合并两者。等待超时可重复等待，不能据此先关闭回调借用的缓存或 Redis 客户端。专用连接关闭失败由 Wait 返回 `ErrInvalidationSubClose`；`Drained` 只表明循环责任已退出。回调内不能同步等待自己的 owner。

正文预算不涵盖 Redis SDK 接收缓冲、JSON 解码临时空间和 handler 自身的分配。这个入口是可丢失的尽力通知，不提供持久补偿或跨进程确认。handler 的失效门禁由目标存储决定：LocalCache 的精确删除和 CacheRuntime 的物理 key 删除均撤销本地原写入权，但不撤销 L2 写入。

## 全局入口

`StartBroadcast(ctx, redisURL, config)` 以 `DefaultBroadcastConfig()` 为基础组合发布和订阅 owner，返回 `BroadcastRuntime`。首次真实订阅确认后成功；启动失败先回收部分资源，再释放全局槽位以便重试。正在准备、运行或排干时再次安装返回 `ErrBroadcastBusy`，不静默替换旧实例。

广播实例拥有自己的客户端和最多两份真实 socket/拨号责任，发布与接收各有独立执行/队列预算。禁用 SDK 命令重试，使用配置限定连接和 I/O 期限；URL 中相应选项不能扩大这些预算。它不接管 `CacheLayer` 的客户端，不接管全局 L1 的加载或刷新。

`runtime.TryPublish(message)` 返回可等待票据；旧实例停止后永久拒绝，不能借用后来实例的发布权限。运行中订阅断线会撤销快照 Ready，但允许既有发布端继续尽力通知其它节点；若业务要求订阅降级时暂停读流量，由宿主决定。`GlobalBroadcastSnapshot()` 返回当前实例快照及是否存在，包含 Preparing、Ready、Stopped、Drained 和两类 owner 的计数。Ready 依赖当前订阅证据，不使用历史首次确认代替健康。

`runtime.StopAdmission/Wait/Close` 保留同一份收尾。准备阶段停止会取消连接准备；迟到成功不能重新开放入口。接收、心跳、已受理发布/回调退出之后，才关闭自有客户端和原始 socket；关闭成功才释放槽位。关闭失败保留 CloseFailed 与槽位，重复 Wait 返回同一失败，不允许叠加新全局资源。观察超时不会提前放弃责任，旧句柄重复关闭也不影响新实例。

`InitBroadcast(redisURL)` 是默认配置和五秒启动预算的便捷入口，配对 `CloseBroadcast(ctx)` 收尾。超时或订阅失败现在返回错误；重复安装返回 `ErrBroadcastBusy`。宿主须处理这些结果，不能沿用忽略初始化错误或用重复 Init 代替状态查询的装配方式。CloseBroadcast 作用于调用时观察到的实例；无实例时成功，等待超时后可再次调用。

`Invalidate(ctx, scene, key)` 删除全局实例所有场景中同 key 的 L1 副本和 L2，再向当前实例有限队列尽力提交该身份；未安装广播时只执行本地与 L2 删除。其返回值不等待广播票据，发布拒绝和结果从当前快照观察。广播接收按物理 key 删除全局实例所有场景的同 key 副本，不重复删除 L2 或再次广播。非法消息被忽略并计数，不执行猜测性失效。

独立 `LocalCache` owner 与全局 L1 是不同存储，当前全局接收端不会自动修改 LocalScene。全局缓存及 CacheRuntime 在有限场景表内删除同 key 的全部别名，即使消息 scene 未在本实例注册也生效。仅按精确 scene 接收的其它客户端需要发送方逐一通知相关身份，或避免跨场景共用 key；线格式保持不变，不意味着其它接收端自动取得同样语义。

全局接收适配冻结调用时的缓存实例，通过其本地操作门禁删除；关闭中的实例会拒绝新操作，不借用后来安装的缓存。宿主先等待 `CloseBroadcast` 成功，再调用 `CloseCache`，最后关闭缓存借用的 Redis。广播槽位和缓存槽位各自排干，任一不存在都不能证明另一方已经退出。

全局接收撤销目标 key 的本地原写入权，正文和 defer 仍持实际责任到退出；已经执行的 L2 loader 仍可能晚到写回 Redis，后续新读也可能重新取得该值。事务内不发布尚未提交的变更；`natx.AfterCommit` 可做非持久通知，可靠投递仍需持久意图和消费确认协议。

[缓存入口](README.md) · [分组缓存](GROUPED_CACHE.md) · [纯本地缓存](LOCAL_CACHE.md)
