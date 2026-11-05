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

`Snapshot()` 区分 Pending/PendingBytes、Accepted、Confirmed、Failed、Expired 和各种拒绝。正文预算不包含票据、SDK 缓冲、调用方保存的数据及单次编码临时空间；不提供整个进程的内存硬上限。当前全局 `InitBroadcast` 不自动转接到这个实例，接入者应显式持有和调用该 owner。

## 全局入口

`InitBroadcast(redisURL)` 安装进程级发布与订阅。它等待首次订阅最多五秒，超时仍返回 nil；首次成功也不代表后来一直连接。一次性初始化失败不能自然重试，当前全局入口没有实例化关闭或发布容量限制。

`Invalidate(ctx, scene, key)` 删除对应全局 L1 和 L2，并尽力发布该身份。广播接收仅删除指定 scene/key 的全局 L1，不重复删除 L2 或再次广播。非法消息被忽略，不执行猜测性失效。

独立 `LocalCache` owner 与全局 L1 是不同存储，当前全局接收端不会自动修改 LocalScene。多个 scene 共用同一个 L2 key 时，只通知一个 scene 不会清除其它别名；业务应避免这种别名或显式列出需要失效的全部身份。

普通失效不阻止此前已经执行的 loader 晚到回填。事务内不发布尚未提交的变更；`natx.AfterCommit` 可做非持久通知，可靠投递仍需持久意图和消费确认协议。

[缓存入口](README.md) · [分组缓存](GROUPED_CACHE.md) · [纯本地缓存](LOCAL_CACHE.md)
