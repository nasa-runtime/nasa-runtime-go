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

## 全局入口

`InitBroadcast(redisURL)` 安装进程级发布与订阅。它等待首次订阅最多五秒，超时仍返回 nil；首次成功也不代表后来一直连接。一次性初始化失败不能自然重试，当前全局入口没有实例化关闭或发布容量限制。

`Invalidate(ctx, scene, key)` 删除对应全局 L1 和 L2，并尽力发布该身份。广播接收仅删除指定 scene/key 的全局 L1，不重复删除 L2 或再次广播。非法消息被忽略，不执行猜测性失效。

独立 `LocalCache` owner 与全局 L1 是不同存储，当前全局接收端不会自动修改 LocalScene。多个 scene 共用同一个 L2 key 时，只通知一个 scene 不会清除其它别名；业务应避免这种别名或显式列出需要失效的全部身份。

普通失效不阻止此前已经执行的 loader 晚到回填。事务内不发布尚未提交的变更；`natx.AfterCommit` 可做非持久通知，可靠投递仍需持久意图和消费确认协议。

[缓存入口](README.md) · [分组缓存](GROUPED_CACHE.md) · [纯本地缓存](LOCAL_CACHE.md)
