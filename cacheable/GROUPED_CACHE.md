# Redis 分组缓存

`GroupedCache` 把一个业务组保存在一个 Redis Hash 中，提供 cache-aside 读取、字段失效和直接关联组失效。业务写入后显式失效维护新鲜度，字段 TTL 用于限制单次回填的保留时间。

## 初始化

推荐在开放业务流量前使用 `PrepareGroupedCache(ctx, client, ttlSeconds)`，传入由宿主拥有的 Redis 客户端和有期限的启动 context。返回错误时不继续安装该缓存，也不关闭借用客户端。

`TryNewGroupedCache` 只做本地配置校验，随后可显式调用 `VerifyFieldTTL`。保留的 `NewGroupedCache` 同样只校验配置，但非法配置会 panic。构造结果必须共享指针，不得复制使用后的值。

TTL 秒数允许 `0..31536000`，即最多 365 天。负值和超界值在发送命令前拒绝。零 TTL 明确允许永久字段，探测不访问 Redis；业务自行管理字段数量和清理。

正 TTL 要求 Redis 7.4+ 的 hash field expiration 能力。启动探测在 `cache:field-probe:go:<随机串>` 上实际执行写入、安装过期、观察 TTL 和清理，不靠服务端版本字符串推断能力。该键若已存在会被拒绝，不覆盖已有内容。宿主 ACL 需要允许此探针键上的 `EVAL`、`EXISTS`、`HSET`、`HDEL`、`HPEXPIRE`、`HPTTL`、`DEL`。探测成功仅证明当时命中的节点和探针键权限，不代表全部集群分片、业务键权限或以后仍然可用。

业务读取使用 `HGET`；回源竞争使用 `SET NX PX`，释放使用 `EVALSHA` 或 `EVAL` 并在脚本内比对 `GET` 后 `DEL`；正 TTL 回填需要 `EVAL` 及 `HSET`、`HDEL`、`HPEXPIRE` 权限。字段失效使用 `HDEL`，组失效使用 `DEL`。客户端重试、网络期限和集群路由由宿主配置。

## 回填及失败语义

每次正 TTL 回填以同一 Lua 完成 HSET 和 HPEXPIRE，TTL 为配置秒数乘 1000，再加 `0..1000` 毫秒随机抖动。每次写入重新计时，不沿用旧值的到期点，也不延长其它字段的期限。

Redis Lua 不提供事务回滚。因此写入前先确认 HSET 与 HDEL 权限；过期设置失败时，在同一脚本中删除本次写入的字段。没有删除权限时拒绝覆盖。过期失败不会保留旧值；同组其它字段不受补偿删除影响。不支持字段过期时，正 TTL 写入失败，不降级为永久缓存。

`GetOrLoad` 在缓存读取失败时允许回源。loader 失败直接返回错误，不回填；loader 成功时缓存写入失败仍返回业务数据。`Stats().WriteSuccesses` 统计得到确认的回填，`WriteFailures` 统计失败或未确认的回填，不包含读取、loader 错误、探测及显式失效。两个计数独立采集，不能用它们推导原子快照。

响应丢失可能发生在服务端已经完成回填之后，所以 `WriteFailures` 不等于“没有写入”。原子脚本仍保证已执行的正 TTL 回填带有期限。缓存层不会因该错误重放 loader；底层客户端可能按宿主配置重试命令。

## 值、失效与并发边界

Go 接口接收和返回原始字节，不验证 JSON。若与 Rust 等其它客户端共享字段，业务需共同约定编码；Go 的 nil loader 结果转换为空字节，不能自动代表其它语言的 JSON `null`。

进程内单飞合并同一身份的在途调用。跨进程短锁租期为 3 秒，竞争失败后最多轮询约 1 秒再自行回源。因此它只降低重复加载，不提供业务唯一执行，也不能作为库存、幂等账本或授权事实。

当前调用等待使用共享同步结果，跟随者不能独立通过 context 取消等待；loader 使用合并发起者的 context。此入口没有统一的 loader 数量预算和关闭流程。共享结果字节不提供独立可修改副本，调用方应按只读值使用。

`InvalidateField` 不阻止旧 loader 晚到回填。`RegisterClearRef` 只登记一层关联，`InvalidateGroup` 将源组与直接关联组去重后发送 DEL，不递归遍历；Redis Cluster 中多键 DEL 必须满足同槽约束。需要更强失效顺序时，应另行使用业务版本或条件写协议。
