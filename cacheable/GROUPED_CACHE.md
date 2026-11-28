# Redis 分组缓存

分组缓存把一个业务组保存在一个 Redis Hash 中，提供 cache-aside 读取和显式失效。`ManagedGroupedCache` 为读取、回源和失效提供执行容量、独立等待取消与持续关闭责任；基础入口 `GroupedCache` 提供相同的存储协议，生命周期由调用方管理。字段 TTL 用于限制单次回填的保留时间。

## 受管入口

使用 `DefaultManagedGroupedCacheConfig()` 取得有限默认值，按业务负载调整，再以 `NewManagedGroupedCache(ctx, client, config)` 构造。构造阶段验证配置并执行必要的字段 TTL 探测，成功后才开放调用。启动 context 只约束准备过程，不是长期运行 context；Redis 客户端由宿主拥有。

| 配置 | 默认值 | 有效范围与含义 |
| --- | --- | --- |
| `BackstopTTLSecs` | 3600 | `0..31536000` 秒；零允许永久字段 |
| `MaxInFlight` | 64 | `1..65536`；实际读取、回源、回填和失效合计 |
| `MaxWaiters` | 1024 | `1..1048576`；尚未返回的 GetOrLoad 调用 |
| `MaxValueBytes` | 1048576 | `1..67108864` 字节；每个命中或回源结果的交付上限 |
| `LoadTimeout` | 5 秒 | 大于零且不超过 24 小时；从受理起计时 |

同一 owner 内，相同 group/field 共享一次实际读取与回源。身份原文合计最多 4096 字节；相同身份的 loader 必须代表相同数据与授权范围。不同租户或权限视图应使用不同身份，不能靠调用者 context 中的身份值区分同一缓存项。容量满时立即返回 `ErrGroupedCacheFull` 或 `ErrGroupedWaitersFull`；执行容量已满时仍可加入已有单飞，但等待容量同样适用。

共享执行使用 owner 的 context，不继承首位调用者的期限或 context 值。调用者取消只退出自己的等待；全部等待者离开也不取消共享加载。共享期限到达或 owner 停止时，等待者可以先得到取消错误，实际 Redis 调用、loader 和其 defer 仍占执行额度直到退出，迟到返回不重新开放同一身份的第二次加载。

loader 应遵守传入 context，不能捕获请求事务、请求 body 等短命资源，也不能派生无人接管的后台工作。加载结束时已取消的结果不进入新的回填；已经发送的 Redis 命令可能执行成功，不能用本地超时推断没有写入。Redis 驱动的 I/O 期限和重试由宿主管理，忽略 context 的实现仍可能延迟真实排干。

回源成功后先复制字节再回填，每个等待者再获得独立副本。loader 返回切片在本次共享执行结束前须保持稳定，不能与复制并发修改。超限结果返回 `ErrGroupedValue`；命中过大的已有字段不会被自动删除或重新回源。该限制不约束 loader 自行分配的内存、Redis 响应接收峰值或调用者在返回后保留的副本，不是整个进程的总字节预算。

loader panic 和 Goexit 分别返回 `ErrGroupedExecutionPanic`、`ErrGroupedExecutionExited`，不公开原始 panic 正文，不自动重放 loader。异常或解锁未确认时，Redis 短锁可能留到租期结束。

`InvalidateField` 和 `InvalidateGroup` 同样计入执行容量。受管入口的组失效只删除给定组，不登记或展开关联组。删除确认不构成与旧 loader 的回填顺序屏障；需要强一致失效时仍需业务版本或条件写协议。

## 关闭与观察

先停止调用者，再调用 `StopAdmission()` 和 `Wait(ctx)`，或直接调用 `Close(ctx)`。停止永久拒绝新调用并取消共享执行；所有句柄副本共享这一状态。Wait 本身不停止准入，也不因暂时空闲而提前报告关闭完成。Close 等待全部实际执行和当前结果交付结束；本次等待超时后可再次等待，同一关闭责任持续存在。不要从 loader 内同步等待包含自己的 owner 关闭。

`Snapshot()` 的 `InFlight` 包括尚未退出的 Redis 命令、回源、回填和失效；`Waiters` 是仍占用等待容量的读取调用。`Closed` 表示已停止准入，不能替代 Wait 成功。`Writes` 是独立采集的回填统计。宿主只在 Wait 成功后关闭本 owner 借用的依赖，并确认其它使用者也已退出。

## 基础入口与 Redis 能力

直接使用基础入口时，在开放业务流量前使用 `PrepareGroupedCache(ctx, client, ttlSeconds)`，传入由宿主拥有的 Redis 客户端和有期限的启动 context。返回错误时不继续安装该缓存，也不关闭借用客户端。

`GetOrLoadGroupedJSON` 对同一 Redis Hash 字段使用类型化 JSON。旧正文无法解码时按未命中处理，复用组内单飞和跨节点短锁，再用回源结果回填。合法空值与空列表同样缓存。调用同一字段的所有业务须使用兼容 JSON 类型。

`TryNewGroupedCache` 只做本地配置校验，随后可显式调用 `VerifyFieldTTL`。保留的 `NewGroupedCache` 同样只校验配置，但非法配置会 panic。构造结果必须共享指针，不得复制使用后的值。

TTL 秒数允许 `0..31536000`，即最多 365 天。负值和超界值在发送命令前拒绝。零 TTL 明确允许永久字段，探测不访问 Redis；业务自行管理字段数量和清理。

正 TTL 要求 Redis 7.4+ 的 hash field expiration 能力。启动探测在 `cache:field-probe:go:<随机串>` 上实际执行写入、安装过期、观察 TTL 和清理，不靠服务端版本字符串推断能力。该键若已存在会被拒绝，不覆盖已有内容。宿主 ACL 需要允许此探针键上的 `EVAL`、`EXISTS`、`HSET`、`HDEL`、`HPEXPIRE`、`HPTTL`、`DEL`。探测成功仅证明当时命中的节点和探针键权限，不代表全部集群分片、业务键权限或以后仍然可用。

业务读取使用 `HGET`；回源竞争使用 `SET NX PX`，释放使用 `EVALSHA` 或 `EVAL` 并在脚本内比对 `GET` 后 `DEL`；正 TTL 回填需要 `EVAL` 及 `HSET`、`HDEL`、`HPEXPIRE` 权限。字段失效使用 `HDEL`，组失效使用 `DEL`。客户端重试、网络期限和集群路由由宿主配置。

## 回填及失败语义

每次正 TTL 回填以同一 Lua 完成 HSET 和 HPEXPIRE，TTL 为配置秒数乘 1000，再加 `0..1000` 毫秒随机抖动。每次写入重新计时，不沿用旧值的到期点，也不延长其它字段的期限。

Redis Lua 不提供事务回滚。因此写入前先确认 HSET 与 HDEL 权限；过期设置失败时，在同一脚本中删除本次写入的字段。没有删除权限时拒绝覆盖。过期失败不会保留旧值；同组其它字段不受补偿删除影响。不支持字段过期时，正 TTL 写入失败，不降级为永久缓存。

`GetOrLoad` 在缓存读取失败时允许回源。loader 失败直接返回错误，不回填；loader 成功时缓存写入失败不覆盖业务数据，受管入口还需通过执行期限和结果大小检查。基础入口的 `Stats().WriteSuccesses` 统计得到确认的回填，`WriteFailures` 统计失败或未确认的回填，不包含读取、loader 错误、探测及显式失效。受管入口通过 `Snapshot().Writes` 提供相同统计。两个计数独立采集，不能用它们推导原子快照。

响应丢失可能发生在服务端已经完成回填之后，所以 `WriteFailures` 不等于“没有写入”。原子脚本仍保证已执行的正 TTL 回填带有期限。缓存层不会因该错误重放 loader；底层客户端可能按宿主配置重试命令。

## 值、失效与并发边界

Go 接口接收和返回原始字节，不验证 JSON。若与 Rust 等其它客户端共享字段，业务需共同约定编码；Go 的 nil loader 结果转换为空字节，不能自动代表其它语言的 JSON `null`。

本地单飞身份为 `<group 的十进制字节长度>:<group><field>`，Redis 短锁键为 `sf:lock:` 加该身份，与当前 Rust GroupedCache 相同。长度按字节计量，不按字符数，也不执行 Unicode 归一化；UTF-8 名称中可以包含冒号。Hash 的业务 group/field 原文不变。

例如 `(a::b, c)` 与 `(a, b::c)` 分别编码为 `4:a::bc` 与 `1:ab::c`，不会共享结果。`Field(parts...)` 仍按冒号连接业务片段，既不校验也不转义；使用该辅助函数时，每段不得含 SEP，字段组成规则由业务另行固定。

使用旧 `sf:lock:<group>::<field>` 布局的节点不会和当前布局争用同一把短锁。混合部署期间可能增加重复回源；需要一致削峰域时先排干旧调用并统一布局。两种布局均不提供业务唯一执行，不因等待旧锁到期而取得该保证。

进程内单飞合并同一身份的在途调用。跨进程短锁租期为 3 秒，竞争失败后最多轮询约 1 秒再自行回源。因此它只降低重复加载，不提供业务唯一执行，也不能作为库存、幂等账本或授权事实。

基础 `GroupedCache` 的调用等待使用共享同步结果，跟随者不能独立通过 context 取消等待；loader 使用合并发起者的 context。基础入口没有统一的 loader 数量预算和关闭流程。共享结果字节不提供独立可修改副本，调用方应按只读值使用。需要独立取消、容量与结果副本时使用受管入口。

两种入口的 `InvalidateField` 都不阻止旧 loader 晚到回填。基础入口的 `RegisterClearRef` 只登记一层关联，其 `InvalidateGroup` 将源组与直接关联组去重后发送 DEL，不递归遍历；Redis Cluster 中多键 DEL 必须满足同槽约束。
