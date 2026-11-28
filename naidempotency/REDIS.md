# Redis响应重放

`RedisIdempotencyStore`在共享Redis中提供带TTL的首次占位与完成响应重放。它实现`IdempotencyStore`，不与业务SQL原子提交，也不提供Exactly-once。Redis持久化、复制、故障转移及数据丢失边界由部署负责；强业务幂等使用同数据库事务和业务唯一约束，见[MySQL适配](MYSQL.md)。

## 构造和所有权

```go
client := redis.NewClient(&redis.Options{
    Addr: redisAddress,
    MaxRetries: -1,
    ContextTimeoutEnabled: true,
    DialTimeout: 3 * time.Second,
    ReadTimeout: 3 * time.Second,
    WriteTimeout: 3 * time.Second,
})
store, err := naidempotency.NewRedisIdempotencyStore(naidempotency.RedisConfig{
    Client: client,
    InFlightTTL: 5 * time.Minute,
    CompletedTTL: 24 * time.Hour,
    MaxOperations: 32,
    MaxResponseBytes: 64 << 10,
    AllowedHeaders: []string{"content-type", "x-result"},
})
if err != nil {
    return err
}
```

宿主配置地址、认证、TLS及连接池，并保持客户端存活；store不接管Close、不启动后台任务、不安装全局实例。构造只校验及冻结策略，不PING、不探测ACL或写入记录。凭据和日志manager由宿主管理。

使用 `Client` 借用单节点 `*redis.Client`，或使用 `ClusterClient` 借用原 `*redis.ClusterClient`，两者选一。实际节点须关闭命令重试并启用 `ContextTimeoutEnabled`，拨号及读写期限为正。单节点构造时设置 `MaxRetries: -1`，go-redis 将其规范化为 0。操作使用原上下文和期限，宿主保持客户端选项不变。

Cluster 从原拓扑按完整键选择当前主节点，然后直接在该连接池发送单键命令。每次选址复验实际节点的传输选项。遇到 `MOVED`、`ASK` 或 `READONLY` 时，原 Cluster 刷新后续拓扑，当前命令按原错误结束。迁移及故障转移期间，调用端仍需按未确认结果处理，原命令没有跨节点自动重发。

两档TTL必须至少1ms，按毫秒向下取整，最大受Go time.Duration正值范围约束。没有隐式默认TTL。MaxOperations为1至1024，覆盖已受理的真实命令、解析和最终日志；满时立即ErrCapacity。MaxResponseBytes为0至1MiB，0只允许空正文，header沿[核心策略](README.md)。这些是本store的预算，不限制客户端其它使用者、Redis服务器内存、磁盘或调用者已经保留的输入/响应副本。

宿主可以在同一组件内创建客户端、构造store并用`Provide[IdempotencyStore]`登记小接口，消费者在Handle.Use内同步使用，最后由该owner关闭客户端。先保护入口、等待全部使用及日志真实退出，再关闭客户端和日志。不得保存从其它组件Handle.Use中取得的原始Redis客户端。

## 共享键和值

RedisKey按tenant、subject、route、client key四段原样编码；每段最多1024字节，须为合法UTF-8，空段和NUL保留，不trim、不改变大小写或归一化Unicode。宿主必须另行认证并冻结四段身份，client key本身不是租户授权。

- 全部段都不含U+001F时，键为idem:加四段原文，以U+001F分隔。
- 任一段含U+001F时，键为idem:v2:加小写SHA-256十六进制；摘要输入按顺序为每段的u64大端字节长度和该段UTF-8字节。

所有命令使用完整原始键，不追加客户端namespace、source或qualifier。不同语言须保持相同四段身份及编码；RedisKey可用于宿主配置权限与观测，但组件日志不输出它。连接到另一物理Redis或DB不会自动迁移已有证据。

| 记录 | 原始二进制格式 |
| --- | --- |
| 在途 | 状态0一字节、fingerprint32字节、lease16字节，合计49字节 |
| 完成 | 状态1一字节、fingerprint32字节、状态码u16小端、header JSON长度u32小端、JSON、正文原字节 |

header为共享小写name/value JSON数组，保留重复项及顺序，空列表为[]。正文不是JSON或Base64，不经过文本转换。

## 裁决和失权

Begin只发送一次SET NX PX。确认取得占位才返回FirstExecution；已存在时读取并区分同指纹在途、同指纹完成重放或指纹冲突。SET与读取之间过期时保守返回ConcurrentInFlight，不推导新执行权。下一次尝试必须使用新lease。

Complete和Abort通过单键Lua原子比较完整49字节原在途值。只有状态、指纹和lease全部相同时，Complete才保存完成响应并设置CompletedTTL，Abort才删除原值；完成态和新owner不会被旧令牌覆盖或删除。脚本回执必须明确为0或1，其它类型或数值拒绝。0只表示没有确认持有原在途记录，不表示业务已补偿。

InFlightTTL必须覆盖最长实际处理时间。到期删除只是允许新请求重新占位，不会取消旧业务；Redis键消失后，新的请求指纹也可能取得首次资格。CompletedTTL定义重放窗口，过期后同样可能重新执行。HTTP取消、观察超时、进程退出和响应失败都不会自动Abort；宿主只有在确认原业务不会迟到产生副作用后才能主动释放占位。

每次调用都必须检查裁决、bool及error。Redis状态不能为SQL、消息发送或外部HTTP副作用提供同事务保证；在途令牌也不能代替业务数据面的fencing。

## 有界读取和未确认结果

已存在记录通过同一个Lua中的STRLEN与GET检查总长，防止长度检查与读取之间的换值绕过上限。Complete/Abort也先限制原在途长度再比较。读取后验证状态、长度、小端字段、正文预算、严格header JSON和当前白名单；损坏或超限返回ErrRedisCorrupt，不能退化成首次执行。该限制约束客户端返回和解析大小，不代表服务器内部计算成本或整个进程内存的精确预算。

存储和传输错误默认只显示ErrRedisBackend固定摘要；errors.Is/As及Unwrap保留授权宿主读取原原因的能力。命令回包丢失时，Begin交付零裁决，Complete/Abort返回false和错误；远端仍可能已经占位、完成或删除。组件不自动重发、补偿或清空证据，不能根据错误无条件重复业务。

context在发送前已经结束时不发命令。已经确认的状态不会因后续取消或日志异常撤销；日志尚未退出时仍占用操作名额。panic或Goexit可能让调用者拿不到已经确认的结果，宿主按未确认结果处理，不能直接重复业务。诊断仅使用固定有界分类，不记录键、租约、正文、连接材料或任意错误原文。

ACL 须允许原始 SET、EVAL 以及脚本内 GET、STRLEN、SET 和 DEL，并匹配完整键空间。Cluster 还需要原拓扑来源所用的查询权限。权限或拓扑变化会在实际操作中失败关闭。应用级命名配置见 [应用生命周期](../napp/README.md)。
