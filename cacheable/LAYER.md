# Redis L2 缓存

`CacheLayer` 为完整 Redis key 提供有界 cache-aside：缓存命中直接交付，缺失或读取故障时共享回源，成功后按有限 TTL 尝试回填。每个调用者取得独立字节副本；等待取消与真实工作退出分开管理。

## 构造与容量

```go
config := cacheable.DefaultCacheLayerConfig()
config.CacheTTLSecs = 60
config.NullTTLSecs = 5
layer, err := cacheable.TryNewCacheLayer(client, config)
```

宿主处理构造错误后使用 `layer.GetOrLoad(ctx, key, loader)`，停止使用者后调用并等待 `layer.Close(shutdownContext)`，最后关闭自己拥有的 Redis client。构造不探测 Redis，也不安装全局 L1/L2。`NewCacheLayer(client, cacheTTLSecs, nullTTLSecs)` 使用相同默认容量，非法配置 panic；需要处理错误时使用 `TryNewCacheLayer`。

| 配置 | 默认值 | 接受范围与作用 |
| --- | --- | --- |
| `CacheTTLSecs` | 3600 | 1..31536000 秒，正常值 TTL；再加 0..1000 毫秒抖动 |
| `NullTTLSecs` | 5 | 1..31536000 秒，精确空值 TTL |
| `MaxInFlight` | 64 | 1..65536，覆盖实际读取、回源、回填和删除 |
| `MaxWaiters` | 1024 | 1..1048576，尚未返回的读取调用 |
| `MaxValueBytes` | 1 MiB | 1..64 MiB，缓存命中与回源交付上限 |
| `LoadTimeout` | 5 秒 | 大于零且最多 24 小时，从共享执行受理起计时 |

完整 key 最多 4096 字节，原文参与 Redis 身份和本 owner 单飞，不自动拼接 scene、tenant 或类型。同 key 的所有 loader 必须表达相同业务，不把短命事务、请求上下文或临时资源捕获到共享执行中。不同实例各有独立容量和单飞表；复制一个句柄则共享原状态。

## 数据与失败合同

值是原始字节，保持现有 Redis string 布局，不添加 envelope。精确空字节、`null`、`[]`、`{}` 使用短 TTL；JSON 空字符串、带空白的文本和其它字节使用正常 TTL。永久值、零 TTL 和负 TTL 不接受。类型化 JSON 编解码由上层负责，原始字节接口不把任意数据强制转成 JSON。

同 key 的并发等待者共享实际读取和加载。每个调用者按自己的 context 离开；共享执行使用独立 owner context，不继承第一位等待者的期限或值，晚到等待者也不延长原期限。全部等待者离开后，loader 仍有实际责任，后续同 key 调用不能绕过它重新执行。执行或等待容量耗尽立即返回对应错误，不额外排队。

loader 返回值在回填前复制，每个成功交付再独立复制；调用方修改自己的切片不会污染其它等待者或缓存。loader 返回切片在框架复制期间须稳定，不能交给另一个 goroutine 同时修改。

Redis 读取失败允许在容量内降级回源。loader 错误直接返回；panic 和 Goexit 转为独立错误，异常正文不泄漏。超大命中直接拒绝，不再回源；超大加载结果拒绝回填。缓存写入失败记录观测，不覆盖已经成功的业务结果；网络错误不证明 Redis 未写入。没有自动重试业务 loader。

`Delete(ctx, key)` 与加载共用执行容量，使用调用者期限、固定操作期限和 owner 取消。它不删除其它 scene，也不阻止已进入 loader 的迟到回填，不构成事务失效屏障。可靠失效仍需要持久意图和业务协议。

## 关闭与观测

`StopAdmission` 永久拒绝新调用并协作取消共享工作；`Wait(ctx)` 观察真实排干；`Close(ctx)` 合并两步。等待超时可以再次调用，所有复制句柄观察同一责任。handler、loader 的 defer、Redis 写入或删除实际返回前不能归还执行额度。不得从 loader 内同步等待自己的 owner 关闭。

取消前已发出的 Redis 写入可能最终成功，关闭不提供撤销远端写入的能力。关闭会阻止尚未进入的 loader，以及在已观察到取消后主动发起回填；宿主客户端必须保持到实际排干。

`Snapshot()` 提供当前 `Closed`、`InFlight`、`Waiters`、配置容量，以及累计 `Hits`、`ReadFailures`、`Loads`、`WriteSuccesses`、`WriteFailures`。这些 I/O 计数独立采集，不能作为同一时刻的原子业务事实或服务健康证明。

单值上限在驱动接收响应后检查，不限制 RESP 接收峰值、loader 自行分配、业务解码对象或调用者保留的副本；也没有跨多个 CacheLayer 的共享字节预算。缓存过期是本层副本寿命，不是数据源最大陈旧时间。

`Init(layer)` 成功后把 L2 关闭权移交全局两层实例，宿主改用 `CloseCache` 等待本地层与 L2 一起排干，不再单独关闭 layer。Init 失败不接管原 layer；重复安装、空值和已关闭来源明确拒绝。也可通过 `StartCacheRuntime` 同时构造两层，场景容量、值所有权和全局槽位规则见[两层实例](RUNTIME.md)。
