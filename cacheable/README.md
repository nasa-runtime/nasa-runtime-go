# cacheable

提供 Ristretto 本地缓存、Redis cache-aside 与 Hash 分组缓存。导入 `nasa/cacheable`。缓存是可丢失的性能副本，不承担事务幂等、库存或授权事实。

## 缓存入口

| 入口 | 存储与编码 | 初始化 |
| --- | --- | --- |
| `LocalScene[T]` | 独立 owner 的纯本地 JSON 值，固定类型/TTL、有界回源与软刷新 | `NewLocalCache` 后 `RegisterLocalScene[T]` |
| `CacheScene[T]` | 独立两层实例，JSON 值所有权及两层实际排干 | `NewCacheRuntime` 后 `RegisterCacheScene[T]` |
| `Cached[T]` | 全局受管两层实例，固定场景合同与独立 JSON 值 | `StartCacheRuntime`，或 `Init(layer)` 移交独立 L2 |
| `CacheLayer.GetOrLoad` | 有界 Redis 字符串读取/回源，每次交付独立字节 | `TryNewCacheLayer(client, config)` 或默认容量的 `NewCacheLayer` |
| `GroupedCache.GetOrLoad` | Redis Hash 的 group/field 与原始字节 | `PrepareGroupedCache(ctx, client, ttlSeconds)` |
| `ManagedGroupedCache.GetOrLoad` | 同一 Hash 协议，有界共享执行与独立返回副本 | `NewManagedGroupedCache(ctx, client, config)` |

## 初始化与读取

全局两层入口用 `Cached[T](ctx, scene, key, refreshMs, expireMs, loader)`，通过 `StartCacheRuntime(client, config)` 安装并用 `CloseCache(ctx)` 收尾。场景名必须稳定，同名类型和刷新参数不一致会拒绝，注册表有界。毫秒硬过期必须为正且不超过 365 天；刷新为零时关闭，否则必须为正且早于硬过期。刷新失败退避为一秒与硬过期的较小值。CacheLayer 的秒级 TTL 由构造器校验为 1..365 天。

`Init(layer)` 使用默认本地配置，成功后将该 L2 的关闭权移交全局实例；调用方必须处理返回错误，成功后不再独立关闭 layer。重复安装或旧实例仍在排干时返回 `ErrCacheRuntimeBusy`，失败不关闭调用方持有的 L2。未安装时读取返回 `ErrCacheNotInitialized`。完整装配与迁移边界见[两层实例](RUNTIME.md)。

纯本地数据使用 `LocalCache` 和 `LocalScene[T]`。注册阶段检查同名类型、TTL 与刷新策略，全部场景共享条目/成本/操作/回源预算，每次读取独立解码，明确区分未命中、业务缺失与零值。GetOrLoad 在缺失时共享加载，GetRefresh 按软刷新窗口触发且失败不续期；等待者取消不撤销实际回源。StopAdmission/Wait/Close 保留排干责任，不安装全局缓存。详见[纯本地缓存](LOCAL_CACHE.md)。

L2 只使用传入完整 key，不自动包含 scene 或 tenant；调用方负责跨场景与租户隔离。容量淘汰允许再次加载，不能依赖命中证明某业务只执行一次。两层入口每次读取独立 JSON 解码值，修改返回的 map、slice 或指针字段不会污染其它读取者；自定义 JSON 方法仍由业务保证语义与有限执行。

独立 `CacheLayer` 的 GetOrLoad 为每位调用者复制原始字节；有限共享执行与请求等待分开，调用方取消不释放实际 loader。StopAdmission/Wait/Close 覆盖读取、回源、回填、删除及交付，复制句柄共享关闭状态，不关闭宿主 Redis。默认容量、缓存故障降级、TTL 与在途写入边界见 [L2 合同](LAYER.md)。

需要统一管理两层时，使用 `CacheRuntime` 和 `CacheScene[T]`。场景注册固定类型与刷新策略，读取交付独立值；L1 已结束但 L2 loader 仍在运行时，整体 Close 继续等待。ApplyInvalidation 可接独立订阅，按物理 key 清除本实例全部场景的同 key 副本。装配、关闭顺序及别名边界见[两层实例](RUNTIME.md)，不会自动替换全局 Cached 入口。

分组缓存以写后显式失效为主。正 TTL 回填与过期设置由同一 Lua 完成，过期失败删除本次字段；零 TTL 才允许永久字段。受管入口限制执行数、等待者和单值交付大小，等待者取消不撤销共享执行，Close 保留真实排干责任。启动探测、配置范围、权限、关闭顺序和失败语义见 [分组缓存合同](GROUPED_CACHE.md)。

## 写后失效与广播

`Invalidate(ctx, scene, key)` 清理全部本地场景中同 key 的副本和 L2，再向当前广播 owner 的有限队列尽力发布。`StartBroadcast` 返回可关闭的进程级 owner；`InitBroadcast(redisURL)` 使用默认配置，配对 `CloseBroadcast`。首次确认失败明确返回错误，部分准备回收后可重试，重复安装拒绝。`GlobalBroadcastSnapshot` 观察当前连接与排干责任。广播可减少其它节点的陈旧时间，不提供持久重放。

广播使用固定频道 `cacheable:invalidate` 和 JSON `scene/key`，与当前 Rust 字段合同一致。解码拒绝重复身份字段和无效 Unicode，不接受分隔符正文；消息上限、迁移及别名边界见[广播合同](BROADCAST.md)。

独立发布使用 `NewInvalidationPublisher`：数量和正文字节预算覆盖排队与真实发送，TryPublish 返回可重复观察的票据，Close 持续排干已受理消息。它不安装全局订阅，发送成功也不代表远端失效完成。

独立订阅使用 `NewInvalidationSubscriber`：复制来源连接配置创建专用客户端，首次真实确认后才成功，失败可重试构造，快照反映当前连接证据。心跳/重连与有界回调分别承担责任，满载丢弃可观测；将 `local.Invalidate` 作为 handler 可显式接入 LocalCache。先等待订阅 Close 完成，再关闭回调依赖；原客户端不会被关闭，AddHook 不随配置复制，离线漏失效不被重放。

本地失效会撤销已登记写入的 L1 回填权，并保留其真实执行责任；原 loader 未退出时同身份缺失读取明确拒绝，不另开重复加载。这不阻止 L2 迟到写入，后续新读取仍可能命中旧 Redis 值。L1 loadedAt 表示进入本层的时间，不等于数据库最后更新时间；L1 过期时间不是端到端数据年龄承诺。事务内不要向共享缓存发布未提交视图。`natx.AfterCommit` 可作非持久失效通知，可靠投递需另有持久意图。

## 配置、观测与边界

当前不读取 Rust 的 `cache.*` 或 `grouped_caches.*` YAML，宿主显式构造。Redis 客户端由宿主拥有；先停止缓存使用者，等待受管 owner 的 Wait 完成，再关闭连接。基础分组回填通过 `Stats()` 观察确认与失败，受管入口通过 `Snapshot()` 同时暴露容量、等待和回填事实；两层缓存和广播没有统一应用健康快照。

Redis 读取失败可以回源；数据库容量必须能承受降级。全局两层实例管理 L1 刷新与 L2 实际执行，独立等待者取消不提前释放责任；`GlobalCacheSnapshot` 观察当前槽位，排干完成才允许重新安装。基础 GroupedCache 需选择受管入口才能取得对应能力。先停止使用者，再关闭广播并等回调结束，随后关闭缓存实例，最后关闭 Redis。广播 owner 只管理广播，各缓存 owner 也不提供整个来源的总字节预算。安装全局缓存不会自动纳入 napp。

[架构](../docs/architecture.md) · [资源装配](../docs/managed-capabilities.md)
