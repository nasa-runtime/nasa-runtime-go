# 两层缓存实例

`CacheRuntime` 拥有一份有限的本地存储和一份 L2 执行器。`CacheScene[T]` 固定场景的 Go 值类型、硬过期、可选软刷新与失败退避，读取者取得独立 JSON 解码值。可以创建独立实例，或显式安装全局入口；宿主 Redis 只被借用。

## 初始化与使用

宿主已创建 Redis `client` 后：

```go
runtime, err := cacheable.NewCacheRuntime(client, cacheable.DefaultCacheRuntimeConfig())
```

处理构造错误后，通过 `RegisterCacheScene[T](runtime, name, localConfig)` 取得读取入口。`localConfig` 使用 [LocalSceneConfig](LOCAL_CACHE.md) 的正硬过期与刷新规则；同名同类型同配置复用注册，类型或策略冲突返回错误。场景名称、数量、所有场景的成本/条目/回源容量由同一个本地 owner 限制。

`scene.GetOrLoad(ctx, key, loader)` 优先命中本地层，缺失时查询 L2，L2 缺失或读取故障时才调用业务 loader。配置软刷新时，可用旧值到达刷新窗会异步更新；`scene.GetRefresh(ctx, key, true, loader)` 只有抢到刷新权的调用同步等待，其它刷新窗读取者可返回旧值。硬过期后不能把在途刷新当作继续返回旧值的理由。

未启用软刷新时，GetRefresh 按普通硬过期读取。刷新失败只更新独立退避，不延长本地硬过期。L2 命中会产生新的本层副本时间，但没有访问数据源，因此本地硬过期不是端到端最大陈旧时间。

## 类型、值与物理身份

业务 loader 返回 `T`，L2 使用标准 JSON 原文。本地存储仍以 JSON 保持值所有权，调用方可以修改自己收到的 map、slice 或指针字段而不污染其它读取者。自定义 JSON 方法须保持业务语义和有限执行；其真实执行期间仍占相应层的责任。

每层独立检查容量。L2 JSON 成功不保证随后的业务解码、本地再次编码或存储准入一定成功；任一步失败不会把两层写入变成事务。损坏或无法解码到 `T` 的 L2 值返回解码错误，不自动删除或换类型解释。

完整 Redis key 不包含 scene、tenant 或类型前缀，保持已有物理布局。多个场景共用 key 时，必须代表同一业务值和授权语义；同名场景的类型校验不能替代跨场景 Redis key 合同。不同实例的本地状态、单飞和容量彼此独立，复制同一实例句柄则共享责任。

## 失效与广播

`scene.Invalidate(ctx, key)` 先删除本实例所有场景中同 key 的本地项，再删除 L2。全局 `Invalidate` 使用相同本地规则。全部场景共享同一 Redis 来源和完整 key，所以这些副本属于同一个物理身份；不同 key 或其它实例不受影响。部分失败返回错误，不回滚已完成的本地删除，场景入口不自动发布广播。

将 `runtime.ApplyInvalidation` 传入 `NewInvalidationSubscriber` 可以接入独立广播订阅。回调校验消息身份后，按 key 删除本实例所有已注册场景中的副本；发送方 scene 不要求在接收方存在，不扩展注册表、不删除 L2、不重发通知。删除占一个操作额度，注册、发布、关闭和全部别名删除使用同一把锁；容量不足或调用已取消时不执行部分删除。遍历上限是 `Local.MaxScenes`，没有按历史 key 累积的索引。纯本地 `LocalCache.Invalidate` 没有共享 Redis 身份，仍只删除指定 scene/key。所有权顺序为：先关闭订阅并等回调退出，再关闭缓存实例，最后关闭宿主 Redis。

本地删除同时撤销对应身份已登记的 Put、共享回源及刷新票据，旧工作不能随后重建 L1；执行额度仍保留到正文、defer 和编码真实结束。旧 flight 尚未退出时，同身份缺失读取返回 `ErrLocalSuperseded`，不另开一个 loader。已经取得结果的重叠读取仍可完成。

此屏障不覆盖 L2：旧 loader 仍可能在 DEL 之后写入 Redis，随后新的 L1 加载也可能读到这个值；其它节点的写入同样不受本地票据约束。端到端强规则需要共享条件写、业务版本或其它协调协议，不能只靠删除与 Pub/Sub。

Pub/Sub 不提供离线重放或持久失效确认。接收端必须采用相同物理 key 失效规则才能清除全部别名。按精确 scene 接收的其它客户端仍需通知所有相关 scene，或避免跨场景共享 key，不能由本实例的处理方式推导整个集群已经一致。JSON 线格式保持 `scene/key`，没有添加来源时间或业务版本。

## 关闭与容量观测

`StopAdmission` 先停止本地准入，再停止 L2 新工作并协作取消；`Wait(ctx)` 重复观察真实排干；`Close(ctx)` 合并这两步。等待者超时不改变实际责任，不从 loader 或 JSON 方法中同步等待自己的关闭。

L1 等待可能先于 L2 共享工作结束。例如本地共享期限先到，L1 已经退出而 L2 loader 仍未协作返回。实例必须继续等待 L2 的正文、defer 和 Redis 操作，不能根据本地层的退出宣称整体排干。只有 `Snapshot().Drained` 或成功 Wait/Close 才证明两层责任都已结束，随后宿主才可关闭客户端。

`Snapshot()` 分别提供 `Local`、`L2` 的容量与累计事实，以及实例 `Stopped`、`Drained`。两个层级的快照独立采集，不构成跨层事务观测。本地存储成本、L2 单值上限都不是进程 RSS 硬限；驱动响应、用户对象和调用方保留值另占内存。

默认值与范围分别见[本地缓存](LOCAL_CACHE.md)和 [L2](LAYER.md)。`NewCacheRuntime` 只创建独立实例，不改变全局来源。

## 全局装配与关闭

`StartCacheRuntime(client, config)` 创建并原子安装一个受管两层实例，返回其 `CacheRuntime` 句柄。构造失败不开放全局入口、不占槽位；运行或排干期间重复安装返回 `ErrCacheRuntimeBusy`。`GlobalCacheSnapshot()` 返回当前快照及是否存在，方便宿主观察实际责任。

`Init(layer)` 使用 `DefaultLocalCacheConfig()`，把独立 L2 移交同样的全局 owner。成功后不再独立使用 layer 的关闭权或再次移交；所有复制的 layer 句柄仍指向同一状态。失败时 layer 仍由原调用方负责，空值、零值和已关闭 layer 会被拒绝。Init 返回 error，宿主须处理它；不支持以重复 Init 替换活跃来源。

`Cached[T]` 注册或复用固定 scene 合同，再走相同的两层读取与异步软刷新。`refreshMs=0` 关闭刷新；否则失败退避固定为 `min(1000, expireMs)` 毫秒。硬过期为正且不超过 365 天，刷新必须早于硬过期。默认场景容量为 128，多个场景共享本地 64 MiB 策略成本；这不是进程内存上限。类型或参数冲突明确返回错误，未安装返回 `ErrCacheNotInitialized`。每次结果独立 JSON 解码，支持的值语义与独立实例相同。

`CloseCache(ctx)` 停止调用时观察到的实例并等待两层真实退出；没有实例时成功。超时仍保留槽位，后续可以重复等待，不能覆盖尚未结束的工作。成功 Wait/Close 之前已经释放原槽位，此后可立即安装下一实例；旧句柄再次关闭不会影响新实例。停止使用者后先关闭广播并等待回调，再关闭缓存，最后关闭借用的 Redis。全局装配不自动接入 napp 的依赖图。
