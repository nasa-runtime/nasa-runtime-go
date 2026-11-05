# 两层缓存实例

`CacheRuntime` 拥有一份有限的本地存储和一份 L2 执行器。`CacheScene[T]` 固定场景的 Go 值类型、硬过期、可选软刷新与失败退避，读取者取得独立 JSON 解码值。实例不安装全局缓存，宿主 Redis 只被借用。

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

`scene.Invalidate(ctx, key)` 先删除该场景的本地项，再删除 L2。部分失败返回错误，不回滚已完成的本地删除，不自动发布广播。它不清除其它场景的同 key 别名，也不撤销旧 loader 的回填资格。

将 `runtime.ApplyInvalidation` 传入 `NewInvalidationSubscriber` 可以接入独立广播订阅。回调只删除消息指定的已注册场景和 key；未知场景不扩展注册表，不删除 L2，不重发通知。所有权顺序为：先关闭订阅并等回调退出，再关闭缓存实例，最后关闭宿主 Redis。

Pub/Sub 不提供离线重放或持久失效确认。若业务要求别名一致失效、旧回源回填屏障或可靠通知，必须另有对应协议；本实例不把普通 DEL 和广播解释成这些保证。

## 关闭与容量观测

`StopAdmission` 先停止本地准入，再停止 L2 新工作并协作取消；`Wait(ctx)` 重复观察真实排干；`Close(ctx)` 合并这两步。等待者超时不改变实际责任，不从 loader 或 JSON 方法中同步等待自己的关闭。

L1 等待可能先于 L2 共享工作结束。例如本地共享期限先到，L1 已经退出而 L2 loader 仍未协作返回。实例必须继续等待 L2 的正文、defer 和 Redis 操作，不能根据本地层的退出宣称整体排干。只有 `Snapshot().Drained` 或成功 Wait/Close 才证明两层责任都已结束，随后宿主才可关闭客户端。

`Snapshot()` 分别提供 `Local`、`L2` 的容量与累计事实，以及实例 `Stopped`、`Drained`。两个层级的快照独立采集，不构成跨层事务观测。本地存储成本、L2 单值上限都不是进程 RSS 硬限；驱动响应、用户对象和调用方保留值另占内存。

默认值与范围分别见[本地缓存](LOCAL_CACHE.md)和 [L2](LAYER.md)。`Cached[T]` 与 `Init` 仍是独立的兼容全局入口，创建本实例不会替换其来源或承担其后台刷新责任。
