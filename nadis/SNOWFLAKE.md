# Snowflake ID

ID 使用相对业务纪元的毫秒时间、workerId 和序列字段。默认纪元为 Unix 毫秒 `1704038400000`，worker 与序列各占 6 位。生成器只维护本地逻辑时间；workerId 独占与历史时间边界由部署方负责。

`NewSnowflake`、`NewSnowflakeDefaultBits` 和 `SnowflakeConfig.BuildLocal` 仅构造本地状态。`BuildLocal` 固定使用 workerId 1，同一 ID 空间不能同时构造多个该编号的实例。进程重启也必须证明新实例不会回到此前已经发号的逻辑时间；墙钟当前值不包含旧实例向未来借用的逻辑毫秒。

`Generate` 与 `GenerateN` 通过共享互斥状态分配 ID；时钟回拨或同毫秒容量耗尽时继续推进逻辑时间。直接调用的批量大小由业务限制，时间字段必须保持在有符号整数可表达范围内。本地生成器不提供分配账本、跨进程锁或持久化恢复。

## workerId 分配边界

`AllocWorkerID` 与 `BuildWithRedis` 固定返回 `ErrWorkerNamespaceRequired`，不会访问 Redis、初始化空池或回退到固定编号。空的 ZSET 无法区分从未初始化与全部编号已经占用，因此不能作为重新填充全部 workerId 的依据。

`WorkerIDLease.Release` 是幂等的无网络操作，不再把编号放回池，也不会撤销已构造的纯本地生成器。释放凭证不能作为其它实例复用该编号的依据。

依赖编号分配的应用必须取得对应 ID 空间的独占证明。迁移原有自动池前，应停止并确认全部旧生成器退出，核对已使用编号及逻辑时间范围。删除 Redis 键、更换池名称或仅等待一段时间都不能证明新旧 ID 空间互不重叠。分配账本的持久化和恢复还必须保证已消耗编号不回退，普通主从切换本身不提供这一保证。

## 非复用编号账本

`WorkerIDNamespace` 显式绑定 `Incarnation`、`FirstWorkerID`、`LastWorkerID`。管理动作调用 `Initialize` 创建账本；运行期只调用 `Allocate`，从匹配账本中永久消耗编号并返回 `WorkerIDLease`。业务领取不会创建缺失账本，已有键也不会被初始化操作覆盖。初始化资格来自账本之外的历史证据，不能放进业务启动时的“发现没有键就创建”分支。

共享格式使用以下固定合同：

| 项目 | 内容 |
| --- | --- |
| Redis key | `SnowflakeConfig.Key + ":non-reusing-workers"` |
| 类型 | Hash，无自动过期 |
| 字段 | `incarnation`、`config`、`next`、`last` |
| 配置串 | `snowflake:<base_time>:<worker_id_bits>:<seq_bits>:<first_worker_id>:<last_worker_id>` |
| 分配 | 复验身份、布局与范围后原子递增 `next`，返回此前编号 |
| 释放 | 不改变账本，不允许再次分配该编号 |

该格式与 Rust `WorkerIdNamespace` 共用 Lua、参数顺序和配置串。采用自动补池或回收编号的节点不属于这一分配合同，必须先完成部署迁移。`Incarnation` 不参与 ID 位编码，因此不同 incarnation、不同键名或不同 Redis 库并不会自动隔离最终 ID。

```go
namespace := nadis.WorkerIDNamespace{
    Incarnation:   approvedIncarnation,
    FirstWorkerID: 0,
    LastWorkerID:  63,
}
lease, err := namespace.Allocate(ctx, client, config)
if err != nil {
    return err
}
workerID := lease.WorkerID()
```

此入口接收已初始化的 `*redis.Client`。构造客户端时设置 `MaxRetries: -1`、`ContextTimeoutEnabled: true`，并使用正的连接、读、写及取池超时；传入有明确 deadline 的 context。实际 SDK 配置不满足这些边界时，在发送前拒绝。宿主拥有并关闭客户端，不得修改只读 Options 或注入重放命令的 hook；自定义 Dialer 也必须遵守 context。此入口不接收 ClusterClient，不能据此声明已经覆盖集群重定向与故障转移。

`WorkerNamespaceError.Outcome` 区分 `WorkerNotSent`、`WorkerRejected` 和 `WorkerUnknown`。响应丢失可能使编号永久消耗，但不会交付生成凭证；后续显式领取会消耗新编号。初始化结果未知时，禁止通过删除键后重试来消除不确定性。错误默认格式化不包含键或连接信息，`Unwrap` 的底层原因可能包含这些信息，应单独脱敏。

Go 对键前缀增加 4096 字节上限，incarnation 按 UTF-8 字节限制为 1 至 128；范围必须落在 worker 位宽内。编号领取只证明分配事实，不验证生成器的墙钟、批量内存或有符号时间边界。默认六位 worker 空间只容纳 64 次成功领取，并非 64 个可无限反复启动的实例。容量耗尽后的扩展需要重新证明 ID 空间和编号范围，不能自动重置账本。
