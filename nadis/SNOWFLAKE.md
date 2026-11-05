# Snowflake ID

ID 使用相对业务纪元的毫秒时间、workerId 和序列字段。默认纪元为 Unix 毫秒 `1704038400000`，worker 与序列各占 6 位。生成器只维护本地逻辑时间；workerId 独占与历史时间边界由部署方负责。

`NewSnowflake`、`NewSnowflakeDefaultBits` 和 `SnowflakeConfig.BuildLocal` 仅构造本地状态。`BuildLocal` 固定使用 workerId 1，同一 ID 空间不能同时构造多个该编号的实例。进程重启也必须证明新实例不会回到此前已经发号的逻辑时间；墙钟当前值不包含旧实例向未来借用的逻辑毫秒。

`Generate` 与 `GenerateN` 通过共享互斥状态分配 ID；时钟回拨或同毫秒容量耗尽时继续推进逻辑时间。直接调用的批量大小由业务限制，时间字段必须保持在有符号整数可表达范围内。本地生成器不提供分配账本、跨进程锁或持久化恢复。

## workerId 分配边界

`AllocWorkerID` 与 `BuildWithRedis` 固定返回 `ErrWorkerNamespaceRequired`，不会访问 Redis、初始化空池或回退到固定编号。空的 ZSET 无法区分从未初始化与全部编号已经占用，因此不能作为重新填充全部 workerId 的依据。

`WorkerIDLease.Release` 是幂等的无网络操作，不再把编号放回池，也不会撤销已构造的纯本地生成器。释放凭证不能作为其它实例复用该编号的依据。

依赖编号分配的应用必须取得对应 ID 空间的独占证明。迁移原有自动池前，应停止并确认全部旧生成器退出，核对已使用编号及逻辑时间范围。删除 Redis 键、更换池名称或仅等待一段时间都不能证明新旧 ID 空间互不重叠。分配账本的持久化和恢复还必须保证已消耗编号不回退，普通主从切换本身不提供这一保证。
