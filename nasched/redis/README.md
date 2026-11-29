# nasched/redis

`nasa/nasched/redis` 使用共享 Redis Hash 保存调度的名义触发认领。通过 `NewFireLog(commands, key)` 绑定已经管理的 Redis 连接。参与同一调度域的实例使用相同 Redis 来源、Hash 键和跨节点一致的任务 ID。

`LastFire` 读取原任务字段。原字段缺席或严格早于 `staleBeforeMS` 时，`TryClaimFire` 在一次 Lua 调用内把该字段写成 `scheduledAtMS`。正常触发使用名义时刻作为阈值。补偿可传入更早的阈值，以避免两个接近的名义时刻重复认领。

认领位置以十进制 Unix 毫秒保存。比较使用 Redis Lua 的数值表示，应使用其可以精确表示的整数。收到错误时认领可能已生效，执行端只在拿到明确成功确认后接管本拍。Redis Hash 存储的是认领事实，实际业务结束由 [调度执行事件](../README.md) 观察。

## 执行事件 Stream

`NewExecutionRecorder(commands, key, options)` 启动独立后台写入。把 `recorder.Record` 交给 `nasched.SchedulerOptions.Recorder` 或 `napp.SchedulingOptions.Recorder`。原 Redis 客户端继续由宿主管理。每条 Stream 事件包含 `task`、`id`、`node`、`fire_at` 和 `phase`。结束阶段带 `status` 与 `elapsed_ms`，跳过阶段带 `reason`。

默认等待队列容纳 8192 条，支持最多 65536 条。每条身份文字最多 8 KiB，在途与等待事件的身份文字总计最多 64 MiB。队列满、事件超限或停止后提交会增加 `Dropped`。后台每确认写入达到近似保留目标的十分之一时执行裁剪，计数间隔至少一条。保留目标默认 10000。写入和裁剪错误在 `Snapshot()` 分别计数，一次事件最多由适配器提交一次。

停止生产运行事件后调用 `Close(ctx)`。该方法关闭采集入口并等待原队列、写入和裁剪实际退出。等待期限耗尽时可再次观察同一责任，已经接纳的事件继续由原后台处理。
