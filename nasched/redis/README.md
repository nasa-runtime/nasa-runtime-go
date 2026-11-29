# nasched/redis

`nasa/nasched/redis` 使用共享 Redis Hash 保存调度的名义触发认领。通过 `NewFireLog(commands, key)` 绑定已经管理的 Redis 连接。参与同一调度域的实例使用相同 Redis 来源、Hash 键和跨节点一致的任务 ID。

`LastFire` 读取原任务字段。原字段缺席或严格早于 `staleBeforeMS` 时，`TryClaimFire` 在一次 Lua 调用内把该字段写成 `scheduledAtMS`。正常触发使用名义时刻作为阈值。补偿可传入更早的阈值，以避免两个接近的名义时刻重复认领。

认领位置以十进制 Unix 毫秒保存。比较使用 Redis Lua 的数值表示，应使用其可以精确表示的整数。收到错误时认领可能已生效，执行端只在拿到明确成功确认后接管本拍。Redis Hash 存储的是认领事实，实际业务结束由 [调度执行事件](../README.md) 观察。
