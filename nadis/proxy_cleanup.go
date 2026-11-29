package nadis

import "github.com/redis/go-redis/v9"

const proxyRemoveIdleConsumer = `
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], '-', '+', 1, ARGV[2])
if type(pending) ~= 'table' then
    return redis.error_reply('PROXY pending reply is invalid')
end
if next(pending) ~= nil then
    return 1
end
local removed = redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], ARGV[2])
if removed ~= 0 then
    return redis.error_reply('PROXY consumer deletion reply is invalid')
end
return 0
`

// cleanupConsumers 业务作用：只在真实排干后原子核对并删除本次消费任务名下的空消费者。
// 参数说明：无。
// 返回：全部空消费者已确认、存在待确认、回执未知或超时。未知不推断 PEL 为空。
func (p *RunningProxy) cleanupConsumers() ProxyCleanup {
	if p.work.Err() != nil {
		return ProxyCleanupDeadline
	}
	node, cluster, err := streamNode(p.work, p.source, p.stream)
	if err != nil {
		if p.work.Err() != nil {
			return ProxyCleanupDeadline
		}
		return ProxyCleanupUnavailable
	}
	outcome := ProxyCleanupComplete
	for _, name := range p.names {
		if p.work.Err() != nil {
			return ProxyCleanupDeadline
		}
		// Redis 同一脚本同时复验和删除，避免其它消费者重新分配后当前身份仍被删掉。
		cmd := redis.NewCmd(p.work, "EVAL", proxyRemoveIdleConsumer, 1, p.stream, p.group, name)
		if err := node.Process(p.work, redisCommandOnce{Cmd: cmd}); err != nil {
			refreshStreamRoute(p.work, cluster, err)
			if p.work.Err() != nil {
				return ProxyCleanupDeadline
			}
			return ProxyCleanupUnavailable
		}
		reply, err := cmd.Result()
		if err != nil {
			return ProxyCleanupUnavailable
		}
		switch reply {
		case int64(0):
		case int64(1):
			outcome = ProxyCleanupPending
		default:
			return ProxyCleanupUnavailable
		}
	}
	return outcome
}
