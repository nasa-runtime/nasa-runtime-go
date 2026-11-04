package partition

import (
	"context"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// lock.go —— 分区锁（对照 Rust DistributedLock / LockGuard）。
//
// 锁的物理形态必须与各 fenced Lua 的 `hexists(lockKey, holder)` 校验一致：锁是一个 **HASH**，
// 完整 key = LockPrefix + 业务 key，field = holder（本节点 node_id），value = 续租时间戳。
// 持锁 = `HEXISTS lockKey holder == 1`。这与 fencing.go/disposition.go/retryop.go 的 Lua 对齐。
//
// 无 RAII：Go 无 Drop，LockGuard 由调用方显式 Unlock；看门狗续租协程随 ctx 取消而退出；
// 若进程崩溃不 Unlock，靠 TTL 过期 + 周期再平衡兜底回收（lease 模型）。
//
// holds_status 三态（对照 Rust HoldStatus）：Held / Lost / Unknown——业务调用前 + ACK 前双检查。

// holdStatus 持锁状态三态。
type holdStatus int

const (
	holdHeld    holdStatus = iota // 确认仍持有
	holdLost                      // 确认已丢失（HEXISTS=0）
	holdUnknown                   // 网络异常等，无法判定（保守当失败，绝不 ACK）
)

// Locker 分区锁抽象（coordinator 依赖；默认实现 redisLock，也可注入 Java 兼容实现）。
type Locker interface {
	// TryLock 非阻塞抢锁：成功返回 guard，未抢到返回 (nil,nil)，错误返回 (nil,err)。
	TryLock(ctx context.Context, businessKey, holder string) (*LockGuard, error)
}

// LockGuard 持锁守卫（显式 Unlock；内部看门狗续租）。
type LockGuard struct {
	lock        *redisLock
	holder      string
	businessKey string
	fullKey     string

	mu       sync.Mutex
	lost     bool
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	unlocked bool
}

// Holder 返回持锁者标识。
func (g *LockGuard) Holder() string { return g.holder }

// LockKey 返回锁的完整 Redis key。
func (g *LockGuard) LockKey() string { return g.fullKey }

// isLost 看门狗判定的本地丢锁标志（coordinator 据此立即移除 Claim，零额外 RTT）。
func (g *LockGuard) isLost() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lost
}

// Unlock 显式释放锁（token 匹配才 DEL，防误删新 owner）；停看门狗。
func (g *LockGuard) Unlock(ctx context.Context) error {
	g.mu.Lock()
	if g.unlocked {
		g.mu.Unlock()
		return nil
	}
	g.unlocked = true
	cancel := g.cancel
	g.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	g.wg.Wait()
	// holder 匹配才删（与续租同 field）。
	return g.lock.release(ctx, g.fullKey, g.holder)
}

const (
	lockTTL       = 30 * time.Second
	lockRenewTick = 10 * time.Second
)

// 抢锁 Lua：HASH key 不存在或 field==holder 才可持有（可重入到同 holder），SET field=now + PEXPIRE。
// 返回 1=持有；0=他人持有。
const lockAcquireLUA = `
local n = redis.call('HLEN', KEYS[1])
if n == 0 or redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then
    redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
    redis.call('PEXPIRE', KEYS[1], ARGV[3])
    return 1
end
return 0
`

// 续租 Lua：仍是本 holder 才续 PEXPIRE，返回 1；否则 0（已丢锁）。
const lockRenewLUA = `
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then
    redis.call('PEXPIRE', KEYS[1], ARGV[2])
    return 1
end
return 0
`

// 释放 Lua：holder 匹配才 DEL field（field 删空后 HASH 自动消失）。
const lockReleaseLUA = `
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then
    return redis.call('HDEL', KEYS[1], ARGV[1])
end
return 0
`

// redisLock 默认 Redis 锁实现。
type redisLock struct {
	client redis.UniversalClient
	prefix string
}

// NewRedisLock 构造默认分区锁（prefix 通常 = PartitionCfg.LockPrefix）。
func NewRedisLock(client redis.UniversalClient, prefix string) Locker {
	if prefix == "" {
		prefix = "DISTRIBUTED-LOCK:"
	}
	return &redisLock{client: client, prefix: prefix}
}

func (rl *redisLock) TryLock(ctx context.Context, businessKey, holder string) (*LockGuard, error) {
	full := rl.prefix + businessKey
	got, err := rl.client.Eval(ctx, lockAcquireLUA, []string{full}, holder, time.Now().UnixMilli(), lockTTL.Milliseconds()).Result()
	if err != nil {
		return nil, wrapRedis(err, "TryLock eval 失败")
	}
	n, _ := got.(int64)
	if n != 1 {
		return nil, nil // 他人持有
	}
	wctx, cancel := context.WithCancel(context.Background())
	g := &LockGuard{lock: rl, holder: holder, businessKey: businessKey, fullKey: full, cancel: cancel}
	g.wg.Add(1)
	go g.renewLoop(wctx)
	return g, nil
}

// renewLoop 看门狗续租（随 guard 的 cancel 退出）；续租明确返 0 即置 lost。
func (g *LockGuard) renewLoop(ctx context.Context) {
	defer g.wg.Done()
	tick := time.NewTicker(lockRenewTick)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			res, err := g.lock.client.Eval(ctx, lockRenewLUA, []string{g.fullKey}, g.holder, lockTTL.Milliseconds()).Result()
			if err != nil {
				continue // 网络抖动：下次再续（不立即判 lost，靠 holds_status Unknown 保守）
			}
			if n, _ := res.(int64); n != 1 {
				g.mu.Lock()
				g.lost = true
				g.mu.Unlock()
				return
			}
		}
	}
}

// release holder 匹配才删。
func (rl *redisLock) release(ctx context.Context, fullKey, holder string) error {
	if err := rl.client.Eval(ctx, lockReleaseLUA, []string{fullKey}, holder).Err(); err != nil {
		return wrapRedis(err, "锁释放失败")
	}
	return nil
}

// holdsStatus 查持锁状态三态（业务调用前 + ACK 前双检查）。
func holdsStatus(ctx context.Context, client redis.UniversalClient, fullKey, holder string) holdStatus {
	ok, err := client.HExists(ctx, fullKey, holder).Result()
	if err != nil {
		return holdUnknown
	}
	if ok {
		return holdHeld
	}
	return holdLost
}
