package partition

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// 分区锁使用 HASH，field 为本次持有者身份。该布局与 fencing、处置和精确重投 Lua 共用。
// holder 必须在每次独立抢占时重新生成，不能跨任期复用，否则迟到释放无法区分新旧权威。

type holdStatus int

const (
	holdHeld holdStatus = iota
	holdLost
	holdUnknown
)

// Locker 提供分区锁准入，调用方必须使用唯一的本次抢占身份。
type Locker interface {
	// TryLock 业务作用: 尝试建立一个分区持有任期。
	// 参数说明:
	//   - ctx: 本次远端抢占的期限与取消信号。
	//   - businessKey: 分区锁业务键。
	//   - holder: 本次抢占独有的身份，不得跨 guard 重用。
	// 返回: 成功返回受管 guard，竞争失败返回 nil；网络失败可能已取得远端锁，不能假定未执行。
	TryLock(ctx context.Context, businessKey, holder string) (*LockGuard, error)
}

var ErrLockGuard = errors.New("partition: invalid lock guard or release context")

// LockGuard 管理一个分区任期；复制句柄仍共享续租、撤销和最终释放状态。
// Unlock 的等待取消不撤销已经启动的释放责任，重复调用等待同一次远端确认。
type LockGuard struct {
	state *lockGuardState
}

type lockGuardState struct {
	lock        *redisLock
	holder      string
	fullKey     string
	mu          sync.Mutex
	lost        bool
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	releaseOnce sync.Once
	released    chan struct{}
}

// Holder 业务作用: 提供当前 guard 对应的持有者身份，供远端 fencing 比对。
// 参数说明: 无。
// 返回: 构造时冻结的身份；空句柄返回空字符串，身份本身不证明仍持有锁。
func (g *LockGuard) Holder() string {
	if g == nil || g.state == nil {
		return ""
	}
	return g.state.holder
}

// LockKey 业务作用: 提供当前 guard 所绑定的完整物理锁键。
// 参数说明: 无。
// 返回: 完整 Redis key；空句柄返回空字符串，不重新推导或切换来源。
func (g *LockGuard) LockKey() string {
	if g == nil || g.state == nil {
		return ""
	}
	return g.state.fullKey
}

// isLost 业务作用: 让 coordinator 识别已经撤销或被远端明确取代的本地任期。
// 参数说明: 无。
// 返回: 已失权或空句柄返回 true；false 仍需在业务和提交点复验远端权威。
func (g *LockGuard) isLost() bool {
	if g == nil || g.state == nil {
		return true
	}
	g.state.mu.Lock()
	defer g.state.mu.Unlock()
	return g.state.lost
}

// Unlock 业务作用: 永久撤销 guard 的本地权威，并等待续租退出及远端条件释放确认。
// 参数说明:
//   - ctx: 仅约束本次等待的期限；取消后释放责任继续，由后续调用再次等待。
//
// 返回: nil 证明续租已退出且 holder 已被移除或本就不存在；等待取消返回 context 错误。
// 远端未知结果不会被记成成功；复制句柄与并发调用共享同一次释放流程。
func (g *LockGuard) Unlock(ctx context.Context) error {
	if g == nil || g.state == nil || ctx == nil {
		return ErrLockGuard
	}
	state := g.state
	state.releaseOnce.Do(func() {
		// 先撤销本地准入，再停续租；等待者取消不能重新开放这个任期。
		state.mu.Lock()
		state.lost = true
		state.mu.Unlock()
		state.cancel()
		go state.release()
	})
	select {
	case <-state.released:
		return nil
	default:
	}
	select {
	case <-state.released:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// release 业务作用: 持续推进一个已撤销任期的条件释放，保留未知结果的收尾责任。
// 参数说明: 无。
// 返回: 续租真实退出且远端确认 holder 不再占锁后关闭 released；网络错误持续退避，不伪报完成。
func (state *lockGuardState) release() {
	// 先等待最后一次续租 I/O 结束，避免释放完成后迟到续租又延长旧任期。
	state.wg.Wait()
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := state.lock.release(ctx, state.fullKey, state.holder)
		cancel()
		if err == nil {
			close(state.released)
			return
		}
		// 条件 HDEL 只匹配本次唯一 holder，可以在回包丢失后重复；不删除新任期的字段。
		time.Sleep(500 * time.Millisecond)
	}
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

// redisLock 复用宿主 Redis 来源，本身不关闭 client。
type redisLock struct {
	client redis.UniversalClient
	prefix string
}

// NewRedisLock 业务作用: 为分区协调器绑定物理锁来源和键前缀。
// 参数说明:
//   - client: 由宿主管理生命周期的 Redis client。
//   - prefix: 锁键前缀；空字符串使用 DISTRIBUTED-LOCK:。
//
// 返回: 未执行远端操作的锁入口；调用方负责在全部 guard 释放后关闭 client。
func NewRedisLock(client redis.UniversalClient, prefix string) Locker {
	if prefix == "" {
		prefix = "DISTRIBUTED-LOCK:"
	}
	return &redisLock{
		client: client,
		prefix: prefix,
	}
}

// TryLock 业务作用: 用本次唯一 holder 建立分区锁并启动共享续租责任。
// 参数说明:
//   - ctx: 抢占请求期限与取消信号。
//   - businessKey: 锁业务键，绑定一个物理分区。
//   - holder: 本次抢占独有的身份；同 holder 重放只允许属于同一个领取意图。
//
// 返回: 成功返回 guard，竞争失败返回 nil；错误保留远端结果未知，未返回的锁由 TTL 到期释放。
func (rl *redisLock) TryLock(ctx context.Context, businessKey, holder string) (*LockGuard, error) {
	if ctx == nil || ctx.Err() != nil {
		if ctx == nil {
			return nil, ErrLockGuard
		}
		return nil, ctx.Err()
	}
	if businessKey == "" || holder == "" {
		return nil, ErrLockGuard
	}
	full := rl.prefix + businessKey
	got, err := rl.client.Eval(ctx, lockAcquireLUA, []string{full}, holder, time.Now().UnixMilli(), lockTTL.Milliseconds()).Result()
	if err != nil {
		return nil, wrapRedis(err, "TryLock eval 失败")
	}
	n, ok := got.(int64)
	if !ok || (n != 0 && n != 1) {
		return nil, errProtocol("分区锁领取响应无效")
	}
	if n == 0 {
		return nil, nil
	}
	wctx, cancel := context.WithCancel(context.Background())
	guard := &LockGuard{state: &lockGuardState{
		lock:     rl,
		holder:   holder,
		fullKey:  full,
		cancel:   cancel,
		released: make(chan struct{}),
	}}
	guard.state.wg.Add(1)
	go guard.renewLoop(wctx)
	return guard, nil
}

// renewLoop 业务作用: 仅为仍匹配本次 holder 的分区延长租约，并报告明确失权。
// 参数说明:
//   - ctx: guard 的释放信号，取消后不得发起下一次续租。
//
// 返回: 取消或远端不再匹配时结束，真实退出通过共享 WaitGroup 汇入释放流程。
func (g *LockGuard) renewLoop(ctx context.Context) {
	state := g.state
	defer state.wg.Done()
	tick := time.NewTicker(lockRenewTick)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if ctx.Err() != nil {
				return
			}
			res, err := state.lock.client.Eval(ctx, lockRenewLUA, []string{state.fullKey}, state.holder, lockTTL.Milliseconds()).Result()
			if err != nil {
				// 网络错误不提供持有证明，业务与 ACK 入口仍须各自复验。
				continue
			}
			if n, _ := res.(int64); n != 1 {
				// 服务端已拒绝续租，先发布失权，coordinator 据此关闭后续业务准入。
				state.mu.Lock()
				state.lost = true
				state.mu.Unlock()
				return
			}
		}
	}
}

// release 业务作用: 按冻结的 holder 执行幂等条件释放，不删除其它任期字段。
// 参数说明:
//   - ctx: 单次远端确认期限。
//   - fullKey: 原始物理锁键。
//   - holder: 原始持有者身份。
//
// 返回: 远端确认删除或不匹配返回 nil；未知结果返回错误，调用方必须保留释放责任。
func (rl *redisLock) release(ctx context.Context, fullKey, holder string) error {
	result, err := rl.client.Eval(ctx, lockReleaseLUA, []string{fullKey}, holder).Result()
	if err != nil {
		return wrapRedis(err, "锁释放失败")
	}
	count, ok := result.(int64)
	if !ok || (count != 0 && count != 1) {
		return errProtocol("分区锁释放响应无效")
	}
	return nil
}

// holdsStatus 业务作用: 从远端读取当前 holder 的持有证据，区分明确失权与信息不足。
// 参数说明:
//   - ctx: 本次查询期限与取消信号。
//   - client: 原始 Redis 来源。
//   - fullKey: 物理锁键。
//   - holder: 当前任期身份。
//
// 返回: 字段存在为 holdHeld，不存在为 holdLost，查询失败为 holdUnknown；后者不得授予写入权。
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
