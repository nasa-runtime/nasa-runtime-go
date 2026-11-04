package nadis

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// ============================================================================
// leader.go —— me-leader 选举（对照 Rust nedis/src/leader.rs；§1.6/§2.2）。
//
// 【lease-based 选举，建在 DistributedLock 之上】
// leader = 持有某 well-known lock key 的节点；锁看门狗持续续租 = 维持领导权；leader 进程死/失联
// → lease 过期 → 别的节点 try_lock 抢到 → 改选。**因为它复用本包的 DistributedLock（Locker），
// 而 Locker 的 4 段 Lua 与 Java LettuceDistributedLock / Rust lock.rs 逐字节一致、key 同前缀、
// hash 结构相同，所以 Go 的 leader 与 Java/Rust 节点在同一个 leader key 上是【跨语言互斥】的——
// 三端竞选同一 leader key，任一时刻全局至多一个 leader（lease 双主窗口除外）。**
//
// 早期实现曾用裸 `SET key NX` 字符串锁（与 DistributedLock 的 HASH 形态不同、key 无 DISTRIBUTED-LOCK
// 前缀）——那样 Go 与 Java/Rust 不互斥、会双主，已废弃改为本实现。
//
// 语义 = leader-local-once（对照 Rust）：同一任期内 IsLeader() 为真；换主后新 leader 可能重跑同名
// 逻辑——不是集群范围恰好一次，故 leader 上跑的任务必须幂等。短暂双主窗口（旧 leader 失主到 ≤1 tick
// 察觉之间）是 lease 选举固有，对幂等任务无害。
//
// 【无 Drop 差异】Rust 靠 LockGuard Drop 退位；Go 无析构，故 Shutdown(ctx) 显式退位（Unlock leader
// 锁，别的节点立即可接任）+ lease 兜底（即便不 Shutdown / 进程崩溃，leader 锁 ≤lease 过期被回收）。
// ============================================================================

// Leader 是 leader 选举句柄（对照 Rust Leader）。后台循环周期竞选 + 维持；IsLeader() 读本地标志。
type Leader struct {
	locker *Locker
	key    string
	period time.Duration

	isLeader atomic.Bool

	mu         sync.Mutex
	held       *Lock              // 当前持有的 leader 锁（leader 时非 nil）
	termCtx    context.Context    // 本任期 context（成为 leader 时新建，失主/退位时 cancel）
	termCancel context.CancelFunc // cancel 本任期 → 唤醒 RunIfLeaderCancellable 中途退出

	cancel   context.CancelFunc // 停后台循环
	wg       sync.WaitGroup
	stopOnce sync.Once
}

// Elect 启动后台选举循环并返回句柄（对照 Rust Leader::elect）。
//   - locker：本包 DistributedLock 工厂（须与 Java/Rust 同前缀 "DISTRIBUTED-LOCK:" 才跨语言互斥）；
//   - key：业务 key（Locker 会加锁前缀）；同一组竞争者用同一个 key；
//   - period：竞选/失主检测周期（对照 Rust clusterMePeriod 1s，应 < lock 的 lease 以便及时改选）。
//
// 返回即开始竞选（后台 goroutine）。用完须 Shutdown(ctx) 退位 + 停循环。
func Elect(locker *Locker, key string, period time.Duration) *Leader {
	ctx, cancel := context.WithCancel(context.Background())
	l := &Leader{locker: locker, key: key, period: period, cancel: cancel}
	// 初始非 leader：term ctx 起手即 cancelled（RunIfLeaderCancellable 不会误判在任）。
	tctx, tcancel := context.WithCancel(context.Background())
	tcancel()
	l.termCtx, l.termCancel = tctx, tcancel
	l.wg.Add(1)
	go l.electionLoop(ctx)
	return l
}

// IsLeader 当前是否为 leader（无 Redis 往返，读本地原子标志；对照 Rust is_leader）。
func (l *Leader) IsLeader() bool { return l.isLeader.Load() }

// FencingToken 返回当前 leader 锁的 fencing token（单调递增；非 leader 返回 (0,false)）。
// 下游可据其单调性丢弃陈旧 leader 写（旧 token < 新 token）。
func (l *Leader) FencingToken() (uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held == nil {
		return 0, false
	}
	return l.held.FencingToken(), true
}

// RunIfLeader 仅 leader 执行 f（否则跳过返回 false）。leader-local-once：换主后新 leader 仍可能重跑，
// f 须幂等。⚠ 不中断：进入后 f 一跑到底，即便中途失主也不打断（长任务用 RunIfLeaderCancellable）。
func (l *Leader) RunIfLeader(f func()) bool {
	if !l.isLeader.Load() {
		return false
	}
	f()
	return true
}

// RunIfLeaderCancellable 仅 leader 执行 f，且把本任期 context 传给 f——失主/退位时该 ctx 被 cancel，
// f 可据此协作退出，把"双主并发跑长任务"窗口从整个 f 时长压回 ≤1 tick。返回 false=非 leader 或进入即失主。
func (l *Leader) RunIfLeaderCancellable(f func(ctx context.Context)) bool {
	if !l.isLeader.Load() {
		return false
	}
	l.mu.Lock()
	tctx := l.termCtx
	l.mu.Unlock()
	select {
	case <-tctx.Done(): // 进入瞬间已失主
		return false
	default:
	}
	f(tctx)
	return true
}

// Shutdown 显式退位 + 停后台循环（对照 Rust shutdown）：cancel 循环 → 循环退出时 Unlock leader 锁
// （别的节点可立即接任，不必等 lease 过期）。ctx 限定等待循环退出的上界。
func (l *Leader) Shutdown(ctx context.Context) {
	l.stopOnce.Do(func() { l.cancel() })
	done := make(chan struct{})
	go func() { l.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done(): // 超时不强等（循环会自行退出 + Unlock；lease 兜底）
	}
}

// electionLoop 后台选举循环：非 leader 时周期竞选（非阻塞 try_lock），leader 时每 tick 检测失主。
func (l *Leader) electionLoop(ctx context.Context) {
	defer l.wg.Done()
	period := l.period
	if period < time.Millisecond {
		period = time.Millisecond
	}
	tick := time.NewTicker(period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			// 退出：显式退位（Unlock leader 锁），别的节点可立即接任。
			l.stepDown(true)
			return
		case <-tick.C:
			l.mu.Lock()
			held := l.held
			l.mu.Unlock()
			if held == nil {
				// 非 leader：竞选——非阻塞 try_lock 抢 well-known key（复用 DistributedLock）。
				lock, err := l.locker.Acquire(ctx, l.key, LockOptions{WaitTimeout: 0})
				if err != nil || lock == nil {
					// 抢不到（他人持有）或瞬时错误：保持非 leader，下个 tick 重试。
					l.isLeader.Store(false)
					continue
				}
				l.beginTerm(lock) // 成为 leader：开新任期
			} else {
				// leader：检测失主（看门狗续租明确返 0 → Lost）。失主即退位（不 Unlock：锁已不属于自己）。
				if held.Lost() {
					l.stepDown(false)
				}
			}
		}
	}
}

// beginTerm 成为 leader：登记锁、换一枚新的任期 ctx（供 RunIfLeaderCancellable 观察本任期），置 isLeader。
func (l *Leader) beginTerm(lock *Lock) {
	l.mu.Lock()
	l.held = lock
	if l.termCancel != nil {
		l.termCancel() // cancel 旧任期（防御性）
	}
	l.termCtx, l.termCancel = context.WithCancel(context.Background())
	l.mu.Unlock()
	l.isLeader.Store(true)
}

// stepDown 退位：清锁、cancel 任期 ctx（中断在跑的可中断任务）、清 isLeader；unlock=true 时 Unlock 服务端锁。
func (l *Leader) stepDown(unlock bool) {
	l.mu.Lock()
	lock := l.held
	l.held = nil
	if l.termCancel != nil {
		l.termCancel()
	}
	l.mu.Unlock()
	l.isLeader.Store(false)
	if unlock && lock != nil {
		// 退位 Unlock（短超时 best-effort；失败靠 lease 过期自愈，新 leader 接任延迟 ≤lease）。
		uctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = lock.Unlock(uctx)
		cancel()
	}
}
