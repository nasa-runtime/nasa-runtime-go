package nadis

// ============================================================================
// lock.go —— 分布式可重入锁 V1（移植 Rust nedis/src/lock.rs，对照 Java LettuceDistributedLock）。
//
// 【跨语言互通硬约束】4 个 Lua 脚本（LOCK/UNLOCK/RENEW/HOLDS）必须与 Java/Rust **逐字节一致**，
// 故下面把 Rust 的脚本文本**原样照搬为 Go 字符串常量**，绝不改一个字符。锁的 hash 结构
// （key = 完整锁 key，field = holder，value = 重入计数）三端共享，Java/Rust/Go 节点可竞争同一把锁。
// 解锁通知通道 = `{完整锁 key}:pub`（与 Java :444 同款），等锁者订阅它被唤醒。
//
// 【与 Rust 的根本差异：Go 无 Drop / RAII】
// Rust 用 LockGuard 的 Drop 在守卫离开作用域时 best-effort 自动 unlock；Go **没有 Drop / 析构**，
// 无法在 *Lock 被 GC 时自动释放。因此本移植：
//   1. 正确性入口改为**显式** (*Lock).Unlock(ctx)，并在文档/API 上鼓励 `defer lock.Unlock(ctx)`；
//   2. **TTL 兜底替代 Drop**：服务端锁始终带 lease（pexpire），看门狗按 lease/3 续租；即使调用方
//      忘记 Unlock（或进程崩溃、goroutine 泄漏），服务端锁也会在 ≤lease 后自然过期被回收——
//      这正是「无 Drop」场景下保证不会永久死锁的关键，与 Rust「崩溃残留靠 lease 过期回收」一致。
//   3. 看门狗用 goroutine + context 取消（替代 Rust 的 tokio task + CancellationToken）；
//      Unlock/释放时 cancel 看门狗 ctx，goroutine 退出。
//
// 【本地重入模型（§2.5，与 Rust 一致）】
//   · 首次 Acquire 仅一次服务端 LOCK（服务端 hash 计数恒 1），看门狗启动；
//   · 同一 *Lock 再次本地重入（depth+1）**不发服务端 LOCK**，只加本地 permit；
//   · Unlock 时若仍有其他重入 permit（depth>1）→ 服务端锁不动，返回 KindStillReentered；
//   · 最后一个 permit Unlock → 停看门狗 + 服务端 UNLOCK + pub 唤醒等锁者；
//   · 对已最终释放的锁再 Unlock → 返回 KindLockNotHeld。
//
// 【holder / fencing token】
//   holder = INSTANCE_ID(进程 uuid):guard_seq —— 进程唯一 + 单调自增序号。其中 guard_seq 即
//   **fencing token**：单调递增、每次成功 Acquire（或等锁循环每一轮）取新值，对外暴露为
//   (*Lock).FencingToken()。下游可据其单调性丢弃陈旧写（旧 token < 新 token）。
// ============================================================================

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// ── 4 个 Lua：与 Java LettuceDistributedLock / Rust lock.rs **逐字节一致**，禁止改文本 ──

// lockLua：加锁 + 重入。KEYS[1]=锁 key；ARGV[1]=lease(ms)；ARGV[2]=holder。
// · 锁不存在 → hincrby(holder,1) 建锁 + pexpire，返回 nil（成功）；
// · 锁存在且 field 是本 holder → 重入 hincrby(holder,1) + 续期，返回 nil（成功）；
// · 否则（他人持有）→ 返回 pttl（剩余 TTL，>0），调用方据此判定未抢到。
const lockLua = `if redis.call('exists', KEYS[1]) == 0 then
    redis.call('hincrby', KEYS[1], ARGV[2], 1)
    redis.call('pexpire', KEYS[1], ARGV[1])
    return nil
end
if redis.call('hexists', KEYS[1], ARGV[2]) == 1 then
    redis.call('hincrby', KEYS[1], ARGV[2], 1)
    redis.call('pexpire', KEYS[1], ARGV[1])
    return nil
end
return redis.call('pttl', KEYS[1])
`

// unlockLua：解锁。KEYS[1]=锁 key；ARGV[1]=lease(ms)；ARGV[2]=holder。
// · field 不是本 holder（hexists==0）→ 返回 nil（未持有，调用方判 LockNotHeld）；
// · 服务端计数 -1 后仍 >0 → 续期保活，返回 0（服务端层面尚未真正释放）；
// · 计数归零 → del 锁，返回 1（真正释放，可 pub 唤醒等锁者）。
// 注意：本移植采用本地重入模型——服务端计数恒 1，故服务端 UNLOCK 总是走 del 分支返回 1。
const unlockLua = `if redis.call('hexists', KEYS[1], ARGV[2]) == 0 then
    return nil
end
local count = redis.call('hincrby', KEYS[1], ARGV[2], -1)
if count > 0 then
    redis.call('pexpire', KEYS[1], ARGV[1])
    return 0
end
redis.call('del', KEYS[1])
return 1
`

// renewLua：续租。KEYS[1]=锁 key；ARGV[1]=lease(ms)；ARGV[2]=holder。
// · field 仍是本 holder → pexpire 续期，返回 1；
// · 否则（锁已被删/被抢/过期）→ 返回 0。看门狗据「明确返 0」判定真丢锁（definitive Lost）。
const renewLua = `if redis.call('hexists', KEYS[1], ARGV[2]) == 1 then
    redis.call('pexpire', KEYS[1], ARGV[1])
    return 1
end
return 0
`

// holdsLua：三态持有检测。KEYS[1]=锁 key；ARGV[1]=holder。field 为本 holder → 1，否则 0。
// 通讯异常（Eval 报错）由 Go 侧映射成 HoldUnknown，区分「真丢锁」与「网络抖动」（§2.6）。
const holdsLua = `if redis.call('hexists', KEYS[1], ARGV[1]) == 1 then
    return 1
end
return 0
`

// instanceID 进程级实例标识（对照 Java INSTANCE_ID / Rust instance_id；每次启动唯一，不落盘）。
// 用 crypto/rand 生成 16 字节随机 hex（等价 uuid 的进程唯一性，避免引入外部依赖）。
var instanceID = sync.OnceValue(func() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand 极少失败；退化为纳秒时间戳兜底（仍保证同进程内唯一够用）。
		return fmt.Sprintf("inst-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
})

// guardSeq 全局单调自增序号，既用于 holder 唯一性，也作为 fencing token（单调递增令牌）。
var guardSeq atomic.Uint64

// HoldStatus 三态持有判定（对照 Java holdsStatus / Rust HoldStatus；§2.5）。
type HoldStatus int

const (
	// HoldHeld 锁仍由本 holder 持有。
	HoldHeld HoldStatus = iota
	// HoldLost 服务端明确判定本 holder 已不再持有（过期被抢/被删）。
	HoldLost
	// HoldUnknown 通讯异常——区分「真丢锁」与「网络抖动」，调用方按 Unknown 场景处置（§2.6）。
	HoldUnknown
)

// LockOptions 是 Acquire 的可选参数（地道 Go：用 options struct 替代 Rust 的多个方法重载）。
type LockOptions struct {
	// LeaseMS 锁租约（毫秒）。看门狗按 LeaseMS/3 续租；忘记 Unlock 时锁 ≤LeaseMS 自然过期（TTL 兜底）。
	// <=0 时用 DefaultLeaseMS。
	LeaseMS int64
	// WaitTimeout 等锁超时。0 = 非阻塞（抢不到立即返回 KindLockNotHeld 语义的失败）；
	// >0 = 阻塞至多该时长，超时返回 KindLockTimeout；<0 = 无限阻塞直到拿到。
	WaitTimeout time.Duration
}

// DefaultLeaseMS 默认租约 30s（对照 Java/Rust 默认 lease）。
const DefaultLeaseMS int64 = 30_000

// Locker 是分布式锁工厂（对照 Java LettuceDistributedLock 实例 / Rust DistributedLock）。
// 复用同一底层 client + 前缀；并发安全，可被多 goroutine 共享。
type Locker struct {
	client redis.UniversalClient
	// prefix 业务 key → 完整锁 key 的前缀（如 "DISTRIBUTED-LOCK:"）。
	prefix string
}

// NewLocker 构造锁工厂。prefix 可为 ""（不加前缀）；与 Java/Rust 互锁时 prefix 必须一致。
func NewLocker(client redis.UniversalClient, prefix string) *Locker {
	return &Locker{client: client, prefix: prefix}
}

// fullKey 业务 key → 完整锁 key。**幂等**（根治双前缀 footgun）：若 key 已以 prefix 开头则原样返回，
// 避免误把已含前缀的 (*Lock).Key() 再传进来造成双前缀（恒判 Lost / 抢错锁）。对照 Rust full_key。
func (l *Locker) fullKey(key string) string {
	if l.prefix != "" && len(key) >= len(l.prefix) && key[:len(l.prefix)] == l.prefix {
		return key
	}
	return l.prefix + key
}

// newHolder 生成新 holder：instanceID:guardSeq。guardSeq 单调自增（fencing token）。
func newHolder() (holder string, fencing uint64) {
	fencing = guardSeq.Add(1)
	return fmt.Sprintf("%s:%d", instanceID(), fencing), fencing
}

// Lock 是一次成功加锁的句柄（对照 Rust LockGuard）。
//
// 【无 Drop → 必须显式 Unlock】Go 不会在 *Lock 离开作用域时自动释放。推荐用法：
//
//	lock, err := locker.Acquire(ctx, "order:42", LockOptions{})
//	if err != nil { return err }
//	defer lock.Unlock(ctx) // ← 鼓励 defer；即便忘记，服务端锁也会 ≤lease 过期(TTL 兜底)
//
// 本地重入：对同一 *Lock 调 Reenter() 取得共享同一底层状态的新句柄（depth+1，不发服务端 LOCK）；
// 每个 permit 需各自 Unlock，最后一个才真正释放服务端锁。
type Lock struct {
	client  redis.UniversalClient
	lockKey string // 完整锁 key（含 prefix）
	holder  string
	fencing uint64
	leaseMS int64

	// depth 本地重入深度（服务端计数恒 1）。Acquire 初始为 1，Reenter +1，Unlock -1。
	depth atomic.Int32
	// released 是否已发起服务端释放（防重复 UNLOCK）。
	released atomic.Bool

	// 看门狗控制：cancelWatch 取消看门狗 goroutine；watchDone 在其退出后关闭。
	cancelWatch context.CancelFunc
	watchDone   chan struct{}

	// lostMu/lost 锁丢失标志（看门狗 RENEW 明确返 0 → true）。读用 Lost()。
	lostMu sync.Mutex
	lost   bool
}

// Key 返回完整锁 key（含 prefix）。
func (lk *Lock) Key() string { return lk.lockKey }

// Holder 返回本锁的持有者标识（instanceID:fencing）。
func (lk *Lock) Holder() string { return lk.holder }

// FencingToken 返回单调递增的 fencing token。同一进程内每次成功 Acquire（及等锁循环每一轮）
// 取得的 token 严格递增；下游可据此丢弃陈旧写（旧 token < 新 token 即过期）。对齐 Rust guard_seq 语义。
func (lk *Lock) FencingToken() uint64 { return lk.fencing }

// Lost 报告看门狗是否已**确定性**判定本锁丢失（服务端 RENEW 返 0）。网络抖动不置位（保持 Unknown 语义）。
func (lk *Lock) Lost() bool {
	lk.lostMu.Lock()
	defer lk.lostMu.Unlock()
	return lk.lost
}

func (lk *Lock) markLost() {
	lk.lostMu.Lock()
	lk.lost = true
	lk.lostMu.Unlock()
}

// Acquire 抢锁。opts.WaitTimeout 决定阻塞行为（见 LockOptions）。
//   - 成功：返回 *Lock（看门狗已启动），用毕请 (*Lock).Unlock(ctx)（鼓励 defer）。
//   - 非阻塞且被他人持有：返回 KindLockNotHeld 的 *NedisError（语义：当前抢不到）。
//   - 阻塞超时：返回 KindLockTimeout。
func (l *Locker) Acquire(ctx context.Context, key string, opts LockOptions) (*Lock, error) {
	lease := opts.LeaseMS
	if lease <= 0 {
		lease = DefaultLeaseMS
	}
	lockKey := l.fullKey(key)

	// 非阻塞：抢一次，抢不到立即返回。
	if opts.WaitTimeout == 0 {
		holder, fencing := newHolder()
		got, err := l.tryLock(ctx, lockKey, holder, lease)
		if err != nil {
			return nil, err
		}
		if !got {
			return nil, newErr(KindLockNotHeld, "%s: 锁已被他人持有(非阻塞)", lockKey)
		}
		return l.spawnLock(lockKey, holder, fencing, lease), nil
	}

	// 阻塞：可能有绝对 deadline。
	var deadline time.Time
	if opts.WaitTimeout > 0 {
		deadline = time.Now().Add(opts.WaitTimeout)
	}
	return l.lockLoop(ctx, lockKey, lease, deadline)
}

// tryLock 执行一次 LOCK_LUA。got=true 表示抢到（含本 holder 重入），false 表示他人持有。
// 写出后断线 → KindExecutionUnknown（非幂等，不透明重试；对照 Rust 的 ? 上抛 + 上层全新 holder 重试）。
func (l *Locker) tryLock(ctx context.Context, lockKey, holder string, lease int64) (bool, error) {
	// LOCK_LUA 成功路径 `return nil` → go-redis 返回 redis.Nil；返回 pttl 数字 → 他人持有。
	res, err := l.client.Eval(ctx, lockLua, []string{lockKey}, lease, holder).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return true, nil // 脚本返回 nil = 加锁/重入成功
		}
		return false, wrapRedis(err, "%s: LOCK 执行失败", lockKey)
	}
	// 非 nil → 返回的是 pttl，说明锁被他人持有。
	_ = res
	return false, nil
}

// spawnLock 构造 *Lock 并启动看门狗 goroutine。
func (l *Locker) spawnLock(lockKey, holder string, fencing uint64, lease int64) *Lock {
	wctx, cancel := context.WithCancel(context.Background())
	lk := &Lock{
		client:      l.client,
		lockKey:     lockKey,
		holder:      holder,
		fencing:     fencing,
		leaseMS:     lease,
		cancelWatch: cancel,
		watchDone:   make(chan struct{}),
	}
	lk.depth.Store(1)
	go lk.watchdog(wctx)
	return lk
}

// watchdog 看门狗：每 lease/3 续租一次（对照 Rust interval(lease/3)）。
//
// 【无 Drop 下的 TTL 兜底配合】看门狗只在锁仍被持有期间续租；一旦 Unlock（或进程退出导致
// goroutine 终止）停止续租，服务端锁便随 lease 自然过期——这就是替代 Rust Drop 的 TTL 兜底。
//
// 续租结果处置（对齐 Rust：Unknown≠真丢锁）：
//   - 返回 1：续期成功；
//   - 返回 0：服务端**明确**判定锁不再归本 holder → 真 Lost（markLost），停止续租；
//   - 报错/超时：Unknown（网络抖动），**绝不判 lost、绝不退出**，下一轮继续续租（抖动愈合后自然恢复）。
func (lk *Lock) watchdog(ctx context.Context) {
	defer close(lk.watchDone)
	// 兜底（对齐 Rust LockGuard 的 LostOnExit Drop）：看门狗若因意外 panic 而死，标记 lost——
	// 否则续租停止、服务端锁 ≤lease 过期被他人抢走，而本地仍自认持有 → 双主且不自愈（leader 选举尤甚）。
	// 正常退出（ctx.Done 显式 Unlock，或服务端明确返 0 的 definitive Lost）已在循环内各自处理，不经此。
	defer func() {
		if r := recover(); r != nil {
			lk.markLost()
		}
	}()
	interval := time.Duration(lk.leaseMS/3) * time.Millisecond
	if interval <= 0 {
		interval = time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return // 显式 Unlock / 释放触发 cancel：干净退出，不判 lost
		case <-ticker.C:
			// RENEW 套单次超时（≈一个 interval），不让续租挂死整轮。
			rctx, rcancel := context.WithTimeout(ctx, interval)
			res, err := lk.client.Eval(rctx, renewLua, []string{lk.lockKey}, lk.leaseMS, lk.holder).Result()
			rcancel()
			if err != nil {
				// Unknown（含超时/抖动）：继续重试，绝不判 lost（对齐 Rust 第16轮 P1-B）。
				continue
			}
			if n, ok := res.(int64); ok && n == 1 {
				continue // 续期成功
			}
			// 服务端明确返 0：definitive Lost。
			lk.markLost()
			return
		}
	}
}

// lockLoop 阻塞式加锁重试循环（对照 Rust lock_inner）。
// TOCTOU 防御：订阅解锁通道就绪后立即再抢一次，再 select(pub 消息, PTTL 兜底 nap, deadline)。
// deadline 为零值表示无限阻塞。
func (l *Locker) lockLoop(ctx context.Context, lockKey string, lease int64, deadline time.Time) (*Lock, error) {
	for {
		// 争用未果时到点自返 LockTimeout（只在 tryLock **之间**检查，不打断在途 LOCK，无幽灵锁）。
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return nil, newErr(KindLockTimeout, "%s: 等锁超时", lockKey)
		}
		if ctx.Err() != nil {
			return nil, newErr(KindLockTimeout, "%s: 等锁被取消: %v", lockKey, ctx.Err())
		}

		// 每轮用**全新 holder**（对照 Rust A-6）：避免上一轮 LOCK 实际落库但本地状态丢失（ExecutionUnknown）
		// 时复用同 holder 被 LOCK_LUA 误判为重入（服务端计数错位）。全新 holder 下抢不到只是正常等待。
		holder, fencing := newHolder()
		got, err := l.tryLock(ctx, lockKey, holder, lease)
		if err != nil {
			return nil, err
		}
		if got {
			return l.spawnLock(lockKey, holder, fencing, lease), nil
		}

		// 独立 Pub/Sub 订阅解锁通道（Java pubChannel = key + ":pub"）。
		channel := lockKey + ":pub"
		pubsub := l.client.Subscribe(ctx, channel)

		// ★ TOCTOU：订阅就绪后立即再抢（pub 可能发生在订阅完成前）。
		got, err = l.tryLock(ctx, lockKey, holder, lease)
		if err != nil {
			_ = pubsub.Close()
			return nil, err
		}
		if got {
			_ = pubsub.Close()
			return l.spawnLock(lockKey, holder, fencing, lease), nil
		}

		// PTTL 兜底：锁自然过期也能醒来重试。区分 -2/-1/>=0（对照 Rust 第十二轮 P2）：
		//   -2 = 锁已不存在（刚释放/过期）→ 短 nap 立即重抢；
		//   -1 = 锁存在但无 TTL（异常态）→ 退避一个 lease 周期避免空转；
		//   >=0 = 实际剩余 TTL → 夹到 [20, lease] ms。
		// 注：go-redis v9 的 PTTL 把正数毫秒乘成 Duration；-1/-2 原样作为 Duration(-1)/Duration(-2)
		// 返回（即 -1ns / -2ns），故先取 PTTL 的「毫秒原值」再分类。
		var nap time.Duration
		raw, pErr := l.client.PTTL(ctx, lockKey).Result()
		switch {
		case pErr != nil:
			nap = time.Duration(lease) * time.Millisecond
		case raw == time.Duration(-2): // 锁已不存在
			nap = 20 * time.Millisecond
		case raw == time.Duration(-1): // 锁存在但无 TTL（异常态）
			nap = time.Duration(lease) * time.Millisecond
		default: // 正常 TTL（Duration 已是真实剩余时间）→ 夹到 [20ms, lease]
			ms := raw.Milliseconds()
			if ms < 20 {
				ms = 20
			}
			if ms > lease {
				ms = lease
			}
			nap = time.Duration(ms) * time.Millisecond
		}
		// 把 nap 夹到剩余预算——否则可能在一个长 nap 里睡过 deadline。
		if !deadline.IsZero() {
			rem := time.Until(deadline)
			if rem <= 0 {
				_ = pubsub.Close()
				return nil, newErr(KindLockTimeout, "%s: 等锁超时", lockKey)
			}
			if nap > rem {
				nap = rem
			}
		}

		// select(pub 消息, nap 兜底, ctx 取消)；任一触发即进入下一轮重试。
		ch := pubsub.Channel()
		timer := time.NewTimer(nap)
		select {
		case <-ch:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
		_ = pubsub.Close()
	}
}

// Reenter 显式本地重入：返回共享同一底层状态的新 *Lock 句柄，本地深度 +1，**不发服务端 LOCK**（§2.5）。
// 每个重入句柄需各自 Unlock；最后一个 permit Unlock 才真正释放服务端锁。
// ⚠ 契约：不得对**已最终释放**的锁 Reenter（否则产生幽灵句柄，其 Unlock 返回 KindLockNotHeld）。
func (lk *Lock) Reenter() *Lock {
	lk.depth.Add(1)
	return lk // 共享同一底层 *Lock：depth/released/看门狗/lost 均共用
}

// Unlock 显式解锁（正确性入口；鼓励 defer lock.Unlock(ctx)）。
//   - 仍有其他重入 permit（depth>1）→ 本 permit 消费，服务端锁不动，返回 KindStillReentered；
//   - 最后一个 permit → 停看门狗 + 服务端 UNLOCK + pub 唤醒等锁者；
//   - 对已最终释放的锁再次 Unlock → 返回 KindLockNotHeld；
//   - UNLOCK 命令本身报错（连接抖动）→ 释放结果不确定，看门狗已停、锁 ≤lease 过期兜底，返回 KindExecutionUnknown。
func (lk *Lock) Unlock(ctx context.Context) error {
	// depth-1：>1 说明还有其他 permit，本 permit 消费即可，服务端锁不动。
	prev := lk.depth.Add(-1) + 1 // Add 返回新值，+1 还原为旧值
	if prev > 1 {
		return &NedisError{Kind: KindStillReentered, Msg: fmt.Sprintf("%s: 仍有 %d 个重入 permit 未释放", lk.lockKey, prev-1)}
	}
	// 最后一个 permit：CAS released，防重复 UNLOCK。
	if lk.released.Swap(true) {
		return newErr(KindLockNotHeld, "%s: 锁已释放(重复 Unlock)", lk.lockKey)
	}
	return lk.serverUnlock(ctx)
}

// serverUnlock 服务端 UNLOCK + pub 唤醒（对照 Rust server_unlock）。
//
// 顺序（对照 Rust 第14轮 N14）：先 UNLOCK 再**无条件**停看门狗。理由：本 *Lock 已最终释放、无重试路径，
// 无论 UNLOCK 成败都必须 cancel 看门狗，否则成孤儿续租把已无人持有的锁续到进程死；先 UNLOCK 则锁
// 在真正释放那一刻前一直被正常续租，语义更干净。RENEW 以 hexists(holder)==1 为条件，锁已删则返 0，
// 绝不复活已删锁或窃他人锁（无双持有风险）。
func (lk *Lock) serverUnlock(ctx context.Context) error {
	res, err := lk.client.Eval(ctx, unlockLua, []string{lk.lockKey}, lk.leaseMS, lk.holder).Result()

	// 无条件停看门狗（锁已最终释放，绝不留孤儿续租），并等其退出。
	lk.cancelWatch()
	<-lk.watchDone

	if err != nil {
		if errors.Is(err, redis.Nil) {
			// 脚本 `return nil` = field 不是本 holder（未持有 / 已被抢删）。
			return newErr(KindLockNotHeld, "%s: 解锁时未持有该锁", lk.lockKey)
		}
		// UNLOCK 命令出错：释放结果不确定（可能已删/可能没删）。看门狗已停，锁 ≤lease 过期兜底；
		// 返回 ExecutionUnknown（而非裸 redis 错误）让调用方知「可能未释放、可能已释放」。
		return &NedisError{Kind: KindExecutionUnknown, Msg: fmt.Sprintf("%s: UNLOCK 失败,释放结果不确定;看门狗已停、锁将 ≤lease 过期", lk.lockKey), Wrapped: err}
	}
	// 成功 del 返回 1 → pub 唤醒等锁者（pub 失败不影响正确性，等锁者靠 PTTL 兜底迟醒）。
	if n, ok := res.(int64); ok && n == 1 {
		_ = lk.client.Publish(ctx, lk.lockKey+":pub", "").Err()
	}
	return nil
}

// Refresh 手动续租一次（对照 Rust RENEW；地道 Go 暴露为可显式调用的 Extend）。
// 通常无需调用——看门狗已自动续租；此方法用于需要立即续期或在外部调度续期的场景。
//   - 服务端确认仍持有 → 续期成功返回 nil；
//   - 服务端明确返 0 → 锁已丢失，标记 lost 并返回 KindLockNotHeld；
//   - 命令报错 → KindExecutionUnknown（不确定是否续上）。
func (lk *Lock) Refresh(ctx context.Context) error {
	res, err := lk.client.Eval(ctx, renewLua, []string{lk.lockKey}, lk.leaseMS, lk.holder).Result()
	if err != nil {
		return &NedisError{Kind: KindExecutionUnknown, Msg: fmt.Sprintf("%s: RENEW 失败,续租结果不确定", lk.lockKey), Wrapped: err}
	}
	if n, ok := res.(int64); ok && n == 1 {
		return nil
	}
	lk.markLost()
	return newErr(KindLockNotHeld, "%s: 续租失败,锁已不归本 holder", lk.lockKey)
}

// StillHeld 查询本锁当前是否仍由本 holder 持有（三态；对照 Rust still_held）。
// 直接用本锁的完整 lockKey + holder（不经 Locker.HoldsStatus 的 fullKey，避免双前缀 footgun）。
func (lk *Lock) StillHeld(ctx context.Context) HoldStatus {
	res, err := lk.client.Eval(ctx, holdsLua, []string{lk.lockKey}, lk.holder).Result()
	if err != nil {
		return HoldUnknown
	}
	if n, ok := res.(int64); ok && n == 1 {
		return HoldHeld
	}
	return HoldLost
}

// HoldsStatus 三态持有检测（HOLDS_LUA + 异常→Unknown；对照 Rust holds_status）。
// fullKey 幂等，误传已含前缀的 key 也不会双前缀恒判 Lost。查询自己持有的锁推荐用 (*Lock).StillHeld。
func (l *Locker) HoldsStatus(ctx context.Context, key, holder string) HoldStatus {
	res, err := l.client.Eval(ctx, holdsLua, []string{l.fullKey(key)}, holder).Result()
	if err != nil {
		return HoldUnknown
	}
	if n, ok := res.(int64); ok && n == 1 {
		return HoldHeld
	}
	return HoldLost
}

// WithLock 模板：加锁 → 执行 f → 解锁（推荐入口，对照 Rust with_lock）。
// f 内 panic 也会经 defer Unlock 释放（Go 的 defer 在 panic 展开时执行，这点与 Rust Drop 一致）。
func (l *Locker) WithLock(ctx context.Context, key string, opts LockOptions, f func() error) (err error) {
	lock, aerr := l.Acquire(ctx, key, opts)
	if aerr != nil {
		return aerr
	}
	defer func() {
		if uerr := lock.Unlock(ctx); uerr != nil && err == nil {
			err = uerr
		}
	}()
	return f()
}
