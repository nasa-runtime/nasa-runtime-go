// Package napart 提供进程内按 key 路由的分区执行器。
// 每个分区拥有独立 worker 与有界 channel；Submit 可能等待容量，任务不具备持久投递保证。
// 使用方需要管理执行器生命周期，关闭等待结束不代表所有不响应取消的任务已退出。
package napart

import (
	"context"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultStopTimeout 停机 worker-join 默认上界(对标 Java stopTimeoutMs 默认 2000ms)。
const DefaultStopTimeout = 2 * time.Second

// awaitInflightTimeout 等 inflight 归零的上界(对标 Rust await_inflight_drained 的 2s)。
const awaitInflightTimeout = 2 * time.Second

// Executor 同 key 串行执行器(生产硬化版)。
//
// 用 New / WithPartitions 构造(构造即启动 worker)。零值不可用。
type Executor struct {
	// 各 partition 的提交端 channel(每个对应一个 worker goroutine)。
	chans []chan func()
	// 路由掩码 = partition 数 - 1(partition 数恒为 2 的幂,故可用位与取槽)。
	mask uint32
	// 启停闸门:false = 拒收新任务。
	// Go 的 atomic 默认是顺序一致(seq-cst),对齐 Rust 的 SeqCst。
	started atomic.Bool
	// 在途 producer 计数:Submit 期间 +1,完成 -1。Shutdown 据此判断「还有没有
	// producer 正在投递」。用 int64 对齐 Rust AtomicI64。
	inflight atomic.Int64
	// 关停广播:Shutdown 时 close(shutdownCh)。Go 中「关闭的 channel 可被任意多个
	// reader 立刻读到零值」,正好替代 Rust 的 watch::Sender<bool> 一对多广播。
	shutdownCh chan struct{}
	// 保证 close(shutdownCh) 只执行一次(幂等 Shutdown 的一部分)。
	shutdownOnce sync.Once
	// 等所有 worker 退出。
	wg sync.WaitGroup
	// 每个 partition 的存活标记(#1 防黑洞):worker 正常运行=true;worker 异常死亡
	// (非任务级 panic)或 send 失败时置 false。死后该 slot 的 Submit 直接拒收 +
	// 告警,而不是把同 key 资金任务静默滞留成黑洞。
	alive []atomic.Bool
	// 已死亡 partition 计数(对外健康面板用),对标 deadPartitions。
	deadPartitions atomic.Int64
	// 停机 worker-join 上界(对标 stop-timeout-ms;默认 2s)。
	stopTimeout time.Duration
}

// New 用默认 partition 数(2 × CPU,向上取 2 的幂)构造并启动。
func New() *Executor {
	return WithPartitions(defaultPartitions())
}

// WithPartitions 指定 partition 数构造并启动(向上取整为 2 的幂)。
//
// 链式 builder 起点:WithPartitions(8).WithStopTimeout(...)。
func WithPartitions(n int) *Executor {
	// 向上取 2 的幂:与 Rust n.max(1).next_power_of_two() 一致。
	// 取 2 的幂后路由可用「位与掩码」代替取模,且与 Java 扩容语义一致。
	pn := nextPow2(max(n, 1))

	e := &Executor{
		chans:       make([]chan func(), pn),
		mask:        uint32(pn - 1),
		alive:       make([]atomic.Bool, pn),
		shutdownCh:  make(chan struct{}),
		stopTimeout: DefaultStopTimeout,
	}
	e.started.Store(true)

	for slot := 0; slot < pn; slot++ {
		// 带一点缓冲减少 producer 阻塞;容量不影响语义(同 slot 仍 FIFO 串行)。
		e.chans[slot] = make(chan func(), 64)
		e.alive[slot].Store(true)
		e.wg.Add(1)
		go e.worker(slot)
	}

	slog.Info("Executor started", "partitions", pn)
	return e
}

// WithStopTimeout 设停机 worker-join 上界(对标 stop-timeout-ms;默认 2s)。链式:
//
//	napart.WithPartitions(8).WithStopTimeout(5 * time.Second)
//
// 调大=更耐心等 drain;调小=更快放弃挂住的在途任务。
func (e *Executor) WithStopTimeout(d time.Duration) *Executor {
	e.stopTimeout = d
	return e
}

// Submit 提交一个任务:同 key 严格按提交顺序串行执行,不同 key 最大并发。
//
// 准入闸门(不丢任务的核心,与 Rust submit 一字不差):
//
//	先 inflight+1,再【二次检查】started。配合 Shutdown「先关 started、再等 inflight
//	清零」,保证不存在「producer 的 send 落进将被遗弃的通道」的窗口。
//	soundness 见 Shutdown 注释。
func (e *Executor) Submit(key string, task func()) {
	// 快速短路:已关闭直接拒(省掉 inflight 抖动)。
	if !e.started.Load() {
		return
	}
	// 进闸:占一个在途名额。
	e.inflight.Add(1)
	// 二次检查:Shutdown 可能在 Add(1) 后才关 started;此时不再投递(让 worker 干净
	// 排空已发布任务)。Go atomic 默认 seq-cst,提供与 Rust SeqCst 同样的 StoreLoad
	// 全序,这正是 double-check 闸门正确性所依赖的。
	if !e.started.Load() {
		e.inflight.Add(-1)
		return
	}
	slot := e.slotOf(key)
	// #1 防黑洞:该 slot 的 worker 已死则拒收 + 告警(不静默吞同 key 资金任务)。
	if !e.alive[slot].Load() {
		slog.Error("Executor partition dead; rejecting submit (avoid black hole)", "slot", slot)
		e.inflight.Add(-1)
		return
	}
	// 此刻 Shutdown 必在等 inflight 清零(它已观测到我们的 +1)→ 通道仍有消费者,
	// send 不会落进无人消费的通道。
	// 注:Go 没有 Rust「Sender 全部 drop → send 返回 Err」那种即时失败信号——我们用
	// alive 标记来等价表达「接收端是否还活着」,所以这里 send 前已先查 alive。
	e.chans[slot] <- task
	// 出闸。
	e.inflight.Add(-1)
}

// Shutdown 优雅停机(不丢任务)。返回时:所有已准入任务跑完、所有 worker 已退出
//
//	(或超时后放弃等待 —— 见下方「Go 无法强杀 goroutine」)。幂等。
//
// ctx 可用于在 stopTimeout 之外再加一道取消(ctx 取消则提前放弃 join)。
//
// 步骤 & soundness(与 Rust 版一致):
//  1. started = false(关闸,拒新)。swap 旧值实现幂等。
//  2. 等 inflight 清零。为什么不丢任务 —— 经典 double-check(seq-cst 提供 StoreLoad
//     顺序):producer 若在「+1 后的二次检查」读到 started=false → 自己 -1 退出,
//     没 send,无损失;若二次检查读到 started=true(发生在本步关闸之前)→ 它一定
//     send 成功,且它的 +1 对本步 inflight 读可见(seq-cst 全序),故本步会等它 -1
//     → 不会在它 send 途中就放行。两种情形都不存在「send 落进无人消费通道」窗口。
//  3. close(shutdownCh) 广播停机。此刻 inflight=0 ⇒ 无在途 send ⇒ 通道内容已全就位。
//  4. worker 收到信号后把残余完全排空(无 in-flight hole),再退出。
//  5. join 所有 worker:在 stopTimeout 上界内 → 返回即「真的都跑完、都退出了」。
//
// ★ Go 无法强杀 goroutine 的处置(与 Rust 唯一的语义缺口):
//
//	Rust 在 join 超时后会 abort_handle().abort() 真正取消卡死的 worker。Go 没有
//	抢占式杀 goroutine 的能力,超时后只能放弃等待(WaitGroup 不可中断,故用
//	done channel + select 实现「等到 / 超时放弃」),打 error 告警,留 orphan
//	goroutine。这与 Java「超时后留 orphan + error 返回」一致。
func (e *Executor) Shutdown(ctx context.Context) {
	// 幂等:已关过就直接返回(swap 返回旧值;旧值已是 false 说明别人在关/关过了)。
	if !e.started.Swap(false) {
		return
	}
	// 2. 等在途 producer 清零(bounded,防卡死)。
	e.awaitInflightDrained()
	// 3. 通知 worker drain 残余并退出(close 广播;Once 保证只关一次)。
	e.shutdownOnce.Do(func() { close(e.shutdownCh) })

	// 5. join 所有 worker,封顶 stopTimeout。
	//    用 done channel 把不可中断的 wg.Wait() 变成可 select 的事件;超时 / ctx 取消
	//    则放弃等待直接返回(留 orphan goroutine —— Go 无法强杀,见函数级注释)。
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(e.stopTimeout)
	defer timer.Stop()
	select {
	case <-done:
		slog.Info("Executor shutdown complete")
	case <-timer.C:
		slog.Error("Executor worker join timeout; abandoning — 残余在途任务可能未 drain 完(Go 无法强杀 goroutine,留 orphan)",
			"stopTimeout", e.stopTimeout)
	case <-ctx.Done():
		slog.Error("Executor shutdown ctx canceled; abandoning join — 留 orphan goroutine", "err", ctx.Err())
	}
}

// awaitInflightDrained 等 inflight 归零;bounded 2s 防卡死(在途窗口仅
// 「+1→send→-1」纳秒级,正常瞬间清零)。与 Rust 用 sleep 退避一致。
func (e *Executor) awaitInflightDrained() {
	deadline := time.Now().Add(awaitInflightTimeout)
	for e.inflight.Load() > 0 {
		if time.Now().After(deadline) {
			slog.Error("Executor awaitInflightDrained timeout (2s); producers still in-flight; their tasks may be lost",
				"inflight", e.inflight.Load())
			return
		}
		// 让出执行权 + 极短退避;不空转烧核(对齐 Rust tokio sleep 50us)。
		time.Sleep(50 * time.Microsecond)
	}
}

// IsHealthy 是否健康:仍在运行 且 无死亡 partition(对标 isHealthy)。
// 任一 partition worker 异常死亡后返回 false,监控/oncall 据此决策。
func (e *Executor) IsHealthy() bool {
	return e.started.Load() && e.deadPartitions.Load() == 0
}

// DeadPartitions 已死亡 partition 数(0 = 全部健康),对标 deadPartitionCount。
func (e *Executor) DeadPartitions() int64 {
	return e.deadPartitions.Load()
}

// Partitions partition 总数(恒为 2 的幂)。
func (e *Executor) Partitions() int {
	return int(e.mask) + 1
}

// IsStarted 是否仍在运行(未 Shutdown)。
func (e *Executor) IsStarted() bool {
	return e.started.Load()
}

// markDead 把某 slot 标记为死亡(true→false 仅记一次,避免重复计数),并告警。
// 「仅记一次」用 CompareAndSwap 实现(对齐 Rust alive[slot].swap(false) 的旧值判断)。
func (e *Executor) markDead(slot int) {
	if e.alive[slot].CompareAndSwap(true, false) {
		e.deadPartitions.Add(1)
		slog.Error("Executor partition worker gone — marked dead, further same-key submits will be rejected", "slot", slot)
	}
}

// slotOf 路由:hash(key) → spread → 位与掩码取槽。
//
// 为什么用 hash/fnv 而不是 maphash:slotOf 必须对同一 key 永远返回同一 slot(同 key
// 串行的前提)。Go 的 maphash 每个进程随机 seed,同一 key 跨 Hash 实例不稳定,会破坏
// 「同 key 总落同 slot」。fnv 是确定性 hash,无随机 seed,稳定可复现。
//
// spread/mask 逻辑原样照搬 Rust:spread(h) = (h ^ h>>16) & 0x7fffffff,slot = spread & mask。
// (Java HashMap 同款扰动:把高位混入低位,避免低位 mask 时高位信息丢失导致分布不均。)
func (e *Executor) slotOf(key string) int {
	// 内联 FNV-1a 64位哈希算法，消除 hash/fnv 结构体实例化和 []byte(key) 动态类型转换开销
	var val uint64 = 14695981039346656037
	for i := 0; i < len(key); i++ {
		val ^= uint64(key[i])
		val *= 1099511628211
	}
	return int(spread(val) & e.mask)
}

// worker partition worker goroutine:顺序消费保证同 key 串行;收到关停信号后
// 【drain 残余】再退出。
//
// worker 死亡检测(对标 Rust DeathGuard via Drop):函数顶部 defer 检查 clean 标志。
//   - 正常退出(收到 shutdown / channel 关闭后 break)→ clean=true,defer 不判死。
//   - 异常退出(loop 本体发生非任务级 panic)→ defer recover + markDead(slot)。
//     注:单笔【任务】的 panic 由 runJob 内部就地 recover 隔离,不会冒泡到这里,
//     故任务 panic 不会被误判为 worker 死亡。
func (e *Executor) worker(slot int) {
	clean := false
	defer func() {
		e.wg.Done()
		if !clean {
			// loop 本体异常(非任务级 panic)→ worker 死亡。recover 防止 panic 继续
			// 炸掉整个进程,并标记该 partition 死亡(仅记一次)。
			_ = recover()
			e.markDead(slot)
			slog.Error("Executor worker died abnormally — marked dead to avoid black hole", "slot", slot)
		} else {
			slog.Debug("Executor worker stopped", "slot", slot)
		}
	}()

	ch := e.chans[slot]
	for {
		// biased 优先级(对齐 Rust select! { biased; shutdown 优先 }):
		// 先用非阻塞 select 探一下 shutdown;命中则 drain 残余并退出。Go 的 select
		// 在多分支就绪时是随机选,所以要单独先查一次 shutdown 才能保证「优先关停」。
		select {
		case <-e.shutdownCh:
			// 关停时 inflight 已清零(Shutdown 先等清零再 close)→ 无在途 send →
			// 把 channel 残余完全排空,不丢任何已准入任务,再退出。
			e.drain(slot, ch)
			clean = true
			return
		default:
		}

		// 阻塞等下一个任务 或 关停信号。
		select {
		case <-e.shutdownCh:
			e.drain(slot, ch)
			clean = true
			return
		case task := <-ch:
			e.runJob(slot, task)
		}
	}
}

// drain 把 channel 里已就位的残余任务全部跑完(非阻塞,取空即止)。
func (e *Executor) drain(slot int, ch chan func()) {
	for {
		select {
		case task := <-ch:
			e.runJob(slot, task)
		default:
			return
		}
	}
}

// runJob 执行单个任务,带 panic 隔离。
//
// 为什么用 defer/recover 同步包裹、而【不】再起 goroutine:
//
//	同 key 串行要求 worker 顺序读 channel 并【同步等每笔跑完】才读下一笔。若把任务
//	丢进新 goroutine,worker 会立刻去读下一笔,破坏串行序。Rust 的 spawn(job).await
//	是「隔离崩溃但仍同步等完成」,在 Go 里对应的是「同步调用 + defer/recover 兜住
//	panic」——既隔离了崩溃(单笔 panic 不杀 worker、不冒泡判死),又保住了串行序。
func (e *Executor) runJob(slot int, task func()) {
	defer func() {
		if r := recover(); r != nil {
			// 单笔任务 panic:就地隔离,不杀 worker、不影响后续同 key 任务。
			slog.Error("Executor job panicked (isolated)", "slot", slot, "panic", r)
		}
	}()
	task()
}

// ════════════════════════════════════════════════════════════════════════════
// 工具
// ════════════════════════════════════════════════════════════════════════════

// defaultPartitions 默认 partition 数:2 × CPU(后续 WithPartitions 会向上取 2 的幂)。
func defaultPartitions() int {
	n := runtime.NumCPU()
	if n < 1 {
		n = 1
	}
	return n * 2
}

// nextPow2 向上取整到不小于 n 的最小 2 的幂(n>=1)。对齐 Rust next_power_of_two。
func nextPow2(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// spread Java HashMap / Rust 同款扰动:把高 16 位混入低位,再清掉符号位。
// 原样照搬 Rust:((h ^ (h >> 16)) & 0x7fff_ffff)。
func spread(h uint64) uint32 {
	return uint32((h ^ (h >> 16)) & 0x7fff_ffff)
}
