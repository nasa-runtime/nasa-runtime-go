// Package napart 提供进程内按 key 路由的分区执行器。
// Runner 提供有界受理与可重复等待的终态；Executor 保留可能阻塞提交的兼容入口。
package napart

import (
	"context"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

// DefaultStopTimeout 是 Executor 等待 worker 退出的默认期限。
const DefaultStopTimeout = 2 * time.Second

// awaitInflightTimeout 限制兼容入口等待提交者的时间，不代表超时后提交者已经退出。
const awaitInflightTimeout = 2 * time.Second

// Executor 按固定分区串行执行任务；零值不可用，Submit 不提供受理回执。
type Executor struct {
	chans          []chan func()
	mask           uint32
	started        atomic.Bool
	inflight       atomic.Int64
	shutdownCh     chan struct{}
	done           chan struct{}
	shutdownOnce   sync.Once
	wg             sync.WaitGroup
	alive          []atomic.Bool
	deadPartitions atomic.Int64
	stopTimeout    atomic.Int64
	logger         *slog.Logger
	rejections     [2]nalog.EventGate
}

// New 业务作用：启动按可用 CPU 数量计算的默认分区执行器。
// 参数说明: 无。
// 返回：已启动的独立 Executor，调用方负责 Shutdown。
func New() *Executor {
	return WithPartitions(defaultPartitions())
}

// WithPartitions 业务作用：按固定路由范围创建并启动独立分区 worker。
// 参数说明：
// - n：期望分区数，至少为一并向上取整为二的幂；调用方应限制在可承担的资源规模内。
// 返回：每个分区有 64 个缓冲位置的执行器，不限制 channel 外阻塞的提交者数量。
func WithPartitions(n int) *Executor {
	pn := nextPow2(max(n, 1))
	e := &Executor{
		chans:      make([]chan func(), pn),
		mask:       uint32(pn - 1),
		alive:      make([]atomic.Bool, pn),
		shutdownCh: make(chan struct{}),
		done:       make(chan struct{}),
		logger:     partitionLogger.With("runtime", "executor", "owner_id", partitionSequence.Add(1)),
	}
	e.stopTimeout.Store(int64(DefaultStopTimeout))
	e.started.Store(true)
	for slot := 0; slot < pn; slot++ {
		e.chans[slot] = make(chan func(), 64)
		e.alive[slot].Store(true)
		e.wg.Add(1)
		go e.worker(slot)
	}
	e.logger.Info("executor started", "operation", "start", "state_sequence", 1, "partitions", pn)
	return e
}

// WithStopTimeout 业务作用：调整后续关闭调用观察 worker 退出的等待期限。
// 参数说明：
// - d：worker 等待上限；非正值表示立即到期，不取消尚在执行的正文。
// 返回：同一执行器；不改变固定的提交者等待期限，也不强制终止 goroutine。
func (e *Executor) WithStopTimeout(d time.Duration) *Executor {
	e.stopTimeout.Store(int64(d))
	e.logger.Info("executor shutdown wait configured", "operation", "configure_wait", "timeout_ms", d.Milliseconds())
	return e
}

// Submit 业务作用：把任务投递到 key 所属分区，由该分区串行执行。
// 参数说明：
// - key：当前执行域的本地路由身份，不写入组件日志。
// - task：业务正文；应自行保留外部副作用与失败责任。
// 返回：无返回值；关闭或分区已失效时拒绝，满队列时可能阻塞，返回不证明执行完成。
func (e *Executor) Submit(key string, task func()) {
	if !e.started.Load() {
		e.observeLegacyRejection(0, "admission_closed")
		return
	}
	e.inflight.Add(1)
	// 登记提交责任后复验准入，避免停机已经开始仍新增未被观察的发送。
	if !e.started.Load() {
		e.inflight.Add(-1)
		e.observeLegacyRejection(0, "admission_closed")
		return
	}
	slot := e.slotOf(key)
	if !e.alive[slot].Load() {
		// 先归还未被受理的提交责任，日志输出不能延迟停机的在途计数归零。
		e.inflight.Add(-1)
		e.observeLegacyRejection(1, "partition_unavailable")
		return
	}
	e.chans[slot] <- task
	e.inflight.Add(-1)
}

// Shutdown 业务作用：关闭兼容入口准入，通知 worker 排空队列并有限等待退出。
// 参数说明：
// - ctx：worker 等待阶段的取消与期限，不覆盖此前固定的提交者等待阶段。
// 返回：无返回值；重复调用直接返回，超时仍可能有正文或提交者存活，应使用 Runner 获得可重复观察合同。
func (e *Executor) Shutdown(ctx context.Context) {
	// 撤销准入先于任何等待和日志，慢输出不能重新开放任务受理。
	if !e.started.Swap(false) {
		return
	}
	producersDrained := e.awaitInflightDrained()
	e.shutdownOnce.Do(func() {
		close(e.shutdownCh)
	})
	go func() {
		e.wg.Wait()
		// worker 退出不证明超时的提交者已返回，也不能把失效分区的残留说成已执行。
		e.logger.Info("executor workers exited",
			"operation", "workers_complete",
			"state_sequence", 3,
			"inflight", e.inflight.Load(),
			"dead_partitions", e.deadPartitions.Load(),
			"closed_suppressed", e.rejections[0].Snapshot().Suppressed,
			"unavailable_suppressed", e.rejections[1].Snapshot().Suppressed,
		)
		close(e.done)
	}()
	// 停止广播已发布，后续日志阻塞也不阻止 worker 观察关闭信号。
	e.logger.Info("executor admission closed", "operation", "admission_stop", "state_sequence", 2, "inflight", e.inflight.Load())
	if !producersDrained {
		e.logger.Error("executor producers remain after shutdown deadline", "operation", "producer_drain", "reason", "deadline_exceeded", "inflight", e.inflight.Load())
	}
	timeout := time.Duration(e.stopTimeout.Load())
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-e.done:
		return
	case <-timer.C:
		e.logger.Warn("executor shutdown wait expired", "operation", "shutdown_wait", "reason", "deadline_exceeded", "timeout_ms", timeout.Milliseconds())
	case <-ctx.Done():
		reason := "canceled"
		if ctx.Err() == context.DeadlineExceeded {
			reason = "deadline_exceeded"
		}
		e.logger.Warn("executor shutdown wait expired", "operation", "shutdown_wait", "reason", reason)
	}
}

// awaitInflightDrained 业务作用：在发布停止广播前有限等待已进入的提交者退出发送。
// 参数说明: 无。
// 返回：true 表示观察到在途计数归零；false 表示仍有未完成的提交责任。
func (e *Executor) awaitInflightDrained() bool {
	deadline := time.Now().Add(awaitInflightTimeout)
	for e.inflight.Load() > 0 {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(50 * time.Microsecond)
	}
	return true
}

// IsHealthy 业务作用：判断执行器是否仍允许提交且所有分区均未报告失效。
// 参数说明: 无。
// 返回：当前健康观察值，不授予后续任务受理或执行保证。
func (e *Executor) IsHealthy() bool {
	return e.started.Load() && e.deadPartitions.Load() == 0
}

// DeadPartitions 业务作用：暴露失去 worker 的分区数量，供宿主判断执行能力下降。
// 参数说明: 无。
// 返回：累计失效分区数；同一分区只计一次。
func (e *Executor) DeadPartitions() int64 {
	return e.deadPartitions.Load()
}

// Partitions 业务作用：提供本执行域冻结的分区数。
// 参数说明: 无。
// 返回：构造时确定的二次幂分区数量。
func (e *Executor) Partitions() int {
	return int(e.mask) + 1
}

// IsStarted 业务作用：观察兼容入口是否尚未停止新提交。
// 参数说明: 无。
// 返回：准入标记；true 不代表所有分区均健康。
func (e *Executor) IsStarted() bool {
	return e.started.Load()
}

// markDead 业务作用：撤销失效分区的后续受理资格并记录尚未执行的队列规模。
// 参数说明：
// - slot：异常退出 worker 对应的固定分区。
// 返回：无返回值；状态变化先于 ERROR 日志，不宣称队列已被执行或补偿。
func (e *Executor) markDead(slot int) {
	if e.alive[slot].CompareAndSwap(true, false) {
		e.deadPartitions.Add(1)
		e.logger.Error("executor partition worker exited unexpectedly", "operation", "worker_exit", "reason", "worker_exited", "partition", slot, "queued", len(e.chans[slot]), "inflight", e.inflight.Load())
	}
}

// observeLegacyRejection 业务作用：对固定拒绝原因限频，避免停止后的重复调用淹没诊断。
// 参数说明：
// - index：关闭或分区失效的固定类别下标。
// - reason：有限稳定原因，不接收调用方的业务内容。
// 返回：无返回值；保留重复抑制计数，不建立历史 key 表。
func (e *Executor) observeLegacyRejection(index int, reason string) {
	if decision := e.rejections[index].Failure(); decision.Emit {
		e.logger.Warn("executor submission rejected", "operation", "submit", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// slotOf 业务作用：保持同一执行域内相同 key 的固定路由，确保同分区串行。
// 参数说明：
// - key：未经规范化的本地身份。
// 返回：固定分区下标，不作为跨语言持久路由协议。
func (e *Executor) slotOf(key string) int {
	var val uint64 = 14695981039346656037
	for i := 0; i < len(key); i++ {
		val ^= uint64(key[i])
		val *= 1099511628211
	}
	return int(spread(val) & e.mask)
}

// worker 业务作用：串行消费分区任务，停止时排空已可见队列，异常退出时撤销分区资格。
// 参数说明：
// - slot：当前 worker 独占消费的分区。
// 返回：正文和终态诊断结束后归还 worker 责任；不保证超时提交者随后发送的任务被消费。
func (e *Executor) worker(slot int) {
	clean := false
	defer func() {
		defer e.wg.Done()
		if !clean {
			_ = recover()
			e.markDead(slot)
		} else {
			e.logger.Debug("executor worker stopped", "operation", "worker_stop", "partition", slot)
		}
	}()
	ch := e.chans[slot]
	for {
		// 优先观察停止广播，避免新一轮随机选择延迟已开始的排干。
		select {
		case <-e.shutdownCh:
			e.drain(slot, ch)
			clean = true
			return
		default:
		}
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

// drain 业务作用：串行处理停止时已可见的排队任务，不再等待新提交。
// 参数说明：
// - slot：用于失败事件关联的固定分区。
// - ch：当前 worker 独占消费的队列。
// 返回：队列暂时为空后返回，不把它作为外部提交者全部退出的证明。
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

// runJob 业务作用：在当前 worker 中同步执行正文并隔离单次 panic，维持分区顺序。
// 参数说明：
// - slot：当前固定分区。
// - task：需要顺序完成的业务正文。
// 返回：正文正常返回或 panic 被分类记录；Goexit 由 worker 的失效路径处理。
func (e *Executor) runJob(slot int, task func()) {
	defer func() {
		if recover() != nil {
			e.logger.Error("executor task panicked", "operation", "task_complete", "reason", "task_panicked", "partition", slot)
		}
	}()
	task()
}

// defaultPartitions 业务作用：根据可用 CPU 提供默认 worker 数量。
// 参数说明: 无。
// 返回：至少两个 worker 的期望数量，最终二次幂取整由构造入口完成。
func defaultPartitions() int {
	n := runtime.NumCPU()
	if n < 1 {
		n = 1
	}
	return n * 2
}

// nextPow2 业务作用：使固定路由掩码对应完整的二次幂分区范围。
// 参数说明：
// - n：正的、可表示为有效分区规模的期望数量。
// 返回：不小于 n 的最小二次幂，调用方负责限制资源规模。
func nextPow2(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// spread 业务作用：在按掩码选分区前混合 hash 的高低位。
// 参数说明：
// - h：原始路由 hash。
// 返回：混合后的非负三十一位路由值。
func spread(h uint64) uint32 {
	return uint32((h ^ (h >> 16)) & 0x7fff_ffff)
}
