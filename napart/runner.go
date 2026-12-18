package napart

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"nasa/nabudget"
	"nasa/nalog"
)

var (
	ErrClosed       = errors.New("napart: runner admission closed")
	ErrInvalid      = errors.New("napart: invalid runner configuration or task")
	ErrWorkerExited = errors.New("napart: worker exited before task returned")
)

// Admission 将应用共享准入与任务受理线性化；回调只能执行短暂的本地受理步骤。
type Admission interface {
	// Admit 业务作用：在同一准入保护内完成受理，停机后拒绝进入回调。
	// 参数说明：
	// - accept：非阻塞的本地受理动作，不得执行任务正文或 I/O。
	// 返回：准入拒绝或受理错误；成功表示回调已完成。
	Admit(accept func() error) error
}

// RunnerConfig 固定一个本地分区执行域的容量与可选应用准入。
type RunnerConfig struct {
	Partitions int       // worker 数，范围 1..65536；路由在本 owner 生命周期内固定。
	Capacity   int       // 排队及执行合计上限，范围 1..1048576，饱和立即拒绝。
	Admission  Admission // nil 表示独立运行；应用内应绑定共享准入。
}

// Outcome 描述一次已受理任务的真实终态，与等待者是否取消无关。
type Outcome struct {
	Started  time.Time // 正文开始时间；未执行即取消或 worker 失效时为零。
	Finished time.Time // 正文返回或确定不再执行的时间。
	Err      error     // 业务失败、panic 或未执行原因；nil 表示正文成功返回。
}

// Submission 是可多次观察的本地受理凭据，不表示远端效果已提交。
type Submission struct {
	cancel  *taskCancellation
	id      uint64
	done    chan struct{}
	outcome Outcome
}

// ID 业务作用：提供本执行域内的任务身份，关联日志中的 owner_id 与 task_id。
// 参数说明: 无。
// 返回：受理时冻结的任务序号，不是跨进程或持久任务标识。
func (s *Submission) ID() uint64 {
	return s.id
}

// PanicError 表示任务正文异常退出；不把 panic 文本自动写入日志。
type PanicError struct {
	Value any // 原始 panic 值，仅由有权观察该任务的调用方读取。
}

// Error 业务作用：提供不泄漏任务正文材料的稳定失败说明。
// 参数说明: 无。
// 返回：panic 失败的分类文字。
func (e *PanicError) Error() string {
	return "napart: task panicked"
}

// Wait 业务作用：等待真实终态；取消观察不会释放任务容量或改变业务结果。
// 参数说明：
// - ctx：本次等待的取消与期限。
// 返回：已结束任务的 Outcome；等待取消时返回 context 错误，可再次等待同一凭据。
func (s *Submission) Wait(ctx context.Context) (Outcome, error) {
	select {
	case <-s.done:
		return s.outcome, nil
	default:
	}
	select {
	case <-s.done:
		return s.outcome, nil
	case <-ctx.Done():
		return Outcome{}, ctx.Err()
	}
}

// Done 业务作用：提供真实终态通知，便于组合多个已受理责任。
// 参数说明: 无。
// 返回：仅在结果已发布、执行额度已归还后关闭的只读 channel。
func (s *Submission) Done() <-chan struct{} {
	return s.done
}

type runnerTask struct {
	typed   *typedEntry
	ctx     context.Context
	run     func(context.Context) error
	permit  *nabudget.Permit
	receipt *Submission
	slot    int
}

type runnerPartition struct {
	queue []*runnerTask
	wake  chan struct{}
}

// RunnerSnapshot 是本执行域的累计受理与实际执行事实。
type RunnerSnapshot struct {
	OwnerID   uint64 // 当前进程内的执行域身份，用于区分独立实例。
	Accepting bool   // false 后永久拒绝新任务。
	Capacity  int    // 排队和执行共用的容量。
	Pending   int    // 尚未到真实终态的已受理任务。
	Running   int    // 已进入正文且尚未退出的任务。
	Accepted  uint64 // 本 owner 累计受理数。
	Completed uint64 // 已到终态的累计任务数，包含失败。
	Failed    uint64 // 以非 nil 业务结果到终态的任务数。
}

// Runner 是显式受理、有界排队、同分区串行且可反复等待关闭的本地执行器。
// 不提供持久任务、跨进程路由或跨实例唯一执行。
type Runner struct {
	stopping   chan struct{}
	typed      *typedState
	mu         sync.Mutex
	partitions []runnerPartition
	admission  Admission
	budget     *nabudget.Budget
	stats      RunnerSnapshot
	workers    sync.WaitGroup
	done       chan struct{}
	logger     *slog.Logger
	rejections [4]nalog.EventGate
	waitFault  nalog.EventGate
}

// NewRunner 业务作用：校验并启动固定数量的空闲 worker，等待显式任务受理。
// 参数说明：
// - config：冻结的分区、总容量与可选应用准入。
// 返回：独立 owner；非法配置不创建任何 worker。
func NewRunner(config RunnerConfig) (*Runner, error) {
	return newRunner(config, TypedLimits{})
}

// newRunner 业务作用：在发布执行域前固定普通队列或类型队列及其容量。
// 参数说明：
// - config：分区数量、总容量与准入来源。
// - limits：非零时启用类型调度。
// 返回：全部 worker 启动后返回独立执行域，配置非法时拒绝。
func newRunner(config RunnerConfig, limits TypedLimits) (*Runner, error) {
	if config.Partitions < 1 || config.Partitions > 65536 || config.Capacity < 1 || config.Capacity > 1048576 {
		observeRunnerConfig(false)
		return nil, ErrInvalid
	}
	observeRunnerConfig(true)
	// Runner 在共享准入临界区组合容量裁决，由自身在锁外记录受理、拒绝与真实排干事件。
	budget, err := nabudget.NewDelegated(int64(config.Capacity))
	if err != nil {
		return nil, err
	}
	id := partitionSequence.Add(1)
	r := &Runner{
		stopping:   make(chan struct{}),
		partitions: make([]runnerPartition, config.Partitions),
		admission:  config.Admission,
		budget:     budget,
		stats: RunnerSnapshot{
			OwnerID:   id,
			Accepting: true,
			Capacity:  config.Capacity,
		},
		done:   make(chan struct{}),
		logger: partitionLogger.With("runtime", "runner", "owner_id", id),
	}
	for i := range r.partitions {
		r.partitions[i].wake = make(chan struct{}, 1)
	}
	if limits != (TypedLimits{}) {
		r.typed = &typedState{
			limits:  limits,
			lanes:   make(map[laneKey]*taskLane),
			cond:    sync.NewCond(&r.mu),
			stop:    make(chan struct{}),
			changed: make(chan struct{}),
			live:    make(map[*typedEntry]struct{}),
		}
	}
	r.workers.Add(len(r.partitions))
	for i := range r.partitions {
		if r.typed != nil {
			go r.typedLoop(i)
		} else {
			go r.workerLoop(i)
		}
	}
	go func() {
		r.workers.Wait()
		state := r.Snapshot()
		decision := r.waitFault.Recovery()
		r.logger.Info("runner shutdown completed",
			"operation", "shutdown_complete",
			"state_sequence", 3,
			"accepted", state.Accepted,
			"completed", state.Completed,
			"failed", state.Failed,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
		close(r.done)
	}()
	r.logger.Info("runner started", "operation", "start", "state_sequence", 1, "partitions", config.Partitions, "capacity", config.Capacity)
	return r, nil
}

// TrySubmit 业务作用：将同 key 的任务原子受理到固定分区，排队和执行共用容量。
// 参数说明：
// - ctx：任务正文的取消与期限；排队期间取消会在出队时形成未执行终态。
// - key：本地分区路由键；同分区按成功受理顺序串行，不承诺并发调用的进入先后。
// - task：有权使用该执行域依赖的正文，不得启动未被其它 owner 接管的后台工作。
// 返回：成功受理凭据；关闭、容量不足或无效输入时不执行正文。
func (r *Runner) TrySubmit(ctx context.Context, key string, task func(context.Context) error) (*Submission, error) {
	if ctx == nil || task == nil {
		r.observeSubmission(ErrInvalid)
		return nil, ErrInvalid
	}
	if r.typed != nil {
		return r.admitTyped(ctx, RouteKey(key), TaskSpec{
			Type:     reservedType,
			Ordering: Strict,
		}, 0, task)
	}
	var receipt *Submission
	accept := func() error {
		r.mu.Lock()
		defer r.mu.Unlock()
		// 受理与关闭由同一把锁裁决，不能在停机扫描后再发布新队列元素。
		if !r.stats.Accepting {
			return ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		permit, err := r.budget.TryAcquire(1)
		if err != nil {
			return err
		}
		receipt = &Submission{
			id:   r.stats.Accepted + 1,
			done: make(chan struct{}),
		}
		slot := localSlot(key, len(r.partitions))
		partition := &r.partitions[slot]
		partition.queue = append(partition.queue, &runnerTask{
			ctx:     ctx,
			run:     task,
			permit:  permit,
			receipt: receipt,
			slot:    slot,
		})
		r.stats.Pending++
		r.stats.Accepted++
		select {
		case partition.wake <- struct{}{}:
		default:
		}
		return nil
	}
	var err error
	if r.admission == nil {
		err = accept()
	} else {
		err = r.admission.Admit(accept)
	}
	// 所有准入锁已经释放，日志 I/O 不能延迟本执行域或共享 Gate 的撤权。
	r.observeSubmission(err)
	return receipt, err
}

// StopAdmission 业务作用：停止新受理并通知 worker 排干已受理任务，不取消任务正文。
// 参数说明: 无。
// 返回：无返回值；重复调用安全，真实退出通过 Wait 观察。
func (r *Runner) StopAdmission() {
	r.mu.Lock()
	changed := r.stats.Accepting
	// 先撤销受理，再唤醒类型队列及未到期任务，防止停机后定时器再次入队。
	r.stats.Accepting = false
	if changed {
		close(r.stopping)
	}
	if changed && r.typed != nil {
		close(r.typed.stop)
		r.typed.cond.Broadcast()
	}
	r.budget.Close()
	for i := range r.partitions {
		select {
		case r.partitions[i].wake <- struct{}{}:
		default:
		}
	}
	pending := r.stats.Pending
	r.mu.Unlock()
	if changed {
		r.logger.Info("runner admission closed", "operation", "admission_stop", "state_sequence", 2, "pending", pending)
	}
}

// Wait 业务作用：等待所有 worker 与已受理任务真实退出，不因等待超时放弃 owner。
// 参数说明：
// - ctx：本次观察期限；调用前应先 StopAdmission。
// 返回：全部退出时成功；等待取消时可再次调用。
func (r *Runner) Wait(ctx context.Context) error {
	select {
	case <-r.done:
		return nil
	default:
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		select {
		case <-r.done:
			return nil
		default:
		}
		r.observeRunnerWait(ctx.Err())
		return ctx.Err()
	}
}

// Shutdown 业务作用：关闭准入并等待实际排干，共用传入的等待期限。
// 参数说明：
// - ctx：本次关闭观察期限，不重置每个任务的预算。
// 返回：真实退出或等待错误；等待失败不提前释放任务依赖。
func (r *Runner) Shutdown(ctx context.Context) error {
	r.StopAdmission()
	return r.Wait(ctx)
}

// Snapshot 业务作用：读取同一时刻的任务责任与累计结果。
// 参数说明: 无。
// 返回：独立统计值，不暴露任务正文或 key。
func (r *Runner) Snapshot() RunnerSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

// localSlot 业务作用：在单个执行域内保持 key 到分区的稳定映射。
// 参数说明：
// - key：未经隐式规范化的本地路由键。
// - count：该 owner 固定的正分区数。
// 返回：合法分区下标，不作为持久跨语言分区协议。
func localSlot(key string, count int) int {
	return int(RouteKey(key).value % uint64(count))
}

// workerLoop 业务作用：串行完成一个分区，并在 worker 意外退出时显式结束未执行责任。
// 参数说明：
// - slot：当前 worker 独占消费的分区。
// 返回：正常排干或异常退出；不会遗留无人负责的该分区凭据。
func (r *Runner) workerLoop(slot int) {
	clean := false
	defer func() {
		if !clean {
			_ = recover()
			// 分区失去执行者后停止整个 owner 的新准入，已排队任务必须得到失败事实。
			r.StopAdmission()
			r.mu.Lock()
			pending := r.partitions[slot].queue
			r.partitions[slot].queue = nil
			r.mu.Unlock()
			r.logger.Error("runner worker exited unexpectedly",
				"operation", "worker_exit",
				"partition", slot,
				"queued_failed", len(pending),
				"reason", "worker_exited",
			)
			for _, task := range pending {
				r.finishTask(task, Outcome{Err: ErrWorkerExited})
			}
		}
		r.workers.Done()
	}()
	for {
		r.mu.Lock()
		partition := &r.partitions[slot]
		if len(partition.queue) == 0 {
			stopped := !r.stats.Accepting
			r.mu.Unlock()
			if stopped {
				clean = true
				return
			}
			<-partition.wake
			continue
		}
		task := partition.queue[0]
		partition.queue[0] = nil
		partition.queue = partition.queue[1:]
		r.mu.Unlock()
		r.executeTask(task)
	}
}

// executeTask 业务作用：把取消、panic 和正常返回统一发布为一次真实终态。
// 参数说明：
// - task：当前 worker 已独占取得的任务。
// 返回：正文结束；runtime.Goexit 仍会执行收尾并由 worker 处理未执行队列。
func (r *Runner) executeTask(task *runnerTask) {
	outcome := Outcome{Err: ErrWorkerExited}
	returned := false
	defer func() {
		if value := recover(); value != nil {
			outcome.Err = &PanicError{Value: value}
		} else if !returned && !outcome.Started.IsZero() {
			// 非正常退出先撤销执行域准入，再发布失败与日志，不能让输出阻塞留下开放的死分区。
			r.StopAdmission()
		}
		r.finishTask(task, outcome)
	}()
	if err := task.ctx.Err(); err != nil {
		outcome.Err = err
		return
	}
	outcome.Started = time.Now()
	r.mu.Lock()
	r.stats.Running++
	r.mu.Unlock()
	outcome.Err = task.run(task.ctx)
	returned = true
}

// finishTask 业务作用：先归还真实执行容量，再发布凭据终态与统计。
// 参数说明：
// - task：已确定不再执行或正文已退出的唯一任务。
// - outcome：正文或未执行原因。
// 返回：释放一次容量并唤醒全部结果等待者。
func (r *Runner) finishTask(task *runnerTask, outcome Outcome) {
	outcome.Finished = time.Now()
	r.mu.Lock()
	if !outcome.Started.IsZero() {
		r.stats.Running--
	}
	r.stats.Pending--
	r.stats.Completed++
	if outcome.Err != nil {
		r.stats.Failed++
	}
	// 严格类型的下一笔任务只能在本次正文已退出后获得执行权。
	if task.typed != nil {
		r.releaseTyped(task, outcome)
	}
	task.permit.Release()
	task.receipt.outcome = outcome
	close(task.receipt.done)
	r.mu.Unlock()
	r.observeTask(task, outcome)
}

// String 业务作用：提供不包含路由键或任务正文的容量摘要。
// 参数说明: 无。
// 返回：当前排队与执行合计事实。
func (r *Runner) String() string {
	state := r.Snapshot()
	return fmt.Sprintf("napart.Runner{pending:%d,running:%d,capacity:%d}", state.Pending, state.Running, state.Capacity)
}
