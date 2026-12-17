package napart

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"nasa/nabudget"
)

type TaskType uint32
type TaskOrdering uint8

const (
	Strict TaskOrdering = iota
	Relaxed
	reservedType TaskType = 1<<32 - 1
)

var (
	ErrTypeLimit = errors.New("napart: type state limit reached")
	ErrOrdering  = errors.New("napart: immutable ordering conflict")
	ErrTypeFull  = errors.New("napart: type queue full")
)

type TaskSpec struct {
	Type     TaskType
	Ordering TaskOrdering
}

type TypedLimits struct {
	QueuePerType     int
	MaxTypeStates    int
	EvidenceCapacity int
}

type FailureEvidence struct {
	TaskID    uint64
	Partition int
	Type      TaskType
	Started   bool
}

type TypedSnapshot struct {
	States      int
	Queued      int
	Delayed     int
	Borrowed    uint64
	Rejected    uint64
	Overwritten uint64
	Failures    []FailureEvidence
}

type RouteHash struct {
	value uint64
}

// RouteKey 业务作用：在接入层冻结本地路由，避免异步路径保留完整业务键。
// 参数说明：
// - key：未经规范化的路由键。
// 返回：只用于本进程分区选择的摘要。
func RouteKey(key string) RouteHash {
	var hash uint64 = 14695981039346656037
	for i := 0; i < len(key); i++ {
		hash ^= uint64(key[i])
		hash *= 1099511628211
	}
	return RouteHash{value: hash}
}

// GetOrCreateTyped 业务作用：登记有界类型调度域，每代使用独立的队列、证据与许可。
// 参数说明：
// - name：注册表内的稳定名称。
// - config：工作协程数、总容量及共享准入。
// - limits：每方向排队、方向总数与失败记录上限。
// 返回：配置合法且无冲突时返回控制对象，否则不启动任务。
func (r *RunnerRegistry) GetOrCreateTyped(name string, config RunnerConfig, limits TypedLimits) (*NamedRunner, error) {
	if limits.QueuePerType < 1 || limits.QueuePerType > 1048576 || limits.MaxTypeStates < config.Partitions ||
		limits.MaxTypeStates > 1048576 || limits.EvidenceCapacity < 1 || limits.EvidenceCapacity > 1048576 {
		return nil, ErrInvalid
	}
	return r.register(name, config, limits)
}

type laneKey struct {
	home int
	kind TaskType
}
type taskLane struct {
	order TaskOrdering
	queue list.List
	busy  bool
	ready *list.Element
}
type typedEntry struct {
	lane       *taskLane
	cancel     context.CancelFunc
	kind       TaskType
	queued     *list.Element
	stopCancel func() bool
	executing  bool
}
type typedState struct {
	limits  TypedLimits
	lanes   map[laneKey]*taskLane
	ready   list.List
	cond    *sync.Cond
	stop    chan struct{}
	changed chan struct{}
	live    map[*typedEntry]struct{}
	stats   TypedSnapshot
	next    int
}

type taskCancellation struct {
	mu      sync.Mutex
	request context.CancelFunc
}

// claim 业务作用：在 worker 领取或确定拒绝时收回票据取消权。
// 参数说明：无。
// 返回：仅首次成功，已接受取消时由已取消的上下文阻止业务正文执行。
func (c *taskCancellation) claim() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	open := c.request != nil
	c.request = nil
	return open
}

// Cancel 业务作用：在类型任务被领取前竞争唯一的取消权。
// 参数说明：无。
// 返回：首次取得取消权时为真，已领取、已终结或重复请求返回假。
func (s *Submission) Cancel() bool {
	if s == nil || s.cancel == nil {
		return false
	}
	c := s.cancel
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.request == nil {
		return false
	}
	c.request()
	c.request = nil
	return true
}

// TrySubmitTyped 业务作用：按原始分区与类型立即争取容量，严格任务共享同一串行顺序。
// 参数说明：
// - ctx：业务期限与取消。
// - key：业务路由键。
// - spec：类型及顺序要求。
// - task：返回前完成业务副作用的正文。
// 返回：受理后提供可取消票据，满载或关闭时直接拒绝。
func (h *RunnerHandle) TrySubmitTyped(ctx context.Context, key string, spec TaskSpec, task func(context.Context) error) (*Submission, error) {
	return h.SubmitAfter(ctx, RouteKey(key), spec, 0, task)
}

// SubmitAfter 业务作用：冻结路由并登记一次任务，正延迟只在到期后竞争类型队列。
// 参数说明：
// - ctx：业务期限与取消。
// - route：本地路由摘要。
// - spec：类型及顺序要求。
// - delay：最早进入队列的间隔，零表示立即提交。
// - task：业务正文。
// 返回：成功时占用全局许可并返回票据，到期拒绝通过票据终态报告。
func (h *RunnerHandle) SubmitAfter(ctx context.Context, route RouteHash, spec TaskSpec, delay time.Duration, task func(context.Context) error) (*Submission, error) {
	if h == nil || h.runner == nil {
		return nil, ErrClosed
	}
	if h.runner.typed == nil || spec.Type == reservedType || spec.Ordering > Relaxed || delay < 0 || ctx == nil || task == nil {
		return nil, ErrInvalid
	}
	return h.runner.admitTyped(ctx, route, spec, delay, task)
}

// SubmitTyped 业务作用：等待类型和全局容量，重试前重新经过共享准入。
// 参数说明：
// - ctx：同时约束等待与已受理的正文。
// - route：本地路由摘要。
// - spec：类型及顺序要求。
// - task：业务正文。
// 返回：已受理票据或终止等待的原因，等待期间不预占许可。
func (h *RunnerHandle) SubmitTyped(ctx context.Context, route RouteHash, spec TaskSpec, task func(context.Context) error) (*Submission, error) {
	if h == nil || h.runner == nil || h.runner.typed == nil || ctx == nil {
		return nil, ErrInvalid
	}
	r := h.runner
	for {
		r.mu.Lock()
		changed := r.typed.changed
		r.mu.Unlock()
		ticket, err := h.SubmitAfter(ctx, route, spec, 0, task)
		if err != ErrTypeFull && err != nabudget.ErrFull {
			return ticket, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-r.typed.stop:
			return nil, ErrClosed
		case <-changed:
		}
	}
}

// admitTyped 业务作用：把准入、容量和任务身份在同一临界区交给队列或延迟索引。
// 参数说明：
// - ctx：业务上下文。
// - route：冻结的路由摘要。
// - spec：已校验的类型与顺序。
// - delay：排队前的最短等待。
// - run：任务正文。
// 返回：登记成功时返回唯一票据，失败时不留下许可或排队项。
func (r *Runner) admitTyped(ctx context.Context, route RouteHash, spec TaskSpec, delay time.Duration, run func(context.Context) error) (*Submission, error) {
	var ticket *Submission
	accept := func() error {
		r.mu.Lock()
		defer r.mu.Unlock()
		// 共享准入与代次准入同时成立时才能发布新任务。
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
		child, cancel := context.WithCancel(ctx)
		s := &Submission{
			id:     r.stats.Accepted + 1,
			done:   make(chan struct{}),
			cancel: &taskCancellation{request: cancel},
		}
		task := &runnerTask{
			ctx:     child,
			run:     run,
			permit:  permit,
			receipt: s,
			slot:    int(route.value % uint64(len(r.partitions))),
			typed: &typedEntry{
				kind:   spec.Type,
				cancel: cancel,
			},
		}
		if delay == 0 {
			if err := r.enqueueTyped(task, spec); err != nil {
				// 尚未交给任何 worker，失败时必须同步撤销预占，调用方不会收到票据。
				permit.Release()
				cancel()
				return err
			}
		} else {
			r.typed.stats.Delayed++
			r.workers.Add(1)
			go r.awaitDue(task, spec, delay)
		}
		ticket = s
		r.typed.live[task.typed] = struct{}{}
		r.stats.Pending++
		r.stats.Accepted++
		return nil
	}
	var err error
	if r.admission == nil {
		err = accept()
	} else {
		err = r.admission.Admit(accept)
	}
	if err != nil {
		r.mu.Lock()
		r.typed.stats.Rejected++
		r.mu.Unlock()
	}
	r.observeSubmission(err)
	return ticket, err
}

// awaitDue 业务作用：到期、取消和停机由同一持有者结算，延迟期间不占严格序号。
// 参数说明：
// - task：已占全局许可的任务。
// - spec：冻结的类型与顺序。
// - delay：登记到重新竞争容量的间隔。
// 返回：成功转交队列或发布未执行原因，结束时释放定时器责任。
func (r *Runner) awaitDue(task *runnerTask, spec TaskSpec, delay time.Duration) {
	defer r.workers.Done()
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-task.ctx.Done():
	case <-r.typed.stop:
	}
	r.mu.Lock()
	r.typed.stats.Delayed--
	err := task.ctx.Err()
	if err == nil {
		// 已摘流的执行域不能因定时器到期再获取新的类型执行权。
		if !r.stats.Accepting {
			err = ErrClosed
		} else {
			err = r.enqueueTyped(task, spec)
		}
		if err != nil {
			r.typed.stats.Rejected++
		}
	}
	if err != nil && !task.receipt.cancel.claim() {
		err = context.Canceled
	}
	r.mu.Unlock()
	if err != nil {
		r.finishTask(task, Outcome{Err: err})
	}
}

// enqueueTyped 业务作用：在执行域锁内冻结类型定义并发布受理顺序。
// 参数说明：
// - task：持有全局许可且尚未入队的任务。
// - spec：所需顺序及类型。
// 返回：成功交给单一队列，容量不足或定义冲突时由调用方结算。
func (r *Runner) enqueueTyped(task *runnerTask, spec TaskSpec) error {
	t := r.typed
	key := laneKey{
		home: task.slot,
		kind: spec.Type,
	}
	lane := t.lanes[key]
	if lane == nil {
		if len(t.lanes) >= t.limits.MaxTypeStates {
			return ErrTypeLimit
		}
		lane = &taskLane{order: spec.Ordering}
		t.lanes[key] = lane
	} else if lane.order != spec.Ordering {
		// 同一方向不得在严格任务尚存时改为并行，也不允许空闲后静默改变契约。
		return ErrOrdering
	}
	if lane.queue.Len() >= t.limits.QueuePerType {
		return ErrTypeFull
	}
	e := task.typed
	e.lane = lane
	e.queued = lane.queue.PushBack(task)
	r.workers.Add(1)
	e.stopCancel = context.AfterFunc(task.ctx, func() {
		defer r.workers.Done()
		r.mu.Lock()
		// 移出队列和 worker 领取互斥，已领取的任务只能由正文退出路径归还许可。
		if e.queued == nil {
			r.mu.Unlock()
			return
		}
		lane.queue.Remove(e.queued)
		e.queued = nil
		if lane.queue.Len() == 0 && lane.ready != nil {
			t.ready.Remove(lane.ready)
			lane.ready = nil
		}
		t.stats.Queued--
		r.mu.Unlock()
		r.finishTask(task, Outcome{Err: task.ctx.Err()})
	})
	t.stats.Queued++
	t.offer(lane)
	return nil
}

// offer 业务作用：保证同一方向在共享就绪表中最多出现一次。
// 参数说明：
// - lane：当前执行域锁保护的类型队列。
// 返回：有可执行任务且没有独占者时唤醒一个空闲 worker。
func (t *typedState) offer(lane *taskLane) {
	if lane.queue.Len() > 0 && !lane.busy && lane.ready == nil {
		lane.ready = t.ready.PushBack(lane)
		t.cond.Signal()
	}
}

// typedLoop 业务作用：从共享就绪表轮转领取方向，空闲 worker 可接管任意原始分区。
// 参数说明：
// - slot：实际执行任务的 worker 编号。
// 返回：摘流且全部任务终结后退出，业务异常退出不丢失剩余队列。
func (r *Runner) typedLoop(slot int) {
	defer r.workers.Done()
	t := r.typed
	for {
		r.mu.Lock()
		for t.ready.Len() == 0 {
			if !r.stats.Accepting && r.stats.Pending == 0 {
				r.mu.Unlock()
				return
			}
			t.cond.Wait()
		}
		lane := t.ready.Remove(t.ready.Front()).(*taskLane)
		lane.ready = nil
		task := lane.queue.Remove(lane.queue.Front()).(*runnerTask)
		e := task.typed
		e.queued = nil
		task.receipt.cancel.claim()
		e.executing = true
		if e.stopCancel() {
			r.workers.Done()
		}
		// 严格方向只在正文真实退出后重新入表，迁移到不同 worker 不改变领取次序。
		lane.busy = lane.order == Strict
		t.offer(lane)
		t.stats.Queued--
		if slot != task.slot {
			t.stats.Borrowed++
		}
		t.signalCapacity()
		r.mu.Unlock()
		// 独立调用栈使业务 Goexit 不会终止负责排干的 worker，仍等待全部收尾完成。
		joined := make(chan struct{})
		go func() {
			defer close(joined)
			r.executeTask(task)
		}()
		<-joined
	}
}

// signalCapacity 业务作用：在队列或全局许可归还后通知所有等待者复验。
// 参数说明：无。
// 返回：关闭旧通知并为下一次容量变化创建独立通知。
func (t *typedState) signalCapacity() {
	close(t.changed)
	t.changed = make(chan struct{})
}

// releaseTyped 业务作用：在执行域锁内移交严格方向并保留固定容量的脱敏证据。
// 参数说明：
// - task：已取得唯一完成权的任务。
// - outcome：正文或未执行的终态。
// 返回：移除在飞索引，唤醒排干观察者及容量等待者。
func (r *Runner) releaseTyped(task *runnerTask, outcome Outcome) {
	t := r.typed
	e := task.typed
	delete(t.live, e)
	task.receipt.cancel.claim()
	e.cancel()
	if e.executing {
		e.lane.busy = false
		t.offer(e.lane)
	}
	if outcome.Err != nil {
		record := FailureEvidence{
			TaskID:    task.receipt.id,
			Partition: task.slot,
			Type:      e.kind,
			Started:   !outcome.Started.IsZero(),
		}
		if len(t.stats.Failures) < t.limits.EvidenceCapacity {
			t.stats.Failures = append(t.stats.Failures, record)
		} else {
			t.stats.Failures[t.next] = record
			t.next = (t.next + 1) % t.limits.EvidenceCapacity
			t.stats.Overwritten++
		}
	}
	t.signalCapacity()
	if r.stats.Pending == 0 && !r.stats.Accepting {
		t.cond.Broadcast()
	}
}

// TypedSnapshot 业务作用：读取本代次的类型资源、分担计数和最近失败证据。
// 参数说明：无。
// 返回：独立快照，失败按发生顺序排列，普通执行域返回空值。
func (h *RunnerHandle) TypedSnapshot() TypedSnapshot {
	if h == nil || h.runner == nil || h.runner.typed == nil {
		return TypedSnapshot{}
	}
	r := h.runner
	r.mu.Lock()
	defer r.mu.Unlock()
	t := r.typed
	s := t.stats
	s.States = len(t.lanes)
	s.Failures = append([]FailureEvidence(nil), t.stats.Failures[t.next:]...)
	s.Failures = append(s.Failures, t.stats.Failures[:t.next]...)
	return s
}

// cancelTyped 业务作用：撤销本代次所有仍在飞的类型任务，不提前归还许可。
// 参数说明：无。
// 返回：发送取消信号，业务仍须自行响应并结束。
func (r *Runner) cancelTyped() {
	if r.typed == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for e := range r.typed.live {
		e.cancel()
	}
}
