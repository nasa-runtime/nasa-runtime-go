package nasched

import (
	"container/list"
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"nasa/nalog"
)

// TimeWheel 使用固定时间格点驱动本地一次性回调；零值不可用，不提供执行总容量。
// Stop 撤销未来触发，Wait 观察已分派回调与日志的实际退出。
type TimeWheel struct {
	tickDuration time.Duration
	bucketNum    int
	buckets      []*list.List
	tasks        map[string]*taskElement
	lock         sync.Mutex
	cursor       int
	ticker       *time.Ticker
	quit         chan struct{}
	loopDone     chan struct{}
	startDone    chan struct{}
	stopDone     chan struct{}
	done         chan struct{}
	callbacks    sync.WaitGroup
	state        TimeWheelSnapshot
	nextID       uint64
	logger       *slog.Logger
	rejections   [2]nalog.EventGate
	failures     [2]nalog.EventGate
	waitFault    nalog.EventGate
}

// TimeWheelSnapshot 描述当前时间轮的内存状态，身份仅在本进程内有效。
type TimeWheelSnapshot struct {
	OwnerID    uint64 // 当前进程中的实例身份。
	Started    bool   // 是否曾启动唯一触发循环，停止后不清零。
	Stopped    bool   // 本实例已永久撤销登记和触发资格。
	Queued     int    // 尚未分派的计时项数量。
	Active     int    // 已分派、正文或日志尚未退出的回调数量。
	Registered uint64 // 成功登记次数，包括同 key 替换。
	Replaced   uint64 // 被同 key 新计时项替换的旧计时项数量。
	Canceled   uint64 // 显式 Cancel 或 Stop 撤销的待触发数量。
	Completed  uint64 // 正文与结果日志均已退出的回调数量。
	Failed     uint64 // Completed 中 panic 或异常退出的数量。
}

type taskElement struct {
	key       string
	id        uint64
	rounds    int64
	deadline  time.Time
	callback  func()
	bucketIdx int
	element   *list.Element
}

var wheelConfigFault nalog.EventGate

// NewTimeWheel 业务作用：准备独立的时间轮与固定数量的桶，尚不启动触发循环。
// 参数说明：
// - tickDuration：正的时间格点间隔，实际触发可能晚于格点。
// - bucketNum：桶数，范围 1..65536；不代表任务或并发回调容量。
// 返回：未启动的时间轮；非法配置返回错误且不分配桶或启动 goroutine。
func NewTimeWheel(tickDuration time.Duration, bucketNum int) (*TimeWheel, error) {
	if tickDuration <= 0 || bucketNum < 1 || bucketNum > 65536 {
		if decision := wheelConfigFault.Failure(); decision.Emit {
			schedulerLogger.Warn("time wheel configuration rejected", "runtime", "timewheel", "operation", "configure", "reason", "invalid_configuration", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, errors.New("nasched: invalid time wheel configuration")
	}
	ownerID := schedulerSequence.Add(1)
	tw := &TimeWheel{
		tickDuration: tickDuration,
		bucketNum:    bucketNum,
		buckets:      make([]*list.List, bucketNum),
		tasks:        make(map[string]*taskElement),
		quit:         make(chan struct{}),
		loopDone:     make(chan struct{}),
		startDone:    make(chan struct{}),
		stopDone:     make(chan struct{}),
		done:         make(chan struct{}),
		state:        TimeWheelSnapshot{OwnerID: ownerID},
		logger:       schedulerLogger.With("runtime", "timewheel", "owner_id", ownerID),
	}
	for index := range tw.buckets {
		tw.buckets[index] = list.New()
	}
	if decision := wheelConfigFault.Recovery(); decision.Emit {
		tw.logger.Info("time wheel configuration accepted", "operation", "configure", "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	tw.logger.Info("time wheel created", "operation", "create", "state_sequence", 1, "tick_ns", int64(tickDuration), "buckets", bucketNum)
	return tw, nil
}

// Start 业务作用：启动唯一触发循环，重复调用不增加 ticker 或 worker。
// 参数说明: 无。
// 返回：无返回值；停止后的时间轮不可重新启动，记录有限拒绝事件。
func (tw *TimeWheel) Start() {
	tw.lock.Lock()
	if tw.state.Stopped {
		// Stop 已永久撤销本实例，拒绝创建无人接管的新 ticker。
		tw.lock.Unlock()
		tw.observeRejection(0, "start", "admission_closed")
		return
	}
	if tw.state.Started {
		tw.lock.Unlock()
		return
	}
	tw.state.Started = true
	tw.ticker = time.NewTicker(tw.tickDuration)
	ticker := tw.ticker
	tw.lock.Unlock()
	go tw.run(ticker)
	go tw.finish()
	defer close(tw.startDone)
	tw.logger.Info("time wheel started", "operation", "start", "state_sequence", 2)
}

// Stop 业务作用：撤销新登记和未来触发，丢弃尚未分派的计时项并保留既有回调责任。
// 参数说明: 无。
// 返回：无返回值；不等待已分派回调，日志可能同步阻塞，真实退出可继续 Wait。
func (tw *TimeWheel) Stop() {
	tw.lock.Lock()
	if tw.state.Stopped {
		tw.lock.Unlock()
		return
	}
	// 先撤权、停止 ticker 并释放待触发引用，慢日志不再允许新回调被分派。
	tw.state.Stopped = true
	pending := len(tw.tasks)
	active := tw.state.Active
	tw.state.Canceled += uint64(pending)
	tw.tasks = nil
	for _, bucket := range tw.buckets {
		bucket.Init()
	}
	if tw.ticker != nil {
		tw.ticker.Stop()
	}
	close(tw.quit)
	unstarted := !tw.state.Started
	if unstarted {
		close(tw.loopDone)
		close(tw.startDone)
	}
	tw.lock.Unlock()
	if unstarted {
		go tw.finish()
	}
	defer close(tw.stopDone)
	tw.logger.Info("time wheel admission closed", "operation", "admission_stop", "state_sequence", 3, "canceled", pending, "active", active)
}

// AddTimer 业务作用：登记或替换同一 key 尚未分派的一次性回调。
// 参数说明：
// - delay：等待时间，负值按零处理；以实际登记时刻确定最早触发时间。
// - key：本实例中的替换身份，不进入日志。
// - callback：同步业务正文；不自动重试，不得把游离 goroutine 当作已完成责任。
// 返回：无回执；停止、空正文或身份序号耗尽时拒绝，已分派回调不能被同 key 替换。
func (tw *TimeWheel) AddTimer(delay time.Duration, key string, callback func()) {
	if callback == nil {
		tw.observeRejection(1, "register", "invalid_callback")
		return
	}
	if delay < 0 {
		delay = 0
	}
	tw.lock.Lock()
	if tw.state.Stopped || tw.nextID == ^uint64(0) {
		// 关闭和身份耗尽都不得创建无法明确关联的新责任。
		reason := "admission_closed"
		if !tw.state.Stopped {
			reason = "timer_id_exhausted"
		}
		tw.lock.Unlock()
		tw.observeRejection(0, "register", reason)
		return
	}
	if old, exists := tw.tasks[key]; exists {
		tw.removeTask(old)
		tw.state.Replaced++
	}
	ticks := int64(delay / tw.tickDuration)
	if delay%tw.tickDuration != 0 {
		ticks++
	}
	if ticks < 1 {
		ticks = 1
	}
	// cursor 是下一次处理的桶；减一后计算整圈，避免整圈边界额外等待一轮。
	offset := ticks - 1
	bucketIdx := (tw.cursor + int(offset%int64(tw.bucketNum))) % tw.bucketNum
	tw.nextID++
	task := &taskElement{
		key:       key,
		id:        tw.nextID,
		rounds:    offset / int64(tw.bucketNum),
		deadline:  time.Now().Add(delay),
		callback:  callback,
		bucketIdx: bucketIdx,
	}
	task.element = tw.buckets[bucketIdx].PushBack(task)
	tw.tasks[key] = task
	tw.state.Registered++
	tw.lock.Unlock()
	if decision := tw.rejections[1].Recovery(); decision.Emit {
		tw.logger.Info("time wheel registration resumed", "operation", "register", "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// Cancel 业务作用：取消尚未分派的同 key 计时项。
// 参数说明：
// - key：本实例中的替换身份。
// 返回：无返回值；正常未命中保持静默，已经分派或执行的正文不被取消。
func (tw *TimeWheel) Cancel(key string) {
	tw.lock.Lock()
	defer tw.lock.Unlock()
	if task, exists := tw.tasks[key]; exists {
		tw.removeTask(task)
		tw.state.Canceled++
	}
}

// removeTask 业务作用：在时间轮锁内同时撤销桶节点和身份索引。
// 参数说明：
// - task：仍由待触发集合持有的计时项。
// 返回：无返回值；不触碰已经分派的回调责任。
func (tw *TimeWheel) removeTask(task *taskElement) {
	tw.buckets[task.bucketIdx].Remove(task.element)
	delete(tw.tasks, task.key)
}

// run 业务作用：驱动唯一时间轮循环，异常退出时停止整个实例的触发资格。
// 参数说明：
// - ticker：Start 冻结的唯一格点来源。
// 返回：循环日志结束后关闭 loopDone；回调由 finish 独立等待。
func (tw *TimeWheel) run(ticker *time.Ticker) {
	clean := false
	defer close(tw.loopDone)
	defer func() {
		if !clean {
			_ = recover()
			// 循环丢失后先停止，不能保留看似可用但无人推进的待触发集合。
			tw.Stop()
			tw.logger.Error("time wheel worker exited unexpectedly", "operation", "worker_exit", "reason", "worker_exited")
		}
	}()
	for {
		select {
		case <-ticker.C:
			tw.tick(time.Now())
		case <-tw.quit:
			clean = true
			return
		}
	}
}

// tick 业务作用：在停止门禁内选择到期回调并登记真实执行责任，然后锁外启动正文。
// 参数说明：
// - now：当前实际观察时间；只作为最早触发条件，不承诺实时调度精度。
// 返回：无返回值；已分派的回调即使随后 Stop 也继续由本实例等待。
func (tw *TimeWheel) tick(now time.Time) {
	ready := tw.takeReady(now)
	for _, task := range ready {
		go tw.execute(task)
	}
}

// takeReady 业务作用：原子地推进时间格点，并把待触发责任转换为已分派责任。
// 参数说明：
// - now：当前格点的实际观察时间。
// 返回：独立回调列表；停止时为空，所有返回项都已登记到 callbacks。
func (tw *TimeWheel) takeReady(now time.Time) []*taskElement {
	tw.lock.Lock()
	defer tw.lock.Unlock()
	if tw.state.Stopped {
		return nil
	}
	bucket := tw.buckets[tw.cursor]
	var ready []*taskElement
	element := bucket.Front()
	// 只遍历原有节点；单桶轮中延后的节点会回到同一链表，不能在本格重复处理。
	for remaining := bucket.Len(); remaining > 0; remaining-- {
		next := element.Next()
		task := element.Value.(*taskElement)
		if task.rounds > 0 {
			task.rounds--
		} else if now.Before(task.deadline) {
			// 注册可能紧邻格点；真实期限未到时延至下一格，不能按桶位置提前执行。
			bucket.Remove(element)
			task.bucketIdx = (tw.cursor + 1) % tw.bucketNum
			task.element = tw.buckets[task.bucketIdx].PushBack(task)
		} else {
			tw.removeTask(task)
			tw.state.Active++
			tw.callbacks.Add(1)
			ready = append(ready, task)
		}
		element = next
	}
	tw.cursor = (tw.cursor + 1) % tw.bucketNum
	return ready
}

// execute 业务作用：保留单次回调到正文和诊断全部返回，并隔离 panic 或 Goexit。
// 参数说明：
// - task：已经分派且登记到 callbacks 的计时项。
// 返回：正常返回或异常退出均归还名额，不泄漏原始 panic 或自动重试副作用。
func (tw *TimeWheel) execute(task *taskElement) {
	returned := false
	defer tw.callbacks.Done()
	defer func() {
		reason, index := "", 0
		if recover() != nil {
			reason = "callback_panicked"
		} else if !returned {
			reason, index = "callback_exited", 1
		}
		if reason != "" {
			if decision := tw.failures[index].Failure(); decision.Emit {
				tw.logger.Error("time wheel callback failed", "operation", "callback_complete", "task_id", task.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		} else {
			for index, cause := range []string{"callback_panicked", "callback_exited"} {
				if decision := tw.failures[index].Recovery(); decision.Emit {
					tw.logger.Info("time wheel observed a successful callback", "operation", "callback_complete", "task_id", task.id, "reason", cause, "result", "healthy_callback", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
				}
			}
		}
		// 结果日志返回前保留 Active，完成计数不能提前释放实际输出责任。
		tw.lock.Lock()
		tw.state.Active--
		tw.state.Completed++
		if reason != "" {
			tw.state.Failed++
		}
		tw.lock.Unlock()
	}()
	task.callback()
	returned = true
}

// finish 业务作用：等待触发源、已分派正文和生命周期日志真实结束后发布完成。
// 参数说明: 无。
// 返回：终态 INFO 返回后关闭 done，不因调用方等待期限耗尽提前发布完成。
func (tw *TimeWheel) finish() {
	<-tw.loopDone
	// 触发源退出后不再增加 callbacks，等待归零才能证明全部已分派责任退出。
	tw.callbacks.Wait()
	<-tw.startDone
	<-tw.stopDone
	state := tw.Snapshot()
	tw.logger.Info("time wheel work completed", "operation", "work_complete", "state_sequence", 4,
		"registered", state.Registered, "replaced", state.Replaced, "canceled", state.Canceled,
		"completed", state.Completed, "failed", state.Failed,
		"panic_suppressed", tw.failures[0].Snapshot().Suppressed, "exit_suppressed", tw.failures[1].Snapshot().Suppressed,
		"closed_suppressed", tw.rejections[0].Snapshot().Suppressed, "invalid_suppressed", tw.rejections[1].Snapshot().Suppressed,
		"wait_suppressed", tw.waitFault.Snapshot().Suppressed,
	)
	close(tw.done)
}

// Wait 业务作用：等待已停止时间轮的触发源、回调及日志实际退出。
// 参数说明：
// - ctx：本次观察期限，不取消已经分派的正文。
// 返回：真实完成时为 nil；等待取消或到期时返回 context 错误，可再次观察。
func (tw *TimeWheel) Wait(ctx context.Context) error {
	select {
	case <-tw.done:
		return nil
	default:
	}
	select {
	case <-tw.done:
		return nil
	case <-ctx.Done():
		select {
		case <-tw.done:
			return nil
		default:
		}
		if decision := tw.waitFault.Failure(); decision.Emit {
			reason := "canceled"
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				reason = "deadline_exceeded"
			}
			state := tw.Snapshot()
			tw.logger.Warn("time wheel wait expired", "operation", "shutdown_wait", "reason", reason, "active", state.Active, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return ctx.Err()
	}
}

// Snapshot 业务作用：观察有限状态与当前待触发、已分派责任，不返回 key 或正文。
// 参数说明: 无。
// 返回：独立值副本，累计计数不在进程重启后保留。
func (tw *TimeWheel) Snapshot() TimeWheelSnapshot {
	tw.lock.Lock()
	defer tw.lock.Unlock()
	state := tw.state
	state.Queued = len(tw.tasks)
	return state
}

// observeRejection 业务作用：对固定输入或关闭拒绝限频，避免按任意 key 建立日志状态。
// 参数说明：
// - index：固定拒绝类别下标。
// - operation：当前公开入口的稳定名称。
// - reason：有限原因，不包含调用方输入正文。
// 返回：无返回值；不持时间轮锁执行日志 I/O。
func (tw *TimeWheel) observeRejection(index int, operation, reason string) {
	if decision := tw.rejections[index].Failure(); decision.Emit {
		tw.logger.Warn("time wheel request rejected", "operation", operation, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
