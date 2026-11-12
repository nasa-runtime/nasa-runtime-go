package napp

import (
	"context"
	"time"

	notify "nasa/nanotify-core"
)

type notificationReceiveResult struct {
	message notify.Envelope
	ok      bool
	err     error
}

type notificationWorkerResult struct {
	slot     int
	ignored  bool
	abnormal bool
}

type notificationDispatchTask struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type notificationDispatchRun struct {
	state      *notificationDispatcherState
	base       context.Context
	stopParent <-chan struct{}
	upper      time.Time
	requests   chan struct{}
	replies    chan notificationReceiveResult
	completed  chan notificationWorkerResult
	readerDone chan struct{}
	readerCtx  context.Context
	readerStop context.CancelFunc
	readerOn   bool
	receiving  bool
	exhausted  bool
	workers    [32]*notificationDispatchTask
	active     int
	draining   bool
	expired    bool
	drainStart time.Time
	timer      *time.Timer
	timerC     <-chan time.Time
	upperTimer *time.Timer
	upperC     <-chan time.Time
	events     chan notificationDispatcherEvent
}

// runNotificationOwner 业务作用：统一持有控制、接收、投递及生命周期日志任务，任何退出都先收口并真实排干。
// 参数说明：
// - base：只保留任务元数据的宿主上下文，不把停止信号立即传播为放弃排干。
// - parentStop：原宿主停止信号，nil表示只能显式停止。
// - upper：宿主固定最大绝对期限，零值不额外限制。
// - discardOnly：未启动时关闭只清除队列，禁止调用业务实现。
// 返回：无；全部真实子任务及日志退出后才发布Done，控制异常为固定结果，不把panic正文带出后台任务。
func (s *notificationDispatcherState) runNotificationOwner(base context.Context, parentStop <-chan struct{}, upper time.Time, discardOnly bool) {
	result := ErrNotificationDispatcherInterrupted
	events := make(chan notificationDispatcherEvent, 4)
	logsDone := make(chan struct{})
	run := &notificationDispatchRun{
		state:      s,
		base:       base,
		stopParent: parentStop,
		upper:      upper,
		requests:   make(chan struct{}, 1),
		replies:    make(chan notificationReceiveResult, 1),
		completed:  make(chan notificationWorkerResult, s.settings.MaxInFlight),
		events:     events,
	}
	defer func() {
		_ = recover()
		defer func() {
			// 完成凭据只在真实子任务和终态日志退出后发布，观察超时不能触发这一发布。
			s.mu.Lock()
			s.result = result
			s.doneFlag = true
			s.mu.Unlock()
			close(s.done)
		}()
		if !run.finish() {
			result = ErrNotificationDispatcherInterrupted
		}
		events <- notificationDispatcherComplete
		close(events)
		<-logsDone
		if s.logFailed.Load() {
			result = ErrNotificationDispatcherInterrupted
		}
		if result != nil {
			s.observeNotificationDispatcherFailure()
		}
	}()
	go s.writeNotificationDispatcherEvents(base, events, logsDone)
	if discardOnly {
		events <- notificationDispatcherDispose
		result = nil
		return
	}
	events <- notificationDispatcherStart
	if !s.enabled {
		result = nil
		return
	}
	run.readerCtx, run.readerStop = context.WithCancel(context.Background())
	run.readerDone = make(chan struct{})
	run.readerOn = true
	go run.readMessages()
	if run.loop() {
		result = nil
	}
}

// readMessages 业务作用：在控制端已保留名额时领取一条消息，最多一个回复，不独立预取扩大等待容量。
// 参数说明: 无。
// 返回：自有原生context取消后真实退出；每个已领取结果必定交给容量为一的回复槽，不丢弃已移交责任。
func (r *notificationDispatchRun) readMessages() {
	defer close(r.readerDone)
	for {
		select {
		case <-r.readerCtx.Done():
			return
		case <-r.requests:
			message, ok, err := r.state.receiver.Receive(r.readerCtx)
			// 一个请求只允许一个未处理回复；即使停止已发生，也保留已领取消息供控制端裁决终态。
			r.replies <- notificationReceiveResult{
				message: message,
				ok:      ok,
				err:     err,
			}
		}
	}
}

// loop 业务作用：限制实际投递与待领预留之和，停止后在原有限预算内排干而不让日志I/O占住控制面。
// 参数说明: 无。
// 返回：正常收口为true，内部接收异常为false；退出后的统一清理继续真实等待全部在途。
func (r *notificationDispatchRun) loop() bool {
	stopSignal := r.state.stop
	if !r.upper.IsZero() {
		// 固定绝对上界不依赖宿主Done的调度及时性，不能因信号迟到继续开放新投递。
		r.upperTimer = time.NewTimer(max(time.Duration(0), time.Until(r.upper)))
		r.upperC = r.upperTimer.C
	}
	for {
		if !r.upper.IsZero() && !time.Now().Before(r.upper) {
			r.state.requestNotificationStop()
		}
		select {
		case <-r.stopParent:
			r.state.requestNotificationStop()
			r.stopParent = nil
		default:
		}
		if !r.draining {
			select {
			case <-stopSignal:
				r.beginDrain()
				stopSignal = nil
			default:
			}
		}
		if r.draining && !r.expired {
			r.refreshDrain()
		}
		if (r.exhausted || r.expired) && r.active == 0 && !r.receiving {
			return true
		}
		if !r.expired && !r.exhausted && !r.receiving && r.active < r.state.settings.MaxInFlight {
			// 接收中的名额先计入，领取结果尚未处理时也不能绕过MaxInFlight再预取一条。
			r.setReceiving(true)
			r.requests <- struct{}{}
		}
		var reply <-chan notificationReceiveResult
		if r.receiving {
			reply = r.replies
		}
		select {
		case <-r.stopParent:
			r.state.requestNotificationStop()
			r.stopParent = nil
		case <-stopSignal:
			r.beginDrain()
			stopSignal = nil
		case <-r.state.wake:
		case <-r.upperC:
			r.state.requestNotificationStop()
			r.upperC = nil
		case <-r.timerC:
			r.expireDrain()
		case received := <-reply:
			r.setReceiving(false)
			if received.err != nil {
				if r.expired {
					r.exhausted = true
					continue
				}
				return false
			}
			if !received.ok {
				r.exhausted = true
				continue
			}
			if !r.draining {
				select {
				case <-stopSignal:
					// 停止与领取同时就绪时先复验关闭权威，不能用较早的循环检查绕过已经发生的收口。
					r.beginDrain()
					stopSignal = nil
				default:
				}
			}
			// 回复期间可能已耗尽预算，不能因select同时就绪把旧消息再交给有效发送上下文。
			if r.draining && !r.expired {
				r.refreshDrain()
			}
			r.startWorker(received.message, r.expired)
		case completed := <-r.completed:
			r.finishWorker(completed)
		}
	}
}

// beginDrain 业务作用：先永久收口生产和接收入口，再固定本次排干起点，不重置已有关闭预算。
// 参数说明: 无。
// 返回：原队列保留供有限排空，生命周期事件只移交有界日志任务，不阻塞控制循环。
func (r *notificationDispatchRun) beginDrain() {
	if r.draining {
		return
	}
	r.state.requestNotificationStop()
	r.state.receiver.Close()
	r.draining = true
	r.drainStart = time.Now()
	r.events <- notificationDispatcherStopping
}

// refreshDrain 业务作用：复验最早共享停机上界，新的观察只能缩短而不能延长原排干责任。
// 参数说明: 无。
// 返回：未到期更新唯一计时器，已到期先取消真实任务和清除队列，不在控制面执行日志I/O。
func (r *notificationDispatchRun) refreshDrain() {
	deadline := r.drainStart.Add(time.Duration(r.state.settings.ShutdownDrainTimeoutMilliseconds) * time.Millisecond)
	if !r.upper.IsZero() && r.upper.Before(deadline) {
		deadline = r.upper
	}
	r.state.mu.Lock()
	limit := r.state.limit
	r.state.mu.Unlock()
	if !limit.IsZero() && limit.Before(deadline) {
		deadline = limit
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		r.expireDrain()
		return
	}
	if r.timer == nil {
		r.timer = time.NewTimer(remaining)
	} else {
		r.timer.Reset(remaining)
	}
	r.timerC = r.timer.C
}

// expireDrain 业务作用：预算耗尽后先取消全部真实执行并清除尚未领取的队列，保留在途直到真正返回。
// 参数说明: 无。
// 返回：只发生一次；已经领取的回复在原预留名额内按取消结果处理，不造悬空消息或提前归还worker容量。
func (r *notificationDispatchRun) expireDrain() {
	if r.expired {
		return
	}
	r.expired = true
	r.state.requestNotificationStop()
	r.state.mu.Lock()
	r.state.expired = true
	r.state.mu.Unlock()
	for _, worker := range r.workers {
		if worker != nil {
			worker.cancel()
		}
	}
	// 已在执行的渠道先收到取消，不能让接收端的实际退出等待推迟其它worker的失权信号。
	r.cancelAndRetireReader()
	r.discardQueued()
	r.events <- notificationDispatcherExpired
	if r.timer != nil {
		r.timer.Stop()
	}
	r.timerC = nil
}

// setReceiving 业务作用：同次更新控制端预留与公开快照，不把正在接收的名额当作空闲投递容量。
// 参数说明：
// - receiving：是否有唯一待处理领取结果。
// 返回：原控制任务独占本地值，公开值由短锁发布，不执行回调。
func (r *notificationDispatchRun) setReceiving(receiving bool) {
	r.receiving = receiving
	r.state.mu.Lock()
	r.state.receiving = receiving
	r.state.mu.Unlock()
}

// startWorker 业务作用：在已保留名额中执行一条消息，异常只结束该受管worker而不穿透进程。
// 参数说明：
// - message：原唯一接收端领取的消息。
// - canceled：停止预算已耗尽，只完成取消或缺少实现的终态，不调用新的渠道发送。
// 返回：启动一个有真实完成凭据的有限任务，容量覆盖业务defer和终态日志，直到finishWorker复验完成。
func (r *notificationDispatchRun) startWorker(message notify.Envelope, canceled bool) {
	slot := 0
	for r.workers[slot] != nil {
		slot++
	}
	ctx, cancel := context.WithCancel(r.base)
	if canceled {
		cancel()
	}
	task := &notificationDispatchTask{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	r.workers[slot] = task
	r.active++
	r.state.mu.Lock()
	r.state.active = r.active
	r.state.mu.Unlock()
	directory := r.state.directory
	go func() {
		defer close(task.done)
		returned, ignored, failed := false, false, false
		defer func() {
			_ = recover()
			cancel()
			// 原调用、defer和日志已经展开完成，随后才移交终态；完成槽有固定容量，不依赖控制端立即读取。
			r.completed <- notificationWorkerResult{
				slot:     slot,
				ignored:  ignored,
				abnormal: !returned || failed,
			}
		}()
		report, err := directory.Deliver(ctx, message)
		ignored, failed = err == nil && !report.Observed, err != nil
		returned = true
	}()
}

// finishWorker 业务作用：复验真实任务完成凭据后回收固定名额，避免迟到defer或日志还在执行时重开容量。
// 参数说明：
// - result：原worker唯一终态，不包含任意异常或渠道正文。
// 返回：累计处理、忽略和异常数量饱和更新，在途名额只回收一次。
func (r *notificationDispatchRun) finishWorker(result notificationWorkerResult) {
	task := r.workers[result.slot]
	<-task.done
	r.workers[result.slot] = nil
	r.active--
	r.state.mu.Lock()
	r.state.active = r.active
	incrementNotificationDispatchCount(&r.state.completed)
	if result.ignored {
		incrementNotificationDispatchCount(&r.state.ignored)
	}
	if result.abnormal {
		incrementNotificationDispatchCount(&r.state.abnormal)
	}
	r.state.mu.Unlock()
}

// cancelAndRetireReader 业务作用：停止并真实等待唯一接收任务，把已领取回复保留在原预留名额内处理。
// 参数说明: 无。
// 返回：接收任务已退出；有效已领消息转取消worker，未取得消息的等待只归还接收预留，不制造投递计数。
func (r *notificationDispatchRun) cancelAndRetireReader() {
	if !r.readerOn {
		return
	}
	r.state.receiver.Close()
	r.readerStop()
	<-r.readerDone
	r.readerOn = false
	if r.receiving {
		r.setReceiving(false)
		select {
		case result := <-r.replies:
			if result.ok {
				r.startWorker(result.message, true)
			}
		default:
			// 取消可能先于接收任务领取请求，真实退出后没有回复即未移交消息，剩余队列由原清理责任计数。
		}
	}
}

// discardQueued 业务作用：在生产与接收已经关闭后清除剩余等待消息，不触碰已经由worker持有的责任。
// 参数说明: 无。
// 返回：固定丢弃数量累计到原实例；接收清理异常只标记执行域未正常收尾，不格式化错误。
func (r *notificationDispatchRun) discardQueued() {
	if !r.state.enabled {
		return
	}
	count, err := r.state.receiver.DiscardRemaining()
	r.state.mu.Lock()
	if err != nil {
		r.state.result = ErrNotificationDispatcherInterrupted
	}
	if uint64(count) > ^uint64(0)-r.state.discarded {
		r.state.discarded = ^uint64(0)
	} else {
		r.state.discarded += uint64(count)
	}
	r.state.mu.Unlock()
}

// finish 业务作用：任何控制退出都先撤权和请求取消，再真实等待全部子任务，最后才允许外层完成日志和Done发布。
// 参数说明: 无。
// 返回：本地队列及任务清理成立时true，关闭异常为false；不在此处放弃未结束的业务代码。
func (r *notificationDispatchRun) finish() bool {
	r.state.requestNotificationStop()
	for _, worker := range r.workers {
		if worker != nil {
			worker.cancel()
		}
	}
	r.cancelAndRetireReader()
	r.discardQueued()
	for r.active != 0 {
		r.finishWorker(<-r.completed)
	}
	if r.timer != nil {
		r.timer.Stop()
	}
	if r.upperTimer != nil {
		r.upperTimer.Stop()
	}
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	return r.state.result == nil
}

// incrementNotificationDispatchCount 业务作用：在原控制锁内饱和累计长期运行终态，不使处理或丢弃数量回绕。
// 参数说明：
// - target：原实例固定统计位置。
// 返回：加一或保持uint64最大值，不影响实际在途名额回收。
func incrementNotificationDispatchCount(target *uint64) {
	if *target != ^uint64(0) {
		*target++
	}
}
