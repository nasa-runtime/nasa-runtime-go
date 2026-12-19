package job

import (
	"context"
	"errors"
	"time"
)

// signalLoopWorker 业务作用：复用单个固定执行goroutine同步承担原信号处理及全部业务控制，真实退出后才通知主控。
// 参数说明：
// - ctx：父生命期的业务值及主控发出的协作取消。
// - available：只登记本worker的空闲入口，不承载业务队列。
// - done：有界真实退出通知，主控必须逐项收取。
// 返回：正常停止或失败保护后结束；panic及Goexit先关闭两层新准入，不能让后台责任静默丢失。
func (s *fanoutSignalLoopState) signalLoopWorker(ctx context.Context, available chan<- fanoutSignalWorkerOffer, done chan<- struct{}) {
	defer func() {
		done <- struct{}{}
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			s.failSignalLoop(ErrFanoutSignalLoopUnknown)
		}
	}()
	input := make(chan fanoutSignalWork)
	for {
		offer := fanoutSignalWorkerOffer{
			input:     input,
			withdrawn: make(chan struct{}),
		}
		select {
		case <-s.stop:
			completed = true
			return
		case <-ctx.Done():
			completed = true
			return
		case available <- offer:
		}
		select {
		case <-s.stop:
			completed = true
			return
		case <-ctx.Done():
			completed = true
			return
		case <-offer.withdrawn:
		case work := <-input:
			s.processLoopSignal(ctx, work)
		}
	}
}

// processLoopSignal 业务作用：把一次实际交接计入Calling，复用原通知接收与业务链，失败先保护再由主控交付结局。
// 参数说明：
// - ctx：不因正常Stop而取消的原处理上下文。
// - work：读取主控交付的原真实notify及读前捕获的节点截止。
// 返回：真实处理、受管可见等待及其所有 defer 结束后退 Calling。已知背压或无未决的资格拒绝可舍弃提示，未知保留原账。
func (s *fanoutSignalLoopState) processLoopSignal(ctx context.Context, work fanoutSignalWork) {
	s.mu.Lock()
	// 发送和到期可能同时就绪，worker取得提示后也必须拒绝已过原窗口的交接。
	if s.stopped || ctx.Err() != nil || !time.Now().Before(work.until) {
		signalLoopIncrement(&s.dropped)
		s.mu.Unlock()
		return
	}
	s.calling++
	s.mu.Unlock()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			s.failSignalLoop(ErrFanoutSignalLoopUnknown)
		}
		s.mu.Lock()
		s.calling--
		s.mu.Unlock()
	}()
	consumerHandle := &FanoutNotificationConsumer{state: s.consumer}
	var result *FanoutNotificationResult
	var err error
	if s.retryReady {
		result, err = s.processManagedSignal(ctx, consumerHandle, work)
	} else {
		result, err = consumerHandle.processSignalUntil(ctx, work.signal, work.until)
	}
	consumer, _ := (&FanoutNotificationConsumer{state: s.consumer}).Status()
	s.mu.Lock()
	signalLoopIncrement(&s.processed)
	if result != nil && result.description.HandlerInvoked {
		signalLoopIncrement(&s.invoked)
	}
	if result != nil && result.execution.Finish != nil && result.execution.Finish.description.Code == "OK" {
		signalLoopIncrement(&s.finished)
	}
	// 传输交接与正常停止可能先于原准入复验；没有持久未决的这些门禁拒绝只舍弃旧提示，不能取消其它合法旧业务。
	safeDrop := errors.Is(err, ErrSourceBusy) || errors.Is(err, ErrFanoutNotificationCapacity) || errors.Is(err, ErrFanoutNotificationDuplicate)
	gateRefusal := errors.Is(err, ErrFanoutSubscriptionUnavailable) || errors.Is(err, ErrFanoutHandlerAuthority) ||
		errors.Is(err, ErrFanoutAcceptExpired) || errors.Is(err, ErrFanoutStartExpired)
	gateRefusal = gateRefusal || s.stopped && errors.Is(err, ErrFanoutNotificationAdmission)
	safeDrop = safeDrop || consumer.Unsettled == 0 && gateRefusal
	if safeDrop {
		signalLoopIncrement(&s.dropped)
		err = nil
	}
	s.mu.Unlock()
	if err != nil {
		// 持久未知仍归原通知账；只读异常也关闭后续消费，但不能据此虚构任务已写入或未决。
		s.failSignalLoop(err)
	}
	completed = true
}

// processManagedSignal 业务作用：在原节点窗口内接续同代通知的心跳等待和持续推进的 Ready，避免确定未领取的提示丢失。
// 参数说明：
// - ctx：节点工作上下文，停止或取消时结束未受理的等待。
// - consumer：同一固定 Worker 借用的通知处理域。
// - work：主控已经交付的同一代次提示及读前捕获的旧节点截止。
// 返回：最后一次实际处理事实或失败。等待受原节点截止和一次布局调用上限约束，任何已取得的执行权或未决立即交还原调用收口。
func (s *fanoutSignalLoopState) processManagedSignal(ctx context.Context, consumer *FanoutNotificationConsumer, work fanoutSignalWork) (*FanoutNotificationResult, error) {
	observed := time.Now()
	_, remaining, _, err := s.signalLoopPhase()
	if err != nil || remaining <= 0 || !observed.Before(work.until) {
		return nil, ErrFanoutHandlerAuthority
	}
	until := observed.Add(remaining)
	// 当前登记可以收紧读前窗口。较新的心跳确认不能替已经读取的提示延长旧截止。
	if work.until.Before(until) {
		until = work.until
	}
	signal := work.signal
	retryLimit := observed.Add(MaxLayoutCallTimeout)
	registry := &ExecutorRegistry{
		state: s.consumer.catalog.registry,
	}
	var visible int64
	repeated, notDue := false, false
	for {
		before, _ := registry.Status()
		result, err := consumer.processSignalUntil(ctx, signal, until)
		if result != nil && !result.deadline.IsZero() && result.deadline.Before(until) {
			until = result.deadline
		}
		if result != nil && result.description.HandlerInvoked {
			return result, err
		}
		waitUntil := until
		if retryLimit.Before(waitUntil) {
			waitUntil = retryLimit
		}
		switch {
		case errors.Is(err, ErrFanoutHandlerAuthority):
			// 心跳在途只推迟新准入。已返回的领取事实、停止及未决必须留在原账。
			if result != nil && result.execution.Start != nil {
				return result, err
			}
			status, _ := consumer.Status()
			if !status.Accepting || status.Unsettled != 0 || !s.waitSignalAuthority(ctx, signal, waitUntil, before) {
				return result, err
			}
		case err == nil && result != nil && result.description.Code == "waiting":
			// WAIT 和 STALE_READY 都未授执行权。只跟随持久可见点推进，同一点最多额外观察一次以容纳毫秒边界。
			next := result.description.NextVisibleAt
			if next < visible || next == visible && repeated {
				return result, err
			}
			visible, repeated = next, next == visible
			if !s.waitSignalReady(ctx, max(1, result.description.RetryAfterMillis), waitUntil) || !signal.Current() {
				return result, err
			}
		case err == nil && result != nil && result.description.Code == "not_due":
			// 无可见点的确定拒绝只能引发一次原记录重读，避免对无推进的状态持续发起领取。
			if notDue || !s.waitSignalReady(ctx, 1, waitUntil) || !signal.Current() {
				return result, err
			}
			notDue = true
		default:
			return result, err
		}
	}
}

// waitSignalAuthority 业务作用：在原 Worker 内等待同代心跳实际完成，不占用来源或业务容量。
// 参数说明：
// - ctx：节点工作上下文。
// - signal：只接受仍属于正式采用订阅的原代次。
// - until：该提示的最早节点截止和整体等待上限中较早者。
// - before：本次观察前的登记修订与在途状态，用于区分暂时暂停与无推进的拒绝。
// 返回：恢复同代次新准入时为 true。失权、恢复换代、关停或等待耗尽时为 false。
func (s *fanoutSignalLoopState) waitSignalAuthority(ctx context.Context, signal *FanoutSignal, until time.Time, before ExecutorRegistryStatus) bool {
	cfg := s.consumer.catalog.profile.description.Config
	registry := &ExecutorRegistry{
		state: s.consumer.catalog.registry,
	}
	paused := before.OperationActive || before.HeartbeatPending
	// 心跳间隔只决定探查节奏；在途命令及确认不能刷新原提示的截止。
	interval := min(cfg.MinScanIntervalMillis, max(int64(1), cfg.HeartbeatMillis/4), 10)
	for s.waitSignalReady(ctx, interval, until) && signal.Current() {
		phase, _, sub, err := s.signalLoopPhase()
		if err != nil || phase == fanoutSignalDraining || sub != signal.state {
			return false
		}
		if phase == fanoutSignalReady {
			// 修订可能在拒绝交付前已经推进，也可能先公布回执再结束在途责任；两者都要求同代次恢复新准入。
			after, _ := registry.Status()
			return paused || after.ConfirmedRevision > before.ConfirmedRevision
		}
		paused = true
	}
	return false
}

// waitSignalReady 业务作用：让受管节点的原固定 Worker 在可见点重新观察同一提示，避免消费者只在尚不可执行时被唤醒。
// 参数说明：
// - ctx：节点工作上下文，强制退出可中断等待。
// - delay：当前 Redis 可见点相对观察时刻的毫秒差。
// - until：原通知处理捕获的节点窗口截止，后续心跳不延长它。
// 返回：等待到期且节点仍有准入时为 true，期间不持有 Source 或业务许可。
func (s *fanoutSignalLoopState) waitSignalReady(ctx context.Context, delay int64, until time.Time) bool {
	admission := s.consumer.catalog.registry.admission
	maxDelay := s.consumer.catalog.profile.description.Config.MaxScanIntervalMillis
	if delay < 0 || delay > maxDelay || admission.closed() || ctx.Err() != nil {
		return false
	}
	wait := time.Duration(delay) * time.Millisecond
	if !time.Now().Add(wait).Before(until) {
		return false
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-s.stop:
		return false
	case <-admission.done:
		return false
	case <-ctx.Done():
		return false
	case <-timer.C:
		return !admission.closed() && ctx.Err() == nil && time.Now().Before(until)
	}
}

// signalLoopIncrement 业务作用：以饱和计数保留有界运行观测，避免长期运行回绕后把历史责任误解为没有发生。
// 参数说明：
// - value：在所属循环控制锁内持有的标量计数地址。
// 返回：未到上限加一，达到上限保持；计数不授任何执行资格。
func signalLoopIncrement(value *uint64) {
	if *value < ^uint64(0) {
		*value++
	}
}
