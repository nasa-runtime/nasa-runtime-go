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
func (s *fanoutSignalLoopState) signalLoopWorker(ctx context.Context, available chan<- chan *FanoutSignal, done chan<- struct{}) {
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
	input := make(chan *FanoutSignal)
	for {
		select {
		case <-s.stop:
			completed = true
			return
		case <-ctx.Done():
			completed = true
			return
		case available <- input:
		}
		select {
		case <-s.stop:
			completed = true
			return
		case <-ctx.Done():
			completed = true
			return
		case signal := <-input:
			s.processLoopSignal(ctx, signal)
		}
	}
}

// processLoopSignal 业务作用：把一次实际交接计入Calling，复用原通知接收与业务链，失败先保护再由主控交付结局。
// 参数说明：
// - ctx：不因正常Stop而取消的原处理上下文。
// - signal：读取主控交付的原真实notify。
// 返回：真实处理、受管可见等待及其所有 defer 结束后退 Calling。已知背压或无未决的资格拒绝可舍弃提示，未知保留原账。
func (s *fanoutSignalLoopState) processLoopSignal(ctx context.Context, signal *FanoutSignal) {
	s.mu.Lock()
	if s.stopped {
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
	result, err := consumerHandle.ProcessSignal(ctx, signal)
	if s.retryReady {
		for attempt := 0; attempt < 2 && err == nil && result != nil; attempt++ {
			hint := result.description
			if hint.Code != "waiting" && hint.Code != "not_due" ||
				!s.waitSignalReady(ctx, hint.RetryAfterMillis, result.deadline) || !signal.Current() {
				break
			}
			result, err = consumerHandle.processSignalUntil(ctx, signal, result.deadline)
		}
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
	gateRefusal := errors.Is(err, ErrFanoutSubscriptionUnavailable) || errors.Is(err, ErrFanoutHandlerAuthority)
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
