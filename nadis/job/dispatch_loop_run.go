package job

import (
	"context"
	"time"
)

type dispatchNodePhase uint8

const (
	dispatchNodeReady dispatchNodePhase = iota + 1
	dispatchNodeWaiting
	dispatchNodeDraining
)

// dispatchNodeState 业务作用：复验原节点及可选绑定监督，使临时订阅暂停与永久排干各按原权威处理。
// 参数说明: 无。
// 返回：可消费、等待真实心跳或已排干准入的封闭状态及原剩余预算；未知确认、永久失权或缺失声明拒绝，不读取任何Stream。
func (s *dispatchLoopState) dispatchNodeState() (dispatchNodePhase, time.Duration, error) {
	if s.heartbeat != nil {
		return supervisedDispatchPhase(s.consumer.catalog.registry, s.heartbeat)
	}
	c := s.consumer
	r := c.catalog.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	// 过期必须先在原节点控制锁内永久撤权，不能依靠另一条可能阻塞的心跳日志触发。
	if err := r.checkLivenessLocked(time.Now()); err != nil {
		return 0, 0, ErrHandlerAuthority
	}
	remaining := r.remainingLocked(time.Now())
	if r.authorityStarted.IsZero() || remaining <= 0 || r.registrationUncertain {
		return 0, 0, ErrHandlerAuthority
	}
	for _, binding := range c.catalog.ordered {
		if _, exists := r.confirmedWorkers[binding.declaration]; !exists {
			return 0, remaining, ErrHandlerAuthority
		}
	}
	if r.pendingHeartbeat != nil {
		if r.active {
			// 真实在途心跳尚可沿原窗口等待，未取得新确认前不读取消息；真实操作退出仍pending则保护停止。
			return dispatchNodeWaiting, remaining, nil
		}
		return 0, remaining, ErrHandlerAuthority
	}
	if r.confirmedState == "DRAINING" {
		return dispatchNodeDraining, remaining, nil
	}
	if r.confirmedState != "ACTIVE" {
		return 0, remaining, ErrHandlerAuthority
	}
	return dispatchNodeReady, remaining, nil
}

// runDispatchLoop 业务作用：监督固定worker、原节点与消费保护，停止后真实join所有读取和业务，不以ctx取消遗弃消息责任。
// 参数说明：
// - ctx：原显式生命期，值保留给业务，取消由主控先关门再通知worker。
// 返回：固定节点、取消或内部失败；正常停止不取消已有合法Handler，任何出口都等待全部worker和其低层日志结束。
func (s *dispatchLoopState) runDispatchLoop(ctx context.Context) (err error) {
	workctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s.mu.Lock()
	s.cancel = cancel
	s.mu.Unlock()
	done := make(chan struct{}, s.workers)
	alive := 0
	normalExit := false
	defer func() {
		if !normalExit {
			_ = recover()
			err = ErrDispatchLoopUnknown
		}
		// 已接受的正常停止只关门，失权或父取消才协作取消；无论哪种出口都必须真正join。
		s.stopDispatchLoop(!normalExit || err != nil || ctx.Err() != nil)
		for alive > 0 {
			<-done
			alive--
		}
		cancel()
	}()
	for index := 0; index < s.workers; index++ {
		alive++
		go s.dispatchLoopWorker(workctx, done, index == 0)
	}
	period := min(time.Duration(s.consumer.catalog.profile.description.Config.MinScanIntervalMillis)*time.Millisecond, 100*time.Millisecond)
	timer := time.NewTimer(period)
	defer timer.Stop()
	parentDone, stop := ctx.Done(), s.stop
	forced := false
	for alive > 0 {
		remaining := period
		if !forced {
			phase, window, nodeErr := s.dispatchNodeState()
			remaining = window
			if nodeErr != nil {
				err, forced = nodeErr, true
				s.stopDispatchLoop(true)
			} else {
				s.mu.Lock()
				s.paused = !s.stopped && s.heartbeat != nil && phase == dispatchNodeWaiting
				s.mu.Unlock()
				status, _ := (&DispatchConsumer{state: s.consumer}).Status()
				if phase == dispatchNodeDraining || !status.Accepting {
					// 关门后仍继续监督父取消及节点窗口，不能在等待真实worker时遗失协作取消。
					s.stopDispatchLoop(false)
				}
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(max(time.Nanosecond, min(period, remaining)))
		select {
		case <-parentDone:
			err, forced = ctx.Err(), true
			parentDone = nil
			s.stopDispatchLoop(true)
		case <-stop:
			stop = nil
		case <-timer.C:
		case <-done:
			alive--
		}
	}
	normalExit = true
	return err
}

// dispatchBinding 业务作用：按原序游标选择已到轮询和重读时刻的冻结 binding，使退避的 Stream 不阻塞其它 Worker。
// 参数说明：
// - now：当前本地单调时刻，仅控制轮询节奏，不提供任何持久调度权限。
// 返回：已保留冷却窗口的原binding及可用标志，或最近等待；不创建新路由、不持控制锁执行I/O。
func (s *dispatchLoopState) dispatchBinding(now time.Time) (int, time.Duration, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	period := time.Duration(s.consumer.catalog.profile.description.Config.MinScanIntervalMillis) * time.Millisecond
	wait := period
	for offset := 0; offset < len(s.nextPoll); offset++ {
		index := (s.next + offset) % len(s.nextPoll)
		next := s.nextPoll[index]
		if len(s.readRetry) != 0 && s.readRetry[index].until.After(next) {
			next = s.readRetry[index].until
		}
		if !now.Before(next) {
			s.next = (index + 1) % len(s.nextPoll)
			s.nextPoll[index] = now.Add(period)
			return index, 0, true
		}
		wait = min(wait, next.Sub(now))
	}
	return 0, max(wait, time.Nanosecond), false
}

// waitDispatchPoll 业务作用：空轮、预读压力或心跳未确认期间有界等待，使停止及取消无需等待完整轮询间隔。
// 参数说明：
// - ctx：实际worker的协作取消。
// - delay：正的本地等待，不改变消息可见性或重试策略。
// 返回：等待完成且仍允许继续时true，停止或取消时false，不生成后台补偿。
func (s *dispatchLoopState) waitDispatchPoll(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(max(delay, time.Nanosecond))
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-s.stop:
		return false
	case <-ctx.Done():
		return false
	}
}
