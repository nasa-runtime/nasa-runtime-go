package job

import (
	"context"
	"time"
)

type fanoutSignalPhase uint8

const (
	fanoutSignalReady fanoutSignalPhase = iota + 1
	fanoutSignalPaused
	fanoutSignalDraining
)

// signalLoopPhase 业务作用：在原Registry与监督锁内复验连续确认和旧节点预算，只交付已正式采用的订阅引用。
// 参数说明: 无。
// 返回：可读取、临时暂停或永久排干状态及剩余窗口；失权、未知或未启动监督拒绝，不读取网络、不采用候选代次。
func (s *fanoutSignalLoopState) signalLoopPhase() (fanoutSignalPhase, time.Duration, *fanoutSubscriptionState, error) {
	r, h := s.consumer.catalog.registry, s.heartbeat
	r.mu.Lock()
	defer r.mu.Unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	// 旧节点窗口耗尽必须立即永久撤权，不能等待可能阻塞在诊断中的心跳主控先观察。
	if r.checkLivenessLocked(time.Now()) != nil || r.authorityStarted.IsZero() || r.registrationUncertain || r.heartbeatLoop != h || !h.started || !h.active || h.stopped || h.acknowledged == 0 {
		return 0, 0, nil, ErrFanoutSignalLoopAuthority
	}
	remaining := r.remainingLocked(time.Now())
	if remaining <= 0 {
		return 0, 0, nil, ErrFanoutSignalLoopAuthority
	}
	for _, declaration := range r.declarations {
		if _, retired := r.retiredCapabilities[declaration]; retired {
			continue
		}
		if _, confirmed := r.confirmedWorkers[declaration]; !confirmed {
			// 同一owner中的缺席声明不能由另一个角色的历史确认补足。
			return 0, remaining, nil, ErrFanoutSignalLoopAuthority
		}
	}
	if h.explicitDrain {
		return fanoutSignalDraining, remaining, nil, nil
	}
	if h.lost || h.recovery != nil || h.intent != ExecutorActive || r.active || r.pendingHeartbeat != nil || r.confirmedState != "ACTIVE" {
		// 恢复候选即使已经全ACK也不能读取，只有主控真正发布ACTIVE及新引用后才能继续。
		return fanoutSignalPaused, remaining, h.subscription, nil
	}
	if h.subscription == nil {
		return 0, remaining, nil, ErrFanoutSignalLoopAuthority
	}
	return fanoutSignalReady, remaining, h.subscription, nil
}

// runSignalLoop 业务作用：以一个读取主控和固定处理worker监督代次切换、停止及真实排干，绝不按通知数量派生goroutine。
// 参数说明：
// - ctx：原生命期，仅继承业务值；父取消由主控先保护再转交给worker。
// 返回：主控停止原因；任何出口都真正join已启动worker，正常排干期间仍继续观察父取消与旧节点窗口。
func (s *fanoutSignalLoopState) runSignalLoop(ctx context.Context) (err error) {
	workctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s.mu.Lock()
	s.cancel = cancel
	s.mu.Unlock()
	available := make(chan chan *FanoutSignal, s.workers)
	done := make(chan struct{}, s.workers)
	alive, completed := 0, false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrFanoutSignalLoopUnknown
		}
		// 异常先撤销两层新准入并通知旧业务；每个worker仍须实际退出，取消不替代退出证据。
		s.stopSignalLoop(!completed || err != nil || ctx.Err() != nil)
		for alive > 0 {
			<-done
			alive--
		}
		cancel()
	}()
	for index := 0; index < s.workers; index++ {
		alive++
		go s.signalLoopWorker(workctx, available, done)
	}
	period := max(time.Millisecond, min(100*time.Millisecond, time.Duration(s.consumer.catalog.profile.description.Config.MinScanIntervalMillis)*time.Millisecond))
	timer := time.NewTimer(period)
	defer timer.Stop()
	parentDone, stop := ctx.Done(), s.stop
	forced := false
	for alive > 0 {
		select {
		case <-done:
			alive--
			s.mu.Lock()
			stopped := s.stopped
			s.mu.Unlock()
			if !stopped {
				s.failSignalLoop(ErrFanoutSignalLoopUnknown)
			}
			continue
		default:
		}
		phase, remaining, sub, phaseErr := s.signalLoopPhase()
		if !forced && (phaseErr != nil || ctx.Err() != nil) {
			err, forced = phaseErr, true
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			s.stopSignalLoop(true)
		}
		if forced {
			remaining = period
		}
		consumer, _ := (&FanoutNotificationConsumer{state: s.consumer}).Status()
		if !forced && consumer.Unsettled != 0 {
			// 原账在慢诊断之前已经发布未知，主控必须立即保护其它worker，不能等原同步调用返回才撤销新准入。
			s.mu.Lock()
			s.unsettled = true
			s.mu.Unlock()
			err, forced, remaining = ErrFanoutSignalLoopUnsettled, true, period
			s.stopSignalLoop(true)
		}
		if phase == fanoutSignalDraining || !consumer.Accepting {
			s.stopSignalLoop(false)
		}
		s.mu.Lock()
		stopped := s.stopped
		s.paused = !stopped && phase == fanoutSignalPaused
		s.mu.Unlock()
		if !stopped && !forced && phase == fanoutSignalReady {
			sub.mu.Lock()
			generation := sub.status.Generation
			sub.mu.Unlock()
			s.mu.Lock()
			s.generation = max(s.generation, generation)
			s.mu.Unlock()
			signal, readErr := s.readLoopSignal(workctx, sub, min(period, remaining))
			if readErr == nil {
				if ctx.Err() != nil {
					err, forced = ctx.Err(), true
					s.stopSignalLoop(true)
				} else {
					s.offerLoopSignal(workctx, signal, available)
				}
			} else if readErr != ErrLayoutContext && readErr != ErrFanoutSubscriptionUnavailable {
				err, forced = ErrFanoutSignalLoopUnknown, true
				s.failSignalLoop(err)
			}
			continue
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
			s.stopSignalLoop(true)
		case <-stop:
			stop = nil
		case <-timer.C:
		case <-done:
			alive--
		}
	}
	completed = true
	return err
}

// readLoopSignal 业务作用：在当前采用代次上进行有界等待，并让正常Stop只取消读取而保留已受理业务上下文。
// 参数说明：
// - ctx：实际worker共用的业务值及协作取消。
// - sub：本次从原监督器取得的已采用私有会话。
// - timeout：不超过轮询周期及捕获旧节点剩余预算的等待。
// 返回：原真实信号或固定读取结局，取消释放函数在锁外执行，不改变订阅代次或关闭资源。
func (s *fanoutSignalLoopState) readLoopSignal(ctx context.Context, sub *fanoutSubscriptionState, timeout time.Duration) (*FanoutSignal, error) {
	readctx, cancel := context.WithTimeout(ctx, max(time.Nanosecond, timeout))
	defer cancel()
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return nil, ErrLayoutContext
	}
	s.readCancel = cancel
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.readCancel = nil
		s.mu.Unlock()
	}()
	return (&FanoutSubscription{state: sub}).Next(readctx)
}

// offerLoopSignal 业务作用：把真实notify交给已空闲的固定worker，容量不足只舍弃提示而不确认持久任务。
// 参数说明：
// - ctx：实际处理域的取消，用于停止交接。
// - signal：当前读取交付的私有信号，原ProcessSignal仍会最终复验资格。
// - available：仅保存空闲worker入口的有界池，不存放通知或业务载荷。
// 返回：receipt只记观察，notify最多交接一次；没有空闲worker或停止时计安全舍弃，不重发或写任何任务状态。
func (s *fanoutSignalLoopState) offerLoopSignal(ctx context.Context, signal *FanoutSignal, available <-chan chan *FanoutSignal) {
	if signal == nil {
		s.failSignalLoop(ErrFanoutSignalLoopUnknown)
		return
	}
	s.mu.Lock()
	if signal.description.Receipt {
		signalLoopIncrement(&s.receipts)
	} else {
		signalLoopIncrement(&s.notifications)
	}
	s.generation = max(s.generation, signal.description.Generation)
	stopped := s.stopped
	s.mu.Unlock()
	if signal.description.Receipt {
		return
	}
	if !stopped && signal.Current() {
		select {
		case worker := <-available:
			select {
			case worker <- signal:
				return
			case <-ctx.Done():
			case <-s.stop:
			}
		default:
		}
	}
	s.mu.Lock()
	signalLoopIncrement(&s.dropped)
	s.mu.Unlock()
}
