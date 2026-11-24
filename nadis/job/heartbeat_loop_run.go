package job

import (
	"context"
	"errors"
	"time"
)

// heartbeatLoopWindow 业务作用：只在短控制锁内复验当前单调窗口，使RPC、随机标识生成或日志阻塞不能延迟过期撤权。
// 参数说明: 无。
// 返回：当前原节点剩余预算；失权或过期为固定错误，过期保护先于锁外观测，不把pending解释为新的确认。
func (s *heartbeatLoopState) heartbeatLoopWindow() (time.Duration, error) {
	r := s.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	// 唯一占用已经变化时，旧owner不能继续使用该节点窗口或发送后续心跳。
	if r.heartbeatLoop != s {
		return 0, ErrHeartbeatLoopStopped
	}
	// 过期复验先在原控制锁内永久撤权，锁外停止和日志不能延后这一保护。
	if err := r.checkLivenessLocked(time.Now()); err != nil {
		return 0, err
	}
	remaining := r.remainingLocked(time.Now())
	if remaining <= 0 {
		r.admission.close()
		r.authorityExpired, r.withdrawn = true, true
		return 0, ErrExecutorAuthorityExpired
	}
	return remaining, nil
}

// runHeartbeatLoop 业务作用：以独立主控串行受理真实心跳周期，在取消、失权或任何故障后先撤权再等待全部调用退出。
// 参数说明：
// - ctx：显式循环生命期，取消只停止新周期并通知实际调用，不代替其真实返回。
// 返回：停止或固定失败；退出分支必定join唯一调用，不能用期限或取消遗弃底层goroutine及日志责任。
func (s *heartbeatLoopState) runHeartbeatLoop(ctx context.Context) (err error) {
	var call *heartbeatLoopCall
	defer func() {
		// 先关闭节点，迟到ACK即使保留为持久事实也不能恢复本loop的业务准入。
		s.stopHeartbeatLoop()
		if call != nil {
			call.cancel()
			<-call.done
			s.acceptHeartbeatCall(call)
		}
		if recovery := s.currentFanoutRecovery(); recovery != nil {
			// 恢复由同步宿主调用承担，但停止必须先撤权并取消，再真实join，不能提前交接Registry占用。
			recovery.cancel()
			<-recovery.done
			if recoveryErr := s.acceptFanoutRecovery(recovery); recoveryErr != nil {
				err = errors.Join(err, recoveryErr)
			}
		}
	}()
	next := time.Now()
	period := time.Duration(s.registry.profile.description.Config.HeartbeatMillis) * time.Millisecond
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		if s.syncFanoutHeartbeat() && call == nil {
			next = time.Now()
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-s.stop:
			return nil
		default:
		}
		remaining, err := s.heartbeatLoopWindow()
		if err != nil {
			select {
			case <-s.stop:
				return nil
			default:
			}
			return err
		}
		recovery := s.currentFanoutRecovery()
		if call == nil && recovery == nil && s.finishedHeartbeatDraining() {
			return nil
		}
		if call == nil && recovery == nil && !time.Now().Before(next) {
			call, err = s.startHeartbeatCall(ctx, remaining)
			if err == errHeartbeatRecoveryActive {
				// 恢复可以在主控快照之后取得Calling，重新观察唯一责任而不另发普通周期。
				continue
			}
			if err != nil {
				return err
			}
		}
		wait := min(remaining, 100*time.Millisecond)
		if call == nil && recovery == nil {
			wait = min(wait, max(time.Nanosecond, time.Until(next)))
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(max(wait, time.Nanosecond))
		var done <-chan struct{}
		if call != nil {
			done = call.done
		}
		var recoveryDone <-chan struct{}
		if recovery != nil {
			recoveryDone = recovery.done
		}
		var subscriptionLost <-chan struct{}
		s.mu.Lock()
		if s.subscription != nil && !s.lost {
			subscriptionLost = s.subscription.bad
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.stop:
			return nil
		case <-timer.C:
			// 即使实际调用没有返回，也必须回到独立窗口复验，不能把日志或网络等待当作租期延长。
		case <-s.wake:
			if call == nil {
				next = time.Now()
			}
		case <-subscriptionLost:
			// 断线先关闭本地新工作资格，已受理心跳仍真实join，随后由同一修订序列发布DRAINING。
		case <-recoveryDone:
			if err := s.acceptFanoutRecovery(recovery); err != nil {
				return err
			}
			// 未采用的已知ACTIVE回执仍推进了revision，下一周期立即按当前资格发布DRAINING或ACTIVE。
			next = time.Now()
		case <-done:
			finished := call
			call = nil
			finished.cancel()
			s.acceptHeartbeatCall(finished)
			if finished.err != nil {
				select {
				case <-s.stop:
					return nil
				default:
				}
				return finished.err
			}
			remaining, err = s.heartbeatLoopWindow()
			if err != nil {
				select {
				case <-s.stop:
					return nil
				default:
				}
				return err
			}
			s.mu.Lock()
			changed := s.intent != finished.intent
			s.mu.Unlock()
			if changed {
				next = time.Now()
			} else {
				// 日志和往返可能已消耗窗口，缩短下一周期而不制造并行心跳或等待超过旧截止。
				next = time.Now().Add(min(period, max(time.Nanosecond, remaining/3)))
			}
		}
	}
}

// finishedHeartbeatDraining 业务作用：正常停机时仅在本轮持久排干完成并归还真实调用后退出心跳。
// 参数说明: 无。
// 返回：受管节点请求结束且原排干确认仍完整时为 true，防止取消已经发出的排干命令。
func (s *heartbeatLoopState) finishedHeartbeatDraining() bool {
	r := s.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finishDraining && s.explicitDrain && s.intent == ExecutorDraining && !s.calling && s.recovery == nil &&
		!r.active && !r.registrationUncertain && r.pendingHeartbeat == nil && r.confirmedState == "DRAINING"
}

// finishAfterDraining 业务作用：在节点旧业务真实退出后让唯一心跳 owner 确认排干并结束。
// 参数说明：
// - ctx：原节点生命期，主动取消仍要求立即撤权并等待实际退出。
// - done：包括心跳调用与最终诊断的原完成通知。
// 返回：心跳 owner 实际退出时成功，期间收到宿主取消则撤权、等待实际退出并交付取消原因。
func (s *heartbeatLoopState) finishAfterDraining(ctx context.Context, done <-chan struct{}) error {
	s.mu.Lock()
	// 主控在没有在途命令时收取结束通知，避免在 EVAL 实际发送期间把正常停机变成未知。
	s.finishDraining = true
	select {
	case s.wake <- struct{}{}:
	default:
	}
	s.mu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.stopHeartbeatLoop()
		<-done
		return ctx.Err()
	}
}

// startHeartbeatCall 业务作用：在主控线程保留唯一实际周期后冻结报告，把可能阻塞的请求准备和RPC放入可真实join的独立调用。
// 参数说明：
// - parent：仅继承原调用值，生命期取消由主控先撤权再通知实际周期。
// - remaining：刚复验的原节点剩余预算，每次调用同时受30秒上限约束。
// 返回：已受理的唯一调用；停止后拒绝，不启动额外请求或替换已有pending意图。
func (s *heartbeatLoopState) startHeartbeatCall(parent context.Context, remaining time.Duration) (*heartbeatLoopCall, error) {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return nil, ErrHeartbeatLoopStopped
	}
	if s.recovery != nil {
		s.mu.Unlock()
		return nil, errHeartbeatRecoveryActive
	}
	call := &heartbeatLoopCall{
		done:     make(chan struct{}),
		intent:   s.intent,
		inflight: s.inflight,
		first:    s.attempts == 0,
	}
	s.calling = true
	if s.attempts < ^uint64(0) {
		s.attempts++
	}
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), min(remaining, MaxLayoutCallTimeout))
	call.cancel = cancel
	go s.executeHeartbeatCall(ctx, call)
	return call, nil
}

// executeHeartbeatCall 业务作用：同步承担请求准备、唯一逻辑心跳及其全部日志，异常退出仍向主控发布真实完成通知。
// 参数说明：
// - ctx：独立于生命期取消的有界调用预算，主控停止后仍会协作取消并等待。
// - call：本周期独占的冻结意图与结果槽，close(done)之前不会被主控读取结果。
// 返回：无直接返回；完成通知先发布固定错误及完整ACK，Goexit不伪装成仍在调用或默认成功。
func (s *heartbeatLoopState) executeHeartbeatCall(ctx context.Context, call *heartbeatLoopCall) {
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			call.err, call.abnormal = ErrHeartbeatLoopUnknown, true
		}
		close(call.done)
	}()
	if call.first {
		// 启动日志归入实际周期，主控已经独立监督窗口，输出堵塞不能延迟撤权。
		s.recoverHeartbeatLoopStart()
		jobLogger.Info("RedisJob heartbeat loop started", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "heartbeat_loop")
	}
	s.freezeFanoutHeartbeat(call)
	if call.lost {
		jobLogger.Warn("RedisJob fanout heartbeat subscription lost", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "heartbeat_loop", "reason", "subscription_unavailable")
	}
	r := &ExecutorRegistry{state: s.registry}
	// 每周期只从最后完整确认创建原请求，pending拒绝不能由新报告或新请求标识绕过。
	request, err := r.NewHeartbeat(call.intent, call.inflight)
	if err == ErrFanoutSubscriptionUnavailable {
		// 请求尚未形成时订阅可以并发失效，此时只改用DRAINING，不把未发送的意图记为Unknown或撤销已有任务。
		s.syncFanoutHeartbeat()
		call.intent = ExecutorDraining
		request, err = r.NewHeartbeat(call.intent, call.inflight)
	}
	if err != nil {
		call.err = err
		completed = true
		return
	}
	call.entered = true
	call.result, call.err = r.Heartbeat(ctx, request)
	completed = true
}

// acceptHeartbeatCall 业务作用：只在实际周期和所有低层日志结束后清除calling，保留未知事实并统计完整持久ACK。
// 参数说明：
// - call：done已关闭的唯一周期，结果不再被其它goroutine改写。
// 返回：更新固定计数和未解决标志，不清理pending、不重发请求或重新开放节点。
func (s *heartbeatLoopState) acceptHeartbeatCall(call *heartbeatLoopCall) {
	r := s.registry
	r.mu.Lock()
	s.mu.Lock()
	s.calling = false
	// 已知拒绝仍可能保留原registry清理坐标，不能仅凭pending指针把完整拒绝伪装成未知发布。
	if r.registrationUncertain || call.err == ErrExecutorHeartbeatUnknown || call.abnormal && call.entered || r.pendingHeartbeat != nil && call.result.Code == 0 {
		s.unsettled = true
	}
	if call.result.Code == ExecutorHeartbeatOK {
		if s.acknowledged < ^uint64(0) {
			s.acknowledged++
		}
		s.lastRevision = call.result.HeartbeatRevision
	}
	s.mu.Unlock()
	r.mu.Unlock()
}
