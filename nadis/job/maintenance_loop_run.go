package job

import (
	"context"
	"time"
)

// runMaintenanceLoop 业务作用：独立监督停止、父取消、节点完成提示及唯一周期，排干期间仍响应取消，不遗弃真实I/O或日志。
// 参数说明：
// - ctx：原显式生命期，值传给实际周期，取消由主控先关门再通知。
// 返回：正常排干或固定失败，未受理新周期的停止拒绝按正常排干；所有出口都join当前call并统计其完整前序事实，不自动重放未知。
func (s *maintenanceLoopState) runMaintenanceLoop(ctx context.Context) (err error) {
	var call *maintenanceCycle
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrMaintenanceLoopUnknown
		}
		// 失常出口必须先保护再取消并真join，不能把主控退出或等待超时当成周期完成。
		s.stopMaintenanceLoop(!completed || err != nil || ctx.Err() != nil)
		if call != nil {
			call.cancel()
			<-call.done
			s.acceptMaintenanceCycle(call)
		}
	}()
	parentDone, stop := ctx.Done(), s.stop
	var observedBudget *maintenanceCycle
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		if call != nil {
			select {
			case <-call.done:
				finished := call
				call, observedBudget = nil, nil
				finished.cancel()
				s.acceptMaintenanceCycle(finished)
			default:
			}
		}
		if ctx.Err() != nil {
			// 完成通知与父取消可能同时就绪，复验取消后先关门，不能据此再启动另一分片的新周期。
			err = ctx.Err()
			parentDone = nil
			s.stopMaintenanceLoop(true)
		}
		if call != nil && call != observedBudget && call.ctx.Err() == context.DeadlineExceeded {
			// 周期预算也独立于RPC和日志监督，超时先关门再通知，但真实调用必须继续保留到退出。
			observedBudget = call
			err = context.DeadlineExceeded
			s.stopMaintenanceLoop(true)
		}
		closed, _ := s.maintenanceProtection()
		if closed {
			s.stopMaintenanceLoop(false)
			if call == nil {
				completed = true
				return err
			}
		}
		wait := 100 * time.Millisecond
		if call == nil {
			index, delay, ready := s.nextMaintenanceShard(time.Now())
			wait = delay
			if ready {
				call, err = s.startMaintenanceCycle(ctx, index)
				// 停止可能落在门禁观察与周期受理之间；尚未受理任何动作时正常排干，外层仍保留既有故障与未决。
				if err == ErrMaintenanceLoopStopped && ctx.Err() == nil {
					completed = true
					return nil
				}
				if err != nil {
					completed = true
					return err
				}
				wait = 100 * time.Millisecond
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(max(wait, time.Nanosecond))
		var done <-chan struct{}
		var budgetDone <-chan struct{}
		if call != nil {
			done = call.done
			if call != observedBudget {
				budgetDone = call.ctx.Done()
			}
		}
		select {
		case <-parentDone:
			err = ctx.Err()
			parentDone = nil
			s.stopMaintenanceLoop(true)
		case <-stop:
			stop = nil
		case <-budgetDone:
			observedBudget = call
			if call.ctx.Err() == context.DeadlineExceeded {
				err = context.DeadlineExceeded
				s.stopMaintenanceLoop(true)
			}
		case <-timer.C:
		case <-s.wake:
			// 提示只打断本地等待。在途轮次仍需真实退出，随后按原准入和退避选择分片。
		case <-done:
			finished := call
			call = nil
			observedBudget = nil
			finished.cancel()
			s.acceptMaintenanceCycle(finished)
		}
	}
}

// hintCompletion 业务作用：合并本节点已确认的串行交接、重试和固定延迟提示，避免等待空闲扫描上限。
// 参数说明：
// - shard：原普通执行请求绑定的调度分片。
// 返回：仅记录下一次本地复查的最早时刻，重复提示不推迟检查，不创建新的持久请求或后台任务。
func (s *maintenanceLoopState) hintCompletion(shard uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 排干期间的完成只保留持久结果，不能据此重新开放已关闭的维护责任。
	if s.stopped || s.admission.closed() {
		return
	}
	for index, current := range s.shards {
		if current != shard || !s.checkAt[index].IsZero() {
			continue
		}
		// 首轮复查从可见性与调度索引重新取得截止，即使同一分片合并多个延迟也不会沿用过时观察。
		s.checkAt[index] = time.Now().Add(time.Duration(s.profile.description.Config.MinScanIntervalMillis) * time.Millisecond)
		select {
		case s.wake <- struct{}{}:
		default:
		}
		return
	}
}

// nextMaintenanceShard 业务作用：以原冻结顺序选择已到轮询或完成复查时刻的分片，来源压力期间暂停整个共享来源的新轮次。
// 参数说明：
// - now：本地单调观察，只用于等待，不替代任何Redis权威时刻。
// 返回：可开始的原位置，或最近正等待；不创建新分片、改变持久score或保留额外后台责任。
func (s *maintenanceLoopState) nextMaintenanceShard(now time.Time) (int, time.Duration, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.Before(s.busyUntil) {
		return 0, s.busyUntil.Sub(now), false
	}
	wait := time.Duration(s.profile.description.Config.MaxScanIntervalMillis) * time.Millisecond
	for offset := 0; offset < len(s.shards); offset++ {
		index := (s.cursor + offset) % len(s.shards)
		next := s.nextPoll[index]
		// 完成提示与当前轮次的结果独立保存，旧快照晚到不能覆盖提示，也不能绕过读取失败退避。
		if at := s.checkAt[index]; !at.IsZero() && at.Before(next) && s.readRetry[index].delay == 0 {
			next = at
		}
		if !now.Before(next) {
			s.checkAt[index] = time.Time{}
			s.cursor = (index + 1) % len(s.shards)
			return index, 0, true
		}
		wait = min(wait, next.Sub(now))
	}
	return 0, max(wait, time.Nanosecond), false
}
