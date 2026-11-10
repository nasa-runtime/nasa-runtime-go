package naoutbox_core

import "context"

// StopAdmission 业务作用：同步撤销原实例新发布和等待资格，解除正在等待的提示而不依赖日志输出。
// 参数说明: 无。
// 返回：首次停止只创建一个退役执行者；nil及重复调用无副作用，实际操作仍由Close观察。
func (w *CommitWakeup) StopAdmission() {
	if w == nil || w.state == nil {
		return
	}
	s := w.state
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	idle := s.stopLocked()
	s.mu.Unlock()
	go s.retire(idle)
}

// stopLocked 业务作用：在已有门禁内一次性发布保护状态及停止唤醒。
// 参数说明: 无。
// 返回：原实际责任排干通道；调用方必须在锁外安排唯一退役执行者。
func (s *commitWakeupState) stopLocked() <-chan struct{} {
	// 先封闭准入再唤醒，取消和日志故障都不能让旧观察者重新取得发布权。
	s.stopped = true
	close(s.changed)
	return s.idle
}

// retire 业务作用：独立保留停止观察与真实排干责任，避免Close观察者超时后重复启动收尾。
// 参数说明：
// - idle：停止时冻结的原实际责任排干通道。
// 返回：所有实际责任及退役日志退出后发布done；观察panic或Goexit保留固定关闭失败而不泄露正文。
func (s *commitWakeupState) retire(idle <-chan struct{}) {
	err := ErrWakeupObservation
	defer func() {
		recover()
		// 即使停止日志异常，也必须等真实调用的最终观察和defer结束才能发布排干事实。
		<-idle
		s.mu.Lock()
		s.closeErr = err
		s.drained = true
		close(s.done)
		s.mu.Unlock()
	}()
	outboxLogger.Info("commit wakeup admission stopped", "operation", "commit_wakeup_stop", "source_generation", s.sourceGeneration)
	<-idle
	outboxLogger.Info("commit wakeup drained", "operation", "commit_wakeup_close", "source_generation", s.sourceGeneration)
	err = nil
}

// Close 业务作用：幂等停止提示并观察原实例真正排干，不把本次观察取消当作关闭完成。
// 参数说明：
// - ctx：仅约束本次等待，不替换已受理操作或唯一退役执行者的context。
// 返回：排干且退役观察成功为nil；超时可再次等待，观察异常始终保留ErrWakeupObservation。
func (w *CommitWakeup) Close(ctx context.Context) error {
	if w == nil || w.state == nil || ctx == nil {
		observeInvalidWakeup()
		return ErrWakeupInvalid
	}
	w.StopAdmission()
	s := w.state
	select {
	case <-s.done:
		return s.closeResult()
	default:
	}
	select {
	case <-s.done:
		return s.closeResult()
	case <-ctx.Done():
		if event := s.closeWait.Failure(); event.Emit {
			outboxLogger.Warn("commit wakeup drain wait ended", "operation", "commit_wakeup_wait_close", "source_generation", s.sourceGeneration, "suppressed", event.Suppressed)
		}
		return ctx.Err()
	}
}

// closeResult 业务作用：交付已完成的固定关闭结果，并在控制锁外恢复先前观察超时。
// 参数说明: 无。
// 返回：唯一退役执行者保存的结果；恢复日志不重新启动收尾或改变排干事实。
func (s *commitWakeupState) closeResult() error {
	if event := s.closeWait.Recovery(); event.Emit {
		outboxLogger.Info("commit wakeup drain observed", "operation", "commit_wakeup_wait_close_recovered", "source_generation", s.sourceGeneration, "suppressed", event.Suppressed)
	}
	return s.closeErr
}
