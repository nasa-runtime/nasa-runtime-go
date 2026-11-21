package job

import (
	"context"
	"errors"
	"log/slog"
)

// beginSignalLoopControl 业务作用：在循环及可选共同域保留Run和有效Stop的真实控制，使拒绝或停止日志阻塞不能被Wait忽略。
// 参数说明: 无。
// 返回：本次控制计入idle屏障，不授予消费者唯一占用或业务资格。
func (s *fanoutSignalLoopState) beginSignalLoopControl() {
	s.consumer.executor.runtime.beginRuntimeControl()
	s.mu.Lock()
	if s.control == 0 {
		s.idle = make(chan struct{})
	}
	s.control++
	s.mu.Unlock()
}

// endSignalLoopControl 业务作用：仅在本次控制及全部defer真实结束后解除循环及可选共同域的等待责任。
// 参数说明: 无。
// 返回：最后一个控制结束时发布idle，不清除已关闭准入或历史未知。
func (s *fanoutSignalLoopState) endSignalLoopControl() {
	s.mu.Lock()
	s.control--
	if s.control == 0 {
		close(s.idle)
	}
	s.mu.Unlock()
	s.consumer.executor.runtime.endRuntimeControl()
}

// stopSignalLoop 业务作用：先同时关闭本owner的通知与子业务新准入，再取消读取及必要的业务等待。
// 参数说明：
// - force：父取消、节点失权或处理异常时协作取消已受理业务；正常排干为false。
// 返回：首次停止为true；竞争失败的句柄只停止自身，不影响健康owner，不操作借用心跳或订阅。
func (s *fanoutSignalLoopState) stopSignalLoop(force bool) bool {
	c := s.consumer
	c.mu.Lock()
	c.executor.mu.Lock()
	s.mu.Lock()
	if c.signalLoop == s {
		// 两个新入口先于取消和任何诊断关闭，已授权I/O及续租仍归原调用直到真实退出。
		c.executor.runtime.protectRuntimeHandler(false)
		c.stopped, c.executor.stopped = true, true
	}
	changed := !s.stopped
	if changed {
		s.stopped = true
		close(s.stop)
	}
	readCancel, cancel := s.readCancel, s.cancel
	s.mu.Unlock()
	c.executor.mu.Unlock()
	c.mu.Unlock()
	if readCancel != nil {
		readCancel()
	}
	if force && cancel != nil {
		cancel()
	}
	return changed
}

// StopAdmission 业务作用：永久关闭本循环两层新准入并唤醒读取，保留合法旧业务及其续租直至真实排干。
// 参数说明: 无。
// 返回：幂等关闭成功；空循环拒绝。停止日志属于实际控制责任，不停止心跳、关闭订阅或注销节点。
func (l *FanoutSignalLoop) StopAdmission() error {
	if l == nil || l.state == nil {
		return ErrFanoutSignalLoop
	}
	s := l.state
	s.beginSignalLoopControl()
	defer s.endSignalLoopControl()
	if s.stopSignalLoop(false) {
		jobLogger.Info(
			"RedisJob fanout signal loop admission stopped",
			"source_id", s.consumer.catalog.profile.layout.source.id,
			"layout_id", s.consumer.catalog.profile.layout.id,
			"loop_id", s.id,
			"operation", "fanout_signal_loop",
		)
	}
	return nil
}

// Wait 业务作用：等待循环、所有有效控制调用及其诊断真实结束，保留原通知域的独立未决责任。
// 参数说明：
// - ctx：本次等待预算，可无deadline；尚未Run的idle不构成未来启动屏障。
// 返回：当前idle且无未决时成功，取消返回ctx错误而不释放owner；存在未决返回ErrFanoutSignalLoopUnsettled。不停止、重试或清理任何任务。
func (l *FanoutSignalLoop) Wait(ctx context.Context) error {
	if l == nil || l.state == nil {
		return ErrFanoutSignalLoop
	}
	if ctx == nil {
		return ErrLayoutContext
	}
	s := l.state
	s.mu.Lock()
	idle := s.idle
	s.mu.Unlock()
	select {
	case <-idle:
		status, err := l.Snapshot()
		if err != nil {
			return err
		}
		if status.Unsettled {
			return ErrFanoutSignalLoopUnsettled
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Snapshot 业务作用：分别观察真实循环与控制责任、采用代次及饱和计数，不把历史计数解释为当前节点或任务资格。
// 参数说明: 无。
// 返回：独立标量快照；Unsettled同时读取原通知已发布账，完整回执后的慢日志不会隐藏未知，不访问网络或输出诊断。
func (l *FanoutSignalLoop) Snapshot() (FanoutSignalLoopStatus, error) {
	if l == nil || l.state == nil {
		return FanoutSignalLoopStatus{}, ErrFanoutSignalLoop
	}
	s := l.state
	consumer, err := (&FanoutNotificationConsumer{state: s.consumer}).Status()
	if err != nil {
		return FanoutSignalLoopStatus{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return FanoutSignalLoopStatus{
		Started:                s.started,
		Active:                 s.active,
		Stopped:                s.stopped || !consumer.Accepting,
		Paused:                 s.paused,
		Unsettled:              s.unsettled || consumer.Unsettled != 0,
		Workers:                s.workers,
		Calling:                s.calling,
		ControlActive:          s.control,
		SubscriptionGeneration: s.generation,
		Notifications:          s.notifications,
		Receipts:               s.receipts,
		Dropped:                s.dropped,
		Processed:              s.processed,
		Invoked:                s.invoked,
		Finished:               s.finished,
	}, nil
}

// failSignalLoop 业务作用：先封闭后续通知和新业务，再发布首个固定失败，不能让慢诊断延迟保护。
// 参数说明：
// - err：固定处理或控制结局，不包含需要输出的原始业务材料。
// 返回：保留首个错误并协作取消本循环旧任务；持久未决仍由原通知账判定。
func (s *fanoutSignalLoopState) failSignalLoop(err error) {
	s.stopSignalLoop(true)
	s.mu.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	s.mu.Unlock()
}

// observeSignalLoop 业务作用：在保护及真实结果已经明确后输出有限原因，节点身份和信号正文不进入日志。
// 参数说明：
// - err：固定循环结局，未知与未决分别保持原语义。
// - terminal：是否为取得过owner的Run最终结果。
// 返回：正常结束一条INFO；失败按三固定域限频，不恢复准入或改变持久账。
func (s *fanoutSignalLoopState) observeSignalLoop(err error, terminal bool) {
	if err == nil {
		if terminal {
			jobLogger.Info(
				"RedisJob fanout signal loop drained",
				"source_id", s.consumer.catalog.profile.layout.source.id,
				"layout_id", s.consumer.catalog.profile.layout.id,
				"loop_id", s.id,
				"operation", "fanout_signal_loop",
			)
		}
		return
	}
	index, reason, level := 1, "authority_or_processing", slog.LevelWarn
	if errors.Is(err, ErrFanoutSignalLoopBusy) {
		index, reason = 0, "owner_active"
	} else if errors.Is(err, ErrFanoutSignalLoopUnknown) || errors.Is(err, ErrFanoutSignalLoopUnsettled) {
		index, reason = 2, "unsettled_or_abnormal"
		level = slog.LevelError
	}
	if decision := s.events[index].Failure(); decision.Emit {
		jobLogger.Log(
			context.Background(),
			level,
			"RedisJob fanout signal loop stopped or refused",
			"source_id", s.consumer.catalog.profile.layout.source.id,
			"layout_id", s.consumer.catalog.profile.layout.id,
			"loop_id", s.id,
			"operation", "fanout_signal_loop",
			"reason", reason,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
