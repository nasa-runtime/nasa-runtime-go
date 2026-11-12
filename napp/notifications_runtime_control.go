package napp

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var notificationRuntimeInputFaults [7]nalog.EventGate

// stopNotificationRuntime 业务作用：在任何观察或清理I/O前撤销生产与领取权威，失败状态不允许重新准备。
// 参数说明：
// - failed：是否因生命周期实际未完成而进入保护态。
// 返回：同代停止信号已发布，进行中的调用及日志仍由原调用栈持有。
func (s *notificationRuntimeState) stopNotificationRuntime(failed bool) {
	s.mu.Lock()
	s.sealed = true
	s.stopping = true
	s.failed = s.failed || failed
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
	s.dispatcher.StopAdmission()
}

// finishNotificationOperation 业务作用：在原生命周期调用及日志退出后归还责任并唤醒封口或关闭观察者。
// 参数说明：
// - registration：是否同时归还已受理命名登记责任。
// 返回：原计数已更新，不在锁内调用日志、业务实现或宿主context。
func (s *notificationRuntimeState) finishNotificationOperation(registration bool) {
	s.mu.Lock()
	s.operations--
	if registration {
		s.registrations--
	}
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
}

// waitNotificationOperations 业务作用：以实际退栈计数等待登记或全部生命周期责任，不让取消伪造完成。
// 参数说明：
// - ctx：本次等待预算，原错误只传给宿主，不调用其方法。
// - registrationsOnly：封口时只等待已有登记，关闭时等待全部调用。
// 返回：真实目标计数为零才成功；停止中的封口拒绝，坏context信号不返回虚假成功。
func (s *notificationRuntimeState) waitNotificationOperations(ctx context.Context, registrationsOnly bool) error {
	for {
		s.mu.Lock()
		remaining := s.operations
		if registrationsOnly {
			remaining = s.registrations
		}
		stopping, changed := s.stopping, s.changed
		s.mu.Unlock()
		if registrationsOnly && stopping {
			return ErrNotificationRuntimeStopped
		}
		if remaining == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			if err := ctx.Err(); err != nil {
				return err
			}
			return ErrNotificationRuntimeInvalid
		}
	}
}

// observeNotificationRuntime 业务作用：用固定有界来源记录启动生效与阶段拒绝，不展开渠道、消息或任意错误。
// 参数说明：
// - state：已捕获的原运行时，nil使用固定输入来源。
// - ctx：任务元数据，缺失时使用背景上下文。
// - operation：产品内部固定阶段标识，不接受业务输入。
// - err：原阶段结果，仅比较固定哨兵，不调用Error、Is或Unwrap。
// 返回：生效INFO、取消INFO、声明和期限WARN、异常ERROR；状态及保护先于锁外输出。
func observeNotificationRuntime(state *notificationRuntimeState, ctx context.Context, operation string, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	version := uint64(0)
	gates := &notificationRuntimeInputFaults
	if state != nil {
		version, gates = state.binding.version, &state.faults
	}
	if err == nil {
		for _, category := range []int{
			0,
			1,
			3,
			4,
			5,
			6,
		} {
			// 只有实际取得消费资格才结束阶段顺序拒绝窗口；永久停止不恢复为可用状态。
			if category == 1 && operation != "notification_runtime_taken" {
				continue
			}
			if event := gates[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Notification lifecycle admission recovered", "operation", "notification_runtime_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "Notification lifecycle phase completed", "operation", operation, "version", version)
		return
	}
	category, level, reason := 6, slog.LevelError, "context"
	switch err {
	case ErrNotificationRuntimeInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case ErrNotificationRuntimePhase:
		category, level, reason = 1, slog.LevelWarn, "phase"
	case ErrNotificationRuntimeStopped, ErrServiceHookClosed:
		category, level, reason = 2, slog.LevelWarn, "stopping"
	case ErrNotificationRuntimeBusy:
		category, level, reason = 3, slog.LevelWarn, "capacity"
	case context.Canceled:
		category, level, reason = 4, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 5, slog.LevelWarn, "deadline_exceeded"
	case ErrNotificationRuntimeInterrupted:
		reason = "interrupted"
	}
	if event := gates[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Notification lifecycle phase declined", "operation", operation, "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
