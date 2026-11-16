package job

import (
	"context"
	"errors"
	"log/slog"
)

// recoverMaintenanceLoop 业务作用：在真实受理、健康新轮次或排干后记录有限等待恢复，不重新开放已停止的维护owner。
// 参数说明：
// - index：内部固定事件位置，不由任意任务或错误正文派生。
// 返回：最多一个锁外恢复事件，保留抑制计数，不清除未知或改变持久状态。
func (s *maintenanceLoopState) recoverMaintenanceLoop(index int) {
	if d := s.events[index].Recovery(); d.Emit {
		jobLogger.Info("RedisJob maintenance receipt recovered", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "loop_id", s.id, "operation", "maintenance_loop", "reason_index", index, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}

// observeMaintenanceLoop 业务作用：记录固定维护失败及真实完成摘要，保持未知优先ERROR且不把取消当成持久发布失败。
// 参数说明：
// - err：固定错误或有界组合，不展开原始错误、任务、Run或载荷。
// - terminal：实际cycle与所有低层日志已退出，当前最终日志仍由loop保留责任。
// 返回：有限锁外事件及完整前序计数；摘要不是业务成功、旧Handler退出或Unknown清账证据。
func (s *maintenanceLoopState) observeMaintenanceLoop(err error, terminal bool) {
	if err != nil {
		_, pending := s.maintenanceProtection()
		if pending {
			err = errors.Join(err, ErrMaintenanceLoopUnsettled)
		}
	}
	if errors.Is(err, context.Canceled) && !errors.Is(err, ErrMaintenanceLoopUnsettled) && !errors.Is(err, ErrMaintenanceLoopUnknown) {
		s.mu.Lock()
		failure := s.firstErr
		s.mu.Unlock()
		if failure == nil || failure == ErrLayoutContext {
			err = nil
		}
	}
	if err != nil {
		index, reason, level := 0, "cycle_failed", slog.LevelError
		switch {
		case errors.Is(err, ErrMaintenanceLoopUnsettled), errors.Is(err, ErrVisiblePromotionUnknown), errors.Is(err, ErrScheduleScannerUnsettled), errors.Is(err, ErrRunRecoveryScannerUnsettled):
			index, reason = 4, "publication_unsettled"
		case errors.Is(err, ErrMaintenanceLoopUnknown):
			index, reason = 5, "cycle_abnormal"
		case errors.Is(err, ErrMaintenanceLoopBusy):
			index, reason, level = 1, "owner_busy", slog.LevelWarn
		case errors.Is(err, ErrMaintenanceLoopStopped):
			index, reason, level = 2, "admission_closed", slog.LevelWarn
		case errors.Is(err, ErrSourceBusy):
			index, reason, level = 3, "source_busy", slog.LevelWarn
		case errors.Is(err, ErrMaintenanceSourceBudget):
			index, reason, level = 7, "source_budget_exhausted", slog.LevelWarn
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrLayoutContext):
			index, reason, level = 6, "context_unavailable", slog.LevelWarn
		}
		if d := s.events[index].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob maintenance stopped or refused", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "loop_id", s.id, "operation", "maintenance_loop", "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
		}
	}
	if terminal {
		s.mu.Lock()
		attempts, cycles := s.attempts, s.cycles
		created, adopted, promoted, recovered := s.created, s.adopted, s.promoted, s.recovered
		s.mu.Unlock()
		jobLogger.Info("RedisJob maintenance loop actually stopped", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "loop_id", s.id, "operation", "maintenance_loop", "attempts", attempts, "cycles", cycles, "created", created, "adopted", adopted, "promoted", promoted, "recovered", recovered)
	}
}
