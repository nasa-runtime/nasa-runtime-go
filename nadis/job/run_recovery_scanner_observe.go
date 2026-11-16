package job

import (
	"context"
	"errors"
	"log/slog"
)

// recoverRecoveryScan 业务作用：在新轮次真实受理或排干后记录有限等待恢复，不重新开放永久保护。
// 参数说明：
// - index：内部固定等待事件位置，不按Run或任意错误创建状态。
// 返回：最多一个锁外恢复事件，保留抑制计数，不清除未决事实。
func (s *runRecoveryScannerState) recoverRecoveryScan(index int) {
	if d := s.events[index].Recovery(); d.Emit {
		jobLogger.Info("RedisJob recovery scan receipt recovered", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "scanner_id", s.id, "operation", "run_recovery_scan", "reason_index", index, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}

// observeRecoveryScan 业务作用：以固定事件记录轮次拒绝、保护和完整返回计数，不从计数推断任务已经退出。
// 参数说明：
// - result：已经形成的完整前序计数，未知候选不计为Recovered。
// - err：固定错误类别，取消及等待失效不机械升级ERROR。
// 返回：锁外有限诊断及真实轮次完成摘要；不输出任务、Run、token、载荷或原始错误正文。
func (s *runRecoveryScannerState) observeRecoveryScan(result *RunRecoveryScanResult, err error) {
	if err != nil {
		index, reason, level := 0, "scan_failed", slog.LevelError
		switch {
		case errors.Is(err, ErrRunRecoveryScannerUnsettled), errors.Is(err, ErrRunRecoverUnknown):
			index, reason = 4, "recovery_unsettled"
		case errors.Is(err, ErrRunRecoveryScannerUnknown):
			index, reason = 5, "scan_abnormal"
		case errors.Is(err, ErrRunRecoveryScannerBusy):
			index, reason, level = 1, "round_busy", slog.LevelWarn
		case errors.Is(err, ErrRunRecoveryScannerStopped):
			index, reason, level = 2, "admission_closed", slog.LevelWarn
		case errors.Is(err, ErrRunRecoveryScannerRejected):
			index, reason = 3, "recovery_protected"
		case errors.Is(err, ErrLayoutContext), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 6, "context_unavailable", slog.LevelWarn
		case errors.Is(err, ErrSourceBusy):
			index, reason, level = 7, "source_busy", slog.LevelWarn
		}
		if d := s.events[index].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob recovery scan refused or stopped", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "scanner_id", s.id, "operation", "run_recovery_scan", "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
		}
	}
	if result != nil {
		v := result.description
		jobLogger.Info("RedisJob recovery scan actually completed", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "scanner_id", s.id, "operation", "run_recovery_scan", "candidates", v.Candidates, "inspected", v.Inspected, "ignored", v.Ignored, "confirmed", v.Confirmed, "recovered", v.Recovered, "stale", v.Stale, "not_due", v.NotDue, "rejected", v.Rejected)
	}
}
