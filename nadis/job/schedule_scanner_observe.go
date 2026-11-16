package job

import (
	"context"
	"errors"
	"log/slog"
)

// recoverScheduleScanner 业务作用：按固定事件域记录后续真实受理或完整成功证据，恢复事件不清除未知发布和关闭状态。
// 参数说明：
// - index：内部固定有限事件位置，不从任务或外部错误生成。
// 返回：最多一个带抑制数的锁外恢复事件，不授予调用或执行权。
func (s *scheduleScannerState) recoverScheduleScanner(index int) {
	if d := s.events[index].Recovery(); d.Emit {
		jobLogger.Info("RedisJob schedule scanner receipt recovered", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "scanner_id", s.id, "operation", "schedule_round", "reason_index", index, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}

// observeScheduleScanner 业务作用：记录真实确认的轮次计数及有限故障，未知或保护状态在调用前已关闭准入。
// 参数说明：
// - result：本调用完整确认批次的聚合，未受理或等待事件为nil。
// - err：固定类别，不输出底层错误、任务名或回执材料。
// 返回：锁外有限原因、抑制恢复及完成摘要；取消不升级故障，计数不代表Handler已经完成。
func (s *scheduleScannerState) observeScheduleScanner(result *ScheduleScanResult, err error) {
	if err == ErrLayoutContext || errors.Is(err, context.Canceled) {
		return
	}
	if err != nil || result != nil && result.description.RecomputePending {
		index, reason, level := 1, "round_failed", slog.LevelError
		switch {
		case err == ErrScheduleScannerUnknown || err == ErrDueBatchUnknown:
			index, reason = 0, "publication_unknown"
		case err == ErrScheduleRoundLimit:
			index, reason, level = 2, "round_limit", slog.LevelWarn
		case err == ErrScheduleScannerRejected:
			index, reason = 3, "persistent_contract"
		case err == nil:
			index, reason, level = 4, "recompute_budget", slog.LevelWarn
		case err == ErrScheduleScannerBusy:
			index, reason, level = 5, "round_busy", slog.LevelWarn
		case err == ErrScheduleScannerStopped:
			index, reason, level = 6, "admission_closed", slog.LevelWarn
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 7, "wait_timeout", slog.LevelWarn
		case err == ErrSourceBusy:
			index, reason, level = 8, "source_capacity", slog.LevelWarn
		}
		if d := s.events[index].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob schedule scanner round incomplete", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "scanner_id", s.id, "operation", "schedule_round", "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
		}
		return
	}
	if result == nil {
		return
	}
	for _, index := range []int{0, 1, 2, 3, 4, 8} {
		s.recoverScheduleScanner(index)
	}
	d := &result.description
	jobLogger.Info("RedisJob schedule scanner round confirmed", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "scanner_id", s.id, "operation", "schedule_round", "rounds", d.Rounds, "candidates", d.Candidates, "ignored", d.Ignored, "submitted", d.Submitted, "created", d.Created, "adopted", d.Adopted, "skipped", d.Skipped, "namespace_paused", d.NamespacePaused)
}
