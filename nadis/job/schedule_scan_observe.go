package job

import (
	"context"
	"log/slog"
)

// observeScheduleScan 业务作用：以有限固定分类观察调度候选扫描拒绝及回执恢复，正常空批次不产生逐次故障日志。
// 参数说明：
// - err：当前读取的固定错误，nil表示完整快照，也可包含空候选列表。
// 返回：锁外有限事件与恢复，不包含任务名、逻辑时刻、定义修订或底层错误正文，不宣称触发权或执行节点恢复。
func (s *layoutState) observeScheduleScan(err error) {
	if err != nil {
		index, reason, level := 0, "unavailable", slog.LevelError
		switch err {
		case ErrScheduleScanRecord:
			index, reason = 1, "record_invalid"
		case ErrScheduleScanSource:
			index, reason = 2, "source_mismatch"
		case ErrLayoutMismatch:
			index, reason = 3, "layout_mismatch"
		case ErrLayoutUnconfirmed:
			index, reason, level = 4, "layout_absent", slog.LevelWarn
		case ErrLayoutContext:
			return
		}
		if decision := s.scheduleScan[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob schedule scan refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "schedule_scan",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.scheduleScan {
		if decision := s.scheduleScan[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob schedule scan receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "schedule_scan",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
}
