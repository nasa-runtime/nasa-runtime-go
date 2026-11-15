package job

import (
	"context"
	"log/slog"
)

// observeDueFire 业务作用：观察单项到期创建、采用、跳过及固定拒绝，未知写入不能被日志解释为没有触发。
// 参数说明：
// - result：完整回执，未知时为零值。
// - err：本次固定业务结局，不输出底层错误正文。
// 返回：有界来源事件与回执恢复；不输出任务、运行身份、时刻或声明材料，不把创建或跳过当作Handler已执行。
func (s *runtimeProfileState) observeDueFire(result DueFireResult, err error) {
	if err != nil {
		if err == ErrLayoutContext {
			return
		}
		index, reason, level := 0, "unknown", slog.LevelError
		if err == ErrDueFireRejected {
			index = int(result.Code) - 3
			switch result.Code {
			case DueFireStateMismatch:
				reason, level = "admission", slog.LevelWarn
			case DueFireStale:
				reason, level = "stale", slog.LevelWarn
			case DueFireNotDue:
				reason, level = "not_due", slog.LevelWarn
			case DueFireNeedRecompute:
				reason, level = "recompute", slog.LevelWarn
			case DueFireSourceMismatch:
				reason = "source_mismatch"
			case DueFireDefinitionMismatch:
				reason = "definition_mismatch"
			case DueFireStorageMismatch:
				reason = "storage_mismatch"
			case DueFireClockMismatch:
				reason = "clock_contract"
			}
		}
		if decision := s.dueFire[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob due fire refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "fire_due",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.dueFire {
		if decision := s.dueFire[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob due fire receipt recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "fire_due",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	code, _ := result.Code.WireName()
	jobLogger.Info(
		"RedisJob due fire receipt confirmed",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "fire_due",
		"outcome", code,
	)
}
