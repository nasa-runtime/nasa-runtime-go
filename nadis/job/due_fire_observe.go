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
			index, reason, level = dueFireFailure(result.Code)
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

// dueFireFailure 业务作用：为单项和批量触发提供相同封闭拒绝分类，普通CAS与时间反馈不能被升级成未知写入错误。
// 参数说明：
// - code：已解析的拒绝类别；零值代表无法取得完整回执。
// 返回：固定九类gate索引、稳定原因和严重级别，不输出原始响应或业务身份。
func dueFireFailure(code DueFireCode) (int, string, slog.Level) {
	switch code {
	case DueFireStateMismatch:
		return 1, "admission", slog.LevelWarn
	case DueFireStale:
		return 2, "stale", slog.LevelWarn
	case DueFireNotDue:
		return 3, "not_due", slog.LevelWarn
	case DueFireNeedRecompute:
		return 4, "recompute", slog.LevelWarn
	case DueFireSourceMismatch:
		return 5, "source_mismatch", slog.LevelError
	case DueFireDefinitionMismatch:
		return 6, "definition_mismatch", slog.LevelError
	case DueFireStorageMismatch:
		return 7, "storage_mismatch", slog.LevelError
	case DueFireClockMismatch:
		return 8, "clock_contract", slog.LevelError
	default:
		return 0, "unknown", slog.LevelError
	}
}
