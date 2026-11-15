package job

import (
	"context"
	"log/slog"
)

// observeManualFire 业务作用：记录手工创建或采用事实、固定准入拒绝与未知写入，避免日志材料扩大到任意请求身份。
// 参数说明：
// - result：完整回执，未知时必须为零值。
// - err：固定业务结局，不输出底层错误正文。
// 返回：固定来源限频与回执恢复；INFO不表示Handler已开始，采用不证明索引完整，未知不被解释为未写入。
func (s *runtimeProfileState) observeManualFire(result ManualFireResult, err error) {
	if err != nil {
		if err == ErrLayoutContext {
			return
		}
		index, reason, level := 0, "unknown", slog.LevelError
		if err == ErrManualFireRejected {
			index = int(result.Code) - 2
			switch result.Code {
			case ManualFireNotFound:
				reason, level = "not_found", slog.LevelWarn
			case ManualFireStateMismatch:
				reason, level = "admission", slog.LevelWarn
			case ManualFireSourceMismatch:
				reason = "source_mismatch"
			case ManualFireDefinitionMismatch:
				reason = "definition_mismatch"
			case ManualFireStorageMismatch:
				reason = "storage_mismatch"
			case ManualFireClockMismatch:
				reason = "clock_contract"
			}
		}
		if decision := s.manualFire[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob manual fire refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "manual_fire",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.manualFire {
		if decision := s.manualFire[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob manual fire receipt recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "manual_fire",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	code, _ := result.Code.WireName()
	jobLogger.Info(
		"RedisJob manual fire receipt confirmed",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "manual_fire",
		"outcome", code,
	)
}
