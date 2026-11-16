package job

import (
	"context"
	"log/slog"
)

// observeRunFinish 业务作用：以固定事件域记录普通完成提交的保护拒绝及未知写责任，不把完整回执当成本地Handler已经退出。
// 参数说明：
// - result：完整已知回执，未知时为nil。
// - err：固定结局，不展开运行、执行器、消息、token或错误正文。
// 返回：锁外有界限频事件，正常非运行态不产生故障，源额度仍由真实调用保留至日志退出。
func (s *runtimeProfileState) observeRunFinish(result *RunFinishResult, err error) {
	if err == ErrLayoutContext || err == ErrRunFinishRequest {
		return
	}
	if err == ErrSourceBusy {
		if decision := s.runFinishBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob run completion capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_finish",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		if result != nil && result.description != nil {
			code := result.description.Code
			if code == RunFinishStateMismatch {
				return
			}
			index = int(code)
			reason, _ = code.WireName()
			level = slog.LevelWarn
			switch code {
			case RunFinishIdentityMismatch, RunFinishFencingRegression, RunFinishStorageMismatch, RunFinishClockMismatch:
				level = slog.LevelError
			}
		} else if err != ErrRunFinishUnknown {
			index, reason, level = 10, "confirmation", slog.LevelWarn
		}
		if decision := s.runFinish[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob run completion refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_finish",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.runFinish {
		if decision := s.runFinish[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob run completion receipt recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "run_finish",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	name, _ := result.description.Code.WireName()
	jobLogger.Info(
		"RedisJob run completion recorded",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "run_finish",
		"outcome", name,
	)
}
