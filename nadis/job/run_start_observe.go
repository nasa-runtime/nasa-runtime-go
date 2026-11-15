package job

import (
	"context"
	"log/slog"
)

// observeParallelRunStart 业务作用：以固定事件域记录持久领取、保护拒绝及未知写责任，不把回执恢复当成本地Handler已经开放。
// 参数说明：
// - result：完整已知回执，未知时为nil。
// - err：固定结局，不展开运行、执行器、消息、token或错误正文。
// 返回：锁外有界限频事件，正常未命中和STALE不产生故障，源额度仍由真实调用保留至日志退出。
func (s *runtimeProfileState) observeParallelRunStart(result *RunStartResult, err error) {
	if err == ErrLayoutContext || err == ErrRunStartRequest {
		return
	}
	if err == ErrSourceBusy {
		if decision := s.parallelStartBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob parallel run claim capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "parallel_run_start",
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
			if code == RunStartNotFound || code == RunStartStale {
				return
			}
			index = int(code)
			reason, _ = code.WireName()
			level = slog.LevelWarn
			switch code {
			case RunStartSourceMismatch, RunStartIdentityMismatch, RunStartFencingRegression, RunStartStorageMismatch, RunStartClockMismatch:
				level = slog.LevelError
			case RunStartJobDeleted, RunStartCancelled, RunStartSkipped:
				level = slog.LevelInfo
			}
		} else if err != ErrRunStartUnknown {
			index, reason, level = 23, "confirmation", slog.LevelWarn
		}
		if decision := s.parallelStart[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob parallel run claim refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "parallel_run_start",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.parallelStart {
		if decision := s.parallelStart[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob parallel run claim receipt recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "parallel_run_start",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	name, _ := result.description.Code.WireName()
	jobLogger.Info(
		"RedisJob parallel run claim recorded",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "parallel_run_start",
		"outcome", name,
	)
}
