package job

import (
	"context"
	"log/slog"
)

// observeRegistryGC 业务作用：记录真实回收、候选观察与保护拒绝，未知写入不能被解释为已经清理或没有副作用。
// 参数说明：
// - result：完整已知事实；未知和已知门禁拒绝时为零值。
// - err：固定业务结局，不展开成员身份、时刻、键或底层错误。
// 返回：固定gate限频事件及真实恢复；取消和正常零回收不升级ERROR。
func (s *runtimeProfileState) observeRegistryGC(result RegistryGCResult, err error) {
	if err == ErrLayoutContext || err == ErrRegistryGCInput || err == ErrRuntimeNodeStopped {
		return
	}
	if err == ErrSourceBusy {
		if decision := s.gcBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob registry GC capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "registry_gc",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		switch err {
		case ErrRegistryGCStorage:
			index, reason = 1, "storage"
		case ErrRegistryGCIdentity:
			index, reason = 2, "identity"
		case ErrRegistryGCClock:
			index, reason = 3, "clock"
		case ErrRegistryGCLimit:
			index, reason, level = 4, "capability_limit", slog.LevelWarn
		default:
			if err != ErrRegistryGCUnknown {
				index, reason, level = 5, "confirmation", slog.LevelWarn
			}
		}
		if decision := s.gcFailures[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob registry GC refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "registry_gc",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.gcFailures {
		if decision := s.gcFailures[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob registry GC recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "registry_gc",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		"RedisJob registry GC completed",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "registry_gc",
		"reclaimed_executors", result.ReclaimedExecutors,
		"expired_candidates", result.ExpiredCandidates,
	)
}
