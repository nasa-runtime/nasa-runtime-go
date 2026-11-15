package job

import (
	"context"
	"log/slog"
)

// observeFanoutSnapshot 业务作用：记录完整选择、保护拒绝及真实恢复，不把空集合或取消当作运行故障。
// 参数说明：
// - err：固定业务结局，不展开成员、Worker、时刻、摘要或底层错误材料。
// 返回：固定来源gate的限频事件；完整快照INFO只说明历史观察形成，不证明执行资格。
func (s *runtimeProfileState) observeFanoutSnapshot(err error) {
	if err == ErrLayoutContext || err == ErrFanoutSnapshotInput {
		return
	}
	if err == ErrSourceBusy {
		if decision := s.snapshotBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob fanout snapshot capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "fanout_snapshot",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		switch err {
		case ErrFanoutSnapshotContract:
			index, reason = 1, "contract"
		case ErrFanoutSnapshotStorage:
			index, reason = 2, "storage"
		case ErrFanoutSnapshotClock:
			index, reason = 3, "clock"
		case ErrFanoutSnapshotLimit:
			index, reason, level = 4, "candidate_limit", slog.LevelWarn
		case ErrFanoutSnapshotAmbiguous:
			index, reason, level = 5, "node_authority", slog.LevelWarn
		default:
			if err != ErrFanoutSnapshotUnknown {
				index, reason, level = 6, "confirmation", slog.LevelWarn
			}
		}
		if decision := s.snapshotFailures[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob fanout snapshot refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "fanout_snapshot",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.snapshotFailures {
		if decision := s.snapshotFailures[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob fanout snapshot recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "fanout_snapshot",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		"RedisJob fanout snapshot selected",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "fanout_snapshot",
	)
}
