package job

import (
	"context"
	"log/slog"
)

// observeFanoutAcceptTarget 业务作用：以有限原因记录目标登记门禁和完整观察后的恢复，不把恢复解释为业务准入开放。
// 参数说明：
// - err：固定组件结局，不展开客户端错误、原目标、合同或候选正文。
// 返回：锁外限频日志；成功仅恢复已有诊断，不接收任务、改变Node或清除旧Unknown。
func (s *runtimeProfileState) observeFanoutAcceptTarget(err error) {
	if err == ErrLayoutContext {
		return
	}
	if err == nil {
		for i := range s.fanoutAcceptTarget {
			if decision := s.fanoutAcceptTarget[i].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout accept target verification recovered",
					"source_id", s.layout.source.id,
					"layout_id", s.layout.id,
					"operation", "fanout_accept_target_verify",
					"suppressed", decision.Suppressed,
					"event_sequence", decision.Sequence,
				)
			}
		}
		return
	}
	index, reason, level := 0, "unavailable", slog.LevelError
	switch err {
	case ErrFanoutAcceptTargetRequest:
		index, reason = 1, "declaration"
	case ErrFanoutAcceptTargetInactive:
		index, reason, level = 2, "not_active", slog.LevelWarn
	case ErrFanoutAcceptTargetStale:
		index, reason, level = 3, "stale_target", slog.LevelWarn
	case ErrFanoutAcceptTargetHeartbeat:
		index, reason = 4, "heartbeat_regression"
	case ErrFanoutSnapshotContract:
		index, reason = 5, "contract_mismatch"
	case ErrFanoutSnapshotStorage:
		index, reason = 6, "storage_mismatch"
	case ErrFanoutSnapshotClock:
		index, reason = 7, "clock_mismatch"
	case ErrFanoutSnapshotLimit:
		index, reason, level = 8, "candidate_limit", slog.LevelWarn
	case ErrFanoutSnapshotAmbiguous:
		index, reason = 9, "ambiguous_node"
	case ErrFanoutAcceptTargetRetention:
		index, reason, level = 10, "retention_limit", slog.LevelWarn
	case ErrLayoutMismatch:
		index, reason = 11, "layout_mismatch"
	case ErrRuntimeProfileMismatch:
		index, reason = 12, "runtime_mismatch"
	case ErrLayoutUnconfirmed:
		index, reason, level = 13, "marker_absent", slog.LevelWarn
	case ErrSourceBusy:
		index, reason, level = 14, "capacity", slog.LevelWarn
	}
	if decision := s.fanoutAcceptTarget[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout accept target verification refused",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fanout_accept_target_verify",
			"reason", reason,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
