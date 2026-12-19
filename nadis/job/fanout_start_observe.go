package job

import (
	"context"
	"log/slog"
)

// observeFanoutStart 业务作用：以有限原因记录完整领取和故障恢复，诊断不重开本地准入或清除持久未决。
// 参数说明：
// - result：严格解释后的完整事实或有限只读拒绝，不读取原请求与参数。
// - err：固定组件结局，不展开原客户端错误。
// 返回：锁外限频日志；调用方持有Source与在途责任直到真实退出，Unknown保护须在本函数之前完成。
func (s *fanoutHandlerCatalogState) observeFanoutStart(result *FanoutStartResult, err error) {
	if err == ErrLayoutContext {
		return
	}
	if err == nil {
		for i := range s.start.events {
			if decision := s.start.events[i].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout start operation recovered",
					"source_id", s.profile.layout.source.id,
					"layout_id", s.profile.layout.id,
					"operation", "fanout_start",
					"suppressed", decision.Suppressed,
					"event_sequence", decision.Sequence,
				)
			}
		}
		if result != nil {
			jobLogger.Info("RedisJob fanout shard started",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "fanout_start",
				"outcome", result.description.Code,
			)
		}
		return
	}
	index, reason, level := 0, "unavailable", slog.LevelError
	switch err {
	case ErrSourceBusy:
		index, reason, level = 1, "capacity", slog.LevelWarn
	case ErrFanoutStartClosed:
		index, reason, level = 2, "closed", slog.LevelWarn
	case ErrFanoutStartExpired, ErrFanoutHandlerAuthority:
		index, reason, level = 3, "window", slog.LevelWarn
	case ErrLayoutMismatch:
		index, reason = 4, "layout_mismatch"
	case ErrRuntimeProfileMismatch:
		index, reason = 5, "runtime_mismatch"
	case ErrLayoutUnconfirmed:
		index, reason, level = 6, "marker_absent", slog.LevelWarn
	case ErrFanoutAcceptMaterial:
		index, reason = 7, "material"
	case ErrFanoutAcceptRootRejected:
		index, reason = 8, "root_refused"
	case ErrFanoutAcceptTargetInactive:
		index, reason, level = 9, "target_inactive", slog.LevelWarn
	case ErrFanoutAcceptTargetStale:
		index, reason, level = 10, "target_stale", slog.LevelWarn
	case ErrFanoutAcceptTargetHeartbeat:
		index, reason = 11, "heartbeat_regression"
	case ErrFanoutSnapshotContract:
		index, reason = 12, "target_contract"
	case ErrFanoutSnapshotStorage:
		index, reason = 13, "target_storage"
	case ErrFanoutSnapshotClock:
		index, reason = 14, "target_clock"
	case ErrFanoutSnapshotLimit:
		index, reason, level = 15, "candidate_limit", slog.LevelWarn
	case ErrFanoutSnapshotAmbiguous:
		index, reason = 16, "ambiguous_node"
	case ErrFanoutAcceptTargetRetention:
		index, reason, level = 17, "target_retention", slog.LevelWarn
	case ErrFanoutStartUnknown:
		index, reason = 18, "unknown"
	case ErrFanoutStartRejected:
		if result != nil {
			switch result.description.Code {
			case "STATE_MISMATCH":
				index, reason, level = 20, "bucket_state", slog.LevelWarn
			case "IDENTITY_MISMATCH":
				index, reason = 21, "bucket_identity"
			case "STORAGE_MISMATCH":
				index, reason = 22, "bucket_storage"
			case "CLOCK_MISMATCH":
				index, reason = 23, "bucket_clock"
			case "DEADLINE_EXPIRED":
				index, reason, level = 24, "bucket_deadline", slog.LevelWarn
			case "INTENT_MISMATCH":
				index, reason = 25, "bucket_intent"
			case "INCOMPLETE":
				index, reason = 26, "bucket_incomplete"
			case "CONTRACT_MISMATCH":
				index, reason = 27, "bucket_contract"
			case "LIMIT":
				index, reason, level = 28, "bucket_limit", slog.LevelWarn
			case "RETENTION_LIMIT":
				index, reason, level = 29, "bucket_retention", slog.LevelWarn
			case "NOT_DUE":
				index, reason, level = 30, "not_due", slog.LevelWarn
			case "LEASE_EXPIRED":
				index, reason, level = 31, "lease_expired", slog.LevelWarn
			case "FENCING_REGRESSION":
				index, reason = 32, "fencing_regression"
			case "STALE_READY":
				index, reason, level = 33, "stale_ready", slog.LevelWarn
			}
		}
	}
	if decision := s.start.events[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout start refused",
			"source_id", s.profile.layout.source.id,
			"layout_id", s.profile.layout.id,
			"operation", "fanout_start",
			"reason", reason,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
