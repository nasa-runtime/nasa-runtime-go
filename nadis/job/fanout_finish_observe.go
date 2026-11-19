package job

import (
	"context"
	"log/slog"
)

// observeFanoutFinish 业务作用：以有限原因记录完成结果和诊断恢复，不能因日志恢复重开未知准入或清除旧责任。
// 参数说明：
// - result：严格解释的完整持久事实或封闭单字段拒绝，不展开身份和租约时刻。
// - err：固定组件错误，不调用原异常或动态响应的格式化方法。
// 返回：成功INFO和有限限频失败事件；调用方须在Unknown日志之前完成保护，并保持Source及Active直到真实退出。
func (s *fanoutHandlerCatalogState) observeFanoutFinish(result *FanoutFinishResult, err error) {
	if err == ErrLayoutContext {
		return
	}
	if err == nil {
		for i := range s.finish.events {
			if decision := s.finish.events[i].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout completion recovered",
					"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
					"operation", "fanout_finish", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence,
				)
			}
		}
		jobLogger.Info("RedisJob fanout shard result confirmed",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "operation", "fanout_finish",
		)
		return
	}
	index, reason, level := 0, "unavailable", slog.LevelError
	switch err {
	case ErrSourceBusy:
		index, reason, level = 1, "capacity", slog.LevelWarn
	case ErrFanoutFinishClosed:
		index, reason, level = 2, "closed", slog.LevelWarn
	case ErrLayoutMismatch:
		index, reason = 3, "layout"
	case ErrRuntimeProfileMismatch:
		index, reason = 4, "runtime"
	case ErrLayoutUnconfirmed:
		index, reason, level = 5, "marker_absent", slog.LevelWarn
	case ErrFanoutFinishUnknown:
		index, reason = 6, "unknown"
	case ErrFanoutFinishRejected:
		if result != nil {
			switch result.description.Code {
			case "STATE_MISMATCH":
				index, reason, level = 7, "state", slog.LevelWarn
			case "STALE_OWNER":
				index, reason, level = 8, "owner", slog.LevelWarn
			case "LEASE_EXPIRED":
				index, reason, level = 9, "expired", slog.LevelWarn
			case "IDENTITY_MISMATCH":
				index, reason = 10, "identity"
			case "STORAGE_MISMATCH", "COUNT_MISMATCH", "INCOMPLETE", "INDEX_MISMATCH":
				index, reason = 11, "storage"
			case "CLOCK_MISMATCH":
				index, reason = 12, "clock"
			case "LIMIT":
				index, reason, level = 13, "limit", slog.LevelWarn
			case "FENCING_REGRESSION":
				index, reason = 14, "fencing"
			case "RETENTION_LIMIT", "DEADLINE_EXPIRED":
				index, reason, level = 15, "deadline", slog.LevelWarn
			case "STALE_ASSIGNMENT":
				index, reason, level = 16, "assignment", slog.LevelWarn
			case "INTENT_MISMATCH":
				index, reason = 17, "intent"
			}
		}
	}
	if decision := s.finish.events[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout completion refused",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
			"operation", "fanout_finish", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence,
		)
	}
}
