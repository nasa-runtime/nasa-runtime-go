package job

import (
	"context"
	"log/slog"
)

// observe 业务作用：以固定有限原因记录Ready唤醒拒绝和恢复，原目标、消息、时刻及底层异常不能进入诊断。
// 参数说明：
// - result：严格完整解释的正常事实或确定拒绝，不展开其原控制材料。
// - err：固定组件结局，Unknown已在调用方诊断前完成独立及共同保护。
// 返回：正常业务结局INFO和有限故障/恢复事件；不改变发布事实、不清Pending，调用责任保留到真实输出退出。
func (s *fanoutReadyPromoterState) observe(result *FanoutReadyPromotionResult, err error) {
	if err == ErrLayoutContext {
		return
	}
	if err == nil {
		for index := range s.events {
			if event := s.events[index].Recovery(); event.Emit {
				jobLogger.Info("RedisJob fanout ready promotion recovered",
					"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
					"operation", "fanout_ready_promotion", "suppressed", event.Suppressed, "event_sequence", event.Sequence,
				)
			}
		}
		outcome := "promoted"
		if result != nil {
			switch result.description.Code {
			case "STALE":
				outcome = "stale"
			case "STALE_ASSIGNMENT":
				outcome = "assignment_changed"
			case "NOT_DUE":
				outcome = "not_due"
			case "DEFERRED":
				outcome = "capacity_reopened"
			case "CAPACITY_EXHAUSTED":
				outcome = "capacity_exhausted"
			case "WAKEUP_EXHAUSTED":
				outcome = "wakeup_exhausted"
			}
		}
		jobLogger.Info("RedisJob fanout ready promotion confirmed",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
			"operation", "fanout_ready_promotion", "outcome", outcome,
		)
		return
	}
	index, reason, level := 0, "unavailable", slog.LevelError
	switch err {
	case ErrSourceBusy:
		index, reason, level = 1, "capacity", slog.LevelWarn
	case ErrFanoutReadyPromotionClosed:
		index, reason, level = 2, "closed", slog.LevelWarn
	case ErrLayoutMismatch:
		index, reason = 3, "layout"
	case ErrRuntimeProfileMismatch:
		index, reason = 4, "runtime"
	case ErrLayoutUnconfirmed:
		index, reason, level = 5, "marker_absent", slog.LevelWarn
	case ErrFanoutReadyPromotionUnknown:
		index, reason = 6, "unknown"
	case ErrFanoutReadyPromotionRejected:
		if result != nil {
			switch result.description.Code {
			case "LIMIT":
				index, reason, level = 7, "limit", slog.LevelWarn
			case "IDENTITY_MISMATCH":
				index, reason = 8, "identity"
			case "STORAGE_MISMATCH", "INCOMPLETE", "INDEX_MISMATCH":
				index, reason = 9, "storage"
			case "CLOCK_MISMATCH":
				index, reason = 10, "clock"
			case "RETENTION_LIMIT", "DEADLINE_EXPIRED":
				index, reason, level = 11, "deadline", slog.LevelWarn
			case "INTENT_MISMATCH":
				index, reason = 12, "intent"
			case "FENCING_REGRESSION":
				index, reason = 13, "fencing"
			case "ROOT_CLOSED":
				index, reason, level = 14, "root_closed", slog.LevelWarn
			case "STALE_OBSERVATION":
				index, reason, level = 15, "observation_changed", slog.LevelWarn
			}
		}
	}
	if event := s.events[index].Failure(); event.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout ready promotion refused",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
			"operation", "fanout_ready_promotion", "reason", reason,
			"suppressed", event.Suppressed, "event_sequence", event.Sequence,
		)
	}
}
