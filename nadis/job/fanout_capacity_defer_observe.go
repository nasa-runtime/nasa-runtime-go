package job

import (
	"context"
	"log/slog"
)

// observeFanoutCapacityDefer 业务作用：以有限原因记录容量延后和诊断恢复，正常耗尽不被解释为失联或异常执行。
// 参数说明：
// - result：严格整体解释的持久事实或封闭确定拒绝，不展开原目标、意图或时刻。
// - err：固定组件错误，不格式化原异常或任意动态对象。
// 返回：正常及耗尽INFO和有限限频拒绝事件；调用方在Unknown诊断前完成保护，Source及Active持续到日志真实退出。
func (s *fanoutHandlerCatalogState) observeFanoutCapacityDefer(result *FanoutCapacityDeferResult, err error) {
	if err == ErrLayoutContext {
		return
	}
	if err == nil {
		for index := range s.capacity.events {
			if decision := s.capacity.events[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout capacity deferral recovered",
					"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
					"operation", "fanout_capacity_defer", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence,
				)
			}
		}
		outcome := "deferred"
		if result != nil && result.description.Code == "CAPACITY_EXHAUSTED" {
			outcome = "exhausted"
		}
		jobLogger.Info("RedisJob fanout capacity deferral confirmed",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
			"operation", "fanout_capacity_defer", "outcome", outcome,
		)
		return
	}
	index, reason, level := 0, "unavailable", slog.LevelError
	switch err {
	case ErrSourceBusy:
		index, reason, level = 1, "capacity", slog.LevelWarn
	case ErrFanoutCapacityDeferClosed, ErrFanoutHandlerAuthority:
		index, reason, level = 2, "closed", slog.LevelWarn
	case ErrLayoutMismatch:
		index, reason = 3, "layout"
	case ErrRuntimeProfileMismatch:
		index, reason = 4, "runtime"
	case ErrLayoutUnconfirmed:
		index, reason, level = 5, "marker_absent", slog.LevelWarn
	case ErrFanoutCapacityDeferUnknown:
		index, reason = 6, "unknown"
	case ErrFanoutCapacityDeferRejected:
		if result != nil {
			switch result.description.Code {
			case "STALE":
				index, reason, level = 7, "state", slog.LevelWarn
			case "STALE_ASSIGNMENT":
				index, reason, level = 8, "assignment", slog.LevelWarn
			case "IDENTITY_MISMATCH":
				index, reason = 9, "identity"
			case "STORAGE_MISMATCH", "INCOMPLETE", "INDEX_MISMATCH":
				index, reason = 10, "storage"
			case "CLOCK_MISMATCH":
				index, reason = 11, "clock"
			case "LIMIT":
				index, reason, level = 12, "limit", slog.LevelWarn
			case "FENCING_REGRESSION":
				index, reason = 13, "fencing"
			case "RETENTION_LIMIT", "DEADLINE_EXPIRED":
				index, reason, level = 14, "deadline", slog.LevelWarn
			case "INTENT_MISMATCH":
				index, reason = 15, "intent"
			}
		}
	}
	if decision := s.capacity.events[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout capacity deferral refused",
			"source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id,
			"operation", "fanout_capacity_defer", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence,
		)
	}
}
