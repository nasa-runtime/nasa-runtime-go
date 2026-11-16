package job

import (
	"context"
	"log/slog"
)

// observeVisiblePromotion 业务作用：记录有限提升结局和容量恢复，保留未知发布责任而不暴露任务坐标或存储正文。
// 参数说明：
// - result：完整已确认的提升回执，未知时为nil。
// - err：固定组件错误，不展开任意错误正文。
// 返回：锁外输出有限来源事件；调用方继续保留真实来源额度直到日志返回。
func (s *runtimeProfileState) observeVisiblePromotion(result *VisiblePromotionResult, err error) {
	if err == ErrLayoutContext || err == ErrVisiblePromotionInput {
		return
	}
	if err == ErrSourceBusy {
		if d := s.visibleBusy.Failure(); d.Emit {
			jobLogger.Warn("RedisJob visible promotion capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "visible_promote",
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
		return
	}
	if err != nil {
		index, reason, level := 0, "confirmation", slog.LevelWarn
		switch err {
		case ErrVisiblePromotionRead:
			index, reason = 1, "plan"
		case ErrVisiblePromotionRejected:
			index, reason, level = 2, "rejected", slog.LevelError
		case ErrVisiblePromotionUnknown:
			index, reason, level = 3, "unknown", slog.LevelError
		}
		if d := s.visiblePromotion[index].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob visible promotion unavailable",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "visible_promote",
				"reason", reason,
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
		return
	}
	for index := range s.visiblePromotion {
		if d := s.visiblePromotion[index].Recovery(); d.Emit {
			jobLogger.Info("RedisJob visible promotion recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "visible_promote",
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
	}
	if result != nil && (result.description.Promoted > 0 || result.description.Skipped > 0) {
		jobLogger.Info("RedisJob visible promotion completed",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "visible_promote",
			"promoted", result.description.Promoted,
			"skipped", result.description.Skipped,
		)
	}
}

// recoverVisibleCapacity 业务作用：仅在真实借到来源额度后报告容量恢复，尚未退出的旧操作不能提前宣告额度归还。
// 参数说明: 无。
// 返回：有历史拒绝时输出一次恢复事件；真实额度继续保留至本次操作及最终日志退出。
func (s *runtimeProfileState) recoverVisibleCapacity() {
	if d := s.visibleBusy.Recovery(); d.Emit {
		jobLogger.Info("RedisJob visible promotion capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "visible_promote",
			"suppressed", d.Suppressed,
			"event_sequence", d.Sequence,
		)
	}
}
