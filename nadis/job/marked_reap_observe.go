package job

import (
	"context"
	"log/slog"
)

// observeMarkedReap 业务作用：记录有限分片收敛结局及可用性恢复，不把待跨槽请求报告为桶已停止。
// 参数说明：
// - result：完整已知回执，Unknown为nil。
// - err：固定组件错误，不格式化任意存储或网络正文。
// 返回：锁外有限事件；真实来源责任保留到日志退出，不记录任务、Run、Fanout或原始key。
func (s *runtimeProfileState) observeMarkedReap(result *MarkedReapResult, err error) {
	if err == ErrLayoutContext || err == ErrMarkedReapInput {
		return
	}
	if err == ErrSourceBusy {
		if d := s.markedReapBusy.Failure(); d.Emit {
			jobLogger.Warn("RedisJob marked reap capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "marked_reap",
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
		return
	}
	if err != nil {
		index, reason, level := 3, "confirmation", slog.LevelWarn
		switch err {
		case ErrMarkedReapRead:
			index, reason = 0, "selection"
		case ErrMarkedReapRejected:
			index, reason, level = 1, "rejected", slog.LevelError
		case ErrMarkedReapUnknown:
			index, reason, level = 2, "unknown", slog.LevelError
		}
		if d := s.markedReap[index].Failure(); d.Emit {
			jobLogger.Log(context.Background(), level, "RedisJob marked reap unavailable",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "marked_reap",
				"reason", reason,
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
		return
	}
	for index := range s.markedReap {
		if d := s.markedReap[index].Recovery(); d.Emit {
			jobLogger.Info("RedisJob marked reap availability recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "marked_reap",
				"suppressed", d.Suppressed,
				"event_sequence", d.Sequence,
			)
		}
	}
	if result != nil && result.description.Selected && (result.description.Reaped > 0 || !result.description.Active || len(result.description.FanoutPending) > 0) {
		jobLogger.Info("RedisJob marked reap progress confirmed",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "marked_reap",
			"reaped", result.description.Reaped,
			"active", result.description.Active,
			"cross_slot_pending", len(result.description.FanoutPending),
		)
	}
}

// recoverMarkedReapCapacity 业务作用：仅在真实取得来源额度后记录收敛容量恢复，不提前解除旧调用责任。
// 参数说明: 无。
// 返回：有历史拒绝时输出一次恢复；额度继续由本次真实I/O及最终日志持有。
func (s *runtimeProfileState) recoverMarkedReapCapacity() {
	if d := s.markedReapBusy.Recovery(); d.Emit {
		jobLogger.Info("RedisJob marked reap capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "marked_reap",
			"suppressed", d.Suppressed,
			"event_sequence", d.Sequence,
		)
	}
}
