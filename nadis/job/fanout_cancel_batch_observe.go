package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutCancelBatch 业务作用：记录只读取消材料的有限结局，不把观察失败变成持久副作用未知或取消完成。
// 参数说明：
// - batch：完整不可变观察，失败时为空。
// - err：固定来源、控制或上下文错误，不展开底层异常正文。
// 返回：完整观察INFO、可控拒绝WARN、存储协议或读取异常ERROR，有限恢复不清任务未决，不输出身份、原因、路由或租约材料。
func (s *runtimeProfileState) observeFanoutCancelBatch(batch *FanoutCancelBatch, err error) {
	if err == nil && batch != nil && batch.state != nil {
		for index := range s.fanoutCancelBatchRead {
			if decision := s.fanoutCancelBatchRead[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout cancellation batch observation recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_batch_read", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		jobLogger.Info("RedisJob fanout cancellation batch observed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_batch_read", "items", batch.state.description.Count)
		return
	}
	index, reason, level := 0, "read", slog.LevelError
	switch {
	case err == ErrFanoutCancelBatchRecord:
		index, reason = 1, "record"
	case err == ErrFanoutCancelBatchMissing:
		index, reason, level = 2, "missing", slog.LevelWarn
	case err == ErrFanoutCancelBatchState:
		index, reason, level = 3, "state", slog.LevelWarn
	case err == ErrFanoutCancelBatchStale:
		index, reason, level = 4, "stale", slog.LevelWarn
	case err == ErrFanoutCancelBatchIdentity || err == ErrFanoutRootSource:
		index, reason = 5, "identity"
	case err == ErrFanoutCancelBatchIntent:
		index, reason, level = 6, "intent", slog.LevelWarn
	case err == ErrFanoutCancelBatchSource:
		index, reason = 7, "source"
	case err == ErrFanoutCancelBatchProtocol:
		index, reason = 8, "protocol"
	case err == ErrFanoutCancelBatchStorage || err == ErrFanoutRootRecord:
		index, reason = 9, "storage"
	case err == ErrFanoutCancelBatchClock:
		index, reason = 10, "clock"
	case err == ErrFanoutCancelBatchLimit:
		index, reason, level = 11, "limit", slog.LevelWarn
	case err == ErrFanoutCancelBatchRetention:
		index, reason, level = 12, "retention", slog.LevelWarn
	case err == ErrSourceBusy:
		index, reason, level = 13, "capacity", slog.LevelWarn
	case err == ErrRuntimeProfileMismatch || err == ErrLayoutMismatch || err == ErrLayoutUnconfirmed:
		index, reason = 14, "layout"
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 15, "context", slog.LevelWarn
	}
	if decision := s.fanoutCancelBatchRead[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout cancellation batch observation refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_batch_read", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutCancelBatchCapacity 业务作用：实际取得来源额度后恢复有限容量诊断，不改变取消或执行状态。
// 参数说明: 无。
// 返回：发生过容量拒绝时输出恢复INFO，否则不输出，不建立任何持久权威。
func (s *runtimeProfileState) recoverFanoutCancelBatchCapacity() {
	if decision := s.fanoutCancelBatchRead[13].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout cancellation batch read capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_batch_read", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
