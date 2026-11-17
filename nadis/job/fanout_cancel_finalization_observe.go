package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutCancelFinalization 业务作用：记录全量持久终态观察的固定结局，不把只读失败或诊断恢复变成最终完成与未知清账。
// 参数说明：
// - proof：完整全量观察，拒绝时为空。
// - err：固定读取、控制、布局、容量或上下文错误，不展开业务材料和原异常。
// 返回：完整观察INFO、正常未就绪及可控拒绝WARN、协议存储或索引计数损坏ERROR，限频保留抑制和恢复；不记录身份、原因、路由、时刻或令牌。
func (s *runtimeProfileState) observeFanoutCancelFinalization(proof *FanoutCancelFinalizationProof, err error) {
	if err == nil && proof != nil && proof.state != nil {
		for index := range s.fanoutCancelFinalizationRead {
			if decision := s.fanoutCancelFinalizationRead[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout cancellation terminal observation recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_terminal_read", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		jobLogger.Info("RedisJob fanout cancellation terminal records observed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_terminal_read", "items", proof.state.batch.description.Count)
		return
	}
	index, reason, level := 0, "read", slog.LevelError
	switch {
	case err == ErrFanoutCancelFinalizationRecord:
		index, reason = 1, "record"
	case err == ErrFanoutCancelFinalizationNotReady:
		index, reason, level = 2, "not_ready", slog.LevelWarn
	case err == ErrFanoutCancelFinalizationIncomplete:
		index, reason, level = 3, "incomplete", slog.LevelWarn
	case err == ErrFanoutCancelFinalizationCounters:
		index, reason = 4, "counters"
	case err == ErrFanoutCancelFinalizationIndexes:
		index, reason = 5, "indexes"
	case err == ErrFanoutCancelBatchMissing:
		index, reason, level = 6, "missing", slog.LevelWarn
	case err == ErrFanoutCancelBatchState:
		index, reason, level = 7, "state", slog.LevelWarn
	case err == ErrFanoutCancelBatchStale:
		index, reason, level = 8, "stale", slog.LevelWarn
	case err == ErrFanoutCancelBatchIdentity || err == ErrFanoutRootSource:
		index, reason = 9, "identity"
	case err == ErrFanoutCancelBatchIntent:
		index, reason, level = 10, "intent", slog.LevelWarn
	case err == ErrFanoutCancelBatchSource:
		index, reason = 11, "source"
	case err == ErrFanoutCancelBatchProtocol:
		index, reason = 12, "protocol"
	case err == ErrFanoutCancelBatchStorage || err == ErrFanoutRootRecord:
		index, reason = 13, "storage"
	case err == ErrFanoutCancelBatchClock:
		index, reason = 14, "clock"
	case err == ErrFanoutCancelBatchLimit:
		index, reason, level = 15, "limit", slog.LevelWarn
	case err == ErrFanoutCancelBatchRetention:
		index, reason, level = 16, "retention", slog.LevelWarn
	case err == ErrSourceBusy:
		index, reason, level = 17, "capacity", slog.LevelWarn
	case err == ErrLayoutUnconfirmed || err == ErrRuntimeProfileMismatch || err == ErrLayoutMismatch:
		index, reason = 18, "layout"
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 19, "context", slog.LevelWarn
	}
	if decision := s.fanoutCancelFinalizationRead[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout cancellation terminal observation refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_terminal_read", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutCancelFinalizationCapacity 业务作用：取得来源额度后恢复固定容量诊断，不把额度可用当作分片已完成。
// 参数说明: 无。
// 返回：发生过容量拒绝时输出恢复INFO，不发布终态或改变未决责任。
func (s *runtimeProfileState) recoverFanoutCancelFinalizationCapacity() {
	if decision := s.fanoutCancelFinalizationRead[17].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout cancellation terminal read capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_terminal_read", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
