package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutCreatingFinalization 业务作用：记录创建取消最终证据的有限结局，不把观察或诊断恢复当作取消、终态或未知清账。
// 参数说明：
// - proof：完整最终证据，拒绝时为空。
// - err：固定控制、读取、容量、布局或上下文错误，不展开原异常或业务材料。
// 返回：完整观察INFO、可控缺席与未确认WARN、协议或账本损坏ERROR；固定限频保留抑制及恢复，不记录身份、路由、摘要、时间或令牌。
func (s *runtimeProfileState) observeFanoutCreatingFinalization(proof *FanoutCreatingCancelFinalizationProof, err error) {
	if err == nil && proof != nil && proof.state != nil {
		for index := range s.fanoutCreatingFinalization {
			if decision := s.fanoutCreatingFinalization[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout creating cancellation final evidence observation recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_final_read", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		jobLogger.Info("RedisJob fanout creating cancellation final evidence observed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_final_read", "items", proof.state.publication.batch.description.Count)
		return
	}
	index, reason, level := 0, "read", slog.LevelError
	switch {
	case err == ErrFanoutCreatingFinalizationRecord || err == ErrFanoutCreatingPublicationRecord || err == ErrFanoutCancelBatchRecord:
		index, reason = 1, "record"
	case err == ErrFanoutCreatingFinalizationLedger || err == ErrFanoutCreatingPublicationLedger:
		index, reason = 2, "ledger"
	case err == ErrFanoutCreatingPublicationUnconfirmed:
		index, reason, level = 3, "unconfirmed", slog.LevelWarn
	case err == ErrFanoutCreatingPublicationCommitted:
		index, reason, level = 4, "committed", slog.LevelWarn
	case err == ErrFanoutCancelBatchMissing:
		index, reason, level = 5, "missing", slog.LevelWarn
	case err == ErrFanoutCancelBatchState:
		index, reason, level = 6, "state", slog.LevelWarn
	case err == ErrFanoutCancelBatchStale:
		index, reason, level = 7, "stale", slog.LevelWarn
	case err == ErrFanoutCancelBatchIdentity || err == ErrFanoutRootSource:
		index, reason = 8, "identity"
	case err == ErrFanoutCancelBatchIntent:
		index, reason, level = 9, "intent", slog.LevelWarn
	case err == ErrFanoutCancelBatchSource:
		index, reason = 10, "source"
	case err == ErrFanoutCancelBatchProtocol:
		index, reason = 11, "protocol"
	case err == ErrFanoutCancelBatchStorage || err == ErrFanoutRootRecord:
		index, reason = 12, "storage"
	case err == ErrFanoutCancelBatchClock:
		index, reason = 13, "clock"
	case err == ErrFanoutCancelBatchLimit:
		index, reason, level = 14, "limit", slog.LevelWarn
	case err == ErrFanoutCancelBatchRetention:
		index, reason, level = 15, "retention", slog.LevelWarn
	case err == ErrSourceBusy:
		index, reason, level = 16, "capacity", slog.LevelWarn
	case err == ErrLayoutUnconfirmed || err == ErrRuntimeProfileMismatch || err == ErrLayoutMismatch:
		index, reason = 17, "layout"
	case err == ErrFanoutCreatingFinalizationNotReady:
		index, reason, level = 19, "not_ready", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 18, "context", slog.LevelWarn
	}
	if decision := s.fanoutCreatingFinalization[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout creating cancellation final evidence observation refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_final_read", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutCreatingFinalizationCapacity 业务作用：取得真实来源额度后恢复固定容量诊断，不把额度恢复当作发布或终态确认。
// 参数说明: 无。
// 返回：存在先前容量拒绝时输出恢复INFO，不改变持久状态或未知责任。
func (s *runtimeProfileState) recoverFanoutCreatingFinalizationCapacity() {
	if decision := s.fanoutCreatingFinalization[16].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout creating cancellation final evidence capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_final_read", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
