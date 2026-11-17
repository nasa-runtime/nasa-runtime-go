package job

import (
	"context"
	"log/slog"
)

// observeFanoutCleanupRead 业务作用：记录当前完整清理材料观察及有限拒绝，不把诊断恢复当作回收完成。
// 参数说明：
// - proof：完整当前观察，确定拒绝仅含封闭Code。
// - err：固定读取、容量、上下文或配置错误，不输出底层正文。
// 返回：完整观察及恢复INFO，可控等待WARN，损坏或读取失败ERROR；限频保留抑制数，Source仍由原调用持有。
func (s *runtimeProfileState) observeFanoutCleanupRead(proof *FanoutCancelCleanupProof, err error) {
	if err == nil && proof != nil && proof.request != nil {
		for index := range s.fanoutCleanupRead {
			if d := s.fanoutCleanupRead[index].Recovery(); d.Emit {
				jobLogger.Info("RedisJob cancellation cleanup observation recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_cleanup_read", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
			}
		}
		jobLogger.Info("RedisJob cancellation cleanup material observed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_cleanup_read", "retention_elapsed", proof.description.RetentionElapsed)
		return
	}
	index, reason, level := 0, "read", slog.LevelError
	switch {
	case err == ErrSourceBusy:
		index, reason, level = 20, "capacity", slog.LevelWarn
	case err == ErrLayoutContext:
		index, reason, level = 21, "context", slog.LevelWarn
	case err == ErrLayoutUnconfirmed || err == ErrRuntimeProfileMismatch:
		index, reason, level = 22, "configuration", slog.LevelWarn
	case proof != nil && proof.description != nil && err == ErrFanoutCancelCleanupRejected:
		code := proof.description.Code
		index = int(code)
		reason, _ = code.WireName()
		if code == FanoutCancelReconciliationNotFound || code == FanoutCancelReconciliationStateMismatch || code == FanoutCancelReconciliationLimit || code == FanoutCancelReconciliationRetentionLimit || code == FanoutCancelReconciliationIncomplete {
			level = slog.LevelWarn
		}
	}
	if d := s.fanoutCleanupRead[index].Failure(); d.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob cancellation cleanup observation refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_cleanup_read", "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}

// recoverFanoutCleanupReadCapacity 业务作用：取得真实来源额度后恢复固定容量诊断，不提前结清正在读取或记录日志的责任。
// 参数说明: 无。
// 返回：存在容量拒绝历史时输出恢复INFO，不改变持久材料、业务状态或旧未知。
func (s *runtimeProfileState) recoverFanoutCleanupReadCapacity() {
	if d := s.fanoutCleanupRead[20].Recovery(); d.Emit {
		jobLogger.Info("RedisJob cancellation cleanup observation capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_cleanup_read", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}
