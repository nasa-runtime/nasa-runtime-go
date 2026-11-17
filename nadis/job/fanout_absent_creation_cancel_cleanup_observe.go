package job

import (
	"context"
	"log/slog"
)

// observeAbsentCreationCleanup 业务作用：记录独立缺席桶的实际回收、保护拒绝与未知责任，诊断恢复不清除旧未知。
// 参数说明：
// - result：完整回收或封闭的未到期、材料拒绝。
// - err：固定读取、发布、容量、上下文或配置结局，不输出底层正文。
// 返回：完整回收及恢复INFO，未到期和容量等可控拒绝WARN，损坏或未知ERROR；固定限频保留抑制数，Source仍由原调用持有。
func (s *runtimeProfileState) observeAbsentCreationCleanup(result *FanoutCancelCleanupResult, err error) {
	if err == nil && result != nil && result.confirmed != nil {
		for index := range s.fanoutAbsentCleanup {
			if d := s.fanoutAbsentCleanup[index].Recovery(); d.Emit {
				jobLogger.Info("RedisJob absent cancellation cleanup access recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_absent_cancel_cleanup", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
			}
		}
		jobLogger.Info("RedisJob absent cancellation payload cleaned", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_absent_cancel_cleanup", "adopted", result.description.Code == FanoutCancelCleanupAdopted)
		return
	}
	index, reason, level := 0, "read", slog.LevelError
	switch {
	case err == ErrFanoutCancelCleanupUnknown:
		index, reason = 18, "unknown"
	case err == ErrSourceBusy:
		index, reason, level = 20, "capacity", slog.LevelWarn
	case err == ErrLayoutContext:
		index, reason, level = 21, "context", slog.LevelWarn
	case err == ErrLayoutUnconfirmed || err == ErrRuntimeProfileMismatch:
		index, reason, level = 22, "configuration", slog.LevelWarn
	case err == ErrFanoutCancelCleanupRejected && result != nil && result.description != nil:
		if result.description.Code == FanoutCancelCleanupNotDue {
			index, reason, level = 19, "not_due", slog.LevelWarn
		} else {
			code := result.description.RefusalCode
			index = int(code)
			reason, _ = code.WireName()
			if code == FanoutCancelReconciliationNotFound || code == FanoutCancelReconciliationStateMismatch || code == FanoutCancelReconciliationLimit || code == FanoutCancelReconciliationRetentionLimit || code == FanoutCancelReconciliationIncomplete {
				level = slog.LevelWarn
			}
		}
	}
	if d := s.fanoutAbsentCleanup[index].Failure(); d.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob absent cancellation cleanup refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_absent_cancel_cleanup", "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}

// recoverAbsentCreationCleanupCapacity 业务作用：取得真实来源额度后恢复固定容量诊断，不提前结清正在回收或输出日志的责任。
// 参数说明: 无。
// 返回：存在容量拒绝历史时输出恢复INFO，不改变持久控制或旧未知。
func (s *runtimeProfileState) recoverAbsentCreationCleanupCapacity() {
	if d := s.fanoutAbsentCleanup[20].Recovery(); d.Emit {
		jobLogger.Info("RedisJob absent cancellation cleanup capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_absent_cancel_cleanup", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}
