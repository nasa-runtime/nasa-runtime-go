package job

import (
	"context"
	"log/slog"
)

// observeAbsentCreationReconciliation 业务作用：记录独立缺席对账的阶段、持久完成及未知责任，诊断恢复不清除旧未决。
// 参数说明：
// - result：完整确认或仅确定拒绝，未知时为空。
// - err：固定组件错误，不格式化底层异常或业务材料。
// - phase：固定marker、peek、root或apply阶段，不从远端文本派生。
// - applied：是否实际发送过APPLY，限定未知副作用责任。
// 返回：真实完成和恢复INFO，可控拒绝WARN，损坏、读取失败及未知ERROR；固定限频保留抑制，Source和保护顺序由原调用维持。
func (s *runtimeProfileState) observeAbsentCreationReconciliation(result *FanoutCancelReconciliationResult, err error, phase string, applied bool) {
	if err == nil && result != nil && result.confirmed != nil {
		for index := range s.fanoutAbsentReconcile {
			if d := s.fanoutAbsentReconcile[index].Recovery(); d.Emit {
				jobLogger.Info("RedisJob absent creation reconciliation access recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_absent_creation_reconcile", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
			}
		}
		jobLogger.Info("RedisJob absent creation cancellation reconciled", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_absent_creation_reconcile", "adopted", result.description.Code == FanoutCancelReconciliationAdopted)
		return
	}
	index, reason, level := 39, "verification", slog.LevelError
	switch {
	case err == ErrSourceBusy:
		index, reason, level = 36, "capacity", slog.LevelWarn
	case err == ErrLayoutContext:
		index, reason, level = 37, "context", slog.LevelWarn
	case err == ErrLayoutUnconfirmed || err == ErrRuntimeProfileMismatch:
		index, reason, level = 38, "configuration", slog.LevelWarn
	case err == ErrFanoutCancelReconciliationUnknown:
		index, reason = 0, "unknown"
	case result != nil && result.description != nil && err == ErrFanoutCancelReconciliationRejected:
		code := result.description.Code
		if code == FanoutCancelReconciliationRootRejected {
			root := result.description.RootRefusalCode
			index = 20 + int(root)
			reason, _ = root.WireName()
			if root == FanoutRootCancelNotWaiting || root == FanoutRootCancelNotCreating || root == FanoutRootCancelRetentionLimit || root == FanoutRootCancelLimit {
				level = slog.LevelWarn
			}
		} else {
			index = int(code)
			if applied {
				index += 40
			}
			reason, _ = code.WireName()
			if code == FanoutCancelReconciliationNotFound || code == FanoutCancelReconciliationStateMismatch || code == FanoutCancelReconciliationLimit || code == FanoutCancelReconciliationRetentionLimit || code == FanoutCancelReconciliationIncomplete {
				level = slog.LevelWarn
			}
		}
	}
	if d := s.fanoutAbsentReconcile[index].Failure(); d.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob absent creation reconciliation refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_absent_creation_reconcile", "phase", phase, "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}

// recoverAbsentCreationReconciliationCapacity 业务作用：取得真实Source额度后报告容量恢复，不提前结清正在读取、写入或输出日志的责任。
// 参数说明: 无。
// 返回：有容量拒绝历史时输出恢复INFO，不改变持久对账或旧Unknown。
func (s *runtimeProfileState) recoverAbsentCreationReconciliationCapacity() {
	if d := s.fanoutAbsentReconcile[36].Recovery(); d.Emit {
		jobLogger.Info("RedisJob absent creation reconciliation capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_absent_creation_reconcile", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}
