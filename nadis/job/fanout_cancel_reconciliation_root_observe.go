package job

import (
	"context"
	"log/slog"
)

// observeFanoutReconciliationRoot 业务作用：记录普通根持久完成观察的有限结局，不把观察或诊断恢复当作桶对账或清理完成。
// 参数说明：
// - proof：完整当前只读证据，确定拒绝只有封闭Code。
// - err：固定读取、保护、容量、配置或上下文错误，不输出底层正文。
// 返回：完整观察及恢复INFO，可控等待与容量WARN，损坏或读取失败ERROR；固定限频保留抑制计数，Source仍由原调用持有。
func (s *runtimeProfileState) observeFanoutReconciliationRoot(proof *FanoutCancelReconciliationRootProof, err error) {
	if err == nil && proof != nil && proof.request != nil {
		for index := range s.fanoutReconcileRead {
			if d := s.fanoutReconcileRead[index].Recovery(); d.Emit {
				jobLogger.Info("RedisJob cancellation ordinary root observation recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_reconciliation_root_read", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
			}
		}
		jobLogger.Info("RedisJob cancellation ordinary root completion observed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_reconciliation_root_read")
		return
	}
	index, reason, level := 0, "read", slog.LevelError
	switch {
	case err == ErrSourceBusy:
		index, reason, level = 16, "capacity", slog.LevelWarn
	case err == ErrLayoutContext:
		index, reason, level = 17, "context", slog.LevelWarn
	case err == ErrLayoutUnconfirmed || err == ErrRuntimeProfileMismatch:
		index, reason, level = 18, "configuration", slog.LevelWarn
	case proof != nil && proof.description != nil && err == ErrFanoutCancelReconciliationRejected:
		index = int(proof.description.Code)
		reason, _ = proof.description.Code.WireName()
		if proof.description.Code == FanoutRootCancelNotWaiting || proof.description.Code == FanoutRootCancelNotCreating || proof.description.Code == FanoutRootCancelRetentionLimit || proof.description.Code == FanoutRootCancelLimit {
			level = slog.LevelWarn
		}
	}
	if d := s.fanoutReconcileRead[index].Failure(); d.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob cancellation ordinary root observation refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_reconciliation_root_read", "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}

// recoverFanoutReconciliationRootCapacity 业务作用：取得真实来源额度后恢复固定容量诊断，不提前释放正在读取或输出日志的责任。
// 参数说明: 无。
// 返回：存在容量拒绝历史时输出恢复INFO，不改变持久状态或旧未知。
func (s *runtimeProfileState) recoverFanoutReconciliationRootCapacity() {
	if d := s.fanoutReconcileRead[16].Recovery(); d.Emit {
		jobLogger.Info("RedisJob cancellation ordinary root observation capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_reconciliation_root_read", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}
