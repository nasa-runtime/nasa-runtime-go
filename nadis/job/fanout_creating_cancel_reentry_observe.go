package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeCreatingCancelReentry 业务作用：在既有保护发布后记录固定域的显式重入结局，诊断恢复不清除原跨槽未知责任。
// 参数说明：
// - result：原严格解释的完整成功、根拒绝或桶拒绝材料。
// - err：固定组件或控制上下文错误，不读取原始正文。
// 返回：锁外有限日志；完整创建与采用INFO、可控拒绝WARN、损坏或未知ERROR，不带根身份、合同、摘要、载荷或时刻。
func (s *runtimeProfileState) observeCreatingCancelReentry(result *FanoutBeginResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutCreatingReentry {
			if decision := s.fanoutCreatingReentry[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob creating cancellation reentry receipt recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_cancel_reentry", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		name, _ := result.description.Code.WireName()
		jobLogger.Info("RedisJob creating cancellation reentry intent confirmed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_cancel_reentry", "phase", "bucket", "outcome", name)
		return
	}
	index, reason, level := 1, "unavailable", slog.LevelError
	phase := "control"
	switch {
	case err == ErrFanoutBeginUnknown:
		index, reason = 0, "unknown"
		phase = "bucket"
	case err == ErrFanoutBeginVerification:
		index, reason, phase = 12, "verification", "root"
	case err == ErrSourceBusy:
		index, reason, level = 30, "capacity", slog.LevelWarn
	case err == ErrLayoutUnconfirmed || err == ErrRuntimeProfileMismatch:
		index, reason, level = 14, "configuration", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 31, "context", slog.LevelWarn
	case err == ErrFanoutBeginRejected && result != nil && result.description != nil:
		v := result.description
		if v.Code == FanoutBeginRootRejected {
			phase = "root"
			index = 15 + int(v.RootRefusalCode)
			reason, _ = v.RootRefusalCode.WireName()
			switch v.RootRefusalCode {
			case FanoutRootPrepareStateMismatch, FanoutRootPrepareStaleOwner, FanoutRootPrepareJobDeleted, FanoutRootPrepareLeaseExpired, FanoutRootPrepareCancelled, FanoutRootPrepareRetentionLimit:
				level = slog.LevelWarn
			}
		} else {
			phase = "bucket"
			index = int(v.Code) - 1
			reason, _ = v.Code.WireName()
			if result.rootProof {
				phase, index = "root", 13
			}
			switch v.Code {
			case FanoutBeginConflict, FanoutBeginStateMismatch, FanoutBeginDeadlineExpired, FanoutBeginRetentionLimit:
				level = slog.LevelWarn
			}
		}
	}
	if decision := s.fanoutCreatingReentry[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob creating cancellation reentry refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_cancel_reentry", "phase", phase, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverCreatingCancelReentryCapacity 业务作用：取得原Source实际额度后恢复容量诊断，不表示原根或桶未知已经收敛。
// 参数说明: 无。
// 返回：曾发生容量拒绝时输出含抑制数的INFO，否则不输出，不授予桶创建或分片执行权。
func (s *runtimeProfileState) recoverCreatingCancelReentryCapacity() {
	if decision := s.fanoutCreatingReentry[30].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob creating cancellation reentry capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_cancel_reentry", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
