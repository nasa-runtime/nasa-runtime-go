package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutCancel 业务作用：在未知保护已生效后记录取消观察与持久门禁的有限结局，诊断恢复不清未决责任。
// 参数说明：
// - result：完整保护、当前根终态或确定拒绝回执。
// - err：固定组件或上下文错误，不展开底层异常正文。
// 返回：确认INFO、可控拒绝WARN、未知或损坏ERROR；锁外限频并保留恢复抑制数，不输出原因、目标、时刻、游标或意图。
func (s *runtimeProfileState) observeFanoutCancel(result *FanoutCancelResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutCancel {
			if decision := s.fanoutCancel[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout cancellation protection recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_protect", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		outcome, _ := result.description.Code.WireName()
		state, _ := result.description.State.WireName()
		jobLogger.Info("RedisJob fanout cancellation protection confirmed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_protect", "outcome", outcome, "state", state)
		return
	}
	index, phase, reason, level := 1, "control", "unavailable", slog.LevelError
	switch {
	case err == ErrFanoutCancelUnknown:
		index, phase, reason = 0, "root", "unknown"
	case err == ErrFanoutCancelVerification:
		index, phase, reason = 16, "read", "verification"
	case err == ErrSourceBusy:
		index, reason, level = 30, "capacity", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 31, "context", slog.LevelWarn
	case err == ErrFanoutCancelRejected && result != nil && result.description != nil:
		code := result.description.Code
		index, phase = int(code)+1, "root"
		reason, _ = code.WireName()
		if result.observation {
			index, phase = 17, "read"
		}
		switch code {
		case FanoutCancelNotFound, FanoutCancelStateMismatch, FanoutCancelIntentMismatch, FanoutCancelRetentionLimit:
			level = slog.LevelWarn
		}
	}
	if decision := s.fanoutCancel[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout cancellation protection refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_protect", "phase", phase, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutCancelCapacity 业务作用：取得原来源实际额度后恢复容量诊断，不把额度可用当作桶已保护。
// 参数说明: 无。
// 返回：仅在发生过容量失败时输出恢复INFO，不清持久未决或打开执行权。
func (s *runtimeProfileState) recoverFanoutCancelCapacity() {
	if decision := s.fanoutCancel[30].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout cancellation capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_protect", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
