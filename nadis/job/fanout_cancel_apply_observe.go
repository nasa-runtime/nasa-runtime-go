package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutCancelApply 业务作用：在未知副作用已经触发共同保护后记录有界取消结局，不把信号或有限诊断恢复当作物理排干。
// 参数说明：
// - result：完整动作、历史采用或确定拒绝回执，失败时可以为空。
// - err：固定组件、配置、容量或上下文类别，不展开业务原因和底层异常。
// 返回：确认INFO、可控拒绝WARN、未知或损坏ERROR，有限限频与恢复不清未决，不披露根、目标、时间、游标或令牌。
func (s *runtimeProfileState) observeFanoutCancelApply(result *FanoutCancelApplyResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutCancelApply {
			if decision := s.fanoutCancelApply[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout cancellation action recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_apply", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		outcome, _ := result.description.Code.WireName()
		jobLogger.Info("RedisJob fanout cancellation action confirmed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_apply", "outcome", outcome)
		return
	}
	index, reason, level := 1, "unavailable", slog.LevelError
	switch {
	case err == ErrFanoutCancelApplyUnknown:
		index, reason = 0, "unknown"
	case err == ErrSourceBusy:
		index, reason, level = 30, "capacity", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 31, "context", slog.LevelWarn
	case err == ErrFanoutCancelApplyRejected && result != nil && result.description != nil:
		code := result.description.Code
		index = int(code) + 1
		reason, _ = code.WireName()
		switch code {
		case FanoutCancelApplyNotFound, FanoutCancelApplyNotCancelling, FanoutCancelApplyStale, FanoutCancelApplyIntentMismatch, FanoutCancelApplyLimit, FanoutCancelApplyRetentionLimit, FanoutCancelApplyIncomplete, FanoutCancelApplyAdoptionUnavailable:
			level = slog.LevelWarn
		}
	}
	if decision := s.fanoutCancelApply[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout cancellation action refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_apply", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutCancelApplyCapacity 业务作用：取得真实来源额度后恢复有限容量诊断，不撤销动作未决或开放业务准入。
// 参数说明: 无。
// 返回：仅发生过容量拒绝时输出恢复INFO，不产生持久副作用。
func (s *runtimeProfileState) recoverFanoutCancelApplyCapacity() {
	if decision := s.fanoutCancelApply[30].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout cancellation action capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_cancel_apply", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
