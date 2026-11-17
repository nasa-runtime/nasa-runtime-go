package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutCreatingCancel 业务作用：在未知副作用已触发共同保护后记录有界创建取消结局，独立缺席记账不能被诊断恢复升级为物理排干。
// 参数说明：
// - result：完整本批动作、严格采用或确定拒绝回执，异常时为空。
// - err：共同取消动作、配置、容量或上下文错误，不展开业务材料和底层异常。
// 返回：确认INFO、可控拒绝WARN、未知或损坏ERROR；有限限频保留抑制与恢复，不记录身份、路由、摘要、时刻或令牌，不清除未决。
func (s *runtimeProfileState) observeFanoutCreatingCancel(result *FanoutCreatingCancelResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutCreatingCancel {
			if decision := s.fanoutCreatingCancel[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout creating cancellation action recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_cancel_apply", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		outcome, _ := result.description.Code.WireName()
		jobLogger.Info("RedisJob fanout creating cancellation action confirmed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_cancel_apply", "outcome", outcome, "cancelled", result.description.Cancelled, "absent_registered", result.description.AbsentRegistered)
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
	if decision := s.fanoutCreatingCancel[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout creating cancellation action refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_cancel_apply", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutCreatingCancelCapacity 业务作用：取得真实来源额度后恢复固定容量诊断，不撤销未决或开放业务准入。
// 参数说明: 无。
// 返回：存在先前容量拒绝时输出恢复INFO，不改变持久状态或真实任务责任。
func (s *runtimeProfileState) recoverFanoutCreatingCancelCapacity() {
	if decision := s.fanoutCreatingCancel[30].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout creating cancellation capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_creating_cancel_apply", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
