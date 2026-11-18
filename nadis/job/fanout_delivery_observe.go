package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutDelivery 业务作用：在未决保护发布之后锁外记录有限投递结局，日志恢复不清除旧任务责任。
// 参数说明：
// - result：严格解释的本批完整确认或固定拒绝。
// - err：固定组件或上下文错误，不读取任意底层错误正文。
// 返回：成功INFO，可控等待和失权WARN，未知或损坏ERROR；有限来源抑制并保留恢复，不输出根、目标、参数或消息ID。
func (s *runtimeProfileState) observeFanoutDelivery(result *FanoutDeliveryResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for i := range s.fanoutDelivery {
			if d := s.fanoutDelivery[i].Recovery(); d.Emit {
				jobLogger.Info("RedisJob fanout delivery receipt recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_delivery", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
			}
		}
		jobLogger.Info("RedisJob fanout delivery batch confirmed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_delivery", "outcome", string(result.description.Code), "count", len(result.description.MessageIDs), "completed", result.description.Completed)
		return
	}
	index, reason, phase, level := 1, "verification", "control", slog.LevelError
	switch {
	case err == ErrFanoutDeliveryUnknown:
		index, reason, phase = 0, "unknown", "bucket"
	case err == ErrFanoutDeliveryRequest:
		index, reason = 2, "declaration"
	case err == ErrSourceBusy:
		index, reason, level = 30, "capacity", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 31, "context", slog.LevelWarn
	case err == ErrFanoutDeliveryRejected && result != nil && result.description != nil:
		v := result.description
		phase, reason = "bucket", string(v.Code)
		for i, code := range fanoutDeliveryCodes {
			if code == v.Code {
				index = i
			}
		}
		if v.Code == FanoutDeliveryRootRejected {
			phase = "root"
			index = 16 + int(v.RootRefusalCode) - int(FanoutRootWaitingStateMismatch)
			reason, _ = v.RootRefusalCode.WireName()
			if index < 16 || index > 28 {
				index, reason = 1, "verification"
			}
		}
		switch v.Code {
		case FanoutDeliveryRootRejected:
			switch v.RootRefusalCode {
			case FanoutRootWaitingStateMismatch, FanoutRootWaitingStaleOwner, FanoutRootWaitingJobDeleted, FanoutRootWaitingCancelled, FanoutRootWaitingDeadlineExpired, FanoutRootWaitingRetentionLimit:
				level = slog.LevelWarn
			}
		case FanoutDeliveryStateMismatch, FanoutDeliveryConflict, FanoutDeliveryDeadlineExpired, FanoutDeliveryPlanMismatch, FanoutDeliveryIncomplete, FanoutDeliveryRetentionLimit:
			level = slog.LevelWarn
		}
	}
	if d := s.fanoutDelivery[index].Failure(); d.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout delivery refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_delivery", "phase", phase, "reason", reason, "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}

// recoverFanoutDeliveryCapacity 业务作用：实际取得Source后恢复容量诊断，不把资源空闲解释为原投递已完成。
// 参数说明: 无。
// 返回：此前发生过容量失败时输出含抑制数的INFO，否则不输出；不改变业务权威。
func (s *runtimeProfileState) recoverFanoutDeliveryCapacity() {
	if d := s.fanoutDelivery[30].Recovery(); d.Emit {
		jobLogger.Info("RedisJob fanout delivery capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_delivery", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
}
