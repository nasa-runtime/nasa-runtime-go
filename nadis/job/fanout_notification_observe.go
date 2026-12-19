package job

import (
	"context"
	"log/slog"
)

// logNotification 业务作用：只交付固定处理域和有限结局，通知及业务身份不进入自动日志。
// 参数说明：
// - level：内部固定事件级别。
// - message：不包含动态业务材料的固定事件文本。
// - reason：对应有限域的固定原因。
// - suppressed：该有限域的抑制数量。
// - sequence：有限域事件序号。
// 返回：无；调用方已发布保护并保持控制到真实日志退出，不在状态锁内输出。
func (s *fanoutNotificationConsumerState) logNotification(level slog.Level, message, reason string, suppressed, sequence uint64) {
	jobLogger.Log(context.Background(), level, message,
		"source_id", s.catalog.profile.layout.source.id,
		"layout_id", s.catalog.profile.layout.id,
		"operation", "fanout_notification",
		"reason", reason,
		"suppressed", suppressed,
		"event_sequence", sequence,
	)
}

// observeNotification 业务作用：将正常等待和背压与有限失败域分别报告，不格式化原始异常或公开未决坐标。
// 参数说明：
// - result：已确认的部分或完整处理事实，nil不推断接收或执行成功。
// - err：固定组件结局，不调用任意Error或String。
// 返回：正常INFO或有限限频拒绝；任何未收口保护必须在本函数之前完成。
func (s *fanoutNotificationConsumerState) observeNotification(result *FanoutNotificationResult, err error) {
	if err == ErrLayoutContext {
		return
	}
	if err == nil {
		for index := range s.events {
			if decision := s.events[index].Recovery(); decision.Emit {
				s.logNotification(slog.LevelInfo, "RedisJob fanout notification operation recovered", "recovered", decision.Suppressed, decision.Sequence)
			}
		}
		outcome := "skipped"
		if result != nil {
			outcome = result.description.Code
		}
		s.logNotification(slog.LevelInfo, "RedisJob fanout notification handled", outcome, 0, 0)
		return
	}
	index, reason, level := 0, "unavailable", slog.LevelError
	switch err {
	case ErrFanoutNotificationAdmission, ErrFanoutHandlerAdmission, ErrFanoutAcceptClosed, ErrFanoutCapacityDeferClosed, ErrFanoutSubscriptionUnavailable:
		index, reason, level = 1, "admission", slog.LevelWarn
	case ErrFanoutNotificationCapacity, ErrSourceBusy:
		index, reason, level = 2, "capacity", slog.LevelWarn
	case ErrFanoutNotificationDuplicate, ErrFanoutHandlerDuplicate:
		index, reason, level = 3, "duplicate", slog.LevelWarn
	case ErrFanoutHandlerAuthority, ErrFanoutAcceptExpired, ErrFanoutStartExpired:
		index, reason, level = 4, "authority", slog.LevelWarn
	case ErrFanoutAcceptUnknown, ErrFanoutCapacityDeferUnknown, ErrFanoutNotificationUnsettled:
		index, reason = 5, "unsettled"
	case ErrFanoutNotification, ErrFanoutStartRequest:
		index, reason = 6, "record"
	case ErrFanoutHandlerInvocation, ErrFanoutHandlerTimeout, ErrFanoutHandlerRenewal:
		index, reason = 7, "business"
	}
	if decision := s.events[index].Failure(); decision.Emit {
		s.logNotification(level, "RedisJob fanout notification refused", reason, decision.Suppressed, decision.Sequence)
	}
}
