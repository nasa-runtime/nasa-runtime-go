package naidempotency

import "context"

// observe 业务作用：在控制状态之外记录固定Redis失败分类，已发送错误保留未确认级别而不输出原文。
// 参数说明：
// - ctx：原操作context，仅用于尚未发送时的取消分类。
// - err：实际操作结果，已尝试动作的错误经storeFailure保存。
// 返回：存储失败有限ERROR，容量WARN，发送前取消INFO；成功恢复并输出常规DEBUG。
func (s *redisState) observe(ctx context.Context, err error) {
	if err == nil {
		for i := range 3 {
			if decision := s.faults[i].Recovery(); decision.Emit {
				idempotencyLogger.Info("Redis idempotency operation recovered", "operation", "redis_recovered", "category", i, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		idempotencyLogger.Debug("Redis idempotency operation completed", "operation", "redis_operation")
		return
	}
	category := 0
	if err == ErrCapacity {
		category = 1
	} else if _, attempted := err.(*storeFailure); !attempted && ctx != nil && ctx.Err() != nil {
		category = 2
	}
	if decision := s.faults[category].Failure(); decision.Emit {
		switch category {
		case 1:
			idempotencyLogger.Warn("Redis idempotency capacity declined", "operation", "redis_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		case 2:
			idempotencyLogger.Info("Redis idempotency operation canceled before send", "operation", "redis_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		default:
			idempotencyLogger.Error("Redis idempotency operation unconfirmed", "operation", "redis_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
