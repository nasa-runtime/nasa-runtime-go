package naidempotency

import "context"

// observe 业务作用：在状态锁外观察实际SQL操作，固定分类且不输出错误正文或持久身份。
// 参数说明：
// - ctx：原操作context，仅判断是否已结束。
// - err：实际来源运行结果，可能保留提交未知证据。
// 返回：后端失败有限ERROR，容量有限WARN，取消有限INFO；正常调用DEBUG并恢复故障观察。
func (s *mysqlState) observe(ctx context.Context, err error) {
	if err == nil {
		for i := range 3 {
			if decision := s.faults[i].Recovery(); decision.Emit {
				idempotencyLogger.Info("MySQL idempotency operation recovered", "operation", "mysql_recovered", "category", i, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		idempotencyLogger.Debug("MySQL idempotency operation completed", "operation", "mysql_operation")
		return
	}
	category := 0
	if err == ErrCapacity {
		category = 1
	} else if ctx != nil && ctx.Err() != nil {
		category = 2
	}
	if decision := s.faults[category].Failure(); decision.Emit {
		switch category {
		case 1:
			idempotencyLogger.Warn("MySQL idempotency capacity declined", "operation", "mysql_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		case 2:
			idempotencyLogger.Info("MySQL idempotency operation canceled", "operation", "mysql_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		default:
			idempotencyLogger.Error("MySQL idempotency operation unconfirmed", "operation", "mysql_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
