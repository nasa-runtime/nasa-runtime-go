package naidempotency

import (
	"context"
	"errors"

	"nasa/natx"
)

// observe 业务作用：在状态锁外观察实际SQL操作，固定分类且不输出错误正文或持久身份。
// 参数说明：
// - ctx：原操作context，仅判断是否已结束。
// - err：实际来源运行结果，可能保留提交未知证据。
// 返回：提交或回滚未确认始终有限ERROR，容量WARN，已确认的取消INFO；正常调用DEBUG并恢复故障观察。
func (s *sqlStoreState) observe(ctx context.Context, err error) {
	if err == nil {
		for i := range 3 {
			if decision := s.faults[i].Recovery(); decision.Emit {
				idempotencyLogger.Info("SQL idempotency operation recovered", "operation", s.label+"_recovered", "category", i, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		idempotencyLogger.Debug("SQL idempotency operation completed", "operation", s.label+"_operation")
		return
	}
	category := 0
	var failure *natx.RunError
	// 原期限结束不能消除持久副作用尚未确认的事实，观察仍保留错误级别。
	uncertain := errors.As(err, &failure) && failure != nil && (failure.CommitOutcome == natx.CommitUnknown || failure.Kind == natx.RollbackFailure)
	if err == ErrCapacity {
		category = 1
	} else if !uncertain && ctx != nil && ctx.Err() != nil {
		category = 2
	}
	if decision := s.faults[category].Failure(); decision.Emit {
		switch category {
		case 1:
			idempotencyLogger.Warn("SQL idempotency capacity declined", "operation", s.label+"_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		case 2:
			idempotencyLogger.Info("SQL idempotency operation canceled", "operation", s.label+"_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		default:
			idempotencyLogger.Error("SQL idempotency operation unconfirmed", "operation", s.label+"_reject", "category", category, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
