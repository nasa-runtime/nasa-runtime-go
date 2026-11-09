package naoutbox_pgsql

type dispatchError struct {
	cause error
}

// dispatchFailure 业务作用：封装存储或会话关闭的原证据，默认摘要不输出SQL与连接材料。
// 参数说明：
// - cause：原拒绝、SQL、来源或关闭结果。
// 返回：固定投递未确认分类，原cause供授权调用者显式检查。
func dispatchFailure(cause error) error {
	return &dispatchError{cause: cause}
}

// Error 业务作用：提供固定未确认摘要，避免驱动和下游正文进入普通诊断。
// 参数说明: 无。
// 返回：固定ErrDispatchBackend摘要。
func (e *dispatchError) Error() string {
	return ErrDispatchBackend.Error()
}

// Unwrap 业务作用：保留首次SQL、控制权或关闭证据，不主动格式化材料。
// 参数说明: 无。
// 返回：原原因，空错误为nil。
func (e *dispatchError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 业务作用：允许宿主识别固定投递后端分类，不解析原错误正文。
// 参数说明：
// - target：目标分类。
// 返回：ErrDispatchBackend为true，其它由原错误链继续比较。
func (e *dispatchError) Is(target error) bool {
	return target == ErrDispatchBackend
}

// GoString 业务作用：详细格式化同样保持原错误证据私有。
// 参数说明: 无。
// 返回：固定未确认摘要。
func (e dispatchError) GoString() string {
	return ErrDispatchBackend.Error()
}

// observe 业务作用：以固定有界来源观察本轮拒绝、未知投递和后续恢复，日志退出前保留唯一轮次资格。
// 参数说明：
// - cause：后端或发布结果，不展开其正文。
// - category：内部固定分类，1为本地忙、2为执行前取消、3为另一owner持有有效租约。
// 返回：失败或失权ERROR、本地忙WARN、正常租约竞争与执行前取消INFO，后续成功INFO恢复；不持控制锁输出。
func (s *dispatchState) observe(cause error, category int) {
	if cause == nil && category != 3 {
		for i := range s.faults {
			if event := s.faults[i].Recovery(); event.Emit {
				outboxLogger.Info("PostgreSQL outbox dispatch recovered", "operation", "dispatch_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		outboxLogger.Debug("PostgreSQL outbox dispatch completed", "operation", "dispatch_complete")
		return
	}
	if event := s.faults[category].Failure(); event.Emit {
		switch category {
		case 1:
			outboxLogger.Warn("PostgreSQL outbox dispatcher busy", "operation", "dispatch_reject", "category", category, "suppressed", event.Suppressed)
		case 2, 3:
			outboxLogger.Info("PostgreSQL outbox dispatch deferred", "operation", "dispatch_reject", "category", category, "suppressed", event.Suppressed)
		default:
			outboxLogger.Error("PostgreSQL outbox dispatch unconfirmed", "operation", "dispatch_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
