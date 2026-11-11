package natx

import "context"

// observeConnection 业务作用：在准入和清理保护生效后观察普通连接的固定终态，不展开SQL或宿主失败正文。
// 参数说明：
// - ctx：原借用任务元数据。
// - err：实际终态，只检查是否为nil，不调用任意错误方法。
// - category：固定正文、准入、协作取消或关闭未确认类别。
// 返回：准入WARN、协作取消INFO、执行或关闭失败ERROR；固定限频和恢复不改变原结果或永久保护。
func (s *sourceState) observeConnection(ctx context.Context, err error, category int) {
	if err == nil {
		for i := range 3 {
			if event := s.connections.faults[i].Recovery(); event.Emit {
				transactionLogger.InfoContext(ctx, "SQL pooled connection recovered", "operation", "connection_recovered", "source_generation", s.identity.Generation, "category", i, "suppressed", event.Suppressed)
			}
		}
		transactionLogger.DebugContext(ctx, "SQL pooled connection completed", "operation", "connection_complete", "source_generation", s.identity.Generation)
		return
	}
	if event := s.connections.faults[category].Failure(); event.Emit {
		switch category {
		case 1:
			transactionLogger.WarnContext(ctx, "SQL pooled connection admission declined", "operation", "connection_reject", "source_generation", s.identity.Generation, "category", category, "suppressed", event.Suppressed)
		case 2:
			transactionLogger.InfoContext(ctx, "SQL pooled connection canceled", "operation", "connection_reject", "source_generation", s.identity.Generation, "category", category, "suppressed", event.Suppressed)
		default:
			transactionLogger.ErrorContext(ctx, "SQL pooled connection failed", "operation", "connection_reject", "source_generation", s.identity.Generation, "category", category, "suppressed", event.Suppressed)
		}
	}
}

// observeConnectionWait 业务作用：区分来源等待期限与普通连接的真实退出，等待取消不归还在途名额。
// 参数说明：
// - expired：是否尚未取得排干事实就结束本次观察。
// 返回：期限结束有限WARN，最终实际排干INFO恢复，不持来源控制锁输出。
func (s *sourceState) observeConnectionWait(expired bool) {
	if expired {
		if event := s.connections.waits.Failure(); event.Emit {
			transactionLogger.Warn("SQL pooled connection drain wait expired", "operation", "connection_wait", "source_generation", s.identity.Generation, "suppressed", event.Suppressed)
		}
	} else if event := s.connections.waits.Recovery(); event.Emit {
		transactionLogger.Info("SQL pooled connection drain completed", "operation", "connection_wait_complete", "source_generation", s.identity.Generation, "suppressed", event.Suppressed)
	}
}
