package naoutbox_pgsql

// observeAggregate 业务作用：以固定有界类别观察轮转暂缓、失败和恢复，真实日志退出前保留执行与游标资格。
// 参数说明：
// - cause：原失败或发布结果，不遍历任意下游错误链。
// - category：封闭的基础设施、本地忙、调用前取消、owner竞争、头锁或容量类别。
// - result：已确认的接纳和本地提交计数，不包含聚合身份或正文。
// 返回：完成INFO、可控暂缓WARN、竞争和调用前取消INFO、未确认ERROR；不持控制锁输出。
func (s *dispatchState) observeAggregate(cause error, category int, result DispatchResult) {
	if cause == nil && category != 3 {
		for i := range s.aggregateFaults {
			if event := s.aggregateFaults[i].Recovery(); event.Emit {
				outboxLogger.Info("PostgreSQL aggregate dispatch recovered", "operation", "aggregate_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		if result.Acknowledged != 0 {
			outboxLogger.Info("PostgreSQL aggregate event acknowledged", "operation", "aggregate_complete", "published", result.Report.Published, "acknowledged", result.Acknowledged)
		} else {
			outboxLogger.Debug("PostgreSQL aggregate round completed", "operation", "aggregate_complete", "published", result.Report.Published, "acknowledged", result.Acknowledged)
		}
		return
	}
	if event := s.aggregateFaults[category].Failure(); event.Emit {
		switch category {
		case 1, 4, 5:
			outboxLogger.Warn("PostgreSQL aggregate dispatch deferred", "operation", "aggregate_reject", "category", category, "suppressed", event.Suppressed)
		case 2, 3:
			outboxLogger.Info("PostgreSQL aggregate dispatch deferred", "operation", "aggregate_reject", "category", category, "suppressed", event.Suppressed)
		default:
			outboxLogger.Error("PostgreSQL aggregate dispatch unconfirmed", "operation", "aggregate_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
