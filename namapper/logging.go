package namapper

import (
	"context"

	"nasa/nalog"
)

var queryLogger = nalog.For("namapper")
var preparationFaults [2]nalog.EventGate

// observePreparation 业务作用：固定来源观察声明拒绝、取消与恢复，不带来源名称、SQL或候选正文。
// 参数说明：
// - ctx：原日志任务元数据，空值只用于拒绝观察。
// - success：声明是否已经完整通过。
// 返回：声明WARN、取消INFO及恢复INFO；不持数据库或目录控制锁执行日志I/O。
func observePreparation(ctx context.Context, success bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if success {
		for i := range preparationFaults {
			if event := preparationFaults[i].Recovery(); event.Emit {
				queryLogger.InfoContext(ctx, "MySQL Mapper preparation recovered", "operation", "prepare_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		return
	}
	if ctx.Err() != nil {
		if event := preparationFaults[1].Failure(); event.Emit {
			queryLogger.InfoContext(ctx, "MySQL Mapper preparation canceled", "operation", "prepare_canceled", "suppressed", event.Suppressed)
		}
	} else if event := preparationFaults[0].Failure(); event.Emit {
		queryLogger.WarnContext(ctx, "MySQL Mapper declaration rejected", "operation", "prepare_rejected", "suppressed", event.Suppressed)
	}
}

// observe 业务作用：在真实查询与资源退出后记录有限阶段事实，保留恢复及容量观察，不展开原错误、参数或SQL。
// 参数说明：
// - ctx：原事务及任务日志元数据。
// - category：source、arguments、driver、decode、capacity、close或aborted七个固定类别。
// - rows：已完整收集的行数，失败路径不表示已交付。
// - success：全部查询及关闭是否成功；成功不代表外层事务已经提交。
// 返回：成功DEBUG与恢复INFO，调用拒绝和容量WARN，执行、解码、关闭或异常ERROR，取消单独INFO。
func (s *queryState[T]) observe(ctx context.Context, category, rows int, success bool) {
	if success {
		for i := range s.faults {
			if event := s.faults[i].Recovery(); event.Emit {
				queryLogger.InfoContext(ctx, "MySQL Mapper query recovered", "operation", "query_recovered", "source_generation", s.client.identity.Generation, "method_slot", s.slot, "category", i, "suppressed", event.Suppressed)
			}
		}
		queryLogger.DebugContext(ctx, "MySQL Mapper query completed", "operation", "query_completed", "source_generation", s.client.identity.Generation, "method_slot", s.slot, "rows", rows)
		return
	}
	if event := s.faults[category].Failure(); event.Emit {
		if ctx.Err() != nil && category != 5 && category != 6 {
			queryLogger.InfoContext(ctx, "MySQL Mapper query canceled", "operation", "query_canceled", "source_generation", s.client.identity.Generation, "method_slot", s.slot, "category", category, "suppressed", event.Suppressed)
		} else if category == 0 || category == 1 || category == 4 {
			queryLogger.WarnContext(ctx, "MySQL Mapper query refused", "operation", "query_refused", "source_generation", s.client.identity.Generation, "method_slot", s.slot, "category", category, "suppressed", event.Suppressed)
		} else {
			queryLogger.ErrorContext(ctx, "MySQL Mapper query failed", "operation", "query_failed", "source_generation", s.client.identity.Generation, "method_slot", s.slot, "category", category, "suppressed", event.Suppressed)
		}
	}
}
