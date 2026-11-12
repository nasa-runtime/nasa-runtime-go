package namapper_pgsql

import (
	"context"

	"nasa/nalog"
)

var queryLogger = nalog.For("namapper-pgsql")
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
				queryLogger.InfoContext(ctx, "PostgreSQL Mapper preparation recovered", "operation", "prepare_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		return
	}
	if ctx.Err() != nil {
		if event := preparationFaults[1].Failure(); event.Emit {
			queryLogger.InfoContext(ctx, "PostgreSQL Mapper preparation canceled", "operation", "prepare_canceled", "suppressed", event.Suppressed)
		}
	} else if event := preparationFaults[0].Failure(); event.Emit {
		queryLogger.WarnContext(ctx, "PostgreSQL Mapper declaration rejected", "operation", "prepare_rejected", "suppressed", event.Suppressed)
	}
}

// observe 业务作用：在真实查询与资源退出后记录有限阶段事实，保留恢复及容量观察，不展开原错误、参数或SQL。
// 参数说明：
// - ctx：原事务及任务日志元数据。
// - category：source、arguments、driver、decode、capacity、close、aborted七个故障类别，另有正常未命中类别。
// - rows：已完整收集的行数，失败路径不表示已交付。
// - success：全部查询及关闭是否成功；成功不代表外层事务已经提交。
// - managedError：本次实际驱动或映射错误已由原错误政策处理，不重复输出阶段错误。
// 返回：成功DEBUG与恢复INFO，拒绝和容量WARN，未交政策的执行失败、关闭或异常ERROR，取消单独INFO。
func (s *queryState[T]) observe(ctx context.Context, category, rows int, success bool, managedError bool) {
	observeExecution(ctx, "query", s.client.identity.Generation, s.slot, &s.faults, category, uint64(rows), success, managedError)
}

// observe 业务作用：在真实DML、结果核验与关闭退出后记录有限写入事实，不输出参数、SQL或服务端正文。
// 参数说明：
// - ctx：原事务任务元数据。
// - category：来源、参数、驱动、结果、影响容量、关闭或异常固定类别。
// - affected：协议确认的影响量，失败时不表示结果已交付或外层已提交。
// - success：执行、结果与关闭是否全部成功。
// - managedError：是否由原错误政策处理本次实际驱动或映射错误。
// 返回：成功DEBUG与恢复INFO，来源、参数及容量WARN，未交政策的执行失败、关闭及异常ERROR，协作取消INFO。
func (s *commandState) observe(ctx context.Context, category int, affected uint64, success bool, managedError bool) {
	observeExecution(ctx, "command", s.client.identity.Generation, s.slot, &s.faults, category, affected, success, managedError)
}

// observeExecution 业务作用：统一读写的固定诊断规则，使失败保护与真实收尾先于日志，不把敏感结果混入默认事件。
// 参数说明：
// - ctx：原任务元数据。
// - kind：本包固定的query、stream或command，不从请求派生。
// - generation：原来源的进程内代际。
// - slot：冻结方法目录内的位置。
// - faults：预留的七个固定来源门禁。
// - category：七个固定故障类别或正常未命中，不从请求派生。
// - rows：集合行数或影响量，只在成功DEBUG中观察。
// - success：执行及全部收尾是否成功。
// - managedError：实际驱动或映射错误已交原政策，仅保留固定恢复事实，不重复日志。
// 返回：有限级别与恢复事件；不持事务或目录控制锁输出，不调用错误或结果的任意格式化。
func observeExecution(ctx context.Context, kind string, generation uint64, slot int, faults *[7]nalog.EventGate, category int, rows uint64, success bool, managedError bool) {
	if success || category == 7 {
		for i := range faults {
			if event := faults[i].Recovery(); event.Emit {
				queryLogger.InfoContext(ctx, "PostgreSQL Mapper "+kind+" recovered", "operation", kind+"_recovered", "source_generation", generation, "method_slot", slot, "category", i, "suppressed", event.Suppressed)
			}
		}
		if !success {
			queryLogger.DebugContext(ctx, "PostgreSQL Mapper "+kind+" not found", "operation", kind+"_not_found", "source_generation", generation, "method_slot", slot)
			return
		}
		queryLogger.DebugContext(ctx, "PostgreSQL Mapper "+kind+" completed", "operation", kind+"_completed", "source_generation", generation, "method_slot", slot, "rows", rows)
		return
	}
	// 原政策负责实际执行事件的级别与冷却，阶段单元仍保存失败以便后续健康执行输出恢复。
	if managedError && (category == 2 || category == 3) {
		faults[category].Failure()
		return
	}
	if event := faults[category].Failure(); event.Emit {
		if ctx.Err() != nil && category != 5 && category != 6 {
			queryLogger.InfoContext(ctx, "PostgreSQL Mapper "+kind+" canceled", "operation", kind+"_canceled", "source_generation", generation, "method_slot", slot, "category", category, "suppressed", event.Suppressed)
		} else if category == 0 || category == 1 || category == 4 {
			queryLogger.WarnContext(ctx, "PostgreSQL Mapper "+kind+" refused", "operation", kind+"_refused", "source_generation", generation, "method_slot", slot, "category", category, "suppressed", event.Suppressed)
		} else {
			queryLogger.ErrorContext(ctx, "PostgreSQL Mapper "+kind+" failed", "operation", kind+"_failed", "source_generation", generation, "method_slot", slot, "category", category, "suppressed", event.Suppressed)
		}
	}
}
