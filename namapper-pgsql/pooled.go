package namapper_pgsql

import (
	"context"
	"errors"

	core "nasa/namapper-core"
	"nasa/natx"
)

type queryRows interface {
	// Columns 业务作用：提供当前结果列数和名称供声明门禁及映射使用。
	// 参数说明: 无。
	// 返回：独立列名或原读取失败，不授予结果关闭权。
	Columns() ([]string, error)
	// Next 业务作用：推进当前查询结果，不获取其它连接或开始新语句。
	// 参数说明: 无。
	// 返回：存在下一行时true；false的失败原因由Err交付。
	Next() bool
	// Scan 业务作用：将当前行映射到已通过目标门禁的目标，不推进结果。
	// 参数说明：
	// - destinations：当前行的全部目标，宿主Scanner由外层受控映射器处理。
	// 返回：原转换失败或nil，失败目标可能已被部分赋值。
	Scan(destinations ...any) error
	// Err 业务作用：取得当前结果的真实读取终态，正常耗尽不变成未命中错误。
	// 参数说明: 无。
	// 返回：驱动失败或nil，不代表外层事务提交。
	Err() error
}

// runPooled 业务作用：以原命名来源的普通借用执行冻结查询，不隐式BEGIN，并在归还来源容量前完成Mapper终态观察。
// 参数说明：
// - ctx：已按auto或never通过SQL作用域门禁的原context。
// - binding：本包固定查询、结果计数及观察回调，可选缓存只在原普通借用内运行，不能用于命令或动态切池。
// - scope：原逻辑方法的路径观察，缓存或执行前拒绝不伪造数据库尝试。
// - args：稳定参数列表，通过数量核对后复制外层。
// 返回：完整值或零值与原因；池外失败不回滚已自动提交效果，Rows/Stmt关闭及Mapper日志保留原Source责任。
func runPooled[T any](ctx context.Context, binding boundCall[T], scope *core.MapperCallScope, args []any) (T, error) {
	var zero T
	if binding.pooled == nil {
		binding.observe(ctx, 0, zero, false, false)
		return zero, binding.fail("source", ErrMethodMismatch)
	}
	if len(args) != binding.binds {
		binding.observe(ctx, 1, zero, false, false)
		return zero, binding.fail("arguments", ErrArgumentCount)
	}
	if binding.preflight != nil {
		binding.observe(ctx, 1, zero, false, false)
		return zero, binding.fail("arguments", binding.preflight)
	}
	frozen := append([]any(nil), args...)
	var value T
	var notFound error
	entered := false
	_, err := binding.client.waitMonitor.WithConnection(ctx, natx.ConnectionPurposeMapper, func(sqlCtx context.Context, conn *natx.Connection) (cause error) {
		entered = true
		category := 6
		completed := false
		managedError := false
		defer func() {
			if !completed {
				category = 6
			}
			// 普通借用仍持有原来源，日志阻塞不能让同一连接提前返池；参数和Rows失败已由连接保留。
			binding.observe(ctx, category, value, completed && cause == nil && notFound == nil, completed && managedError)
		}()
		if binding.arguments != nil {
			category = 1
			if err := binding.arguments(sqlCtx, frozen); err != nil {
				completed = true
				return binding.fail("arguments", err)
			}
		}
		operation := func() (T, error) {
			if cause := scope.SetPath(core.MapperCallDatabase); cause != nil {
				return zero, cause
			}
			category = 2
			var report core.MapperDatabaseReport
			var databaseCode string
			value, report, cause = observeBoundDatabase(sqlCtx, binding, func(databaseCtx context.Context) (T, core.MapperDatabaseCompletion, error) {
				result, cause := binding.pooled(databaseCtx, conn, frozen, &category)
				var rows uint64
				if cause == nil {
					rows = binding.rows(result)
				}
				// Connection.Query已在分类前保留首错，宿主错误方法不能借诊断重开后续SQL资格。
				return result, databaseCompletionWithCode(binding.driver, binding.kind, cause, category, rows, &databaseCode), cause
			})
			// 原Connection仍持有来源责任，先完成真实数据库指标再输出错误或慢事件，日志不计入客户端耗时。
			managedError = binding.client.observeDatabaseLogs(sqlCtx, binding.kind, category, report, binding.streamReport, databaseCode)
			return value, cause
		}
		if binding.pooledCache != nil {
			value, cause = binding.pooledCache(sqlCtx, scope, &category, operation)
		} else {
			value, cause = operation()
		}
		completed = true
		if category == 7 && cause != nil {
			// 空结果与资源关闭已经确认，必需未命中只是Mapper结果，不能让普通池把它记录为连接故障。
			notFound = cause
			return nil
		}
		return cause
	})
	if !entered {
		binding.observe(ctx, 0, zero, false, false)
	}
	if err != nil {
		return zero, binding.fail("pooled_scope", err)
	}
	if notFound != nil {
		return zero, notFound
	}
	return value, nil
}

// executePooled 业务作用：在受管普通借用内收集强类型集合，复用与原事务相同的行列和映射合同。
// 参数说明：
// - ctx：原普通借用context，不刷新预算。
// - conn：原命名来源交付的受控连接，不暴露池或事务权。
// - args：已经核对数量并复制的参数列表。
// - category：实际失败阶段的固定观察位置。
// 返回：完整集合或零结果与失败，不追加事务或自动重试。
func (s *queryState[T]) executePooled(ctx context.Context, conn *natx.Connection, args []any, category *int) ([]T, error) {
	return s.collectPooled(ctx, conn, args, category, false, false)
}

// collectPooled 业务作用：在原普通查询内完成映射和无行事实，真实关闭确认后才交付结果或业务未命中。
// 参数说明：
// - ctx：原借用预算及任务身份。
// - conn：原固定来源的受控普通连接。
// - args：位置参数，Valuer由Connection在实际Prepare后同步求值一次。
// - category：保留参数、驱动、映射、容量、关闭或未命中阶段。
// - first：是否只映射首行，不验证唯一性。
// - required：首行缺失是否为必须传播的业务未命中，不把正常空结果解释为驱动故障。
// 返回：全部所需行或失败，不交付部分结果，已自动提交的副作用不受本地消费失败撤销。
func (s *queryState[T]) collectPooled(ctx context.Context, conn *natx.Connection, args []any, category *int, first, required bool) (values []T, err error) {
	*category = 2
	missing := false
	err = conn.Query(ctx, s.sql, args, func(rows *natx.Rows) error {
		var cause error
		values, cause = s.collectRows(rows, category, first)
		if cause != nil {
			return cause
		}
		if required && len(values) == 0 {
			// 无宿主映射器参与的正常空结果不破坏连接，关闭失败仍必须先于必需未命中交付。
			*category = 7
			missing = true
		}
		return nil
	})
	if err != nil {
		if missing {
			*category = 2
		}
		if errors.Is(err, natx.ErrConnectionQueryClose) {
			*category = 5
		} else if errors.Is(err, natx.ErrConnectionArguments) {
			*category = 1
			err = errors.Join(ErrArgumentValue, err)
		} else if errors.Is(err, natx.ErrConnectionColumns) {
			*category = 4
			err = errors.Join(ErrColumnCapacity, err)
		}
		return nil, queryFailure{
			stage: "pooled_query",
			cause: err,
		}
	}
	if missing {
		return nil, queryFailure{
			stage: "not_found",
			cause: ErrNotFound,
		}
	}
	return values, nil
}
