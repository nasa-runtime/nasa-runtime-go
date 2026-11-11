package namapper_pgsql

import (
	"context"

	core "nasa/namapper-core"
	"nasa/natx"
)

type boundCall[T any] struct {
	client  *clientState
	method  core.MapperMethod
	binds   int
	kind    string
	driver  string
	rows    func(T) uint64
	execute func(context.Context, natx.DBTX, []any, *int) (T, error)
	fail    func(string, error) error
	observe func(context.Context, int, T, bool)
}

// runBound 业务作用：统一保持固定来源mandatory资格、失败先行及真实SQL与诊断寿命，避免读写路径分别绕开事务门禁。
// 参数说明：
// - ctx：必须携带绑定Source的原活跃事务，不创建外层事务或刷新预算。
// - binding：本包冻结的来源、方法、参数数量与执行适配，不接收请求动态路由。
// - args：对象图稳定的实际参数，原同源嵌套作用域内核对数量后复制外层列表。
// 返回：执行成功的完整值；失败返回零值与原原因，内层先保留rollback-only，外层继续持有终态日志责任。
func runBound[T any](ctx context.Context, binding boundCall[T], args []any) (T, error) {
	return core.ObserveMapperCall(ctx, binding.client.observer, binding.method, func(ctx context.Context, scope *core.MapperCallScope) (T, error) {
		var zero T
		// 先确认已存在的原来源资格，随后Run只允许加入这笔事务，不能因mandatory缺失另建事务。
		if _, err := binding.client.source.Conn(ctx); err != nil {
			binding.observe(ctx, 0, zero, false)
			return zero, binding.fail("source", err)
		}
		var value T
		entered := false
		err := binding.client.source.Run(ctx, func(txCtx context.Context) (runErr error) {
			entered = true
			category := 6
			completed := false
			defer func() {
				if !completed {
					category = 6
				}
				binding.observe(txCtx, category, value, completed && runErr == nil)
			}()
			// 内层先保留失败及rollback-only，再在仍被外层嵌套作用域持有的责任内输出诊断。
			innerEntered := false
			runErr = binding.client.source.Run(txCtx, func(sqlCtx context.Context) error {
				innerEntered = true
				if len(args) != binding.binds {
					category = 1
					return binding.fail("arguments", ErrArgumentCount)
				}
				frozenArgs := append([]any(nil), args...)
				conn, err := binding.client.source.Conn(sqlCtx)
				if err != nil {
					category = 0
					return binding.fail("source", err)
				}
				if err := scope.SetPath(core.MapperCallDatabase); err != nil {
					return err
				}
				value, err = core.ObserveMapperDatabase(sqlCtx, binding.client.database, binding.method, func(databaseCtx context.Context) (T, core.MapperDatabaseCompletion, error) {
					var result T
					// 数据库失败先由本层保留rollback-only，再允许分类访问宿主错误的Is、As或Unwrap。
					cause := binding.client.source.Run(databaseCtx, func(operationCtx context.Context) error {
						var cause error
						result, cause = binding.execute(operationCtx, conn, frozenArgs, &category)
						return cause
					})
					var rows uint64
					if cause == nil {
						rows = binding.rows(result)
					}
					return result, databaseCompletion(binding.driver, binding.kind, cause, category, rows), cause
				})
				return err
			})
			if !innerEntered {
				category = 0
			}
			completed = true
			return runErr
		})
		if !entered {
			binding.observe(ctx, 0, zero, false)
		}
		if err != nil {
			return zero, err
		}
		return value, nil
	})
}
