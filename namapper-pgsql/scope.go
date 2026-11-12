package namapper_pgsql

import (
	"context"

	core "nasa/namapper-core"
	"nasa/natx"
)

type boundCall[T any] struct {
	client       *clientState
	method       core.MapperMethod
	binds        int
	kind         string
	driver       string
	mode         string
	streamReport *core.MapperStreamReport
	preflight    error
	rows         func(T) uint64
	execute      func(context.Context, natx.DBTX, []any, *int) (T, error)
	transaction  func(context.Context, func() error, *int) error
	pooledCache  func(context.Context, *core.MapperCallScope, *int, func() (T, error)) (T, error)
	cacheBypass  func()
	arguments    func(context.Context, []any) error
	pooled       func(context.Context, *natx.Connection, []any, *int) (T, error)
	fail         func(string, error) error
	observe      func(context.Context, int, T, bool, bool)
}

// runBound 业务作用：统一固定来源、冻结事务模式和原事务独占槽，事务内失败先行，池外路径不隐式BEGIN或回退默认来源。
// 参数说明：
// - ctx：原调用预算；事务资格及是否可借池由冻结mode裁决，不刷新预算。
// - binding：本包冻结的来源、方法、参数数量与执行适配；可选事务动作在原嵌套责任内包围SQL，不接收请求动态路由。
// - args：对象图稳定的实际参数；事务内在嵌套范围核对，池外先核对再取池，只复制外层列表。
// 返回：完整值或零值与失败；事务内先保留rollback-only，普通借用保持真实关闭和诊断责任但不能撤销自动提交副作用。
func runBound[T any](ctx context.Context, binding boundCall[T], args []any) (T, error) {
	requirement := natx.TransactionRequired
	switch binding.mode {
	case "auto":
		requirement = natx.TransactionOptional
	case "never":
		requirement = natx.TransactionForbidden
	}
	guard := func(ctx context.Context) error {
		// 原监测器先保留控制拒绝及计数；never先于取消，无事务auto仍由逻辑入口裁决取消。
		if _, err := binding.client.waitMonitor.CheckTransactionScope(ctx, requirement); err != nil {
			var zero T
			binding.observe(ctx, 0, zero, false, false)
			return binding.fail("source", err)
		}
		return nil
	}
	return core.ObserveMapperCallWithGuard(ctx, binding.client.observer, binding.method, guard, func(ctx context.Context, scope *core.MapperCallScope) (T, error) {
		var zero T
		if binding.mode == "never" {
			return runPooled(ctx, binding, scope, args)
		}
		// 先确认已存在的原来源资格，随后Run只允许加入这笔事务，不能因mandatory缺失另建事务。
		if _, err := binding.client.source.Conn(ctx); err != nil {
			// 只有真正缺少事务的auto可取原池，来源错配、过期事务或其它SQL标记都不能降级。
			if binding.mode == "auto" && err == natx.ErrNoTx {
				return runPooled(ctx, binding, scope, args)
			}
			binding.observe(ctx, 0, zero, false, false)
			return zero, binding.fail("source", err)
		}
		var value T
		entered := false
		err := binding.client.source.Run(ctx, func(txCtx context.Context) (runErr error) {
			entered = true
			category := 6
			completed := false
			managedError := false
			defer func() {
				if !completed {
					category = 6
				}
				binding.observe(txCtx, category, value, completed && runErr == nil, completed && managedError)
			}()
			// 内层先保留失败及rollback-only，再在仍被外层嵌套作用域持有的责任内输出诊断。
			innerEntered := false
			runErr = binding.client.source.Run(txCtx, func(sqlCtx context.Context) error {
				innerEntered = true
				if len(args) != binding.binds {
					category = 1
					return binding.fail("arguments", ErrArgumentCount)
				}
				if binding.preflight != nil {
					category = 1
					return binding.fail("arguments", binding.preflight)
				}
				frozenArgs := append([]any(nil), args...)
				_, err := binding.client.source.Conn(sqlCtx)
				if err != nil {
					category = 0
					return binding.fail("source", err)
				}
				execute := func() error {
					if err := scope.SetPath(core.MapperCallDatabase); err != nil {
						return err
					}
					// 先取得原事务连接槽再进入数据库观察；竞争拒绝不能伪造一次物理SQL尝试。
					slotEntered := false
					_, err = binding.client.waitMonitor.WithTransactionConnection(sqlCtx, func(connectionCtx context.Context, conn natx.DBTX) error {
						slotEntered = true
						if binding.arguments != nil {
							// 参数回调同样占用原SQL槽，重入不能在计算缓存身份时旁路事务独占权。
							category = 1
							if err := binding.arguments(connectionCtx, frozenArgs); err != nil {
								return binding.fail("arguments", err)
							}
						}
						// 只有通过原槽及参数门禁的事务路径才确认缓存绕过，竞争和参数拒绝不能冒充已选择执行。
						if binding.cacheBypass != nil {
							binding.cacheBypass()
						}
						// 数据库观察入口仍可能取消，只有真正异常退出才由外层改记aborted。
						category = 2
						var report core.MapperDatabaseReport
						var databaseCode string
						var err error
						value, report, err = observeBoundDatabase(connectionCtx, binding, func(databaseCtx context.Context) (T, core.MapperDatabaseCompletion, error) {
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
							return result, databaseCompletionWithCode(binding.driver, binding.kind, cause, category, rows, &databaseCode), cause
						})
						// SQL、结果资源及数据库诊断都退出后才归还槽，日志仍不进入数据库执行计时。
						managedError = binding.client.observeDatabaseLogs(connectionCtx, binding.kind, category, report, binding.streamReport, databaseCode)
						return err
					})
					if !slotEntered {
						category = 0
						if err != nil {
							return binding.fail("source", err)
						}
					}
					return err
				}
				if binding.transaction != nil {
					return binding.transaction(sqlCtx, execute, &category)
				}
				return execute()
			})
			if !innerEntered {
				category = 0
			}
			completed = true
			return runErr
		})
		if !entered {
			binding.observe(ctx, 0, zero, false, false)
		}
		if err != nil {
			return zero, err
		}
		return value, nil
	})
}
