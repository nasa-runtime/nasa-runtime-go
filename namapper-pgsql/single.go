package namapper_pgsql

import (
	"context"

	core "nasa/namapper-core"
	"nasa/natx"
)

var ErrNotFound = core.ErrMapperNotFound

type singleValue[T any] struct {
	value T
	found bool
}

// One 业务作用：按冻结事务模式读取并映射首行，无行时以明确未命中阻止把缺失值当业务成功。
// 参数说明：
// - ctx：原调用context，mandatory要求同源事务，auto可借原池，never拒绝SQL作用域。
// - args：按原静态占位符顺序提供的稳定参数。
// 返回：首行业务值；无行返回零值与ErrNotFound，事务内保留rollback-only，池外失败不撤销自动提交副作用。不验证唯一性。
func (q *Query[T]) One(ctx context.Context, args []any) (T, error) {
	result, err := q.single(ctx, args, true)
	return result.value, err
}

// Optional 业务作用：按冻结模式读取可选首行，使正常未命中可继续原事务或普通查询流程。
// 参数说明：
// - ctx：按原声明选择同源事务或原普通池的context，不创建隐式事务。
// - args：按原静态占位符顺序提供的稳定参数。
// 返回：首行业务值及found；无行返回零值、false、nil，执行或关闭失败返回零值、false和原原因。不验证结果唯一性。
func (q *Query[T]) Optional(ctx context.Context, args []any) (T, bool, error) {
	result, err := q.single(ctx, args, false)
	return result.value, result.found, err
}

// single 业务作用：在共同SQL及日志责任内完成首行和未命中裁决，使调用计数和事务保护覆盖实际终态。
// 参数说明：
// - ctx：原调用预算、SQL作用域及任务元数据，不刷新预算。
// - args：复制外层列表后使用的稳定prepared参数。
// - required：是否把无行视为必须传播的未命中错误。
// 返回：已完整关闭资源的可选首行；失败不交付部分映射值，必需未命中不记为驱动故障。
func (q *Query[T]) single(ctx context.Context, args []any, required bool) (singleValue[T], error) {
	if ctx == nil || q == nil || q.state == nil {
		observePreparation(ctx, false)
		return singleValue[T]{}, ErrInvalid
	}
	state := q.state
	return runBound(ctx, boundCall[singleValue[T]]{
		client: state.client,
		method: state.method,
		binds:  state.binds,
		kind:   "query",
		driver: state.client.identity.Driver,
		mode:   state.mode,
		pooled: func(ctx context.Context, conn *natx.Connection, args []any, category *int) (singleValue[T], error) {
			values, err := state.collectPooled(ctx, conn, args, category, true, required)
			if err != nil || len(values) == 0 {
				return singleValue[T]{}, err
			}
			return singleValue[T]{
				value: values[0],
				found: true,
			}, nil
		},
		rows: func(result singleValue[T]) uint64 {
			if result.found {
				return 1
			}
			return 0
		},
		execute: func(ctx context.Context, conn natx.DBTX, args []any, category *int) (singleValue[T], error) {
			values, err := state.collect(ctx, conn, args, category, true)
			if err != nil {
				return singleValue[T]{}, err
			}
			if len(values) == 0 {
				if required {
					// 必需结果缺席必须在内层作用域返回，先阻止外层提交，再记录正常未命中。
					*category = 7
					return singleValue[T]{}, queryFailure{
						stage: "not_found",
						cause: ErrNotFound,
					}
				}
				return singleValue[T]{}, nil
			}
			return singleValue[T]{
				value: values[0],
				found: true,
			}, nil
		},
		fail: func(stage string, cause error) error {
			return queryFailure{
				stage: stage,
				cause: cause,
			}
		},
		observe: func(ctx context.Context, category int, result singleValue[T], success bool, managedError bool) {
			rows := 0
			if result.found {
				rows = 1
			}
			state.observe(ctx, category, rows, success, managedError)
		},
	}, args)
}
