package namapper_pgsql

import (
	"context"
	"errors"
	core "nasa/namapper-core"

	"nasa/natx"
)

var ErrStreamFailed = errors.New("namapper-pgsql: PostgreSQL stream failed")

type StreamQueryConfig[T any] QueryConfig[T]

// StreamResult只描述本次同步交付，不证明外层事务提交，也不能撤销消费者已产生的副作用。
type StreamResult struct {
	Rows      uint64
	Exhausted bool
}

// StreamQuery以闭包范围持有结果和原连接，避免未关闭的拥有型游标逃离事务或普通借用责任。
type StreamQuery[T any] struct {
	state *queryState[T]
}

type streamFailure struct {
	cause error
}

// NewStreamQuery 业务作用：冻结固定PostgreSQL来源的静态逐行查询，不把全部结果收集为切片。
// 参数说明：
// - ctx：独立启动context，不携带SQL作用域。
// - client：固定原来源与目录的client，不接管池寿命。
// - config：目录Operation须为stream、TxMode为auto；MaxRows限制本次交付总量，Decode同步映射当前行。
// 返回：不可变流声明；来源、模板、模式、行数或映射器不成立时拒绝，不准备远端语句。
func NewStreamQuery[T any](ctx context.Context, client *Client, config StreamQueryConfig[T]) (*StreamQuery[T], error) {
	query, err := newQuery(ctx, client, QueryConfig[T](config), false, "stream")
	if err != nil {
		return nil, err
	}
	return &StreamQuery[T]{state: query.state}, nil
}

// Run 业务作用：在原同源事务或原普通池中同步逐行交付，消费闭包和真实关闭全部退出后才归还来源责任。
// 参数说明：
// - ctx：原总预算；只有确实缺少SQL作用域时借普通池，同源事务复用且失败保留rollback-only。
// - args：按静态占位符顺序提供的稳定参数，只复制外层列表。
// - yield：每个完整行调用一次，true继续、false主动停止；返回错误停止且保留原因，必须同步等待所有派生工作。
// 返回：已调用消费者的行数与EOF事实，包括失败前的交付；成功须确认Rows/Stmt关闭，主动停止的Exhausted为false。
func (q *StreamQuery[T]) Run(ctx context.Context, args []any, yield func(T) (bool, error)) (StreamResult, error) {
	if ctx == nil || q == nil || q.state == nil {
		observePreparation(ctx, false)
		return StreamResult{}, ErrInvalid
	}
	state := q.state
	var delivered StreamResult
	var report core.MapperStreamReport
	var preflight error
	if yield == nil {
		preflight = ErrInvalid
	}
	consume := func(scope *core.MapperStreamScope) func(queryRows, *int) (StreamResult, error) {
		return func(rows queryRows, category *int) (StreamResult, error) {
			observedYield := func(value T) (bool, error) {
				var continued bool
				err := scope.Deliver(func() error {
					var err error
					continued, err = yield(value)
					return err
				})
				return continued, err
			}
			return state.consumeStream(ctx, rows, category, observedYield, &delivered)
		}
	}
	_, err := runBound(ctx, boundCall[StreamResult]{
		client:       state.client,
		method:       state.method,
		binds:        state.binds,
		kind:         "stream",
		driver:       state.client.identity.Driver,
		mode:         state.mode,
		preflight:    preflight,
		streamReport: &report,
		rows: func(result StreamResult) uint64 {
			return result.Rows
		},
		execute: func(ctx context.Context, conn natx.DBTX, args []any, category *int) (StreamResult, error) {
			return state.observeStream(ctx, category, &report, func(ctx context.Context, scope *core.MapperStreamScope) (StreamResult, error) {
				var result StreamResult
				// 原事务必须先保存执行失败，随后流分类访问context也不能延后rollback-only生效。
				err := state.client.source.Run(ctx, func(operationCtx context.Context) error {
					var err error
					result, err = readPrepared(operationCtx, conn, state.sql, args, category, func(rows queryRows) (StreamResult, error) {
						return consume(scope)(rows, category)
					})
					return err
				})
				return result, err
			})
		},
		pooled: func(ctx context.Context, conn *natx.Connection, args []any, category *int) (StreamResult, error) {
			return state.observeStream(ctx, category, &report, func(ctx context.Context, scope *core.MapperStreamScope) (StreamResult, error) {
				return state.streamPooled(ctx, conn, args, category, consume(scope))
			})
		},
		fail: func(_ string, cause error) error {
			return streamFailure{cause: cause}
		},
		observe: func(ctx context.Context, category int, result StreamResult, success bool, managedError bool) {
			observeExecution(ctx, "stream", state.client.identity.Generation, state.slot, &state.faults, category, result.Rows, success, managedError)
		},
	}, args)
	if err != nil {
		return delivered, streamFailure{cause: err}
	}
	return delivered, nil
}

// consumeStream 业务作用：只保留当前完整业务行，逐行交付与停止裁决不把尚未处理的结果藏入后台工作。
// 参数说明：
// - ctx：原调用预算，消费者结束后继续核对取消。
// - rows：当前受控结果，不拥有关闭权。
// - category：真实读取、映射、容量或消费者失败的固定阶段。
// - yield：同步消费者，false表示主动停止，不视为数据库故障。
// - delivered：本调用已进入消费者的交付事实，错误不能抹去此前的外部效果。
// 返回：当前交付事实及原因；只在真实EOF且读取无错时标记Exhausted，不验证结果唯一性。
func (s *queryState[T]) consumeStream(ctx context.Context, rows queryRows, category *int, yield func(T) (bool, error), delivered *StreamResult) (StreamResult, error) {
	columns, err := rows.Columns()
	if err != nil {
		return *delivered, streamFailure{cause: err}
	}
	if len(columns) > MaxQueryColumns {
		*category = 3
		return *delivered, streamFailure{cause: ErrColumnCapacity}
	}
	for {
		if err := ctx.Err(); err != nil {
			return *delivered, streamFailure{cause: err}
		}
		if !rows.Next() {
			if err := rows.Err(); err != nil {
				return *delivered, streamFailure{cause: err}
			}
			delivered.Exhausted = true
			return *delivered, nil
		}
		if delivered.Rows == uint64(s.maximum) {
			// 超限行不能进入宿主，已经交付的行仍是事实；事务内由外层执行边界先保留失败。
			*category = 4
			return *delivered, streamFailure{cause: ErrRowCapacity}
		}
		value, err := decodeRow(rows, s.decode)
		if err != nil {
			*category = 3
			return *delivered, streamFailure{cause: err}
		}
		// 解码器可能在取消后才结束，交付前复验预算，避免向新的消费者步骤继续发布已失效工作。
		if err := ctx.Err(); err != nil {
			return *delivered, streamFailure{cause: err}
		}
		delivered.Rows++
		continued, err := yield(value)
		if err != nil {
			*category = 3
			return *delivered, streamFailure{cause: err}
		}
		if err := ctx.Err(); err != nil {
			return *delivered, streamFailure{cause: err}
		}
		if !continued {
			return *delivered, nil
		}
	}
}

// Error 业务作用：结果流默认错误不展开SQL、消费者、参数或驱动正文。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e streamFailure) Error() string {
	return "namapper-pgsql: PostgreSQL stream failed"
}

// GoString 业务作用：详细诊断同样保持流的原始失败材料私有。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e streamFailure) GoString() string {
	return e.Error()
}

// Unwrap 业务作用：为授权业务保留消费者、驱动及真实关闭原因，不依赖正文判断。
// 参数说明: 无。
// 返回：稳定流失败类别和原原因，原原因可能含敏感材料须由宿主处理。
func (e streamFailure) Unwrap() []error {
	return []error{
		ErrStreamFailed,
		e.cause,
	}
}

// String 业务作用：流声明默认诊断不展开SQL、来源或宿主回调。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q StreamQuery[T]) String() string {
	return "namapper_pgsql.StreamQuery"
}

// GoString 业务作用：详细格式化同样保持流声明不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q StreamQuery[T]) GoString() string {
	return q.String()
}
