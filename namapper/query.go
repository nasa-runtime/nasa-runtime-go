package namapper

import (
	"context"
	"errors"

	"nasa/nalog"
	core "nasa/namapper-core"
	"nasa/natx"
)

const MaxQueryRows = 65536
const MaxQueryColumns = 1024

var ErrArgumentCount = errors.New("namapper: prepared argument count mismatch")
var ErrRowCapacity = errors.New("namapper: query row capacity exceeded")
var ErrColumnCapacity = errors.New("namapper: query column capacity exceeded")
var ErrQueryFailed = errors.New("namapper: MySQL query failed")

type QueryConfig[T any] struct {
	Method  string
	Nodes   []core.SQLNode
	MaxRows int
	Decode  func(Row) (T, error)
}

type Query[T any] struct {
	state *queryState[T]
}

type queryState[T any] struct {
	client  *clientState
	method  core.MapperMethod
	slot    int
	sql     string
	binds   int
	maximum int
	decode  func(Row) (T, error)
	faults  [7]nalog.EventGate
}

type queryFailure struct {
	stage string
	cause error
}

// NewQuery 业务作用：把静态MySQL prepared语句、结果类型和行数上限绑定到原来源及已声明的mandatory方法。
// 参数说明：
// - ctx：独立启动context，不得携带SQL作用域。
// - client：已经冻结实际MySQL来源的client，零值拒绝。
// - config：精确方法名、静态节点、1至MaxQueryRows行上限与必填同步解码器；闭包状态由宿主负责。
// 返回：不可变查询；方法领域、数据源、事务模式或模板与最终渲染不匹配时拒绝，不准备或执行远端SQL。
func NewQuery[T any](ctx context.Context, client *Client, config QueryConfig[T]) (*Query[T], error) {
	if ctx == nil || client == nil || client.state == nil || config.MaxRows < 1 || config.MaxRows > MaxQueryRows || config.Decode == nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	state := client.state
	if err := natx.RequireIndependentContext(ctx); err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	method, err := state.catalog.Lookup(config.Method)
	if err != nil {
		observePreparation(ctx, false)
		return nil, ErrMethodMismatch
	}
	description, err := method.Description()
	if err != nil || description.Driver != "mysql" || description.Datasource != state.identity.Name || description.TxMode != "mandatory" || description.Operation != "query" {
		observePreparation(ctx, false)
		return nil, ErrMethodMismatch
	}
	sqlText, binds, err := core.RenderMySQL(config.Nodes)
	if err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	if sqlText != description.SQLTemplate {
		observePreparation(ctx, false)
		return nil, ErrMethodMismatch
	}
	slot, err := method.Slot()
	if err != nil {
		return nil, ErrMethodMismatch
	}
	query := &Query[T]{state: &queryState[T]{
		client:  state,
		method:  method,
		slot:    slot,
		sql:     sqlText,
		binds:   binds,
		maximum: config.MaxRows,
		decode:  config.Decode,
	}}
	observePreparation(ctx, true)
	queryLogger.InfoContext(ctx, "MySQL Mapper query bound", "operation", "query_bound", "source_generation", state.identity.Generation, "method_slot", slot, "max_rows", config.MaxRows)
	return query, nil
}

// Run 业务作用：在原同源事务内执行静态prepared查询，收集有限强类型行并保持真实解码、关闭和诊断责任。
// 参数说明：
// - ctx：必须携带绑定Source的活跃事务，不创建事务或回退到默认池；调用方须在原作用域内等待本调用。
// - args：按占位符顺序提供的实际值，调用期间对象图须稳定；只复制外层参数列表，不插值SQL。
// 返回：完整独立结果切片，空集合合法；任一失败不返回部分行，嵌套失败使原事务只能回滚，成功不代表外层已提交。
func (q *Query[T]) Run(ctx context.Context, args []any) ([]T, error) {
	if ctx == nil || q == nil || q.state == nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	state := q.state
	return core.ObserveMapperCall(ctx, state.client.observer, state.method, func(ctx context.Context, scope *core.MapperCallScope) ([]T, error) {
		// 先确认已存在的原来源资格，随后Run只允许加入这笔事务，不能因mandatory缺失另建事务。
		if _, err := state.client.source.Conn(ctx); err != nil {
			state.observe(ctx, 0, 0, false)
			return nil, queryFailure{
				stage: "source",
				cause: err,
			}
		}
		var values []T
		entered := false
		err := state.client.source.Run(ctx, func(txCtx context.Context) (runErr error) {
			entered = true
			category := 6
			completed := false
			defer func() {
				if !completed {
					category = 6
				}
				state.observe(txCtx, category, len(values), completed && runErr == nil)
			}()
			// 内层先保留失败及rollback-only，再在仍被外层嵌套作用域持有的责任内输出诊断。
			innerEntered := false
			runErr = state.client.source.Run(txCtx, func(sqlCtx context.Context) error {
				innerEntered = true
				if len(args) != state.binds {
					category = 1
					return queryFailure{
						stage: "arguments",
						cause: ErrArgumentCount,
					}
				}
				frozenArgs := append([]any(nil), args...)
				conn, err := state.client.source.Conn(sqlCtx)
				if err != nil {
					category = 0
					return queryFailure{
						stage: "source",
						cause: err,
					}
				}
				if err := scope.SetPath(core.MapperCallDatabase); err != nil {
					return err
				}
				values, err = state.execute(sqlCtx, conn, frozenArgs, &category)
				return err
			})
			if !innerEntered {
				category = 0
			}
			completed = true
			return runErr
		})
		if !entered {
			state.observe(ctx, 0, 0, false)
		}
		if err != nil {
			return nil, err
		}
		return values[:len(values):len(values)], nil
	})
}

// execute 业务作用：在已批准的原连接上真实prepare、绑定、逐行解码并关闭结果与语句，错误不交付半个集合。
// 参数说明：
// - ctx：原事务context，取值、SQL、读取与收尾不刷新预算。
// - conn：已经由Source复验的原事务连接。
// - args：已经按实际绑定数冻结的外层参数副本。
// - category：保留固定失败阶段供资源退出后的诊断使用。
// 返回：全部行或真实原因；Rows和Stmt的Close返回及已进入Scan完成前不会退出。
func (s *queryState[T]) execute(ctx context.Context, conn natx.DBTX, args []any, category *int) (values []T, err error) {
	*category = 2
	statement, cause := conn.PrepareContext(ctx, s.sql)
	if cause != nil {
		return nil, queryFailure{
			stage: "prepare",
			cause: cause,
		}
	}
	defer func() {
		if cause := statement.Close(); cause != nil {
			*category = 5
			err = errors.Join(err, queryFailure{
				stage: "statement_close",
				cause: cause,
			})
		}
	}()
	rows, cause := statement.QueryContext(ctx, args...)
	if cause != nil {
		return nil, queryFailure{
			stage: "query",
			cause: cause,
		}
	}
	defer func() {
		if cause := rows.Close(); cause != nil {
			*category = 5
			err = errors.Join(err, queryFailure{
				stage: "rows_close",
				cause: cause,
			})
		}
	}()
	columns, cause := rows.Columns()
	if cause != nil {
		return nil, queryFailure{
			stage: "columns",
			cause: cause,
		}
	}
	if len(columns) > MaxQueryColumns {
		*category = 4
		return nil, queryFailure{
			stage: "column_limit",
			cause: ErrColumnCapacity,
		}
	}
	values = make([]T, 0, min(s.maximum, 64))
	for rows.Next() {
		if len(values) == s.maximum {
			*category = 4
			return nil, queryFailure{
				stage: "row_limit",
				cause: ErrRowCapacity,
			}
		}
		value, cause := decodeRow(rows, s.decode)
		if cause != nil {
			*category = 3
			return nil, queryFailure{
				stage: "decode",
				cause: cause,
			}
		}
		values = append(values, value)
	}
	if cause := rows.Err(); cause != nil {
		return nil, queryFailure{
			stage: "read",
			cause: cause,
		}
	}
	return values, nil
}

// Error 业务作用：普通查询错误只公开固定执行阶段，不展开SQL、参数或驱动和业务解码正文。
// 参数说明: 无。
// 返回：稳定阶段摘要。
func (e queryFailure) Error() string {
	return "namapper: MySQL query " + e.stage + " failed"
}

// Unwrap 业务作用：保留原事务、驱动和解码证据供业务显式处理，不依赖错误文本判断结果。
// 参数说明: 无。
// 返回：稳定查询失败类别与原原因；原原因可能含敏感数据，需由业务处理和脱敏。
func (e queryFailure) Unwrap() []error {
	return []error{
		ErrQueryFailed,
		e.cause,
	}
}

// GoString 业务作用：详细错误格式化同样不展开底层原因。
// 参数说明: 无。
// 返回：固定执行阶段摘要。
func (e queryFailure) GoString() string {
	return e.Error()
}

// String 业务作用：查询默认诊断不展开静态SQL、解码器或来源材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q Query[T]) String() string {
	return "namapper.Query"
}

// GoString 业务作用：详细格式化保持查询的业务材料不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q Query[T]) GoString() string {
	return q.String()
}
