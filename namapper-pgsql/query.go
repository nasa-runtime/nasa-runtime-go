package namapper_pgsql

import (
	"context"
	"errors"

	"nasa/nalog"
	core "nasa/namapper-core"
	"nasa/natx"
)

const MaxQueryRows = 65536
const MaxQueryColumns = 1024

var ErrArgumentCount = errors.New("namapper-pgsql: prepared argument count mismatch")
var ErrRowCapacity = errors.New("namapper-pgsql: query row capacity exceeded")
var ErrColumnCapacity = errors.New("namapper-pgsql: query column capacity exceeded")
var ErrQueryFailed = errors.New("namapper-pgsql: PostgreSQL query failed")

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
	scalar  bool
	mode    string
	decode  func(Row) (T, error)
	faults  [7]nalog.EventGate
}

type queryFailure struct {
	stage string
	cause error
}

// NewQuery 业务作用：把静态PostgreSQL prepared语句、结果类型、事务模式和行数上限冻结到原命名来源。
// 参数说明：
// - ctx：独立启动context，不得携带SQL作用域。
// - client：已经冻结实际PostgreSQL来源的client，零值拒绝。
// - config：精确方法名、静态节点、1至MaxQueryRows行上限与必填同步解码器；闭包状态由宿主负责。
// 返回：不可变查询；方法领域、数据源、事务模式或模板与最终渲染不匹配时拒绝，不准备或执行远端SQL。
func NewQuery[T any](ctx context.Context, client *Client, config QueryConfig[T]) (*Query[T], error) {
	return newQuery(ctx, client, config, false, "query")
}

// newQuery 业务作用：统一冻结集合、标量与逐行消费的实际来源、静态SQL和列形状，不在声明安装后另改映射策略。
// 参数说明：
// - ctx：独立启动context，不允许SQL作用域。
// - client：已经绑定原来源及目录的client。
// - config：受信方法、结构化节点、正行数上限与同步解码器。
// - scalar：是否在实际Next及解码前强制结果只有一列。
// - operation：本包固定的query或stream，避免把不同声明的身份混用。
// 返回：完整冻结的查询；资格、模板或容量失败时拒绝，不执行远端SQL。
func newQuery[T any](ctx context.Context, client *Client, config QueryConfig[T], scalar bool, operation string) (*Query[T], error) {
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
	if err != nil || description.Driver != "postgresql" || description.Datasource != state.identity.Name || description.Operation != operation {
		observePreparation(ctx, false)
		return nil, ErrMethodMismatch
	}
	if operation == "stream" && description.TxMode != "auto" {
		observePreparation(ctx, false)
		return nil, ErrMethodMismatch
	}
	switch description.TxMode {
	case "mandatory", "auto", "never":
	default:
		observePreparation(ctx, false)
		return nil, ErrMethodMismatch
	}
	sqlText, binds, err := core.RenderPostgres(config.Nodes)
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
		scalar:  scalar,
		mode:    description.TxMode,
		decode:  config.Decode,
	}}
	observePreparation(ctx, true)
	queryLogger.InfoContext(ctx, "PostgreSQL Mapper "+operation+" bound", "operation", operation+"_bound", "source_generation", state.identity.Generation, "method_slot", slot, "max_rows", config.MaxRows)
	return query, nil
}

// Run 业务作用：按冻结事务模式在原同源事务或原普通池执行prepared查询，保持有限结果、真实解码和关闭责任。
// 参数说明：
// - ctx：mandatory要求原同源事务，auto可在无SQL作用域时借用原池，never拒绝事务；不创建隐式事务或回退默认池。
// - args：按占位符顺序提供的实际值，调用期间对象图须稳定；只复制外层参数列表，不插值SQL。
// 返回：完整独立结果切片，空集合合法；失败无部分行，同源事务内保留rollback-only，池外失败不撤销已自动提交的副作用。
func (q *Query[T]) Run(ctx context.Context, args []any) ([]T, error) {
	return q.run(ctx, args, nil, nil, false, false)
}

// run 业务作用：在共同原来源和逻辑统计内执行集合查询，可选缓存仅包围已经取得普通连接的独立路径。
// 参数说明：
// - ctx：原调用预算与SQL作用域，不刷新期限。
// - args：完整prepared参数，仍由原门禁核对数量和实际值。
// - cache：可选冻结缓存执行者；原事务路径不调用它，不能共享未提交视图。
// - arguments：可选参数规范化，事务路径先持原独占槽，普通路径先持原来源借用；失败不产生SQL尝试。
// - first：只映射首行，其余响应由原Rows.Close收尾。
// - required：首行缺失是否使原事务只能回滚，独立路径只交付业务未命中。
// 返回：完整有界集合；错误无部分行，原Source责任覆盖缓存、解码、SQL及终态诊断。
func (q *Query[T]) run(ctx context.Context, args []any, cache func(context.Context, *core.MapperCallScope, *int, func() ([]T, error)) ([]T, error), arguments func(context.Context, []any) error, first, required bool) ([]T, error) {
	if ctx == nil || q == nil || q.state == nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	state := q.state
	var cacheBypass func()
	if cache != nil {
		cacheBypass = func() {
			state.client.recordCacheEvent(state.method, core.MapperCacheEventBypass)
		}
	}
	execute, pooled := state.execute, state.executePooled
	if first {
		execute = func(ctx context.Context, conn natx.DBTX, args []any, category *int) ([]T, error) {
			values, err := state.collect(ctx, conn, args, category, true)
			if err != nil {
				return nil, err
			}
			if required && len(values) == 0 {
				// 缺失必须在原事务嵌套范围内失败，不能先返回后再由外层包装追加未命中。
				*category = 7
				return nil, queryFailure{
					stage: "not_found",
					cause: ErrNotFound,
				}
			}
			return values, nil
		}
		pooled = func(ctx context.Context, conn *natx.Connection, args []any, category *int) ([]T, error) {
			return state.collectPooled(ctx, conn, args, category, true, required)
		}
	}
	values, err := runBound(ctx, boundCall[[]T]{
		client: state.client,
		method: state.method,
		binds:  state.binds,
		kind:   "query",
		driver: state.client.identity.Driver,
		mode:   state.mode,
		rows: func(values []T) uint64 {
			return uint64(len(values))
		},
		execute:     execute,
		pooled:      pooled,
		pooledCache: cache,
		cacheBypass: cacheBypass,
		arguments:   arguments,
		fail: func(stage string, cause error) error {
			return queryFailure{
				stage: stage,
				cause: cause,
			}
		},
		observe: func(ctx context.Context, category int, values []T, success bool, managedError bool) {
			state.observe(ctx, category, len(values), success, managedError)
		},
	}, args)
	if err != nil {
		return nil, err
	}
	return values[:len(values):len(values)], nil
}

// execute 业务作用：在已批准的原连接上真实prepare、绑定、逐行解码并关闭结果与语句，错误不交付半个集合。
// 参数说明：
// - ctx：原事务context，取值、SQL、读取与收尾不刷新预算。
// - conn：已经由Source复验的原事务连接。
// - args：已经按实际绑定数冻结的外层参数副本。
// - category：保留固定失败阶段供资源退出后的诊断使用。
// 返回：全部行或真实原因；Rows和Stmt的Close返回及已进入Scan完成前不会退出。
func (s *queryState[T]) execute(ctx context.Context, conn natx.DBTX, args []any, category *int) (values []T, err error) {
	return s.collect(ctx, conn, args, category, false)
}

// collect 业务作用：统一真实prepared查询、受控行映射及关闭责任，首行模式不让剩余行进入宿主解码器。
// 参数说明：
// - ctx：原事务context，各阶段不刷新预算。
// - conn：绑定Source复验后的原事务连接。
// - args：已冻结外层列表的prepared参数。
// - category：保存固定执行阶段，供事务保护生效后的观察使用。
// - first：是否只映射首行，其余响应仍由实际Rows.Close收尾。
// 返回：完整首行或有界集合；读取、解码或关闭失败不交付部分结果，原异常继续沿当前作用域退出。
func (s *queryState[T]) collect(ctx context.Context, conn natx.DBTX, args []any, category *int, first bool) (values []T, err error) {
	return readPrepared(ctx, conn, s.sql, args, category, func(rows queryRows) ([]T, error) {
		return s.collectRows(rows, category, first)
	})
}

// collectRows 业务作用：统一原事务与受管普通连接的列门禁、逐行解码和完整集合裁决，不掌握底层关闭权。
// 参数说明：
// - rows：由当前执行者持有并负责关闭的结果接口，不暴露给宿主映射器。
// - category：保留实际失败阶段，供作用域保护生效后观察。
// - first：是否只解码首行，不验证唯一性或修改服务器执行成本。
// 返回：完整首行或有界集合；任一读取、转换或容量失败不返回部分结果。
func (s *queryState[T]) collectRows(rows queryRows, category *int, first bool) (values []T, err error) {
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
	if s.scalar && len(columns) != 1 {
		// 单列声明必须先于Next和宿主转换确认，不能把额外列静默忽略为有效业务值。
		*category = 3
		return nil, queryFailure{
			stage: "scalar_columns",
			cause: ErrScalarColumns,
		}
	}
	capacity := min(s.maximum, 64)
	if first {
		capacity = 1
	}
	values = make([]T, 0, capacity)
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
		if first {
			break
		}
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
	return "namapper-pgsql: PostgreSQL query " + e.stage + " failed"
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
	return "namapper_pgsql.Query"
}

// GoString 业务作用：详细格式化保持查询的业务材料不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q Query[T]) GoString() string {
	return q.String()
}
