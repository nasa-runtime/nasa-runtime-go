package namappersqlite

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"nasa/nalog"
	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type FailureStage uint8

const (
	StageSource FailureStage = iota
	StageArguments
	StageStatement
	StageMapping
	StageNotFound
	StageContext
	StageDeadline
	StageInterrupted
	StageConsumer
	StageAffectedLimit
	StageTotalLimit
	StageCacheLoad
	StageCacheEncode
	StageCacheDecode
	StageCacheRewrite
	StageCacheResult
	StageCacheStale
	StagePlanning
)

type QueryError struct {
	Stage  FailureStage
	cause  error
	native NativeFailure
}

type QueryConfig[T any] struct {
	Method  string
	Nodes   []core.SQLNode
	Options sqlite.StatementOptions
	Decode  func(context.Context, Row) (T, error)
}

type Query[T any] struct {
	state *queryState[T]
}

type queryDelivery[T any] struct {
	first    bool
	required bool
	each     bool
	stream   bool
	consume  func(context.Context, T) error
}

type queryState[T any] struct {
	client      *clientState
	method      core.MapperMethod
	sql         string
	binds       int
	slot        int
	requirement sqlite.TransactionRequirement
	options     sqlite.StatementOptions
	decode      func(context.Context, Row) (T, error)
	policy      queryPolicy
	native      sqlite.StatementObserver
	dynamic     *dynamicQueryPlan
	faults      [18]nalog.EventGate
}

type queryContext struct {
	context.Context
	maximum  time.Time
	once     sync.Once
	deadline time.Time
}

// NewQuery 业务作用：把只读SQL节点、原来源、方法传播模式及同步业务映射冻结到同一静态声明。
// 参数说明：
// - ctx：独立启动context，不允许任何受管SQL域。
// - client：固定原SQLite来源与目录的client，不能按名称替换。
// - config：精确方法名、基础SQL节点、完整正预算、Write=false及必填映射函数。
// 返回：完整不可变查询；领域、模板、预算或传播模式不符拒绝，不prepare或执行SQL。
func NewQuery[T any](ctx context.Context, client *Client, config QueryConfig[T]) (*Query[T], error) {
	return newQuery(ctx, client, config, queryPolicy{})
}

// newQuery 业务作用：共同冻结原来源、静态query或stream身份及列数/写入合同，避免适配器在宿主边界之后才追加结果权限。
// 参数说明：
// - ctx：独立准备context，来源检查在原Source真实frame内执行。
// - client：已固定来源与方法目录。
// - config：受信SQL节点、精确方法、完整读写预算及同步行映射。
// - policy：普通只读、stream、单列或mandatory写返回合同，包含结果门禁所需固定上限。
// 返回：原来源和声明均成立时交付不可变查询，不执行SQL或接管来源owner。
func newQuery[T any](ctx context.Context, client *Client, config QueryConfig[T], policy queryPolicy) (*Query[T], error) {
	if ctx == nil || client == nil || client.state == nil || config.Decode == nil || config.Options.Write != policy.write || policy.write && (policy.affected == 0 || policy.total == 0) {
		observePreparation(false)
		return nil, ErrInvalid
	}
	state, options, decode := client.state, config.Options, config.Decode
	if _, err := sqlite.NewStatement("SELECT 1", nil, options); err != nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	method, err := state.catalog.Lookup(config.Method)
	if err != nil {
		observePreparation(false)
		return nil, ErrMethodMismatch
	}
	description, err := method.Description()
	operation := "query"
	if policy.stream {
		operation = "stream"
	}
	if err != nil || description.Driver != "sqlite" || description.Datasource != state.identity.Name || description.Operation != operation {
		observePreparation(false)
		return nil, ErrMethodMismatch
	}
	text, binds, err := core.RenderSQLite(config.Nodes)
	if err != nil {
		observePreparation(false)
		return nil, err
	}
	if text != description.SQLTemplate {
		observePreparation(false)
		return nil, ErrMethodMismatch
	}
	// 写返回只能在明确原事务中处理完整结果，不能以自动提交在映射失败前留下无法撤回的写入。
	if policy.write && (description.TxMode != "mandatory" || dmlOperation(text) == "") {
		observePreparation(false)
		return nil, ErrMethodMismatch
	}
	requirement := sqlite.TransactionOptional
	switch description.TxMode {
	case "auto":
	case "mandatory":
		requirement = sqlite.TransactionRequired
	case "never":
		requirement = sqlite.TransactionForbidden
	default:
		observePreparation(false)
		return nil, ErrMethodMismatch
	}
	slot, err := method.Slot()
	if err != nil {
		return nil, ErrMethodMismatch
	}
	native := state.native.observers[slot]
	if _, err := state.source.CheckTransactionScope(ctx, sqlite.TransactionForbidden); err != nil {
		observePreparation(false)
		return nil, err
	}
	query := &Query[T]{state: &queryState[T]{
		client:      state,
		method:      method,
		sql:         text,
		binds:       binds,
		slot:        slot,
		requirement: requirement,
		options:     options,
		decode:      decode,
		policy:      policy,
		native:      native,
	}}
	observePreparation(true)
	boundOperation := "query_bound"
	if policy.stream {
		boundOperation = "stream_query_bound"
	}
	mapperLogger.Info("SQLite Mapper query bound", "operation", boundOperation, "source_id", state.identity.OwnerID, "method_slot", slot, "max_rows", options.MaxRows)
	return query, nil
}

// Run 业务作用：在原受管执行回调内完整查询并映射为独立业务集合，不把解码或诊断移到Source责任之外。
// 参数说明：
// - ctx：方法冻结的auto/mandatory/never资格与原取消，所有阶段取更早固定期限。
// - args：静态查询按结构绑定顺序提供，动态查询按原Build业务输入合同提供显式SQLValue；对象图在调用期间须稳定，不做宿主隐式转换。
// 返回：完整业务集合，空集合合法；失败无部分值，原活跃域在观察前已拒绝，不自动重试或创建事务。
func (q *Query[T]) Run(ctx context.Context, args []sqlite.SQLValue) ([]T, error) {
	return q.run(ctx, args, queryDelivery[T]{})
}

// One 业务作用：只映射完整查询结果的首行，缺失必须在原执行域内保留失败而非在返池后追加。
// 参数说明：
// - ctx：原请求及方法传播资格。
// - args：原静态绑定或动态Build业务输入组的有序显式SQLite值。
// 返回：首个业务值；未命中ErrNotFound并保护原事务，不验证唯一性，全部原生行仍须完整消费及预算核对。
func (q *Query[T]) One(ctx context.Context, args []sqlite.SQLValue) (T, error) {
	values, err := q.run(ctx, args, queryDelivery[T]{
		first:    true,
		required: true,
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return values[0], nil
}

// Optional 业务作用：读取可缺失首行，合法空结果不转为事务失败。
// 参数说明：
// - ctx：原请求及方法传播资格。
// - args：原静态绑定或动态Build业务输入组的有序显式SQLite值。
// 返回：存在时值与true，空时零值与false；任何真实执行或映射失败不交付部分值。
func (q *Query[T]) Optional(ctx context.Context, args []sqlite.SQLValue) (T, bool, error) {
	values, err := q.run(ctx, args, queryDelivery[T]{
		first: true,
	})
	if err != nil || len(values) == 0 {
		var zero T
		return zero, false, err
	}
	return values[0], true, nil
}

// ForEach 业务作用：在原执行域内逐行映射和同步消费完整有界原生缓冲结果，不另行积累业务T集合。
// 参数说明：
// - ctx：原请求与方法事务资格，原总期限同时覆盖完整消费。
// - args：稳定有序的静态绑定或动态Build业务输入SQLValue，完整原生结果预算通过后才进入第一个消费回调。
// - consume：必填同步业务消费，Row在调用前已封闭；不得把异步工作误认为本回调已完成。
// 返回：全部消费成功才nil；空结果合法，消费失败先撤权并保留原域失败，已发生业务副作用不能据此推断已撤回。
func (q *Query[T]) ForEach(ctx context.Context, args []sqlite.SQLValue, consume func(context.Context, T) error) error {
	_, err := q.run(ctx, args, queryDelivery[T]{
		each:    true,
		consume: consume,
	})
	return err
}

// run 业务作用：捕获原查询状态并用同一受管回调覆盖参数冻结、SQL、映射和终态观察，任何失败先撤权再日志。
// 参数说明：
// - ctx：原context，宿主方法由Source真实frame保护。
// - args：原有序参数，运行期间对象图不得变化。
// - delivery：固定本次集合、首行或同步逐行交付方式，消费函数在宿主context之前捕获。
// 返回：完整结果；回调外的来源拒绝也保持固定错误摘要，不遍历宿主错误链。
func (q *Query[T]) run(ctx context.Context, args []sqlite.SQLValue, delivery queryDelivery[T]) ([]T, error) {
	return q.runCached(ctx, args, delivery, nil, nil)
}

// runCached 业务作用：在进入宿主context之前捕获原声明和可选缓存，逻辑观察保持覆盖同一次Source责任。
// 参数说明：
// - ctx：原请求预算及传播资格。
// - args：稳定有序的显式SQLite参数。
// - delivery：本次固定交付方式。
// - cache：可选原集合缓存声明，nil保持普通查询的执行路径。
// - argumentPlan：仅受检参数入口使用的原声明快照，nil保持原SQLValue路径。
// 返回：完整结果或固定阶段错误；缓存不另建来源借用、事务或后台加载责任。
func (q *Query[T]) runCached(ctx context.Context, args []sqlite.SQLValue, delivery queryDelivery[T], cache *cachedQueryState[T], argumentPlan *core.CacheSQLArguments) ([]T, error) {
	if q == nil || q.state == nil || ctx == nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	state := q.state
	bound := &queryContext{
		Context: ctx,
		maximum: time.Now().Add(state.options.Timeout),
	}
	return observeCall(state.client.calls, state.method, func(scope *core.MapperCallScope) ([]T, core.MapperCallOutcome, error) {
		values, err := state.execute(bound, args, delivery, scope, cache, argumentPlan)
		return values, queryCallOutcome(err), err
	})
}

// execute 业务作用：在原Source frame内完成查询与交付，并让逻辑观察覆盖实际context、映射、消费和同步收尾。
// 参数说明：
// - bound：方法入场已经固定的总预算，不从观察正文重新起算。
// - args：原稳定SQLValue参数图。
// - delivery：原固定交付方式和同步消费函数。
// - call：原逻辑观察scope，nil时仍严格执行原Source流程并只在其中诊断观察降级。
// - cache：可选固定集合缓存，仅原来源接纳后才访问后端，事务中直接执行原SQL。
// - argumentPlan：可选原规范参数快照，只能与原缓存声明共同使用并在Source内复验来源身份。
// 返回：完整业务值和原错误；逻辑分类只读取明确阶段，不遍历宿主原因。
func (state *queryState[T]) execute(bound *queryContext, args []sqlite.SQLValue, delivery queryDelivery[T], call *core.MapperCallScope, cache *cachedQueryState[T], argumentPlan *core.CacheSQLArguments) ([]T, error) {
	operation := "query"
	if state.policy.stream {
		operation = "stream"
	}
	stage := StageSource
	var values []T
	mapped := 0
	entered, callbackFailed := false, false
	var nativeReport sqlite.StatementReport
	var cached cachedDelivery
	err := state.client.source.WithExecution(bound, state.requirement, func(scopeContext context.Context, connection *sqlite.Connection) (cause error) {
		entered = true
		bodyReturned, observed := false, false
		nativeObserved := false
		defer func() {
			if !observed {
				connection.Reject()
			}
			defer func() {
				if !bodyReturned {
					state.observe(StageInterrupted, false, 0, classifyNativeFailure(nativeReport.FailureCode))
				}
			}()
			if !nativeObserved {
				nativeObserved = true
				state.client.observeNativeCompletion(operation, state.slot, state.method, nativeReport)
			}
		}()
		state.client.calls.observeRegistration(call != nil, state.client.identity.OwnerID)
		// 行访问只接受私有标准cancelCtx，避免任何宿主context函数进入行锁或越过原Source责任。
		mappingContext, cancel := context.WithCancel(scopeContext)
		defer cancel()
		stage = StageArguments
		if delivery.each && delivery.consume == nil {
			stage, cause = StageConsumer, ErrInvalid
		} else if delivery.stream && state.policy.write {
			// 写返回须先核对完整影响量才能交付，不能把该合同提升为可能先交付再失败的只读游标。
			cause = ErrInvalid
		} else if argumentPlan != nil && cache == nil {
			// 规范参数身份只由本次原缓存声明裁决，不能把该数据快照作为普通查询的新执行权。
			cause = ErrInvalid
		} else if argumentPlan == nil && (state.dynamic == nil && len(args) != state.binds || state.dynamic != nil && len(args) > state.dynamic.maximum) {
			cause = ErrArgumentCount
		} else {
			var statement *sqlite.Statement
			var field string
			parameters := args
			if cache != nil {
				if argumentPlan == nil {
					parameters, field, cause = cache.arguments(args)
				} else {
					parameters, field, cause = cache.argumentPlan(argumentPlan)
				}
			}
			if cause == nil {
				if state.dynamic == nil {
					statement, cause = sqlite.NewStatement(state.sql, parameters, state.options)
				} else {
					statement, cause = state.prepareDynamic(mappingContext, parameters, &stage)
				}
			}
			if cause == nil {
				load := func() ([]T, *sqlite.SQLResult, error) {
					stage = StageStatement
					if call != nil {
						_ = call.SetPath(core.MapperCallDatabase)
					}
					if delivery.stream {
						var cause error
						if state.policy.stream {
							cause = state.observeStream(mappingContext, connection, statement, delivery.consume, &stage, &mapped, &nativeReport)
						} else {
							cause = state.streamRows(mappingContext, connection, statement, delivery.consume, nil, &stage, &mapped, &nativeReport)
						}
						return nil, nil, cause
					}
					// 物理事件只由原生prepare边界登记，只读资格和缓存命中不构成业务SQL尝试。
					result, err := connection.RunObserved(mappingContext, statement, &state.native, &nativeReport)
					if err != nil {
						return nil, nil, err
					}
					stage = StageMapping
					values, mapped, err = state.collect(mappingContext, result, delivery, &stage)
					if err == ErrNotFound && stage != StageConsumer {
						stage = StageNotFound
					}
					if err != nil {
						// 业务映射或必需缺失已失败，先撤销原执行资格，再把结果交给上层缓存及其同步诊断。
						connection.Reject()
					}
					return values, result, err
				}
				if cache == nil {
					values, _, cause = load()
				} else {
					values, cause = cache.execute(mappingContext, connection, statement, call, field, &stage, &cached, load)
					if cause == nil {
						mapped = len(values)
					}
				}
			}
		}
		if cause == nil {
			cause = mappingContext.Err()
		}
		if cause == context.Canceled || cause == context.DeadlineExceeded {
			stage = StageContext
			if cause == context.DeadlineExceeded {
				stage = StageDeadline
			}
		} else if stage == StageStatement {
			if execution, ok := cause.(*sqlite.ExecutionError); ok {
				// 名义原生错误只携带固定类别，不为诊断遍历宿主解码错误链。
				if execution.Unwrap() == context.DeadlineExceeded {
					stage = StageDeadline
				} else if execution.Unwrap() == context.Canceled {
					stage = StageContext
				}
			}
		}
		if cause != nil {
			// 原借用或事务先失去资格，宿主观察与错误对象不能让失败重新获得提交权。
			connection.Reject()
		}
		// 单次标记先于任意诊断，日志异常展开不得重复消耗同一原生窗口许可；总预算仍在后面复验。
		nativeObserved = true
		state.client.observeNativeCompletion(operation, state.slot, state.method, nativeReport)
		bodyReturned = true
		state.observe(stage, cause == nil, mapped, classifyNativeFailure(nativeReport.FailureCode))
		if cause == nil {
			if late := mappingContext.Err(); late != nil {
				stage, cause = StageContext, late
				if late == context.DeadlineExceeded {
					stage = StageDeadline
				}
				connection.Reject()
				state.observe(stage, false, 0, classifyNativeFailure(nativeReport.FailureCode))
			}
		}
		// 宿主诊断可能跨越真实写窗口，最后纯内存复验不能把旧命中当作当前可复用结果，也不能重放已开始的SQL。
		if cause == nil && !cached.valid() {
			stage, cause = StageCacheStale, ErrCacheGenerationChanged
			connection.Reject()
			state.observe(stage, false, 0, classifyNativeFailure(nativeReport.FailureCode))
		}
		callbackFailed = cause != nil
		observed = true
		return cause
	})
	if err != nil {
		if !entered || !callbackFailed {
			stage = StageSource
			// 来源门禁与最终交付由原Source frame记录，不在其归还责任后追加可能阻塞的宿主日志。
		}
		return nil, &QueryError{
			Stage:  stage,
			cause:  err,
			native: classifyNativeFailure(nativeReport.FailureCode),
		}
	}
	return values[:len(values):len(values)], nil
}

// collect 业务作用：把完整物化的原生Go结果顺序映射或同步消费，行令牌先封闭再交付业务值，不积累消费模式的T集合。
// 参数说明：
// - ctx：私有标准取消context，不延长SQL和映射总期限。
// - result：原受检完整结果，所有statement已经真实finalize，不含原生借用内存。
// - delivery：本次固定结果交付方式与同步消费函数。
// - stage：保存映射或消费阶段，诊断不需要遍历宿主错误。
// 返回：完整集合或首行及实际成功交付行数；消费模式不积累T，失败无部分集合但先前消费副作用可能已发生。
func (s *queryState[T]) collect(ctx context.Context, result *sqlite.SQLResult, delivery queryDelivery[T], stage *FailureStage) ([]T, int, error) {
	if result == nil {
		return nil, 0, ErrInvalid
	}
	if s.policy.write {
		// 先核对完整写入事实与RETURNING列，再交付任何映射；超限后由原调用先撤权，外层必须真实回滚。
		if result.ReadOnly || len(result.Columns) == 0 || result.DirectChanges < 0 || result.Changes < result.DirectChanges {
			return nil, 0, ErrReturningResult
		}
		if uint64(result.DirectChanges) > s.policy.affected {
			*stage = StageAffectedLimit
			return nil, 0, ErrAffectedCapacity
		}
		if uint64(result.Changes) > s.policy.total {
			*stage = StageTotalLimit
			return nil, 0, ErrTotalChangesCapacity
		}
	} else if !result.ReadOnly {
		return nil, 0, ErrInvalid
	}
	// 列合同先于空行和解码裁决，不能因没有调用Decode就把空多列查询当成合法标量结果。
	if s.policy.columns != 0 && len(result.Columns) != s.policy.columns {
		return nil, 0, ErrScalarColumn
	}
	if len(result.Rows) == 0 && delivery.required {
		return nil, 0, ErrNotFound
	}
	count := len(result.Rows)
	if delivery.first {
		count = min(count, 1)
	}
	var values []T
	if !delivery.each {
		values = make([]T, 0, count)
	}
	mapped := 0
	deadline, bounded := ctx.Deadline()
	for _, row := range result.Rows[:count] {
		*stage = StageMapping
		if err := ctx.Err(); err != nil {
			return nil, mapped, err
		}
		value, err := decodeRow(ctx, result.Columns, row, s.decode)
		if err != nil {
			return nil, mapped, err
		}
		if delivery.each {
			*stage = StageConsumer
			// 解码期间也可能耗尽总预算；先按已固定期限和标准取消树复验，不能继续开放下一业务副作用。
			if err := ctx.Err(); err != nil {
				return nil, mapped, err
			}
			if bounded && !time.Now().Before(deadline) {
				return nil, mapped, context.DeadlineExceeded
			}
			// 行访问权已封闭，业务消费只持有独立T；真实回调及其defer仍在原Source和事务责任之内。
			if err := delivery.consume(ctx, value); err != nil {
				return nil, mapped, err
			}
		} else {
			values = append(values, value)
		}
		mapped++
	}
	return values, mapped, nil
}

// Deadline 业务作用：在Source已经登记责任的边界首次固定方法的原更早请求期限，后续调用不续期或再次进入宿主Deadline。
// 参数说明: 无。
// 返回：方法开始起算的固定总期限与原请求更早值，总是存在。
func (c *queryContext) Deadline() (time.Time, bool) {
	c.once.Do(func() {
		c.deadline = c.maximum
		if parent, exists := c.Context.Deadline(); exists && parent.Before(c.deadline) {
			c.deadline = parent
		}
	})
	return c.deadline, true
}

// Err 业务作用：方法总期限覆盖取池、SQL、结果和Source终态日志，宿主错误只收敛为固定取消而不遍历材料。
// 参数说明: 无。
// 返回：仍有效时nil，原取消或固定期限到期时对应标准错误。
func (c *queryContext) Err() error {
	if err := c.Context.Err(); err != nil {
		if err == context.DeadlineExceeded {
			return context.DeadlineExceeded
		}
		return context.Canceled
	}
	deadline, _ := c.Deadline()
	if !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// Error 业务作用：默认查询错误不展开SQL、绑定值、文件路径或宿主解码材料。
// 参数说明: 无。
// 返回：固定摘要，阶段由显式Stage表达。
func (e *QueryError) Error() string {
	return "namapper-sqlite: query failed"
}

// GoString 业务作用：详细格式化同样保持查询原因私有。
// 参数说明: 无。
// 返回：固定摘要。
func (e *QueryError) GoString() string {
	return e.Error()
}

// LogValue 业务作用：结构化日志不自动遍历宿主错误或SQL材料。
// 参数说明: 无。
// 返回：固定摘要。
func (e *QueryError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// Unwrap 业务作用：允许业务显式识别固定查询失败及原取消、作用域或解码原因，框架日志不遍历该链。
// 参数说明: 无。
// 返回：固定类别与原原因；原宿主原因可能含敏感材料，nil接收者为空。
func (e *QueryError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return []error{
		ErrQueryFailed,
		e.cause,
	}
}

// String 业务作用：默认查询展示不展开静态模板、原来源或解码器。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q Query[T]) String() string {
	return "namappersqlite.Query"
}

// GoString 业务作用：详细查询格式化同样保护业务材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q Query[T]) GoString() string {
	return q.String()
}

// LogValue 业务作用：结构化日志不自动展开查询模板或闭包。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q Query[T]) LogValue() slog.Value {
	return slog.StringValue(q.String())
}
