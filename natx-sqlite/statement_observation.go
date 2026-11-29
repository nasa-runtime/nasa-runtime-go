package natxsqlite

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"nasa/nalog"
)

var ErrStatementObservation = errors.New("natx-sqlite: statement observation unavailable")

type StatementOutcome uint8

const (
	StatementOK StatementOutcome = iota + 1
	StatementError
	StatementCancelled
	StatementPanic
)

const StatementOutcomeCount = 4
const StatementBucketCount = 16
const StatementPrimaryErrorBuckets = 32
const DefaultStatementSlowMilliseconds uint64 = 1000
const MaxStatementSlowMilliseconds uint64 = 300000

var statementLatencyBounds = [...]time.Duration{
	500 * time.Microsecond,
	time.Millisecond,
	2500 * time.Microsecond,
	5 * time.Millisecond,
	10 * time.Millisecond,
	25 * time.Millisecond,
	50 * time.Millisecond,
	100 * time.Millisecond,
	250 * time.Millisecond,
	500 * time.Millisecond,
	time.Second,
	2500 * time.Millisecond,
	5 * time.Second,
	10 * time.Second,
	30 * time.Second,
}

type StatementDuration struct {
	Count       uint64
	Nanoseconds uint64
	Buckets     [StatementBucketCount]uint64
	Saturated   bool
}

type StatementStatistics struct {
	Open      uint64
	Completed [StatementOutcomeCount]uint64
	// ErrorsByPrimaryCode 细分已记录的 StatementError。0 为无原生码，31 汇总未单列的其它主码。
	ErrorsByPrimaryCode [StatementPrimaryErrorBuckets]uint64
	// ConstraintViolations 记录主键、唯一、外键、非空及 CHECK 这五种结构化约束结果。
	ConstraintViolations uint64
	Rows                 uint64
	DirectChanges        uint64
	TotalChanges         uint64
	Slow                 uint64
	Durations            [3]StatementDuration
	Saturated            bool
	Skipped              uint64
	SkippedSaturated     bool
}

type StatementObserver struct {
	state *statementObserverState
}

type StatementReader struct {
	state *statementObserverState
}

type statementObserverState struct {
	mu            sync.Mutex
	statistics    StatementStatistics
	fault         nalog.EventGate
	slowThreshold uint64
}

// NewStatementObserver 业务作用：为显式原生SQL调用建立无动态标签的固定观察单元，不绑定或持有数据库权限。
// 参数说明: 无。
// 返回：采用1000毫秒慢窗口阈值的独立纯内存观察器；不执行IO、安装全局状态或启动后台采集，使用者应按受信静态用途复用。
func NewStatementObserver() *StatementObserver {
	return &StatementObserver{state: &statementObserverState{
		slowThreshold: DefaultStatementSlowMilliseconds,
	}}
}

// NewStatementObserverWithSlowThreshold 业务作用：在开始观察前冻结原生慢窗口阈值，避免运行期配置变化重解释已经开始的尝试。
// 参数说明：
// - milliseconds：受信静态阈值，合法1至300000毫秒，边界相等也计为慢窗口。
// 返回：完整独立观察器；非法阈值返回nil和ErrStatementObservation，不执行IO或任何宿主回调。
func NewStatementObserverWithSlowThreshold(milliseconds uint64) (*StatementObserver, error) {
	if milliseconds < 1 || milliseconds > MaxStatementSlowMilliseconds {
		return nil, ErrStatementObservation
	}
	return &StatementObserver{state: &statementObserverState{
		slowThreshold: milliseconds,
	}}, nil
}

// Reader 业务作用：固定原观察域的独立只读入口，使公开观察器重赋值或来源关闭后仍可读取原执行历史。
// 参数说明: 无。
// 返回：只读句柄，不含Source、SQL、原生句柄或执行权限；nil或零值观察器拒绝。
func (o *StatementObserver) Reader() (*StatementReader, error) {
	if o == nil || o.state == nil {
		return nil, ErrStatementObservation
	}
	return &StatementReader{state: o.state}, nil
}

// SlowThresholdMilliseconds 业务作用：显式读取原观察域冻结的慢窗口判定基线，不把静态配置伪装成已经执行的事件。
// 参数说明: 无。
// 返回：原1至300000毫秒阈值；nil或零值读者拒绝，读取不授予SQL资格或改变历史。
func (r *StatementReader) SlowThresholdMilliseconds() (uint64, error) {
	if r == nil || r.state == nil {
		return 0, ErrStatementObservation
	}
	return r.state.slowThreshold, nil
}

// Snapshot 业务作用：读取单一原生观察域内部自洽的在途、完整终态与延迟分布，不触碰数据库。
// 参数说明: 无。
// 返回：独立值副本，完成数组按StatementOutcome减一索引，Durations依次为成功、失败及取消；nil或零值读者拒绝。
func (r *StatementReader) Snapshot() (StatementStatistics, error) {
	if r == nil || r.state == nil {
		return StatementStatistics{}, ErrStatementObservation
	}
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	return r.state.statistics, nil
}

// StatementLatencyBounds 业务作用：交付解释原生窗口非累计直方图所需的固定有限上界。
// 参数说明: 无。
// 返回：十五个独立升序上界，边界相等进入该桶，第十六桶表示超过最大上界，不接受请求动态扩容。
func StatementLatencyBounds() []time.Duration {
	return append([]time.Duration(nil), statementLatencyBounds[:]...)
}

// RunObserved 业务作用：在原连接实际业务prepare与原生收尾之间记录固定事实，观察不能扩大SQL资格或替代业务返回。
// 参数说明：
// - ctx：原请求取消与固定期限。
// - statement：原冻结单语句计划。
// - observer：可选固定观察器，nil或零值只关闭观察，公开重赋值不改绑本次调用。
// - report：可选本次独占输出，真实返回及异常展开结束前不得共享或访问。
// 返回：原Run结果和错误；编译前拒绝不造事件，原生成功与最终交付、事务提交分别保留。
func (o *ConnectionOwner) RunObserved(ctx context.Context, statement *Statement, observer *StatementObserver, report *StatementReport) (*SQLResult, error) {
	var state *statementObserverState
	if observer != nil {
		state = observer.state
	}
	return o.runStatement(ctx, statement, nil, nil, report, state)
}

// RunObserved 业务作用：在原借用与事务保护下观察真实原生窗口，映射或外层日志不伪装成原生占用。
// 参数说明：
// - ctx：原回调context及其派生context。
// - statement：原冻结计划及完整预算。
// - observer：可选原固定观察域，nil或零值不改变业务路径。
// - report：可选独占单次报告，调用实际结束前不得读写或共享。
// 返回：原Run结果与错误；异常和真实资源责任仍由原调用同步收口，未登记观察时业务仍执行一次。
func (c *Connection) RunObserved(ctx context.Context, statement *Statement, observer *StatementObserver, report *StatementReport) (*SQLResult, error) {
	var state *statementObserverState
	if observer != nil {
		state = observer.state
	}
	return c.runStatement(ctx, statement, report, state)
}

// RunObserved 业务作用：沿原来源取池或同源事务执行SQL，并把实际原生尝试计入显式固定观察域。
// 参数说明：
// - ctx：原请求、事务身份及固定预算。
// - statement：原不可变SQL计划。
// - observer：可选固定观察器，不因请求或SQL文本创建标签。
// - report：可选本次独占报告输出，不能在真实退出前并发读取。
// 返回：原Run结果和错误；取池、资格及无效计划拒绝均不登记原生事件，观察失败不阻止或重试业务。
func (s *DataSource) RunObserved(ctx context.Context, statement *Statement, observer *StatementObserver, report *StatementReport) (*SQLResult, error) {
	var state *statementObserverState
	if observer != nil {
		state = observer.state
	}
	return s.runStatement(ctx, statement, report, state)
}

// begin 业务作用：只在真实prepare边界登记原生在途，观察容量耗尽不能阻止已获业务权限的SQL。
// 参数说明: 无。
// 返回：登记成功为true；容量耗尽时饱和记录Skipped并返回false，不执行宿主或日志。
func (s *statementObserverState) begin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 观察计数边界不能成为业务准入门禁；只保留Skipped，SQL继续使用原先取得的资格。
	if s.statistics.Open == math.MaxUint64 {
		s.statistics.SkippedSaturated = statementObservationAdd(&s.statistics.Skipped, 1) || s.statistics.SkippedSaturated
		return false
	}
	s.statistics.Open++
	return true
}

// finish 业务作用：在原生函数及全部defer结束后一次发布完成事实并归还对应在途，不把执行影响量当成事务提交。
// 参数说明：
// - outcome：本包固定原生终态。
// - elapsed：同一原生窗口的完整非负纳秒。
// - failureCode：首个已固定的原生失败证据，可含受信扩展约束码，仅在实际错误终态下归入主码桶。
// - result：仅原生完整成功时可计入的独立完整结果。
// - rows：完整成功时按原缓冲或本次私有流计划取得的真实累计行数，不以空流缓冲冒充零行。
// 返回：累计保持饱和，非成功不登记部分行或影响量，单次快照中的计数和分布共同发布。
func (s *statementObserverState) finish(outcome StatementOutcome, elapsed uint64, failureCode uint32, result *SQLResult, rows uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stats := &s.statistics
	stats.Saturated = statementObservationAdd(&stats.Completed[outcome-1], 1) || stats.Saturated
	if outcome == StatementError {
		// 对扩展码只保留 SQLite 的低八位主码，与错误终态同次发布并限制长期标签基数。
		primary := min(int(failureCode&0xff), StatementPrimaryErrorBuckets-1)
		stats.Saturated = statementObservationAdd(&stats.ErrorsByPrimaryCode[primary], 1) || stats.Saturated
		// 触发器及其它扩展码与已知结构化约束共用主码，保留可区分的原结果，避免出口把两类合并成同一约束证据。
		if structuredStatementConstraint(failureCode) {
			stats.Saturated = statementObservationAdd(&stats.ConstraintViolations, 1) || stats.Saturated
		}
	}
	// 慢窗口描述真实原生占用，取消或异常已经占用的时间也不能因业务未成功而遗漏。
	if elapsed >= s.slowThreshold*uint64(time.Millisecond) {
		stats.Saturated = statementObservationAdd(&stats.Slow, 1) || stats.Saturated
	}
	status := 1
	if outcome == StatementOK {
		status = 0
		if result != nil {
			stats.Saturated = statementObservationAdd(&stats.Rows, rows) || stats.Saturated
			stats.Saturated = statementObservationAdd(&stats.DirectChanges, uint64(result.DirectChanges)) || stats.Saturated
			stats.Saturated = statementObservationAdd(&stats.TotalChanges, uint64(result.Changes)) || stats.Saturated
		}
	} else if outcome == StatementCancelled {
		status = 2
	}
	duration := &stats.Durations[status]
	bucket := 0
	for bucket < len(statementLatencyBounds) && elapsed > uint64(statementLatencyBounds[bucket]) {
		bucket++
	}
	duration.Saturated = statementObservationAdd(&duration.Buckets[bucket], 1) || duration.Saturated
	duration.Saturated = statementObservationAdd(&duration.Count, 1) || duration.Saturated
	duration.Saturated = statementObservationAdd(&duration.Nanoseconds, elapsed) || duration.Saturated
	stats.Saturated = stats.Saturated || duration.Saturated
	stats.Open--
}

// structuredStatementConstraint 业务作用：从 SQLite 扩展码识别能够明确映射到约束类别的实际执行结果。
// 参数说明：
// - code：原生边界固定的完整 SQLite 结果码。
// 返回：主键、唯一、外键、非空及 CHECK 约束为 true；缺少明确扩展码或其它错误为 false。
func structuredStatementConstraint(code uint32) bool {
	const primaryConstraint = 19
	const (
		check      = primaryConstraint | 1<<8
		foreignKey = primaryConstraint | 3<<8
		notNull    = primaryConstraint | 5<<8
		primaryKey = primaryConstraint | 6<<8
		unique     = primaryConstraint | 8<<8
	)
	switch code {
	case check, foreignKey, notNull, primaryKey, unique:
		return true
	default:
		return false
	}
}

// statementObservationAdd 业务作用：保持原生历史计数与纳秒总量单调，长期累计不能环绕成更小事实。
// 参数说明：
// - value：由原观察单元锁保护的累计位置。
// - delta：本次固定增量。
// 返回：超出uint64容量时保持最大值并true，否则累计后false。
func statementObservationAdd(value *uint64, delta uint64) bool {
	if delta > math.MaxUint64-*value {
		*value = math.MaxUint64
		return true
	}
	*value += delta
	return false
}

// executeStatementBackend 业务作用：等待真实原生函数及全部清理退出后收口自动提交写窗口并发布观察，异常原值继续传播且Goexit不伪装正常返回。
// 参数说明：
// - backend：原唯一物理窗口中的受信原生实现。
// - plan：原冻结业务计划。
// - budget：原固定预算、可选纯框架证据及原来源隔离登记，不向原生注入宿主观察回调。
// 返回：原完整结果、可能写入事实和固定错误；隔离代际先于观察发布，不遍历错误方法或修改业务原因。
func executeStatementBackend(backend statementBackend, plan *statementState, budget statementBudget) (result *SQLResult, mayWrite bool, err error) {
	var cacheWrite *cacheWriteFence
	if budget.connection != nil && budget.connection.file != nil && budget.connection.file.pool != nil && budget.connection.file.pool.cache != nil {
		budget.cacheWrite = &cacheWrite
	}
	if budget.evidence == nil && budget.cacheWrite == nil {
		return backend.execute(plan, budget)
	}
	finished := false
	defer func() {
		if !finished {
			cacheWrite.finish(true)
			budget.evidence.finish(false, StatementCancelled, nil)
		}
	}()
	returned := false
	var panicValue any
	func() {
		defer func() {
			if !returned {
				panicValue = recover()
			}
		}()
		result, mayWrite, err = backend.execute(plan, budget)
		returned = true
	}()
	if !returned {
		cacheWrite.finish(true)
		budget.evidence.finish(false, StatementPanic, nil)
		finished = true
		panic(panicValue)
	}
	outcome := StatementOK
	if err == context.Canceled || err == context.DeadlineExceeded {
		outcome = StatementCancelled
	} else if err != nil {
		outcome = StatementError
	}
	// 自动提交窗口在真实finalize与全部原生defer退出后推进，业务外层迟到失败不抹去已经发生的隔离事实。
	cacheWrite.finish(outcome != StatementOK)
	budget.evidence.finish(true, outcome, result)
	finished = true
	return result, mayWrite, err
}

// observeRegistration 业务作用：在原活动责任内记录固定观察降级及后续恢复，不在原生窗口或控制锁内调用日志。
// 参数说明：
// - connectionID：本次原连接的固定进程身份，不包含SQL材料。
// 返回：Skipped先保留再WARN，真实后续登记恢复INFO；无实际尝试或未启用观察时保持静默。
func (e *statementEvidence) observeRegistration(connectionID uint64) {
	if e == nil || e.observer == nil || !e.report.Attempted {
		return
	}
	if e.observed {
		if decision := e.observer.fault.Recovery(); decision.Emit {
			fileLogger.Info("SQLite native observation resumed", "operation", "statement_observation_recovered", "connection_id", connectionID, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	} else if decision := e.observer.fault.Failure(); decision.Emit {
		fileLogger.Warn("SQLite native observation capacity rejected", "operation", "statement_observation_rejected", "connection_id", connectionID, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
