package namapper_core

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

type MapperStreamOutcome uint8

const (
	MapperStreamCompleted MapperStreamOutcome = iota + 1
	MapperStreamStopped
	MapperStreamError
	MapperStreamCancelled
	MapperStreamPanic
)

const MapperStreamOutcomeCount = 5

// MapperStreamLifetimeBucketCount包含十一固定有限生命周期上界及末尾无限桶。
const MapperStreamLifetimeBucketCount = 12

var mapperStreamLifetimeBounds = [...]time.Duration{
	100 * time.Millisecond,
	500 * time.Millisecond,
	time.Second,
	2500 * time.Millisecond,
	5 * time.Second,
	10 * time.Second,
	30 * time.Second,
	time.Minute,
	5 * time.Minute,
	15 * time.Minute,
	time.Hour,
}

var ErrMapperStreamClosed = errors.New("namapper-core: stream observation closed")
var ErrMapperStreamUnjoined = errors.New("namapper-core: stream consumer work not joined")
var ErrMapperStreamInterrupted = errors.New("namapper-core: stream consumer exited abnormally")

// MapperStreamReport是同一次完成的独立流事实；Lifetime等于Active与Consumer之和，慢判定只使用Active。
type MapperStreamReport struct {
	Observed                  bool
	Method                    MapperMethod
	Outcome                   MapperStreamOutcome
	Rows                      uint64
	HasFirstRow               bool
	TimeToFirstRow            time.Duration
	Lifetime                  time.Duration
	Active                    time.Duration
	Consumer                  time.Duration
	Slow                      bool
	SlowThresholdMilliseconds uint64
	Saturated                 bool
}

type MapperStreamSnapshot struct {
	Method                    MapperMethod
	Open                      uint64
	Completed                 [MapperStreamOutcomeCount]uint64
	Rows                      uint64
	Slow                      uint64
	SlowThresholdMilliseconds uint64
	TimeToFirstRow            MapperCallDuration
	Lifetimes                 [3]MapperCallDuration
	Active                    [3]MapperCallDuration
	Consumers                 [3]MapperCallDuration
	Saturated                 bool
}

type MapperStreamObserver struct {
	state *mapperStreamObserverState
}

type mapperStreamObserverState struct {
	catalog *mapperMethodCatalogState
	cells   []mapperStreamCell
}

type mapperStreamCell struct {
	mu            sync.Mutex
	open          uint64
	completed     [MapperStreamOutcomeCount]uint64
	rows          uint64
	slow          uint64
	slowThreshold uint64
	first         MapperCallDuration
	lifetimes     [3]MapperCallDuration
	active        [3]MapperCallDuration
	consumers     [3]MapperCallDuration
	saturated     bool
}

// MapperStreamScope只接收同步行交付，不授予连接、驱动或关闭权限。
type MapperStreamScope struct {
	state *mapperStreamScopeState
}

type mapperStreamScopeState struct {
	mu         sync.Mutex
	pending    sync.WaitGroup
	active     bool
	delivering bool
	failure    error
	violated   bool
	start      time.Time
	cell       *mapperStreamCell
	rows       uint64
	first      uint64
	hasFirst   bool
	consumers  uint64
	saturated  bool
}

// NewMapperStreamObserver 业务作用：按原目录预留逐行执行的固定观测单元，不用请求或SQL生成动态标签。
// 参数说明：
// - catalog：已经冻结的原目录，只有Operation为stream的方法允许开始流观察。
// 返回：采用1000毫秒活跃慢执行基线的独立观测域，空目录合法；不访问数据库、不安装全局状态或后台任务。
func NewMapperStreamObserver(catalog *MapperMethodCatalog) (*MapperStreamObserver, error) {
	if catalog == nil || catalog.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	return NewMapperStreamObserverWithSlowThresholds(catalog, nil)
}

// NewMapperStreamObserverWithSlowThresholds 业务作用：按原目录冻结流观察及慢执行门禁，消费者处理不进入慢执行判定。
// 参数说明：
// - catalog：原静态方法目录，只有stream方法能开始执行观察。
// - thresholds：可选原目录阈值，nil使用1000毫秒默认，非nil身份不符拒绝。
// 返回：独立流观察域，不创建游标或输出慢日志，方法阈值在执行前冻结。
func NewMapperStreamObserverWithSlowThresholds(catalog *MapperMethodCatalog, thresholds *MapperSlowThresholds) (*MapperStreamObserver, error) {
	if catalog == nil || catalog.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	values, err := mapperSlowValues(catalog, thresholds)
	if err != nil {
		return nil, err
	}
	state := &mapperStreamObserverState{
		catalog: catalog.state,
		cells:   make([]mapperStreamCell, len(catalog.state.methods)),
	}
	for i, value := range values {
		state.cells[i].slowThreshold = value
	}
	return &MapperStreamObserver{state: state}, nil
}

// ObserveMapperStream 业务作用：持有真实流执行到消费及关闭结束，独立计量首行、消费者和其余占用，不改变数据库观察语义。
// 参数说明：
// - ctx：适配器已经准入的原执行预算；本入口不重复取消预检或取得连接。
// - observer：原目录的独立流观测域。
// - method：属于同一原目录且Operation为stream的精确身份。
// - action：等待真实读取、消费、Rows及Stmt关闭后返回；失败分类前由适配器保留事务或连接保护。
// 返回：正文原值及原原因，额外的未等待消费事实合并交付；panic保持原值，Goexit在实际退出后记取消。
func ObserveMapperStream[T any](ctx context.Context, observer *MapperStreamObserver, method MapperMethod, action func(context.Context, *MapperStreamScope) (T, MapperStreamOutcome, error)) (T, error) {
	value, _, err := ObserveMapperStreamWithReport(ctx, observer, method, action)
	return value, err
}

// ObserveMapperStreamWithReport 业务作用：在原流累计发布后交付同一完成时刻的活跃、消费者及部分行事实，供日志使用原慢判定。
// 参数说明：
// - ctx：适配器已经准入的原context，本入口不重复取消预检或获取连接。
// - observer：原静态目录的独立流观察域。
// - method：原目录中Operation为stream的精确方法。
// - action：真实读取、同步消费与Rows/Stmt关闭范围，分类前由适配器保留原控制域的失败保护。
// 返回：原值、独立报告及原原因；入口拒绝报告为零，未等待消费仍须排干；panic与Goexit不正常返回报告且保持原终态。
func ObserveMapperStreamWithReport[T any](ctx context.Context, observer *MapperStreamObserver, method MapperMethod, action func(context.Context, *MapperStreamScope) (T, MapperStreamOutcome, error)) (value T, report MapperStreamReport, err error) {
	value, err = ObserveMapperStreamIntoReport(ctx, observer, method, &report, action)
	return value, report, err
}

// ObserveMapperStreamIntoReport 业务作用：在原流封口且消费者与defer真实排干后写入终态及活跃时长，供外层收尾在异常展开时读取。
// 参数说明：
// - ctx：已准入的原执行context，本入口不取连接或重复取消预检。
// - observer：原静态目录的独立流观察域。
// - method：原目录中Operation为stream的方法身份。
// - report：本调用独占的非nil输出位置；入口清零，执行或展开未结束前不能并发访问或与其它调用共享。
// - action：真实读取、同步消费及Rows/Stmt关闭正文，失败分类前由适配器保留控制域保护。
// 返回：原值及原原因，未等待的消费者仍须排干；累计先于报告写入，panic原值与Goexit传播，异常报告仍含部分行和排除消费者的Active。
func ObserveMapperStreamIntoReport[T any](ctx context.Context, observer *MapperStreamObserver, method MapperMethod, report *MapperStreamReport, action func(context.Context, *MapperStreamScope) (T, MapperStreamOutcome, error)) (value T, err error) {
	if report == nil {
		return value, ErrMapperObservationInvalid
	}
	// 旧报告不是本次执行证据，必须在任何资格拒绝之前清空，防止外层收尾重复处理。
	*report = MapperStreamReport{}
	if ctx == nil || observer == nil || observer.state == nil || action == nil {
		return value, ErrMapperObservationInvalid
	}
	state := observer.state
	if method.catalog != state.catalog || method.index < 0 || method.index >= len(state.cells) || state.catalog.methods[method.index].Operation != "stream" {
		return value, ErrMapperObservationInvalid
	}
	cell := &state.cells[method.index]
	cell.mu.Lock()
	if cell.open == math.MaxUint64 {
		cell.mu.Unlock()
		return value, ErrMapperObservationInvalid
	}
	cell.open++
	cell.mu.Unlock()
	scope := &mapperStreamScopeState{
		active: true,
		start:  time.Now(),
		cell:   cell,
	}
	finished := false
	defer func() {
		if !finished {
			// 先禁止新交付并等待已进入消费者退出，再发布取消与同一次Active，不能以预算到期代替排干。
			sealMapperStream(scope)
			*report = finishMapperStream(cell, scope, MapperStreamCancelled)
			report.Method = method
		}
	}()
	returned := false
	var panicValue any
	var outcome MapperStreamOutcome
	func() {
		defer func() {
			if !returned {
				panicValue = recover()
			}
		}()
		value, outcome, err = action(ctx, &MapperStreamScope{state: scope})
		returned = true
	}()
	scopeErr, violated := sealMapperStream(scope)
	if !returned {
		*report = finishMapperStream(cell, scope, MapperStreamPanic)
		report.Method = method
		finished = true
		panic(panicValue)
	}
	if scopeErr != nil {
		if err == nil || violated {
			outcome = MapperStreamError
		}
		err = errors.Join(err, scopeErr)
	}
	if outcome < MapperStreamCompleted || outcome > MapperStreamPanic || outcome == MapperStreamPanic || err == nil && outcome != MapperStreamCompleted && outcome != MapperStreamStopped || err != nil && outcome != MapperStreamError && outcome != MapperStreamCancelled {
		outcome = MapperStreamError
	}
	*report = finishMapperStream(cell, scope, outcome)
	report.Method = method
	finished = true
	return value, err
}

// Deliver 业务作用：在完整行进入消费者前记录交付与首行事实，消费者及其defer真实结束后才结束本段处理时间。
// 参数说明：
// - action：只处理当前完整业务行的同步闭包，不能并发交付、控制SQL或遗留未等待子工作。
// 返回：原消费者原因；关闭、重复并发或无效闭包拒绝，忽略拒绝也不能把流记成成功。
func (s *MapperStreamScope) Deliver(action func() error) (err error) {
	if s == nil || s.state == nil {
		return ErrMapperObservationInvalid
	}
	state := s.state
	state.mu.Lock()
	if !state.active {
		state.mu.Unlock()
		return ErrMapperStreamClosed
	}
	if action == nil || state.delivering {
		state.violated = true
		if state.failure == nil {
			state.failure = ErrMapperObservationInvalid
		}
		state.mu.Unlock()
		return ErrMapperObservationInvalid
	}
	state.delivering = true
	state.pending.Add(1)
	if !state.hasFirst {
		state.first = uint64(time.Since(state.start).Nanoseconds())
		state.hasFirst = true
		state.cell.mu.Lock()
		observeMapperCallDuration(&state.cell.first, state.first)
		state.cell.saturated = state.cell.saturated || state.cell.first.Saturated
		state.cell.mu.Unlock()
	}
	state.saturated = mapperCallAdd(&state.rows, 1) || state.saturated
	state.mu.Unlock()
	start := time.Now()
	returned := false
	defer func() {
		elapsed := uint64(time.Since(start).Nanoseconds())
		state.mu.Lock()
		state.saturated = mapperCallAdd(&state.consumers, elapsed) || state.saturated
		if state.failure == nil {
			if !returned {
				state.failure = ErrMapperStreamInterrupted
				state.violated = true
			} else if err != nil {
				state.failure = err
			}
		}
		state.delivering = false
		state.mu.Unlock()
		state.pending.Done()
	}()
	err = action()
	returned = true
	return err
}

// sealMapperStream 业务作用：先撤销新交付，再等已进入消费者的真实退出，避免观察结束掩盖仍占连接的工作。
// 参数说明：
// - state：入口冻结的原私有执行状态，公开scope重新赋值不能转移责任。
// 返回：首个消费失败及是否违反交付责任，不会因原预算取消提前完成。
func sealMapperStream(state *mapperStreamScopeState) (error, bool) {
	state.mu.Lock()
	state.active = false
	if state.delivering {
		// 正文提前返回没有交付安全收尾证据，必须等消费者和defer结束后才能归还流名额。
		state.failure = errors.Join(state.failure, ErrMapperStreamUnjoined)
		state.violated = true
	}
	state.mu.Unlock()
	state.pending.Wait()
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.failure, state.violated
}

// finishMapperStream 业务作用：在全部真实责任退出后一次发布终态、部分交付及三类时长，再归还流在途数。
// 参数说明：
// - cell：原方法的固定单元。
// - state：已经封闭并排干的本次执行事实。
// - outcome：实际EOF、主动停止、错误、取消或异常。
// 返回：与累计相同的本次事实；同方法内部发布自洽，累计溢出饱和，不访问宿主错误方法或执行日志I/O。
func finishMapperStream(cell *mapperStreamCell, state *mapperStreamScopeState, outcome MapperStreamOutcome) MapperStreamReport {
	lifetime := uint64(time.Since(state.start).Nanoseconds())
	state.mu.Lock()
	rows := state.rows
	first, hasFirst := state.first, state.hasFirst
	consumers := min(state.consumers, lifetime)
	saturated := state.saturated || state.consumers > lifetime
	state.failure = nil
	state.cell = nil
	state.mu.Unlock()
	status := 1
	if outcome == MapperStreamCompleted || outcome == MapperStreamStopped {
		status = 0
	} else if outcome == MapperStreamCancelled {
		status = 2
	}
	cell.mu.Lock()
	defer cell.mu.Unlock()
	cell.saturated = mapperCallAdd(&cell.completed[outcome-1], 1) || cell.saturated || saturated
	cell.saturated = mapperCallAdd(&cell.rows, rows) || cell.saturated
	slow := cell.slowThreshold > 0 && lifetime-consumers >= cell.slowThreshold*uint64(time.Millisecond)
	if slow {
		cell.saturated = mapperCallAdd(&cell.slow, 1) || cell.saturated
	}

	observeMapperStreamLifetime(&cell.lifetimes[status], lifetime)
	observeMapperCallDuration(&cell.active[status], lifetime-consumers)
	observeMapperCallDuration(&cell.consumers[status], consumers)
	cell.saturated = cell.saturated || cell.first.Saturated || cell.lifetimes[status].Saturated || cell.active[status].Saturated || cell.consumers[status].Saturated
	cell.open--
	return MapperStreamReport{
		Observed:                  true,
		Outcome:                   outcome,
		Rows:                      rows,
		HasFirstRow:               hasFirst,
		TimeToFirstRow:            time.Duration(first),
		Lifetime:                  time.Duration(lifetime),
		Active:                    time.Duration(lifetime - consumers),
		Consumer:                  time.Duration(consumers),
		Slow:                      slow,
		SlowThresholdMilliseconds: cell.slowThreshold,
		Saturated:                 saturated,
	}
}

// observeMapperStreamLifetime 业务作用：按连接占用生命周期的固定范围计量，不用短查询延迟桶掩盖长时间消费者占用。
// 参数说明：
// - duration：本方法已经持锁的生命周期累计位置。
// - elapsed：包含消费者与SQL实际收尾的完整非负纳秒时长。
// 返回：无；只使用Buckets前十二槽，其余容量保持零，累计溢出保留饱和标记。
func observeMapperStreamLifetime(duration *MapperCallDuration, elapsed uint64) {
	observeMapperDurationWithBounds(duration, elapsed, mapperStreamLifetimeBounds[:])
}

// MapperStreamLifetimeBounds 业务作用：向出口交付固定生命周期秒级到小时级范围，避免不同观察域混用延迟分桶。
// 参数说明: 无。
// 返回：十一升序有限上界的独立副本，下一槽表示无限桶；不改变调用延迟、首行或消费者处理的分桶规则。
func MapperStreamLifetimeBounds() []time.Duration {
	result := make([]time.Duration, len(mapperStreamLifetimeBounds))
	copy(result, mapperStreamLifetimeBounds[:])
	return result
}

// Snapshot 业务作用：按原目录交付独立流事实，不把声明构造或执行前拒绝记为结果流。
// 参数说明: 无。
// 返回：逐方法自洽的在途、五种终态、含失败前交付的Rows、首行及成功失败取消三类时长，跨方法不提供整体原子视图。
func (o *MapperStreamObserver) Snapshot() ([]MapperStreamSnapshot, error) {
	if o == nil || o.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	state := o.state
	result := make([]MapperStreamSnapshot, len(state.cells))
	for i := range state.cells {
		cell := &state.cells[i]
		cell.mu.Lock()
		result[i] = MapperStreamSnapshot{
			Method: MapperMethod{
				catalog: state.catalog,
				index:   i,
			},
			Open:                      cell.open,
			Completed:                 cell.completed,
			Rows:                      cell.rows,
			Slow:                      cell.slow,
			SlowThresholdMilliseconds: cell.slowThreshold,
			TimeToFirstRow:            cell.first,
			Lifetimes:                 cell.lifetimes,
			Active:                    cell.active,
			Consumers:                 cell.consumers,
			Saturated:                 cell.saturated,
		}
		cell.mu.Unlock()
	}
	return result, nil
}

// Count 业务作用：以固定终态读取独立快照，不按请求或错误正文扩张分类。
// 参数说明：
// - outcome：五种流终态之一。
// 返回：固定完成量，未知领域值拒绝，不访问原观察域。
func (s MapperStreamSnapshot) Count(outcome MapperStreamOutcome) (uint64, error) {
	if outcome < MapperStreamCompleted || outcome > MapperStreamPanic {
		return 0, ErrMapperObservationInvalid
	}
	return s.Completed[outcome-1], nil
}

// String 业务作用：为流终态交付固定标签，不带方法、SQL或失败材料。
// 参数说明: 无。
// 返回：已知领域的固定名称，未知值为unknown。
func (o MapperStreamOutcome) String() string {
	labels := [...]string{
		"completed",
		"stopped",
		"error",
		"cancelled",
		"panic",
	}
	if o < MapperStreamCompleted || o > MapperStreamPanic {
		return "unknown"
	}
	return labels[o-1]
}

// String 业务作用：流观测域默认诊断不展开原目录或执行材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o MapperStreamObserver) String() string {
	return "namapper_core.MapperStreamObserver"
}

// GoString 业务作用：详细格式化同样保持流观测域不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o MapperStreamObserver) GoString() string {
	return o.String()
}
