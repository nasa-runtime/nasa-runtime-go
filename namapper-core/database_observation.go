package namapper_core

import (
	"context"
	"math"
	"sync"
	"time"
)

type MapperDatabaseOutcome uint8

const (
	MapperDatabaseOK MapperDatabaseOutcome = iota + 1
	MapperDatabaseNotFound
	MapperDatabaseConstraint
	MapperDatabaseError
	MapperDatabaseConfiguration
	MapperDatabaseInvalidArgument
	MapperDatabaseIO
	MapperDatabaseTLS
	MapperDatabaseProtocol
	MapperDatabaseEncode
	MapperDatabaseDecode
	MapperDatabaseSchema
	MapperDatabaseDriver
	MapperDatabaseCancelled
	MapperDatabasePanic
	MapperDatabaseOther
)

const MapperDatabaseOutcomeCount = 16

type MapperDatabaseCompletion struct {
	Outcome MapperDatabaseOutcome
	Rows    uint64
}

// MapperDatabaseReport是单次真实尝试的独立完成事实；Observed为false表示入口未取得观察资格。
type MapperDatabaseReport struct {
	Observed                  bool
	Method                    MapperMethod
	Outcome                   MapperDatabaseOutcome
	Rows                      uint64
	Duration                  time.Duration
	Slow                      bool
	SlowThresholdMilliseconds uint64
}

type MapperDatabaseSnapshot struct {
	Method                    MapperMethod
	Open                      uint64
	Completed                 [MapperDatabaseOutcomeCount]uint64
	Rows                      uint64
	Slow                      uint64
	SlowThresholdMilliseconds uint64
	Durations                 [3]MapperCallDuration
	Saturated                 bool
}

type MapperDatabaseObserver struct {
	state *mapperDatabaseObserverState
}

type mapperDatabaseObserverState struct {
	catalog *mapperMethodCatalogState
	cells   []mapperDatabaseCell
}

type mapperDatabaseCell struct {
	mu            sync.Mutex
	open          uint64
	completed     [MapperDatabaseOutcomeCount]uint64
	rows          uint64
	slow          uint64
	slowThreshold uint64
	stream        bool
	durations     [3]MapperCallDuration
	saturated     bool
}

// NewMapperDatabaseObserver 业务作用：按原静态方法目录预留数据库尝试单元，避免请求、SQL或错误正文产生动态标签。
// 参数说明：
// - catalog：已经冻结的方法目录，空目录合法，不按同名新目录或数字槽位回退。
// 返回：采用1000毫秒慢执行基线的独立观测域；不安装全局指标、不访问数据库、不启动后台工作。
func NewMapperDatabaseObserver(catalog *MapperMethodCatalog) (*MapperDatabaseObserver, error) {
	if catalog == nil || catalog.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	return NewMapperDatabaseObserverWithSlowThresholds(catalog, nil)
}

// NewMapperDatabaseObserverWithSlowThresholds 业务作用：按原目录冻结独立数据库观察与慢执行阈值，流慢计数由独立Active范围承担。
// 参数说明：
// - catalog：已冻结的原静态目录。
// - thresholds：可选原目录阈值，nil使用1000毫秒默认，不接受同名新目录的策略。
// 返回：独立观察域；不访问数据库或输出慢日志，身份不符整体拒绝。
func NewMapperDatabaseObserverWithSlowThresholds(catalog *MapperMethodCatalog, thresholds *MapperSlowThresholds) (*MapperDatabaseObserver, error) {
	if catalog == nil || catalog.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	values, err := mapperSlowValues(catalog, thresholds)
	if err != nil {
		return nil, err
	}
	state := &mapperDatabaseObserverState{
		catalog: catalog.state,
		cells:   make([]mapperDatabaseCell, len(catalog.state.methods)),
	}
	for i, value := range values {
		state.cells[i].slowThreshold = value
		state.cells[i].stream = catalog.state.methods[i].Operation == "stream"
	}
	return &MapperDatabaseObserver{state: state}, nil
}

// ObserveMapperDatabase 业务作用：围绕适配器受理的同步数据库尝试保留真实在途、固定分类、确认行数及耗时。
// 参数说明：
// - ctx：原context；入口已取消时不执行正文，也不产生数据库尝试。
// - observer：原静态目录的独立数据库观测域。
// - method：必须属于该原目录的方法，不接受同名句柄替代。
// - action：适配器实际执行正文，必须等待Rows、Stmt、宿主映射及defer退出；完成量不含未经确认的部分行。
// 返回：正文原值和原错误；取消不抛弃运行中的工作，panic原值继续传播，Goexit在实际展开后记取消。
func ObserveMapperDatabase[T any](ctx context.Context, observer *MapperDatabaseObserver, method MapperMethod, action func(context.Context) (T, MapperDatabaseCompletion, error)) (T, error) {
	value, _, err := ObserveMapperDatabaseWithReport(ctx, observer, method, action)
	return value, err
}

// ObserveMapperDatabaseWithReport 业务作用：交付与数据库累计使用同一完成时刻的单次事实，使日志无需二次计时或相减并发快照。
// 参数说明：
// - ctx：原context；入口已取消时没有实际尝试或报告。
// - observer：原静态目录的独立数据库观察域。
// - method：该原目录的精确方法身份。
// - action：真实同步正文，必须等待Rows、Stmt、映射及defer退出，并由适配器先保留失败保护。
// 返回：原值、独立报告及原错误；累计先于报告交付，预检失败报告为零，panic与Goexit不正常返回报告但仍发布原终态。
func ObserveMapperDatabaseWithReport[T any](ctx context.Context, observer *MapperDatabaseObserver, method MapperMethod, action func(context.Context) (T, MapperDatabaseCompletion, error)) (value T, report MapperDatabaseReport, err error) {
	value, err = ObserveMapperDatabaseIntoReport(ctx, observer, method, &report, action)
	return value, report, err
}

// ObserveMapperDatabaseIntoReport 业务作用：在真实数据库正文及defer退出后写入同一终态报告，让调用方的外层收尾也能观察异常完成事实。
// 参数说明：
// - ctx：原执行context，入口取消或资格拒绝不构成数据库尝试。
// - observer：冻结原静态目录的独立观察域。
// - method：原目录的精确方法身份，不能用同名目录代替。
// - report：本次调用独占的非nil输出位置；入口清零，调用及展开实际退出前不得并发读写或与其它调用共享。
// - action：等待真实驱动、Rows、Stmt、映射和defer结束的同步正文，失败分类前由适配器保留控制域保护。
// 返回：原值与原原因；累计先于报告写入，panic原值继续传播，Goexit仍展开并写取消，拒绝时保持零报告，不调用外部observer。
func ObserveMapperDatabaseIntoReport[T any](ctx context.Context, observer *MapperDatabaseObserver, method MapperMethod, report *MapperDatabaseReport, action func(context.Context) (T, MapperDatabaseCompletion, error)) (value T, err error) {
	if report == nil {
		return value, ErrMapperObservationInvalid
	}
	// 先撤销输出位置的旧完成证据，入口拒绝或宿主context异常不能遗留上次调用的成功事实。
	*report = MapperDatabaseReport{}
	if ctx == nil || observer == nil || observer.state == nil || action == nil {
		return value, ErrMapperObservationInvalid
	}
	state := observer.state
	if method.catalog != state.catalog || method.index < 0 || method.index >= len(state.cells) {
		return value, ErrMapperObservationInvalid
	}
	// 预检不属于数据库尝试，先保留原私有身份，宿主context改写公开句柄不能改绑后续责任。
	if err = ctx.Err(); err != nil {
		return value, err
	}
	cell := &state.cells[method.index]
	cell.mu.Lock()
	if cell.open == math.MaxUint64 {
		cell.mu.Unlock()
		return value, ErrMapperObservationInvalid
	}
	cell.open++
	cell.mu.Unlock()
	start := time.Now()
	finished := false
	defer func() {
		if !finished {
			// Goexit没有正常返回，仍须等正文defer退出后才发布真实取消及耗时。
			*report = finishMapperDatabase(cell, MapperDatabaseCancelled, 0, start)
			report.Method = method
		}
	}()
	returned := false
	var panicValue any
	var completion MapperDatabaseCompletion
	func() {
		defer func() {
			if !returned {
				panicValue = recover()
			}
		}()
		value, completion, err = action(ctx)
		returned = true
	}()
	if !returned {
		// 正常返回证据独立于recover值，避免把兼容模式下的panic(nil)误当作Goexit或成功。
		*report = finishMapperDatabase(cell, MapperDatabasePanic, 0, start)
		report.Method = method
		finished = true
		panic(panicValue)
	}
	outcome := completion.Outcome
	if outcome < MapperDatabaseOK || outcome > MapperDatabaseOther || outcome == MapperDatabasePanic || err == nil && outcome != MapperDatabaseOK && outcome != MapperDatabaseNotFound || err != nil && outcome == MapperDatabaseOK {
		outcome = MapperDatabaseOther
	}
	rows := completion.Rows
	if err != nil || outcome != MapperDatabaseOK {
		rows = 0
	}
	*report = finishMapperDatabase(cell, outcome, rows, start)
	report.Method = method
	finished = true
	return value, err
}

// finishMapperDatabase 业务作用：在真实正文退出后一次发布固定终态、确认行数与延迟，再归还在途责任。
// 参数说明：
// - cell：入口保留的原固定单元，不受公开observer句柄重新赋值影响。
// - outcome：已经收敛为有效领域值的实际终态。
// - rows：完整成功结果的行数或影响量，失败与异常只记零。
// - start：原单调开始时间，包含实际客户端资源占用，不表示服务器纯执行时间。
// 返回：与累计完全相同的耗时、分类和慢事实；同单元一把锁发布，超量饱和，不格式化错误或调用宿主方法。
func finishMapperDatabase(cell *mapperDatabaseCell, outcome MapperDatabaseOutcome, rows uint64, start time.Time) MapperDatabaseReport {
	elapsed := uint64(time.Since(start).Nanoseconds())
	status := 1
	if outcome == MapperDatabaseOK || outcome == MapperDatabaseNotFound {
		status = 0
	} else if outcome == MapperDatabaseCancelled {
		status = 2
	}
	cell.mu.Lock()
	defer cell.mu.Unlock()
	cell.saturated = mapperCallAdd(&cell.completed[outcome-1], 1) || cell.saturated
	cell.saturated = mapperCallAdd(&cell.rows, rows) || cell.saturated
	// 流的数据库范围包含消费者占用，慢判定交给独立Active范围，避免把下游处理当作数据库等待。
	slow := !cell.stream && cell.slowThreshold > 0 && elapsed >= cell.slowThreshold*uint64(time.Millisecond)
	if slow {
		cell.saturated = mapperCallAdd(&cell.slow, 1) || cell.saturated
	}

	duration := &cell.durations[status]
	observeMapperCallDuration(duration, elapsed)
	cell.saturated = cell.saturated || duration.Saturated
	cell.open--
	return MapperDatabaseReport{
		Observed:                  true,
		Outcome:                   outcome,
		Rows:                      rows,
		Duration:                  time.Duration(elapsed),
		Slow:                      slow,
		SlowThresholdMilliseconds: cell.slowThreshold,
	}
}

// Snapshot 业务作用：按原目录顺序交付独立数据库事实，不把逻辑路径、缓存命中或模板声明变成执行次数。
// 参数说明: 无。
// 返回：每个方法内部自洽的在途、十六类终态、确认行数和三类延迟；跨方法不承诺同一瞬间的原子视图。
func (o *MapperDatabaseObserver) Snapshot() ([]MapperDatabaseSnapshot, error) {
	if o == nil || o.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	state := o.state
	result := make([]MapperDatabaseSnapshot, len(state.cells))
	for i := range state.cells {
		cell := &state.cells[i]
		cell.mu.Lock()
		result[i] = MapperDatabaseSnapshot{
			Method: MapperMethod{
				catalog: state.catalog,
				index:   i,
			},
			Open:                      cell.open,
			Completed:                 cell.completed,
			Rows:                      cell.rows,
			Slow:                      cell.slow,
			SlowThresholdMilliseconds: cell.slowThreshold,
			Durations:                 cell.durations,
			Saturated:                 cell.saturated,
		}
		cell.mu.Unlock()
	}
	return result, nil
}

// Count 业务作用：按封闭数据库终态读取独立快照，不依赖内部数组下标创建标签。
// 参数说明：
// - outcome：十六个固定数据库终态之一。
// 返回：该终态完成量，未知领域值拒绝，不访问原观测域。
func (s MapperDatabaseSnapshot) Count(outcome MapperDatabaseOutcome) (uint64, error) {
	if outcome < MapperDatabaseOK || outcome > MapperDatabaseOther {
		return 0, ErrMapperObservationInvalid
	}
	return s.Completed[outcome-1], nil
}

// String 业务作用：交付固定数据库分类标签，错误原文与数据库码不参与维度生成。
// 参数说明: 无。
// 返回：有效固定标签，未知领域值为unknown。
func (o MapperDatabaseOutcome) String() string {
	labels := [MapperDatabaseOutcomeCount]string{
		"ok",
		"not_found",
		"constraint",
		"database",
		"configuration",
		"invalid_argument",
		"io",
		"tls",
		"protocol",
		"encode",
		"decode",
		"schema",
		"driver",
		"cancelled",
		"panic",
		"other",
	}
	if o < MapperDatabaseOK || o > MapperDatabaseOther {
		return "unknown"
	}
	return labels[o-1]
}

// String 业务作用：数据库观测域默认诊断不展开方法、来源或SQL材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o MapperDatabaseObserver) String() string {
	return "namapper_core.MapperDatabaseObserver"
}

// GoString 业务作用：详细格式化同样保护原目录与SQL材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o MapperDatabaseObserver) GoString() string {
	return o.String()
}
