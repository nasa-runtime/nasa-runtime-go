package namapper_core

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

var ErrMapperObservationInvalid = errors.New("namapper: invalid call observation")
var ErrMapperCallClosed = errors.New("namapper: call observation already ended")
var ErrMapperNotFound = errors.New("namapper: row not found")

type MapperCallPath uint8

const (
	MapperCallCache MapperCallPath = iota + 1
	MapperCallDatabase
	MapperCallPreExecution
)

type MapperCallOutcome uint8

const (
	MapperCallOK MapperCallOutcome = iota + 1
	MapperCallNotFound
	MapperCallError
	MapperCallCancelled
	MapperCallPanic
)

const MapperCallBucketCount = 16

var mapperCallLatencyBounds = [...]time.Duration{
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

// MapperCallDuration保留完整纳秒与十六槽容量；有效桶范围由对应Bounds入口说明，未使用槽保持零。
type MapperCallDuration struct {
	Count       uint64
	Nanoseconds uint64
	Buckets     [MapperCallBucketCount]uint64
	Saturated   bool
}

type MapperCallSnapshot struct {
	Method    MapperMethod
	Open      uint64
	Completed [3][5]uint64
	Durations [3]MapperCallDuration
	Saturated bool
}

type MapperCallObserver struct {
	state *mapperCallObserverState
}

type mapperCallObserverState struct {
	catalog *mapperMethodCatalogState
	cells   []mapperCallCell
}

type mapperCallCell struct {
	mu        sync.Mutex
	open      uint64
	completed [3][5]uint64
	durations [3]MapperCallDuration
	saturated bool
}

type MapperCallScope struct {
	state *mapperCallScopeState
}

type mapperCallScopeState struct {
	mu     sync.Mutex
	active bool
	path   MapperCallPath
}

// NewMapperCallObserver 业务作用：按冻结方法目录一次预留逻辑调用单元，避免业务完成路径为任意标签建立状态。
// 参数说明：
// - catalog：已经冻结的静态目录，空目录合法；零值或空指针拒绝。
// 返回：独立计数域，和目录同名的新目录不能伪造其方法资格；不安装全局指标、不启动后台任务。
func NewMapperCallObserver(catalog *MapperMethodCatalog) (*MapperCallObserver, error) {
	if catalog == nil || catalog.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	return &MapperCallObserver{state: &mapperCallObserverState{
		catalog: catalog.state,
		cells:   make([]mapperCallCell, len(catalog.state.methods)),
	}}, nil
}

// ObserveMapperCall 业务作用：围绕真实同步方法作用域记录一次逻辑终态及耗时，保持业务返回、panic和Goexit的原语义。
// 参数说明：
// - ctx：原调用context，不可为空；入口已取消时记录执行前取消且不调用正文。
// - observer：为原静态目录预留的独立计数域。
// - method：必须属于observer原目录的冻结方法，不按名称或槽位数字回退。
// - action：同步业务正文，可更新有限执行路径；必须等待自身工作及子调用结束后返回。
// 返回：正文的原结果和错误；正常终态在全部正文defer退出后记录，取消不会提前释放仍运行的正文责任。
func ObserveMapperCall[T any](ctx context.Context, observer *MapperCallObserver, method MapperMethod, action func(context.Context, *MapperCallScope) (T, error)) (value T, err error) {
	return observeMapperCall(ctx, observer, method, nil, action)
}

// ObserveMapperCallWithGuard 业务作用：在普通取消预检之前执行必须保留的资格拒绝，使取消的子context不能绕过原事务保护。
// 参数说明：
// - ctx：原调用context，不更换或刷新预算。
// - observer：原静态目录的固定逻辑观察域。
// - method：必须属于原目录的方法身份。
// - guard：必填同步资格检查，只保留控制拒绝，不执行业务SQL或取得外部资源；即使ctx已取消也会调用。
// - action：资格通过且未取消时执行的同步正文，须等待全部派生工作。
// 返回：资格拒绝或正文原结果；guard的真实defer、panic和Goexit计入同一逻辑寿命，不产生数据库尝试。
func ObserveMapperCallWithGuard[T any](ctx context.Context, observer *MapperCallObserver, method MapperMethod, guard func(context.Context) error, action func(context.Context, *MapperCallScope) (T, error)) (T, error) {
	if guard == nil {
		var zero T
		return zero, ErrMapperObservationInvalid
	}
	return observeMapperCall(ctx, observer, method, guard, action)
}

// observeMapperCall 业务作用：统一资格门禁与普通调用的真实终态记录，异常辨认覆盖预检及全部同步回调。
// 参数说明：
// - ctx：原总预算及任务元数据。
// - observer：原目录固定计数域。
// - method：必须匹配原目录的私有方法身份。
// - guard：可空的资格判定，在取消之前保留原控制域拒绝，不执行SQL。
// - action：通过预检后的同步业务正文。
// 返回：原结果及失败，异常原样传播；原目录、容量或参数不成立时不执行guard或正文。
func observeMapperCall[T any](ctx context.Context, observer *MapperCallObserver, method MapperMethod, guard func(context.Context) error, action func(context.Context, *MapperCallScope) (T, error)) (value T, err error) {
	if ctx == nil || observer == nil || observer.state == nil || action == nil || method.catalog != observer.state.catalog || method.index < 0 || method.index >= len(observer.state.cells) {
		return value, ErrMapperObservationInvalid
	}
	cell := &observer.state.cells[method.index]
	cell.mu.Lock()
	if cell.open == math.MaxUint64 {
		cell.mu.Unlock()
		return value, ErrMapperObservationInvalid
	}
	cell.open++
	cell.mu.Unlock()
	start := time.Now()
	// 终态责任保留原私有状态，宿主改写公开句柄也不能漏还在途数或改绑另一次调用。
	scopeState := &mapperCallScopeState{
		active: true,
		path:   MapperCallPreExecution,
	}
	scope := &MapperCallScope{state: scopeState}
	finished := false
	defer func() {
		// Goexit不会恢复执行到正文之后；仍由当前栈在真实defer退出后归还在途责任。
		if !finished {
			finishMapperCall(cell, scopeState, MapperCallCancelled, start)
		}
	}()
	returned := false
	var panicValue any
	outcome := MapperCallError
	func() {
		defer func() {
			if !returned {
				panicValue = recover()
			}
		}()
		// context预检同样可能由宿主实现，须在同一异常作用域内辨认终态，不能把其展开当作普通取消。
		if guard != nil {
			// 资格拒绝先保留原控制域状态，再裁决普通取消，避免子预算掩盖事务中的禁止调用。
			if err = guard(ctx); err != nil {
				outcome = mapperCallResult(err)
				returned = true
				return
			}
		}
		if err = ctx.Err(); err != nil {
			outcome = MapperCallCancelled
			returned = true
			return
		}
		value, err = action(ctx, scope)
		outcome = mapperCallResult(err)
		returned = true
	}()
	if !returned {
		// 独立的正常返回证据区分panic(nil)与Goexit，不能把恢复得到nil误当作正文成功。
		finishMapperCall(cell, scopeState, MapperCallPanic, start)
		finished = true
		panic(panicValue)
	}
	finishMapperCall(cell, scopeState, outcome, start)
	finished = true
	return value, err
}

// SetPath 业务作用：更新本次逻辑调用的有限路径归属，不把缓存返回误计为数据库执行次数。
// 参数说明：
// - path：Cache、Database或PreExecution；该声明只描述逻辑路径，不产生物理SQL指标。
// 返回：作用域存活时更新成功；零值、未知路径或正文结束后的迟到更新拒绝。
func (s *MapperCallScope) SetPath(path MapperCallPath) error {
	if s == nil || s.state == nil || path < MapperCallCache || path > MapperCallPreExecution {
		return ErrMapperObservationInvalid
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	if !s.state.active {
		return ErrMapperCallClosed
	}
	s.state.path = path
	return nil
}

// mapperCallResult 业务作用：将实际方法错误映射为封闭逻辑终态，未找到与取消不稀释普通执行失败的含义。
// 参数说明：
// - err：正文已经真实返回的原错误，不依赖错误文本分类。
// 返回：nil为成功，取消或期限单列，其次识别ErrMapperNotFound，其余为显式错误；不改写原错误。
func mapperCallResult(err error) MapperCallOutcome {
	if err == nil {
		return MapperCallOK
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return MapperCallCancelled
	}
	if errors.Is(err, ErrMapperNotFound) {
		return MapperCallNotFound
	}
	return MapperCallError
}

// finishMapperCall 业务作用：先封闭路径更新，再在同一单元锁内发布唯一完成与耗时，并归还真实在途数。
// 参数说明：
// - cell：本方法固定计数单元，当前调用仍持有一个在途责任。
// - scope：入口独立保存的私有作用域状态，不受宿主重新赋值公开句柄影响，不接受后续路径更新。
// - outcome：本包判定的有限终态。
// - start：原单调开始时间，不刷新或使用墙钟差值。
// 返回：无；只更新有界事实，不输出日志、通知或调用宿主observer。
func finishMapperCall(cell *mapperCallCell, scope *mapperCallScopeState, outcome MapperCallOutcome, start time.Time) {
	scope.mu.Lock()
	path := scope.path
	scope.active = false
	scope.mu.Unlock()
	elapsed := uint64(time.Since(start).Nanoseconds())
	status := 1
	if outcome == MapperCallOK || outcome == MapperCallNotFound {
		status = 0
	} else if outcome == MapperCallCancelled {
		status = 2
	}
	cell.mu.Lock()
	defer cell.mu.Unlock()
	cell.saturated = mapperCallAdd(&cell.completed[path-1][outcome-1], 1) || cell.saturated
	duration := &cell.durations[status]
	observeMapperCallDuration(duration, elapsed)
	cell.saturated = cell.saturated || duration.Saturated
	cell.open--
}

// observeMapperCallDuration 业务作用：把真实耗时记入唯一固定延迟桶，并保持次数与纳秒总量的饱和事实。
// 参数说明：
// - duration：由原方法单元锁保护的成功、失败或取消累计位置。
// - elapsed：原单调调用时钟得到的非负纳秒耗时。
// 返回：无；边界相等进入该有限桶，超过最大边界进入末尾无限桶，不分配标签或调用宿主方法。
func observeMapperCallDuration(duration *MapperCallDuration, elapsed uint64) {
	observeMapperDurationWithBounds(duration, elapsed, mapperCallLatencyBounds[:])
}

// observeMapperDurationWithBounds 业务作用：按本包固定分桶发布唯一时长样本，保持次数与完整纳秒的饱和事实。
// 参数说明：
// - duration：由原方法单元锁保护的累计位置。
// - elapsed：本次实际非负纳秒时长。
// - bounds：本包编译期升序常量，最多十五个有限上界，不接收请求配置。
// 返回：无；样本只进入一个非累计桶，超出末尾进入无限桶，不创建动态标签。
func observeMapperDurationWithBounds(duration *MapperCallDuration, elapsed uint64, bounds []time.Duration) {
	low, high := 0, len(bounds)
	for low < high {
		middle := low + (high-low)/2
		if elapsed <= uint64(bounds[middle]) {
			high = middle
		} else {
			low = middle + 1
		}
	}
	// 每个观察只进入一个非累积桶，累计出口可自行求前缀和，不能把同一次调用重复记入所有桶。
	duration.Saturated = mapperCallAdd(&duration.Buckets[low], 1) || duration.Saturated
	duration.Saturated = mapperCallAdd(&duration.Count, 1) || duration.Saturated
	duration.Saturated = mapperCallAdd(&duration.Nanoseconds, elapsed) || duration.Saturated
}

// MapperCallLatencyBounds 业务作用：交付逻辑调用直方图的固定有限上界，供快照解释与出口编码使用。
// 参数说明: 无。
// 返回：十五个升序时长的独立副本；末尾第十六桶表示超过最大上界，不以可修改配置扩张桶或标签。
func MapperCallLatencyBounds() []time.Duration {
	result := make([]time.Duration, len(mapperCallLatencyBounds))
	copy(result, mapperCallLatencyBounds[:])
	return result
}

// mapperCallAdd 业务作用：在长期累计溢出时保持饱和事实，避免计数或耗时环绕成较小业务值。
// 参数说明：
// - value：已经由方法单元锁保护的累加位置。
// - delta：本次实际完成量或非负耗时。
// 返回：本次超过uint64范围时true并保持最大值，否则累计后false。
func mapperCallAdd(value *uint64, delta uint64) bool {
	if delta > math.MaxUint64-*value {
		*value = math.MaxUint64
		return true
	}
	*value += delta
	return false
}

// Snapshot 业务作用：按静态目录顺序读取独立逻辑调用快照，不在完成路径创建标签或交付SQL模板。
// 参数说明: 无。
// 返回：每个方法内部自洽的在途、十五类终态和三类耗时累计；不同方法不是同一时刻的原子快照，零值observer拒绝。
func (o *MapperCallObserver) Snapshot() ([]MapperCallSnapshot, error) {
	if o == nil || o.state == nil {
		return nil, ErrMapperObservationInvalid
	}
	result := make([]MapperCallSnapshot, len(o.state.cells))
	for i := range o.state.cells {
		cell := &o.state.cells[i]
		cell.mu.Lock()
		result[i] = MapperCallSnapshot{
			Method: MapperMethod{
				catalog: o.state.catalog,
				index:   i,
			},
			Open:      cell.open,
			Completed: cell.completed,
			Durations: cell.durations,
			Saturated: cell.saturated,
		}
		cell.mu.Unlock()
	}
	return result, nil
}

// Count 业务作用：按封闭路径和终态读取快照单元，避免调用者依赖内部矩阵下标推导。
// 参数说明：
// - path：Cache、Database或PreExecution。
// - outcome：OK、NotFound、Error、Cancelled或Panic。
// 返回：该快照的完成量；未知领域值拒绝，不访问原observer或创建新标签。
func (s MapperCallSnapshot) Count(path MapperCallPath, outcome MapperCallOutcome) (uint64, error) {
	if path < MapperCallCache || path > MapperCallPreExecution || outcome < MapperCallOK || outcome > MapperCallPanic {
		return 0, ErrMapperObservationInvalid
	}
	return s.Completed[path-1][outcome-1], nil
}

// String 业务作用：交付固定路径标签，不从SQL、请求或参数生成动态维度。
// 参数说明: 无。
// 返回：有限有效标签；零值与未知整数返回unknown，不取得观测资格。
func (p MapperCallPath) String() string {
	switch p {
	case MapperCallCache:
		return "cache"
	case MapperCallDatabase:
		return "database"
	case MapperCallPreExecution:
		return "pre_execution"
	default:
		return "unknown"
	}
}

// String 业务作用：交付固定逻辑终态标签，避免把业务错误正文引入指标。
// 参数说明: 无。
// 返回：有限有效标签；零值与未知整数返回unknown。
func (o MapperCallOutcome) String() string {
	switch o {
	case MapperCallOK:
		return "ok"
	case MapperCallNotFound:
		return "not_found"
	case MapperCallError:
		return "error"
	case MapperCallCancelled:
		return "cancelled"
	case MapperCallPanic:
		return "panic"
	default:
		return "unknown"
	}
}

// String 业务作用：逻辑观测域的默认诊断不展开方法目录或SQL材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o MapperCallObserver) String() string {
	return "namapper_core.MapperCallObserver"
}

// GoString 业务作用：详细格式化保持逻辑观测域声明不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o MapperCallObserver) GoString() string {
	return o.String()
}

// String 业务作用：作用域默认诊断不展开原观测对象或可关联身份。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MapperCallScope) String() string {
	return "namapper_core.MapperCallScope"
}

// GoString 业务作用：作用域详细格式化同样保持内部状态不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MapperCallScope) GoString() string {
	return s.String()
}
