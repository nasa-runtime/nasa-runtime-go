package natx

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

const ConnectionWaitOutcomeCount = 6
const ConnectionWaitBucketCount = 16

var ErrConnectionWaitObservationInvalid = errors.New("natx: invalid connection wait observation")

var connectionWaitLatencyBounds = [...]time.Duration{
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

type ConnectionWaitDuration struct {
	Count       uint64
	Nanoseconds uint64
	Buckets     [ConnectionWaitBucketCount]uint64
	Saturated   bool
}

type ConnectionWaitReport struct {
	Observed bool
	Source   SourceIdentity
	Kind     ConnectionWaitKind
	Purpose  ConnectionPurpose
	Outcome  ConnectionAcquireOutcome
	Duration time.Duration
}

type ConnectionWaitSnapshot struct {
	Source    SourceIdentity
	Kind      ConnectionWaitKind
	Purpose   ConnectionPurpose
	Open      uint64
	Completed [ConnectionWaitOutcomeCount]uint64
	Durations [3]ConnectionWaitDuration
	Saturated bool
}

type ConnectionWaitObserver struct {
	state *connectionWaitObserverState
}

type connectionWaitObserverState struct {
	source     *sourceState
	sqlite     SourceIdentity
	cells      [5]connectionWaitObservationCell
	rejections [ConnectionRejectionCount]connectionRejectionCell
}

type connectionWaitObservationCell struct {
	mu        sync.Mutex
	open      uint64
	completed [ConnectionWaitOutcomeCount]uint64
	durations [3]ConnectionWaitDuration
	saturated bool
}

// NewConnectionWaitObserver 业务作用：取得真实原来源的五个等待单元及七个执行前拒绝单元，不按请求扩张维度。
// 参数说明：
// - source：已经构造的原来源，不接受零值，不按公开名称或代际描述授予观察资格。
// 返回：已启用共享观测时取得原域，其他来源获得全零独立域，不取连接或持有来源关闭责任。
func NewConnectionWaitObserver(source *Source) (*ConnectionWaitObserver, error) {
	// 名称和公开代际不能代替真实原状态，拒绝零来源以免生成可被错误合并的观察域。
	if source == nil || source.state == nil || source.state.identity.Generation == 0 {
		return nil, ErrConnectionWaitObservationInvalid
	}
	if source.state.waitObserver != nil {
		return &ConnectionWaitObserver{state: source.state.waitObserver}, nil
	}
	return &ConnectionWaitObserver{state: &connectionWaitObserverState{source: source.state}}, nil
}

// ValidateSource 业务作用：复验完整等待统计属于实际原Source，阻止同名来源合并责任或累计。
// 参数说明：
// - source：本次实际等待所属的原来源，复制句柄合法。
// 返回：共享原私有状态时成功；来源停止不抹去已受理等待的终态资格，nil、零值及同名新来源拒绝。
func (o *ConnectionWaitObserver) ValidateSource(source *Source) error {
	// 统计必须跟随实际连接责任，不能让同名新来源继续使用旧来源的单元。
	if o == nil || o.state == nil || source == nil || source.state == nil || source.state != o.state.source {
		return ErrConnectionWaitObservationInvalid
	}
	return nil
}

// ObserveConnectionWait 业务作用：围绕同步获取动作记录全部六类终态、真实在途及耗时，和延迟日志许可独立。
// 参数说明：
// - ctx：获取动作的原预算；入口已取消不开始观察，动作开始后的取消不提前释放在途。
// - observer：绑定原来源的固定五单元观察域。
// - source：已经通过业务准入且实际承担连接责任的原来源，不由观察层取得Source容量。
// - kind：取池或事务连接槽；不把Source容量拒绝或业务锁等待当作取池。
// - purpose：取池接受四个固定用途，事务槽必须Direct。
// - action：只包含实际同步获取及其defer，须在驱动类型擦除前给出固定结果，不包含后续SQL、消费者或日志。
// 返回：先发布累计再交付原值、独立报告和原错误；预检失败无观察，异常沿原栈传播并在真实展开后记Cancelled，结果声明不一致只将统计收敛为Other。
func ObserveConnectionWait[T any](ctx context.Context, observer *ConnectionWaitObserver, source *Source, kind ConnectionWaitKind, purpose ConnectionPurpose, action func(context.Context) (T, ConnectionAcquireOutcome, error)) (value T, report ConnectionWaitReport, err error) {
	// 身份和封闭输入先于任何宿主动作，错误目录不能凭context回调获得一次获取机会。
	if ctx == nil || action == nil || observer.ValidateSource(source) != nil {
		return value, report, ErrConnectionWaitObservationInvalid
	}
	state := observer.state
	index, valid := connectionWaitObservationIndex(kind, purpose)
	if !valid {
		return value, report, ErrConnectionWaitObservationInvalid
	}
	// 原权限和固定单元先于宿主context回调捕获，公开句柄重赋不能改绑实际完成责任。
	if err := ctx.Err(); err != nil {
		return value, report, err
	}
	cell := &state.cells[index]
	cell.mu.Lock()
	// 在途不能饱和后继续准入，否则真实完成的归还会使仍在执行的数量变小。
	if cell.open == math.MaxUint64 {
		cell.mu.Unlock()
		return value, report, ErrConnectionWaitObservationInvalid
	}
	cell.open++
	cell.mu.Unlock()
	started := time.Now()
	finished := false
	defer func() {
		if !finished {
			// 展开前不归还在途，panic及Goexit不触发宿主错误方法，也不重执获取动作。
			finishConnectionWaitObservation(cell, ConnectionAcquireCancelled, time.Since(started))
		}
	}()
	var outcome ConnectionAcquireOutcome
	value, outcome, err = action(ctx)
	elapsed := time.Since(started)
	if outcome < ConnectionAcquireOK || outcome > ConnectionAcquireOther || err == nil && outcome != ConnectionAcquireOK || err != nil && outcome == ConnectionAcquireOK {
		outcome = ConnectionAcquireOther
	}
	finishConnectionWaitObservation(cell, outcome, elapsed)
	finished = true
	return value, ConnectionWaitReport{
		Observed: true,
		Source:   state.source.identity,
		Kind:     kind,
		Purpose:  purpose,
		Outcome:  outcome,
		Duration: elapsed,
	}, err
}

// connectionWaitObservationIndex 业务作用：将固定等待类别与用途映射至五个预分配单元，拒绝事务槽按用途扩张。
// 参数说明：
// - kind：固定取池或事务槽类别。
// - purpose：显式取池用途，事务槽只能Direct。
// 返回：合法组合的固定索引及true，未知或不一致组合返回false且不创建状态。
func connectionWaitObservationIndex(kind ConnectionWaitKind, purpose ConnectionPurpose) (int, bool) {
	if kind == ConnectionWaitAcquire && purpose >= ConnectionPurposeMapper && purpose <= ConnectionPurposeDirect {
		return int(purpose) - 1, true
	}
	if kind == ConnectionWaitTransactionSlot && purpose == ConnectionPurposeDirect {
		return 4, true
	}
	return 0, false
}

// finishConnectionWaitObservation 业务作用：在实际获取及defer结束后一次发布终态和分布，再归还该固定单元在途。
// 参数说明：
// - cell：本次保留的原单元，调用方必须且只能完成一次。
// - outcome：已收敛为六个固定结果之一，不访问原错误。
// - elapsed：同一次开始至真实结束的非负完整时长。
// 返回：无；一把短锁使本单元快照自洽，长期计数与纳秒饱和，不输出日志或执行外部动作。
func finishConnectionWaitObservation(cell *connectionWaitObservationCell, outcome ConnectionAcquireOutcome, elapsed time.Duration) {
	status := 1
	if outcome == ConnectionAcquireOK {
		status = 0
	} else if outcome == ConnectionAcquireCancelled {
		status = 2
	}
	cell.mu.Lock()
	defer cell.mu.Unlock()
	cell.saturated = connectionWaitObservationAdd(&cell.completed[outcome-1], 1) || cell.saturated
	duration := &cell.durations[status]
	index := 0
	for index < len(connectionWaitLatencyBounds) && elapsed > connectionWaitLatencyBounds[index] {
		index++
	}
	duration.Saturated = connectionWaitObservationAdd(&duration.Buckets[index], 1) || duration.Saturated
	duration.Saturated = connectionWaitObservationAdd(&duration.Count, 1) || duration.Saturated
	duration.Saturated = connectionWaitObservationAdd(&duration.Nanoseconds, uint64(elapsed)) || duration.Saturated
	cell.saturated = cell.saturated || duration.Saturated
	// 本单元终态和耗时先发布，再归还在途，观察者不会看见责任已退出而完成事实尚未登记。
	cell.open--
}

// connectionWaitObservationAdd 业务作用：以完整uint64保留等待次数和纳秒，避免长期累加回绕。
// 参数说明：
// - target：调用方持原单元锁保护的累计位置。
// - amount：本次非负增量。
// 返回：溢出则固定最大值并返回true，否则正常累加；已有饱和事实由调用方持续保留。
func connectionWaitObservationAdd(target *uint64, amount uint64) bool {
	if amount > math.MaxUint64-*target {
		*target = math.MaxUint64
		return true
	}
	*target += amount
	return false
}

// Snapshot 业务作用：按四个取池用途及事务槽固定顺序读取原来源完整等待事实，避免把日志许可当作所有获取量。
// 参数说明: 无。
// 返回：五个独立值快照，Durations依次为success、failure、cancelled，桶非累积；同单元自洽，跨单元不承诺同时，零值拒绝。
func (o *ConnectionWaitObserver) Snapshot() ([]ConnectionWaitSnapshot, error) {
	if o == nil || o.state == nil {
		return nil, ErrConnectionWaitObservationInvalid
	}
	state := o.state
	identity := state.metricIdentity()
	if identity.Generation == 0 {
		return nil, ErrConnectionWaitObservationInvalid
	}
	result := make([]ConnectionWaitSnapshot, len(state.cells))
	for index := range state.cells {
		kind, purpose := ConnectionWaitAcquire, ConnectionPurpose(index+1)
		if index == 4 {
			kind, purpose = ConnectionWaitTransactionSlot, ConnectionPurposeDirect
		}
		cell := &state.cells[index]
		cell.mu.Lock()
		result[index] = ConnectionWaitSnapshot{
			Source:    identity,
			Kind:      kind,
			Purpose:   purpose,
			Open:      cell.open,
			Completed: cell.completed,
			Durations: cell.durations,
			Saturated: cell.saturated,
		}
		cell.mu.Unlock()
	}
	return result, nil
}

// Count 业务作用：按固定完成分类读取快照，调用者无需把原始数字解释为动态标签。
// 参数说明：
// - outcome：六种固定获取结果之一。
// 返回：该独立快照的完成次数，未知分类拒绝，不读取原观察域。
func (s ConnectionWaitSnapshot) Count(outcome ConnectionAcquireOutcome) (uint64, error) {
	if outcome < ConnectionAcquireOK || outcome > ConnectionAcquireOther {
		return 0, ErrConnectionWaitObservationInvalid
	}
	return s.Completed[outcome-1], nil
}

// ConnectionWaitLatencyBounds 业务作用：交付完整等待统计固定分桶的有限上界，供解释快照和出口编码。
// 参数说明: 无。
// 返回：十五个升序时长的独立副本，第十六桶为超过30秒，不允许配置扩张桶或标签。
func ConnectionWaitLatencyBounds() []time.Duration {
	return append([]time.Duration(nil), connectionWaitLatencyBounds[:]...)
}

// String 业务作用：交付固定等待完成标签，原错误、SQL和任务标识不参与维度生成。
// 参数说明: 无。
// 返回：六种固定小写标签之一，未知分类为invalid且不能取得观察资格。
func (o ConnectionAcquireOutcome) String() string {
	labels := [ConnectionWaitOutcomeCount]string{
		"ok",
		"timeout",
		"closed",
		"worker",
		"cancelled",
		"other",
	}
	if o < ConnectionAcquireOK || o > ConnectionAcquireOther {
		return "invalid"
	}
	return labels[o-1]
}

// String 业务作用：格式化完整等待观察域时隐藏原来源和内部单元。
// 参数说明: 无。
// 返回：固定类型标识，不读取连接或业务材料。
func (o ConnectionWaitObserver) String() string {
	return "natx.ConnectionWaitObserver"
}

// GoString 业务作用：详细格式化同样保持来源权限及内部统计不透明。
// 参数说明: 无。
// 返回：与普通格式化相同的固定类型标识。
func (o ConnectionWaitObserver) GoString() string {
	return o.String()
}
