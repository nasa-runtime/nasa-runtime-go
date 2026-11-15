package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

var ErrOwnedStream = errors.New("natx-sqlite: invalid owned stream")
var ErrOwnedStreamStarted = errors.New("natx-sqlite: owned stream already claimed")
var ErrOwnedStreamClosed = errors.New("natx-sqlite: owned stream closed before start")
var ErrOwnedStreamBusy = errors.New("natx-sqlite: owned stream already reading")
var ErrOwnedStreamInterrupted = errors.New("natx-sqlite: owned stream worker interrupted")
var ownedStreamSequence atomic.Uint64

// OwnedStream是预先持有的单次只读流控制端，须显式Start及Close；不通过GC归还真实执行责任。
type OwnedStream struct {
	state *ownedStreamState
}

type OwnedStreamSnapshot struct {
	StreamID    uint64
	SourceID    uint64
	Started     bool
	Stopped     bool
	Finished    bool
	Exhausted   bool
	Interrupted bool
	Buffered    int
	Delivered   uint64
}

type ownedStreamState struct {
	mu                sync.Mutex
	id                uint64
	source            *dataSourceState
	statement         *statementState
	joinOnly          bool
	joined            *ownedStreamTransaction
	observer          *statementObserverState
	report            StatementReport
	columnsRejected   bool
	onEntered         func(context.Context) error
	onNativeCompleted func(context.Context, StatementReport)
	completionScope   context.Context
	packets           chan *ownedStreamPacket
	current           *ownedStreamPacket
	done              chan struct{}
	changed           chan struct{}
	claimed           bool
	started           bool
	launched          bool
	stopped           bool
	sealed            bool
	finished          bool
	interrupted       bool
	reading           bool
	auxiliary         int
	delivered         uint64
	err               error
	cancel            context.CancelFunc
	watchDone         chan struct{}
	nextFault         nalog.EventGate
	waitFault         nalog.EventGate
}

type ownedStreamPacket struct {
	mu       sync.Mutex
	row      *RowSnapshot
	ctx      context.Context
	scope    *borrowState
	deadline time.Time
	done     chan struct{}
	claimed  bool
	closed   bool
	finished bool
	cause    error
}

// NewOwnedStream 业务作用：纯内存冻结原来源与完整只读语句，并提前交付可停止、等待的控制端。
// 参数说明：
// - source：原已准备来源句柄，不按同名实例重绑或接管owner。
// - statement：原不可变只读业务语句，拒绝写声明、资格检查与已有流计划。
// 返回：尚未开始且只有一个行槽的独立控制端，不执行SQL或调用宿主；须显式Start或Close，不安装全局注册或终结器。
func NewOwnedStream(source *DataSource, statement *Statement) (*OwnedStream, error) {
	return NewOwnedStreamWithConfig(source, statement, OwnedStreamConfig{})
}

// NewOwnedStreamWithConfig 业务作用：纯内存冻结原来源、只读语句及可选生命周期观察，使回调始终属于本流真实来源责任。
// 参数说明：
// - source：原已准备来源，不转移owner。
// - statement：原完整只读业务计划，不接纳写声明或只读资格检查。
// - config：可选原生观察器、取池后同步开始回调及原生结束观察回调，函数值在交付前固定。
// 返回：未开始控制端；不执行SQL、回调或IO，回调闭包自身并发与稳定性由调用方保证。
func NewOwnedStreamWithConfig(source *DataSource, statement *Statement, config OwnedStreamConfig) (*OwnedStream, error) {
	return newOwnedStream(source, statement, config, false)
}

// newOwnedStream 业务作用：冻结只读流的来源、传播方式与生命周期，独立和加入入口不能在Start后相互转换。
// 参数说明：
// - source：原已准备来源，不转移owner。
// - statement：原完整只读计划。
// - config：原观察器及同步回调声明。
// - joinOnly：true仅加入已有原事务，false仅允许独立执行。
// 返回：未开始的单次控制端；无效声明拒绝，不执行宿主或SQL。
func newOwnedStream(source *DataSource, statement *Statement, config OwnedStreamConfig, joinOnly bool) (*OwnedStream, error) {
	var observer *statementObserverState
	if config.Observer != nil {
		observer = config.Observer.state
	}
	if source == nil || source.state == nil || statement == nil || statement.state == nil || statement.state.options.Write || statement.state.readonlyCheck || statement.state.stream != nil {
		return nil, ErrOwnedStream
	}
	var id uint64
	for {
		previous := ownedStreamSequence.Load()
		if previous == ^uint64(0) {
			return nil, ErrOwnedStream
		}
		if ownedStreamSequence.CompareAndSwap(previous, previous+1) {
			id = previous + 1
			break
		}
	}
	return &OwnedStream{state: &ownedStreamState{
		id:                id,
		source:            source.state,
		statement:         statement.state,
		joinOnly:          joinOnly,
		observer:          observer,
		onEntered:         config.OnEntered,
		onNativeCompleted: config.OnNativeCompleted,
		packets:           make(chan *ownedStreamPacket, 1),
		done:              make(chan struct{}),
		changed:           make(chan struct{}),
	}}, nil
}

// NewOwnedStreamObserved 业务作用：在纯声明阶段固定拥有型流的原生观察域，原公开observer换头不改变实际窗口归属。
// 参数说明：
// - source：原已准备来源，不转移owner或按名称替换。
// - statement：原冻结只读业务语句与完整预算。
// - observer：可选原固定原生观察器，nil或零值保持无统计执行，观察不可登记不改变SQL裁决。
// 返回：与NewOwnedStream相同的未开始控制端，不登记原生尝试；报告只通过完成后的NativeReport副本读取。
func NewOwnedStreamObserved(source *DataSource, statement *Statement, observer *StatementObserver) (*OwnedStream, error) {
	return NewOwnedStreamWithConfig(source, statement, OwnedStreamConfig{
		Observer: observer,
	})
}

// NativeReport 业务作用：在本流真实收尾后复制同一次原生窗口证据，不开放后台仍在写入的报告位置。
// 参数说明: 无。
// 返回：完成后为报告副本、true、nil，未完成为零报告、false、nil；零句柄拒绝，未prepare仍为零报告，不证明EOF或来源物理关闭。
func (s *OwnedStream) NativeReport() (StatementReport, bool, error) {
	if s == nil || s.state == nil {
		return StatementReport{}, false, ErrOwnedStream
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if !state.finished {
		return StatementReport{}, false, nil
	}
	return state.report, true, nil
}

// Start 业务作用：在原来源责任内核对声明的SQL资格并固定总期限，随后由单个worker持有真实只读游标。
// 参数说明：
// - ctx：原请求取消与预算；独立声明拒绝所有SQL域，加入声明仅接受活跃原同源事务；普通借用及其它SQL域均拒绝。
// 返回：准入及启动成功才nil，不保证SQL已prepare或首行可用；单次声明不重放。开始阶段宿主异常沿原栈传播，控制端Close仍等待其实际退出。
func (s *OwnedStream) Start(ctx context.Context) (err error) {
	return s.start(ctx, nil)
}

// start 业务作用：统一调用方资格与已保留事务责任的启动，原生凭证在交付worker前固定且只移交一次。
// 参数说明：
// - ctx：普通Start的原调用方context，使用work时为空。
// - work：可选原事务派生责任，仅使用其私有标准预算，不再次执行任意调用方context方法。
// 返回：原准入和启动结果；所有异常在原来源内清理，已封闭责任不能加入仍活跃的父事务。
func (s *OwnedStream) start(ctx context.Context, work *transactionWorkState) (err error) {
	if s == nil || s.state == nil || ctx == nil && work == nil {
		return ErrOwnedStream
	}
	if work != nil {
		ctx = work.budget.ctx
	}
	state := s.state
	started := time.Now()
	state.mu.Lock()
	if state.claimed {
		state.mu.Unlock()
		return ErrOwnedStreamStarted
	}
	state.claimed, state.started = true, true
	state.mu.Unlock()
	var reference *fileReference
	var bound context.Context
	parent := &ownedStreamStartContext{Context: ctx}
	transferred, returned := false, false
	defer func() {
		if !transferred {
			state.finish(bound, reference, err, !returned, false)
		}
	}()
	reference, err = state.source.beginCall()
	if err != nil {
		if work != nil {
			err = work.refuseStreamStart(err)
		} else if state.joinOnly {
			err = refuseTransactionContext(parent, err)
		}
		returned = true
		return err
	}
	// 先固定原域及提交等待和连接独占，宿主预算或后台任务都不能令本流脱离其声明的事务边界。
	if work != nil {
		err = state.admitWork(work)
	} else if state.joinOnly {
		err = state.admitTransaction(parent)
	} else {
		_, err = (&DataSource{state: state.source}).CheckTransactionScope(parent, TransactionForbidden)
	}
	if err != nil {
		returned = true
		return err
	}
	deadline := started.Add(min(state.source.options.OperationTimeout, state.statement.options.Timeout))
	var transactionStopped, transactionRevoked, transactionDone <-chan struct{}
	if state.joined != nil {
		scope := state.joined.transaction.scope
		deadline = minTime(deadline, scope.deadline)
		transactionStopped, transactionRevoked = scope.stopped, scope.revoked
		transactionDone = scope.ctx.Done()
	}
	if limit, ok := parent.Deadline(); ok {
		deadline = minTime(deadline, limit)
	}
	var cancel context.CancelFunc
	parentDone := parent.Done()
	// 私有标准预算只配合已证明的原域使用；后台不再执行调用方的Value、Deadline、Done或Err。
	bound, cancel = context.WithDeadline(context.Background(), deadline)
	watchDone := make(chan struct{})
	state.mu.Lock()
	state.cancel = cancel
	state.watchDone = watchDone
	stopped := state.stopped
	state.mu.Unlock()
	if stopped {
		cancel()
	}
	go func() {
		defer close(watchDone)
		select {
		case <-parentDone:
			cancel()
		case <-state.source.stopped:
			cancel()
		case <-transactionStopped:
			cancel()
		case <-transactionRevoked:
			cancel()
		case <-transactionDone:
			cancel()
		case <-bound.Done():
		}
	}()
	budget := dataSourceBudget{
		ctx:      bound,
		done:     bound.Done(),
		deadline: deadline,
		source:   state.source,
	}
	if err = normalizedDataSourceContext(parent); err == nil {
		err = state.checkBudget(budget)
	}
	if err != nil {
		returned = true
		return err
	}
	fileLogger.Info("SQLite owned stream admitted", "operation", "owned_stream_started", "source_id", state.source.identity.OwnerID, "stream_id", state.id, "transaction_bound", state.joined != nil)
	// 启动诊断仍消耗初次预算，不能在迟到后把来源责任转交给新的执行时间。
	if err = normalizedDataSourceContext(parent); err == nil {
		err = state.checkBudget(budget)
	}
	if err != nil {
		returned = true
		return err
	}
	state.mu.Lock()
	state.launched = true
	state.mu.Unlock()
	transferred, returned = true, true
	go state.run(bound, reference)
	return nil
}

// Next 业务作用：串行取得一个仍具原行交付资格的独立数据快照，缓冲不能延长消费或操作期限。
// 参数说明: 无。
// 返回：有行为快照、true、nil；完整EOF为nil、false、nil；失败保留原原因。等待原操作固定预算及真实worker终态，可由StopAdmission撤销，不提供并发消费。
func (s *OwnedStream) Next() (*RowSnapshot, bool, error) {
	return s.next(nil)
}

// NextWith 业务作用：在原游标与来源责任内同步处理一行独立数据，取消不能提前结束已经进入的处理及defer。
// 参数说明：
// - action：必填同步行处理器，context保留原实际借用域及本行期限，不授予connection；须等待全部派生工作退出。
// 返回：本行处理及最终行资格成立为true、nil，完整EOF为false、nil；失败为false及原流原因，可能已产生副作用，不自动重放。
func (s *OwnedStream) NextWith(action func(context.Context, *RowSnapshot) error) (bool, error) {
	if action == nil {
		return false, ErrOwnedStream
	}
	_, ok, err := s.next(action)
	return ok, err
}

// next 业务作用：共同串行接纳快照领取与同步处理，处理者进入后必须实际归还本行收据才能结束原生消费。
// 参数说明：
// - action：nil只领取独立数据，非nil在原行责任内同步处理，不扩展本行或总期限。
// 返回：有效行和处理事实，或原完整终态；并发领取拒绝，错误不丢失已经交付的行。
func (s *OwnedStream) next(action func(context.Context, *RowSnapshot) error) (*RowSnapshot, bool, error) {
	if s == nil || s.state == nil {
		return nil, false, ErrOwnedStream
	}
	state := s.state
	state.mu.Lock()
	if state.finished || state.sealed {
		state.mu.Unlock()
		return state.terminal()
	}
	if !state.launched {
		state.mu.Unlock()
		return nil, false, ErrOwnedStream
	}
	if state.reading {
		if state.auxiliary >= MaxDataSourceCalls {
			state.mu.Unlock()
			return nil, false, ErrOwnedStreamBusy
		}
		state.auxiliary++
		state.mu.Unlock()
		defer state.endAuxiliary()
		if event := state.nextFault.Failure(); event.Emit {
			fileLogger.Warn("SQLite owned stream concurrent read rejected", "operation", "owned_stream_next_busy", "source_id", state.source.identity.OwnerID, "stream_id", state.id, "suppressed", event.Suppressed)
		}
		return nil, false, ErrOwnedStreamBusy
	}
	state.reading = true
	state.auxiliary++
	state.mu.Unlock()
	defer func() {
		state.mu.Lock()
		state.reading = false
		state.mu.Unlock()
	}()
	func() {
		defer state.endAuxiliary()
		if event := state.nextFault.Recovery(); event.Emit {
			fileLogger.Info("SQLite owned stream serial read resumed", "operation", "owned_stream_next_recovered", "source_id", state.source.identity.OwnerID, "stream_id", state.id, "suppressed", event.Suppressed)
		}
	}()
	select {
	case packet := <-state.packets:
		state.mu.Lock()
		var cause error
		if state.stopped || state.sealed {
			cause = context.Canceled
		} else {
			cause = packet.claim()
		}
		if cause == nil {
			state.delivered++
			state.current = packet
		}
		state.mu.Unlock()
		if cause != nil {
			packet.complete(cause)
			return state.terminal()
		}
		if cause = state.process(packet, action); cause != nil {
			return state.terminal()
		}
		return packet.row, true, nil
	case <-state.done:
		return state.terminal()
	}
}

// StopAdmission 业务作用：先撤销本流后续交付并通知原操作取消，加入事务时未完整消费也保留原事务失败。
// 参数说明: 无。
// 返回：只发出本流停止信号；worker、原生及日志仍须实际退出，不能据此认定资源已经归还。
func (s *OwnedStream) StopAdmission() {
	if s == nil || s.state == nil {
		return
	}
	state := s.state
	state.mu.Lock()
	if state.stopped || state.finished {
		state.mu.Unlock()
		return
	}
	state.stopped = true
	if state.sealed {
		// 已封口的完成观察仍须接收取消；不再登记新输出，避免关闭等待与收尾互等。
		cancel := state.cancel
		state.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return
	}
	state.auxiliary++
	finish := !state.claimed
	state.claimed = true
	cancel := state.cancel
	state.mu.Unlock()
	returned := false
	defer func() {
		state.endAuxiliary()
		if finish {
			state.finish(nil, nil, nil, !returned, false)
		}
	}()
	if cancel != nil {
		cancel()
	}
	fileLogger.Info("SQLite owned stream admission closed", "operation", "owned_stream_stopped", "source_id", state.source.identity.OwnerID, "stream_id", state.id)
	returned = true
}

// Close 业务作用：停止本流并观察开始阶段、worker、原生及终态日志的真实完成，不关闭原Source。
// 参数说明：
// - ctx：仅本次等待预算，等待超时不清除正在进行的责任，后续可继续Close。
// 返回：真实完成后保留原操作原因，未开始关闭为nil；取消或期限不足只结束本次等待，不制造已退出事实。
func (s *OwnedStream) Close(ctx context.Context) error {
	if s == nil || s.state == nil || ctx == nil {
		return ErrOwnedStream
	}
	state := s.state
	(&OwnedStream{state: state}).StopAdmission()
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-state.done:
		state.mu.Lock()
		cause := state.err
		state.mu.Unlock()
		if event := state.waitFault.Recovery(); event.Emit {
			fileLogger.Info("SQLite owned stream close observation completed", "operation", "owned_stream_close_recovered", "source_id", state.source.identity.OwnerID, "stream_id", state.id, "suppressed", event.Suppressed)
		}
		return cause
	case <-ctx.Done():
		if event := state.waitFault.Failure(); event.Emit {
			fileLogger.Warn("SQLite owned stream close observation incomplete", "operation", "owned_stream_close_wait", "source_id", state.source.identity.OwnerID, "stream_id", state.id, "suppressed", event.Suppressed)
		}
		if cause := ctx.Err(); cause != nil {
			return cause
		}
		return context.Canceled
	}
}

// Done 业务作用：提供原单次流真实完成的只读通知，使外部观察无需轮询或主动取消业务。
// 参数说明: 无。
// 返回：仅在本流worker、回调及defer和来源引用真实收尾后关闭的原通知；零句柄拒绝，不授予停止或SQL权限。
func (s *OwnedStream) Done() (<-chan struct{}, error) {
	if s == nil || s.state == nil {
		return nil, ErrOwnedStream
	}
	return s.state.done, nil
}

// Snapshot 业务作用：读取同一原控制端的历史及单槽交付事实，不取得数据库执行或关闭权威。
// 参数说明: 无。
// 返回：纯内存自洽值；Finished仅表示本流实际收尾，Exhausted须完整EOF，无效句柄拒绝。
func (s *OwnedStream) Snapshot() (OwnedStreamSnapshot, error) {
	if s == nil || s.state == nil {
		return OwnedStreamSnapshot{}, ErrOwnedStream
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	return OwnedStreamSnapshot{
		StreamID:    state.id,
		SourceID:    state.source.identity.OwnerID,
		Started:     state.started,
		Stopped:     state.stopped,
		Finished:    state.finished,
		Exhausted:   state.finished && state.started && state.err == nil,
		Interrupted: state.interrupted,
		Buffered:    len(state.packets),
		Delivered:   state.delivered,
	}, nil
}

// String 业务作用：默认拥有型流展示不展开SQL、来源或缓冲数据。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s OwnedStream) String() string {
	return "natxsqlite.OwnedStream"
}

// GoString 业务作用：详细拥有型流展示保持执行材料封闭。
// 参数说明: 无。
// 返回：固定摘要。
func (s OwnedStream) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构日志不会隐式读取流状态或业务行。
// 参数说明: 无。
// 返回：固定摘要值。
func (s OwnedStream) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
