package namappersqlite

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

var ErrOwnedStreamState = errors.New("namapper-sqlite: owned stream state rejected")
var ErrOwnedStreamInterrupted = errors.New("namapper-sqlite: owned stream interrupted")

// OwnedStream保持原静态stream方法及单次原生控制，不拥有Source或连接，须显式Start和Close。
type OwnedStream[T any] struct {
	state *ownedQueryState[T]
}

type ownedQueryExit uint8

const (
	ownedQueryNormal ownedQueryExit = iota
	ownedQueryPanic
	ownedQueryGoexit
)

type ownedQueryStart struct {
	cause error
	exit  ownedQueryExit
}

type ownedQueryRequest struct {
	jobs      chan *ownedQueryJob
	ready     chan struct{}
	available bool
}

type ownedQueryJob struct {
	ctx   context.Context
	row   *sqlite.RowSnapshot
	done  chan struct{}
	cause error
	exit  ownedQueryExit
	stage FailureStage
}

type ownedQueryState[T any] struct {
	mu           sync.Mutex
	query        *queryState[T]
	joinOnly     bool
	work         *sqlite.TransactionWork
	native       *sqlite.OwnedStream
	nativeDone   <-chan struct{}
	ready        chan struct{}
	startup      chan ownedQueryStart
	entered      chan context.Context
	flowReady    chan struct{}
	flowOnce     sync.Once
	flowTried    bool
	flowObserved bool
	requests     chan *ownedQueryRequest
	stop         chan struct{}
	done         chan struct{}
	started      bool
	stopped      bool
	finished     bool
	reading      bool
	request      context.Context
	call         *core.MapperCallScope
	stage        FailureStage
	bodyCause    error
	exit         ownedQueryExit
	mapped       int
	failure      error
}

// PrepareOwned 业务作用：纯内存固定原stream方法、来源、解码器及显式参数，提前交付单次拥有型控制端。
// 参数说明：
// - args：原静态结构绑定顺序的显式SQLite值，BLOB与文本由原语句构造冻结。
// 返回：未执行的强类型拥有型流；mandatory、动态或写形态拒绝，auto也只允许独立Start，不在环境事务中异步继续。
func (q *StreamQuery[T]) PrepareOwned(args []sqlite.SQLValue) (*OwnedStream[T], error) {
	return q.prepareOwned(args, false)
}

// PrepareJoinedOwned 业务作用：纯内存声明仅加入原环境事务的强类型流，保留原提交等待到映射及Core观察真实退出。
// 参数说明：
// - args：原静态绑定顺序的显式SQLite值，文本及BLOB由原语句构造冻结。
// 返回：未开始的单次控制端；接受auto或mandatory，拒绝never、动态、非stream或写形态。Start必须已有同源事务，不创建BEGIN或独立取池，父正文须等待完整EOF及真实完成。
func (q *StreamQuery[T]) PrepareJoinedOwned(args []sqlite.SQLValue) (*OwnedStream[T], error) {
	return q.prepareOwned(args, true)
}

// prepareOwned 业务作用：冻结单次流的独立或加入合同及原观察回调，不按Start时的环境隐式改变传播方式。
// 参数说明：
// - args：原静态结构绑定顺序的显式值。
// - joinOnly：true要求已有原事务，false要求独立执行。
// 返回：未执行控制端；传播声明不符或参数不完整时拒绝，不登记来源、逻辑或原生尝试。
func (q *StreamQuery[T]) prepareOwned(args []sqlite.SQLValue, joinOnly bool) (*OwnedStream[T], error) {
	if q == nil || q.state == nil {
		return nil, ErrInvalid
	}
	query := q.state
	if !query.policy.stream || query.policy.write || query.dynamic != nil || !joinOnly && query.requirement == sqlite.TransactionRequired || joinOnly && query.requirement == sqlite.TransactionForbidden {
		return nil, ErrInvalid
	}
	if len(args) != query.binds {
		return nil, ErrArgumentCount
	}
	statement, err := sqlite.NewStatement(query.sql, args, query.options)
	if err != nil {
		return nil, err
	}
	state := &ownedQueryState[T]{
		query:     query,
		joinOnly:  joinOnly,
		ready:     make(chan struct{}),
		startup:   make(chan ownedQueryStart, 1),
		entered:   make(chan context.Context, 1),
		flowReady: make(chan struct{}),
		requests:  make(chan *ownedQueryRequest),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
		stage:     StageSource,
	}
	config := sqlite.OwnedStreamConfig{
		Observer:          &query.native,
		OnEntered:         state.onEntered,
		OnNativeCompleted: state.onNativeCompleted,
	}
	if joinOnly {
		state.native, err = sqlite.NewJoinedOwnedStreamWithConfig(&query.client.source, statement, config)
	} else {
		state.native, err = sqlite.NewOwnedStreamWithConfig(&query.client.source, statement, config)
	}
	if err != nil {
		return nil, err
	}
	state.nativeDone, err = state.native.Done()
	if err != nil {
		return nil, err
	}
	return &OwnedStream[T]{state: state}, nil
}

// Start 业务作用：开始原方法唯一逻辑调用，并在调用方原栈进入Native的来源资格及首次预算门禁。
// 参数说明：
// - ctx：原请求及SQL域；独立声明拒绝所有SQL域，加入声明仅原同源事务。方法预算从本次Start开始，不按Next续期。
// 返回：原生准入成功才nil，不保证首行或完整SQL成功；开始阶段panic及Goexit原样传播，后台仍完成实际观察与排干。
func (s *OwnedStream[T]) Start(ctx context.Context) error {
	if s == nil || s.state == nil || ctx == nil {
		return ErrInvalid
	}
	state := s.state
	started := time.Now()
	state.mu.Lock()
	if state.started || state.stopped {
		state.mu.Unlock()
		return ErrOwnedStreamState
	}
	state.started, state.request = true, ctx
	state.mu.Unlock()
	go state.dispatch()
	select {
	case <-state.ready:
	case <-state.done:
		return state.result()
	}
	receipt := ownedQueryStart{
		cause: ErrOwnedStreamInterrupted,
		exit:  ownedQueryGoexit,
	}
	published := false
	defer func() {
		if !published {
			state.startup <- receipt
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
		bound := &queryContext{
			Context: ctx,
			maximum: started.Add(state.query.options.Timeout),
		}
		if state.joinOnly {
			work, cause := (&state.query.client.source).RetainTransactionWork(bound)
			receipt.cause = cause
			if cause == nil {
				state.mu.Lock()
				state.work = work
				state.mu.Unlock()
				// 只有原已登记责任能启动本流，不能在宿主预算之后重新读取可变SQL身份。
				receipt.cause = state.native.StartWithTransactionWork(work)
			}
		} else {
			receipt.cause = state.native.Start(bound)
		}
		returned = true
	}()
	if !returned {
		receipt.exit = ownedQueryPanic
		state.startup <- receipt
		published = true
		panic(panicValue)
	}
	receipt.exit = ownedQueryNormal
	state.startup <- receipt
	published = true
	if receipt.cause != nil {
		<-state.done
		return state.result()
	}
	return nil
}

// Next 业务作用：在调用方原栈解码一行，并以分发器任务收据保持原Source、行期限及全部解码defer的真实责任。
// 参数说明: 无。
// 返回：有效T、true、nil，完整EOF为零值、false、nil；失败无部分T，原行首错不能被吞，panic及Goexit保持调用方语义。
func (s *OwnedStream[T]) Next() (T, bool, error) {
	var zero T
	if s == nil || s.state == nil {
		return zero, false, ErrInvalid
	}
	state := s.state
	state.mu.Lock()
	if !state.started || state.reading {
		state.mu.Unlock()
		return zero, false, ErrOwnedStreamState
	}
	if state.finished {
		cause := state.failure
		state.mu.Unlock()
		return zero, false, cause
	}
	state.reading = true
	state.mu.Unlock()
	defer func() {
		state.mu.Lock()
		state.reading = false
		state.mu.Unlock()
	}()
	request := &ownedQueryRequest{
		jobs:  make(chan *ownedQueryJob),
		ready: make(chan struct{}),
	}
	select {
	case state.requests <- request:
	case <-state.done:
		return zero, false, state.result()
	}
	select {
	case job := <-request.jobs:
		value, err := state.decode(job)
		if err != nil {
			<-state.done
			return zero, false, state.result()
		}
		select {
		case <-request.ready:
			cause := state.deliveryCause(job.ctx)
			if request.available && cause == nil {
				return value, true, nil
			}
			state.recordDeliveryCause(cause)
			state.stopAdmission()
			<-state.done
			return zero, false, state.result()
		case <-state.done:
			return zero, false, state.result()
		}
	case <-request.ready:
		return zero, false, state.result()
	case <-state.done:
		return zero, false, state.result()
	}
}

// StopAdmission 业务作用：先拒绝后续强类型领取并通知原Native取消，已经进入的解码仍须实际退出。
// 参数说明: 无。
// 返回：只发出本流停止，不关闭Source，不把取消视作Dispatcher或原生已经结束。
func (s *OwnedStream[T]) StopAdmission() {
	if s != nil && s.state != nil {
		s.state.stopAdmission()
	}
}

// Close 业务作用：停止本流并等待Native、解码任务和原逻辑及流观察的真实结束，不接管原Source。
// 参数说明：
// - ctx：本次等待预算，不能为执行或Next续期。
// 返回：实际完成后的原查询原因，等待不足返回本次取消；后续可继续Close，未开始关闭为nil。
func (s *OwnedStream[T]) Close(ctx context.Context) error {
	if s == nil || s.state == nil || ctx == nil {
		return ErrInvalid
	}
	state := s.state
	state.stopAdmission()
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-state.done:
		return state.result()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Done 业务作用：提供包含原生、任务收据、Core观察及本流事务责任结束的只读完成通知，不主动停止或轮询。
// 参数说明: 无。
// 返回：原通知及合法性；关闭不证明成功EOF，原原因由Next或Close读取。
func (s *OwnedStream[T]) Done() (<-chan struct{}, error) {
	if s == nil || s.state == nil {
		return nil, ErrInvalid
	}
	return s.state.done, nil
}

// String 业务作用：默认强类型拥有流展示不展开模板、参数或解码器。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s OwnedStream[T]) String() string {
	return "namappersqlite.OwnedStream"
}

// GoString 业务作用：详细展示同样保持业务材料私有。
// 参数说明: 无。
// 返回：固定摘要。
func (s OwnedStream[T]) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构日志不会隐式读取拥有流或业务值。
// 参数说明: 无。
// 返回：固定摘要值。
func (s OwnedStream[T]) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
