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

var ErrBorrowClosed = errors.New("natx-sqlite: connection borrow is closed")
var ErrBorrowScope = errors.New("natx-sqlite: connection context scope rejected")
var ErrBorrowBusy = errors.New("natx-sqlite: connection borrow already executing")
var ErrBorrowUnjoined = errors.New("natx-sqlite: callback left connection work running")
var ErrBorrowInterrupted = errors.New("natx-sqlite: connection borrow did not return normally")
var ErrBorrowRejected = errors.New("natx-sqlite: connection borrow explicitly rejected")

var borrowFaults [2]nalog.EventGate

type borrowKey struct{}

type Connection struct {
	state      *borrowState
	permission *connectionPermission
}

// TransactionBound 业务作用：读取原连接句柄的固定事务归属，供共享缓存默认绕过事务视图。
// 参数说明: 无。
// 返回：曾绑定原事务时true，零句柄false；封闭后仍只是历史事实，不证明当前可执行或授予事务权限。
func (c *Connection) TransactionBound() bool {
	if c == nil || c.state == nil {
		return false
	}
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	return c.state.transaction != nil
}

// Reject 业务作用：在宿主映射、校验或诊断之前永久拒绝本次借用，使吞掉业务错误也不能恢复其执行资格。
// 参数说明: 无。
// 返回：原首次固定失败；首次显式拒绝为ErrBorrowRejected，已封闭或无效句柄为ErrBorrowClosed，不触碰后来使用者。
func (c *Connection) Reject() error {
	var original *borrowState
	if c != nil {
		original = c.state
	}
	if original == nil {
		return ErrBorrowClosed
	}
	if c.permission != nil {
		c.permission.mu.Lock()
		defer c.permission.mu.Unlock()
		if c.permission.sealed {
			return ErrBorrowClosed
		}
	}
	// 先短内存撤销原生复用并通知原context，再由本次真实SQL和借用终态完成关闭与日志；不在此等待IO。
	return original.refuse(ErrBorrowRejected)
}

type borrowState struct {
	mu             sync.Mutex
	source         *dataSourceState
	child          *sourceConnection
	deadline       time.Time
	ctx            context.Context
	stopped        chan struct{}
	revoked        chan struct{}
	watchDone      chan struct{}
	sealed         bool
	failure        error
	operation      *borrowOperation
	connectionSlot *transactionCall
	mayWrite       atomic.Bool
	transaction    *transactionState
}

type borrowOperation struct {
	done chan struct{}
}

type BorrowError struct {
	cause          error
	cancellation   error
	MayHaveWritten bool
}

// Cancellation 业务作用：读取原框架终态明确保留的标准取消事实，使适配器无需为观测遍历宿主回调错误链。
// 参数说明: 无。
// 返回：仅可能为context.Canceled、context.DeadlineExceeded或nil；nil表示没有明确框架证据，不证明请求未取消，也不推断业务错误原因。
func (e *BorrowError) Cancellation() error {
	if e == nil {
		return nil
	}
	return e.cancellation
}

// Error 业务作用：默认错误展示不展开业务回调、SQL、绑定或文件材料。
// 参数说明: 无。
// 返回：固定借用失败摘要，实际写入可能性由显式字段表达。
func (e *BorrowError) Error() string {
	return "natx-sqlite: connection borrow failed"
}

// GoString 业务作用：详细格式化也不展开宿主回调错误材料。
// 参数说明: 无。
// 返回：固定摘要。
func (e *BorrowError) GoString() string {
	return e.Error()
}

// Unwrap 业务作用：允许业务显式识别固定失败和自身回调原因，不由组件日志遍历错误链。
// 参数说明: 无。
// 返回：原有界原因组合；可能含宿主材料，应由宿主自行脱敏，nil接收者返回nil。
func (e *BorrowError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// LogValue 业务作用：结构化日志不自动展开回调错误链。
// 参数说明: 无。
// 返回：固定摘要。
func (e *BorrowError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// borrowFromContext 业务作用：识别原私有借用作用域，阻止旧context退回默认池或混入另一物理借用。
// 参数说明：
// - ctx：调用方传播的context，nil表示缺席。
// 返回：原私有作用域或nil，不据此恢复已经封闭的执行资格。
func borrowFromContext(ctx context.Context) *borrowState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(borrowKey{}).(*borrowState)
	return state
}

// refuse 业务作用：把活跃借用的首次越界保留到回调终态，并在日志前撤销对应原生复用权。
// 参数说明：
// - reason：本包固定作用域、并发或执行失败类别。
// 返回：原首次固定失败；已经封闭的旧句柄只返回Closed，不接触已回池连接或后来使用者。
func (s *borrowState) refuse(reason error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.refuseLocked(reason)
}

// refuseLocked 业务作用：在原域门禁内原子保留拒绝与撤权，使封闭不能越过已经识别的失败意图。
// 参数说明：
// - reason：本包固定失败类别。
// 返回：首次失败或Closed；调用方须持mu，全程只有短内存保护，不进入宿主或日志IO。
func (s *borrowState) refuseLocked(reason error) error {
	if s.sealed {
		return ErrBorrowClosed
	}
	first := s.failure == nil
	if first {
		s.failure = reason
	}
	failure := s.failure
	// 活跃域失去资格先停止原生，再通知context；旧已封闭域不能借拒绝路径关闭下一位使用者。
	s.child.owner.StopAdmission()
	if first {
		close(s.revoked)
	}
	return failure
}

// begin 业务作用：在宿主context回调之前取得本域唯一SQL责任，避免并发或逃逸操作被父回调误计完成。
// 参数说明: 无。
// 返回：活跃健康且无其它SQL时登记独立操作；封闭或已有失败固定拒绝，不进入原生调用。
func (s *borrowState) begin() (*borrowOperation, error) {
	return s.beginWithSlot(nil)
}

// beginWithSlot 业务作用：在唯一SQL责任之外复验整段事务连接独占，未持原凭证者不能在空闲SQL间隙插入操作。
// 参数说明：
// - slot：原Connection捕获的独占凭证，普通SQL为nil，不能从宿主context取得或替换。
// 返回：原域健康、槽归属及SQL互斥均成立时取得责任；旧凭证返回Closed，争用先保留原域失败，不进入原生调用。
func (s *borrowState) beginWithSlot(slot *transactionCall) (*borrowOperation, error) {
	s.mu.Lock()
	// 封闭后的旧凭证不接触物理连接，避免后续使用者被历史句柄拒绝或停止路径影响。
	if s.sealed {
		s.mu.Unlock()
		return nil, ErrBorrowClosed
	}
	if s.failure != nil {
		err := s.failure
		s.mu.Unlock()
		return nil, err
	}
	if slot != nil && s.connectionSlot != slot {
		s.mu.Unlock()
		return nil, ErrBorrowClosed
	}
	// 整段回调的持有权先于单条SQL互斥，不能因当前没有statement就从其它入口插入事务动作。
	if s.connectionSlot != nil && s.connectionSlot != slot {
		err := s.refuseLocked(ErrBorrowBusy)
		s.mu.Unlock()
		return nil, err
	}
	if s.operation != nil {
		s.mu.Unlock()
		return nil, s.refuse(ErrBorrowBusy)
	}
	operation := &borrowOperation{done: make(chan struct{})}
	s.operation = operation
	s.mu.Unlock()
	return operation, nil
}

// finish 业务作用：只在真实SQL、context和方法日志全部退出后通知父借用，本次旧凭证不能结束其它操作。
// 参数说明：
// - operation：本次begin取得的原私有凭证。
// 返回：原凭证仍匹配才清空并关闭通知，不归还整源或物理连接容量。
func (s *borrowState) finish(operation *borrowOperation) {
	s.mu.Lock()
	if s.operation == operation {
		s.operation = nil
		close(operation.done)
	}
	s.mu.Unlock()
}

// seal 业务作用：回调退出先永久封闭借用，再等待已受理的真实SQL和取消监督退出，避免逃逸工作影响回池后的连接。
// 参数说明：
// - interrupted：回调或外层流程没有正常返回，必须退役物理连接。
// 返回：保留的首次失败；逃逸操作固定Unjoined且实际等待完成，旧句柄从封闭瞬间起不再取得执行权。
func (s *borrowState) seal(interrupted bool) error {
	s.mu.Lock()
	if !s.sealed {
		s.sealed = true
		close(s.stopped)
	}
	operation := s.operation
	var nested []*transactionCall
	if s.transaction != nil {
		for call := range s.transaction.nested {
			nested = append(nested, call)
		}
	}
	if interrupted && s.failure == nil {
		s.failure = ErrBorrowInterrupted
	}
	if (operation != nil || len(nested) != 0) && s.failure == nil {
		s.failure = ErrBorrowUnjoined
	}
	retire := interrupted || operation != nil || len(nested) != 0 || s.failure != nil
	s.mu.Unlock()
	// 封闭先于取消和等待，源借用仍保留；已有工作未真正退出时不能让同一物理连接交给下一作用域。
	if retire {
		s.child.owner.StopAdmission()
	}
	if operation != nil {
		<-operation.done
	}
	for _, call := range nested {
		<-call.done
	}
	if s.watchDone != nil {
		<-s.watchDone
	}
	s.mu.Lock()
	err := s.failure
	s.mu.Unlock()
	return err
}

// String 业务作用：默认展示连接使用句柄时不展开原SQL、文件或context材料。
// 参数说明: 无。
// 返回：固定摘要，不表示当前仍有使用资格。
func (c Connection) String() string {
	return "natxsqlite.Connection"
}

// GoString 业务作用：详细格式化同样保护借用材料。
// 参数说明: 无。
// 返回：固定摘要。
func (c Connection) GoString() string {
	return c.String()
}

// LogValue 业务作用：日志不自动遍历借用内部控制状态。
// 参数说明: 无。
// 返回：固定摘要。
func (c Connection) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
