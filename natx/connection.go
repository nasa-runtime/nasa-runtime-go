package natx

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"nasa/nalog"
)

var (
	ErrConnectionsDisabled     = errors.New("natx: pooled connections are disabled")
	ErrConnectionCapacity      = errors.New("natx: pooled connection capacity exhausted")
	ErrConnectionClosed        = errors.New("natx: pooled connection scope is closed")
	ErrConnectionBusy          = errors.New("natx: pooled connection operation already active")
	ErrConnectionInScope       = errors.New("natx: independent SQL operation cannot enter a pooled connection scope")
	ErrConnectionInTransaction = errors.New("natx: pooled connection cannot enter a transaction scope")
	ErrConnectionInterrupted   = errors.New("natx: pooled connection operation did not return normally")
	ErrConnectionUnjoinedWork  = errors.New("natx: pooled connection callback left SQL running")
	ErrConnectionArguments     = errors.New("natx: invalid pooled query argument")
	ErrConnectionColumns       = errors.New("natx: pooled query column capacity exceeded")
	ErrConnectionQueryClose    = errors.New("natx: pooled query resource close failed")
	ErrConnectionClosePanic    = errors.New("natx: pooled connection close panicked")
	ErrConnectionCloseExit     = errors.New("natx: pooled connection close exited abnormally")
)

const MaxConnectionQueryBytes = 1 << 20
const MaxConnectionArguments = 4096
const MaxConnectionColumns = 1024

type connectionAccounting struct {
	limit  int
	active int
	faults [4]nalog.EventGate
	waits  nalog.EventGate
}
type connectionKey struct{}

// Connection只交付原池连接的同步prepared查询，不暴露Raw、Close、Begin或事务提交权。
type Connection struct {
	state *connectionState
}
type connectionState struct {
	mu          sync.Mutex
	conn        *sql.Conn
	ctx         context.Context
	cancel      context.CancelFunc
	active      bool
	busy        bool
	done        chan struct{}
	failure     error
	hardFailure bool
	interrupted bool
	cancelled   bool
}
type connectionFailure struct{ cause error }

// Error 业务作用：普通连接失败的默认摘要不展开SQL、参数或宿主失败正文。
// 参数说明: 无。
// 返回：固定失败摘要。
func (e connectionFailure) Error() string {
	return "natx: pooled connection operation failed"
}

// GoString 业务作用：详细诊断同样保持原连接及业务材料私有。
// 参数说明: 无。
// 返回：固定失败摘要。
func (e connectionFailure) GoString() string {
	return e.Error()
}

// Unwrap 业务作用：为业务显式保留原失败和关闭证据，不根据错误正文裁决。
// 参数说明: 无。
// 返回：原原因，可能含敏感材料，由宿主处理和脱敏。
func (e connectionFailure) Unwrap() error {
	return e.cause
}

// fromConnection 业务作用：识别普通借用context，阻止其退回默认池或混入其它SQL控制域。
// 参数说明：
// - ctx：业务传播的context，可为nil。
// 返回：原私有状态，缺失时nil；不授予已结束作用域新的SQL资格。
func fromConnection(ctx context.Context) *connectionState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(connectionKey{}).(*connectionState)
	return state
}

// WithConnection 业务作用：在固定来源借用普通池连接，不隐式BEGIN，实际查询和关闭责任结束后才归还独立容量。
// 参数说明：
// - ctx：取池、所有查询与消费共用的总预算，不得携带既有SQL作用域。
// - action：同步组织并等待全部查询的闭包，健康连接完成后返池；不得用SQL留下事务或会话控制状态。
// 返回：全部实际工作确认时nil；失败不撤销已自动提交的副作用，异常及失败连接保守退役，清理未确认会永久撤销来源准入。
func (s *Source) WithConnection(ctx context.Context, action func(context.Context, *Connection) error) (err error) {
	return s.withConnectionReport(ctx, ConnectionPurposeDirect, nil, nil, action)
}

// withConnectionReport 业务作用：统一原普通借用及可选取池报告，保持真实清理和原来源容量覆盖同步回调与终态日志。
// 参数说明：
// - ctx：原取池、执行及关闭总预算，不重新设置期限。
// - purpose：已知固定用途，不改变事务或会话门禁。
// - report：可选本次局部报告位置，nil不增加计时；预检拒绝不产生取池尝试。
// - preflight：可选固定政策资格错误，仅在原SQL作用域门禁之后拒绝，不取得连接或改变原拒绝责任。
// - action：实际取得连接且清理证据登记后执行的同步正文。
// 返回：原普通借用结果；报告只描述db.Conn等待，SQL、消费者、后续证据及日志不进入等待时长。
func (s *Source) withConnectionReport(ctx context.Context, purpose ConnectionPurpose, report *ConnectionAcquireReport, preflight error, action func(context.Context, *Connection) error) (err error) {
	if s == nil || s.state == nil {
		return ErrSourceInvalid
	}
	state := s.state
	if ctx == nil || action == nil || purpose < ConnectionPurposeMapper || purpose > ConnectionPurposeDirect {
		return ErrInvalidCall
	}
	if outer := fromConnection(ctx); outer != nil {
		return outer.refuse(ErrConnectionInScope)
	}
	if outer := fromSession(ctx); outer != nil {
		return outer.refuse(ErrConnectionInScope)
	}
	if outer := fromCtx(ctx); outer != nil {
		// 普通借用不能逃离既有事务的回滚边界，拒绝先由原事务保留，尚不取得第二个连接。
		if cause := outer.checkSource(state); cause != nil {
			return cause
		}
		return outer.runNested(ctx, func(context.Context) error {
			return ErrConnectionInTransaction
		})
	}
	// 原SQL作用域的拒绝已经保留，政策不符不能再取得来源容量或开始取池。
	if preflight != nil {
		state.observeConnection(ctx, preflight, 1)
		return preflight
	}
	if cause, canceled := state.acquireConnection(ctx); cause != nil {
		category := 1
		if canceled {
			category = 2
		}
		state.observeConnection(ctx, cause, category)
		return connectionFailure{cause: cause}
	}
	defer state.releaseConnection()
	var conn *sql.Conn
	var cleanup <-chan struct{}
	var retired func() bool
	var scope *connectionState
	returned := false
	category := 0
	err = ErrConnectionInterrupted
	defer func() {
		// 清理先登记为defer，封闭、取消或日志异常也不能跳过原物理连接的真实收尾。
		defer func() {
			var closeErr error
			driverExited := false
			if conn != nil {
				if err != nil || !returned {
					closeErr = disposeSession(conn, cleanup)
					driverExited = cleanup != nil
				} else {
					closeErr, driverExited = closePooledConnection(conn, cleanup, retired)
				}
			}
			if closeErr != nil {
				// 首次未确认关闭先永久撤权，不能靠后续成功或重复Close重获来源资格。
				state.poisonDriverCleanup(closeErr)
				category = 3
				err = errors.Join(err, driverCleanupFailure{cause: closeErr})
			}
			if driverExited {
				observeDriverCleanupComplete()
			}
			if scope != nil {
				scope.mu.Lock()
				scope.conn = nil
				scope.ctx = nil
				scope.cancel = nil
				scope.mu.Unlock()
			}
			if returned && category != 3 && scope != nil && scope.cancelled && !scope.hardFailure && !scope.interrupted {
				category = 2
			}
			if err != nil {
				err = connectionFailure{cause: err}
			}
			state.observeConnection(ctx, err, category)
		}()
		if scope != nil {
			err = errors.Join(err, scope.seal())
		}
	}()
	var cause error
	var started time.Time
	if report != nil {
		*report = ConnectionAcquireReport{
			Observed: true,
			Source:   state.identity,
			Purpose:  purpose,
			Outcome:  ConnectionAcquireOther,
		}
		started = time.Now()
	}
	conn, cause = state.db.Conn(ctx)
	if report != nil {
		report.Duration = time.Since(started)
		if cause == nil {
			report.Outcome = ConnectionAcquireOK
		}
	}
	if cause != nil {
		err = cause
		contextErr := ctx.Err()
		if contextErr != nil {
			category = 2
		}
		if report != nil {
			// 只复用原取消检查的标准哨兵，不为报告访问驱动错误的任意方法或解析正文。
			switch contextErr {
			case context.DeadlineExceeded:
				report.Outcome = ConnectionAcquireTimeout
			case context.Canceled:
				report.Outcome = ConnectionAcquireCancelled
			}
		}
		return err
	}
	cleanup, cause = captureDriverCleanup(conn, state.identity.Driver)
	if cause != nil {
		state.poisonDriverCleanup(cause)
		err = cause
		observeDriverCleanup(false)
		return err
	}
	if cleanup != nil {
		observeDriverCleanup(true)
		retired, cause = captureConnectionRetirement(conn)
		if cause != nil {
			state.poisonDriverCleanup(cause)
			err = cause
			return err
		}
	}
	scopeCtx, cancel := context.WithCancel(ctx)
	scope = &connectionState{
		conn:   conn,
		cancel: cancel,
		active: true,
		done:   make(chan struct{}),
	}
	scope.ctx = context.WithValue(scopeCtx, connectionKey{}, scope)
	if cause := scope.ctx.Err(); cause != nil {
		err = cause
		category = 2
		return err
	}
	err = action(scope.ctx, &Connection{state: scope})
	previous := err
	err = ErrConnectionInterrupted
	cause = ctx.Err()
	err = previous
	if cause != nil {
		scope.mu.Lock()
		scope.cancelled = true
		scope.mu.Unlock()
		if err == nil {
			err = cause
		}
	}
	returned = true
	return err
}

// acquireConnection 业务作用：在取池前登记独立普通借用容量，关闭或超量时不堆积内部等待者。
// 参数说明：
// - ctx：原总预算，用于发送前取消裁决。
// 返回：获得名额时nil；第二值仅标识发送前取消，不把执行后的失败降为准入取消。
func (s *sourceState) acquireConnection(ctx context.Context) (error, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err, true
	}
	if s.closed {
		return ErrSourceClosed, false
	}
	if s.connections.limit == 0 {
		return ErrConnectionsDisabled, false
	}
	if s.connections.active >= s.connections.limit {
		return ErrConnectionCapacity, false
	}
	s.connections.active++
	return nil, false
}

// releaseConnection 业务作用：实际查询、消费、关闭和终态观察退出后归还普通借用名额。
// 参数说明: 无。
// 返回：责任减一，所有SQL域排干后通知已经关闭的来源，不关闭宿主池。
func (s *sourceState) releaseConnection() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.connections.active--
	if s.closed && s.active == 0 && s.sessions.active == 0 && s.connections.active == 0 {
		close(s.done)
	}
}

// begin 业务作用：复验原普通连接context、存活资格和唯一执行位，防止重入或跨作用域使用。
// 参数说明：
// - ctx：从原借用context派生的查询预算，不能替换成独立context。
// 返回：获得执行位时nil，失败不取得连接或发起新SQL。
func (s *connectionState) begin(ctx context.Context) error {
	if other := fromConnection(ctx); other != s {
		// 拒绝也必须保留到错误context所代表的原作用域，不能让跨域误用被忽略后继续副作用。
		var cause error = ErrConnectionInScope
		if other != nil {
			other.refuse(cause)
		} else if transaction := fromCtx(ctx); transaction != nil {
			cause = transaction.runNested(ctx, func(context.Context) error {
				return ErrConnectionInScope
			})
		} else if session := fromSession(ctx); session != nil {
			session.refuse(cause)
		}
		return s.refuse(cause)
	}
	if err := ctx.Err(); err != nil {
		return s.refuse(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active {
		return ErrConnectionClosed
	}
	if s.failure != nil {
		return connectionFailure{cause: s.failure}
	}
	if s.busy {
		s.failure = ErrConnectionBusy
		return ErrConnectionBusy
	}
	s.busy = true
	return nil
}

// refuse 业务作用：保留普通借用内的首个拒绝，避免忽略控制冲突后继续新的自动提交语句。
// 参数说明：
// - cause：原门禁原因，不能撤销已经完成的语句副作用。
// 返回：原原因；已封闭状态不重获资格。
func (s *connectionState) refuse(cause error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active && s.failure == nil {
		s.failure = cause
	}
	return cause
}

// end 业务作用：查询、宿主消费和真实资源关闭后归还唯一执行位，原失败先于后续准入生效。
// 参数说明：
// - cause：真实终态，异常退出使用固定中断分类。
// 返回：首错保留；已封闭作用域的最后实际工作退出后通知等待者。
func (s *connectionState) end(cause error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cause != nil && s.failure == nil {
		s.failure = cause
	}
	if cause == ErrConnectionInterrupted {
		s.interrupted = true
	}
	s.busy = false
	if !s.active {
		close(s.done)
	}
}

// seal 业务作用：先关闭普通借用准入，再取消并等待已进入的查询及消费真实退出。
// 参数说明: 无。
// 返回：首错、未等待工作及取消异常，等待不因观察期限而提前释放连接。
func (s *connectionState) seal() error {
	s.mu.Lock()
	s.active = false
	if s.busy {
		s.interrupted = true
	}
	if s.busy && s.failure == nil {
		// 回调提前返回不代表SQL结束，先保留未等待事实，不能把仍在消费的连接交回池。
		s.failure = ErrConnectionUnjoinedWork
	}
	if !s.busy {
		close(s.done)
	}
	s.mu.Unlock()
	cancelErr := cancelSessionContext(s.cancel)
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return errors.Join(s.failure, cancelErr)
}

// InFlightConnections 业务作用：独立观察普通连接当前真实取池、查询、消费、关闭及日志责任。
// 参数说明: 无。
// 返回：本来源普通借用数；零值来源为0，不预留后续资格。
func (s *Source) InFlightConnections() int {
	if s == nil || s.state == nil {
		return 0
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	return s.state.connections.active
}

// String 业务作用：普通连接默认格式化不展开原连接、context或业务失败。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Connection) String() string {
	return "natx.Connection"
}

// GoString 业务作用：详细诊断同样保持借用材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Connection) GoString() string {
	return c.String()
}
