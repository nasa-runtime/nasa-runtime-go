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
	ErrSessionsDisabled     = errors.New("natx: dedicated sessions are disabled")
	ErrSessionCapacity      = errors.New("natx: dedicated session capacity exhausted")
	ErrSessionClosed        = errors.New("natx: dedicated session scope is closed")
	ErrSessionBusy          = errors.New("natx: dedicated session operation already active")
	ErrSessionInTransaction = errors.New("natx: dedicated session cannot enter a transaction scope")
	ErrSessionInScope       = errors.New("natx: independent SQL scope cannot enter a dedicated session context")
	ErrSessionInterrupted   = errors.New("natx: dedicated session did not return normally")
	ErrSessionUnjoinedWork  = errors.New("natx: dedicated session callback left SQL running")
	ErrSessionCleanup       = errors.New("natx: dedicated session close unconfirmed")
	ErrSessionClosePanic    = errors.New("natx: dedicated driver close panicked")
	ErrSessionCloseExit     = errors.New("natx: dedicated driver close exited abnormally")
	ErrSessionCancelPanic   = errors.New("natx: session context cancellation panicked")
	ErrSessionCancelExit    = errors.New("natx: session context cancellation exited abnormally")
)

type sessionAccounting struct {
	limit    int
	active   int
	closeErr error
	faults   [4]nalog.EventGate
	waits    nalog.EventGate
}

type sessionKey struct{}

// Session仅在原WithSession作用域开放SQL及结构化事务，不暴露Raw、Close、池或直接Commit/Rollback接口。
type Session struct {
	state *sessionState
}

type sessionState struct {
	mu          sync.Mutex
	conn        *sql.Conn
	ctx         context.Context
	cancel      context.CancelFunc
	active      bool
	busy        bool
	done        chan struct{}
	failure     error
	interrupted bool
	driver      string
}

type sessionFailure struct {
	cause   error
	cleanup error
}

// validSessionDriver 业务作用：仅对已明确物理退役合同的原生驱动开放独占会话，避免把通用SQL能力当作安全关闭证据。
// 参数说明：
// - description：来源读取的实际驱动类型描述。
// 返回：原生MySQL、pq或pgx stdlib为true，其它驱动仍可使用普通事务但不能开启独占会话。
func validSessionDriver(description string) bool {
	switch description {
	case "github.com/go-sql-driver/mysql.MySQLDriver", "github.com/lib/pq.Driver", "github.com/jackc/pgx/v5/stdlib.Driver":
		return true
	default:
		return false
	}
}

// Error 业务作用：让独占会话失败默认摘要不展开SQL、连接材料或业务错误。
// 参数说明: 无。
// 返回：固定失败摘要。
func (e sessionFailure) Error() string {
	return "natx: dedicated session operation unconfirmed"
}

// Unwrap 业务作用：给授权宿主分别保留业务与未确认关闭证据，不自动输出原材料。
// 参数说明: 无。
// 返回：最多三个非空原因的新切片；关闭失败额外包含ErrSessionCleanup分类。
func (e sessionFailure) Unwrap() []error {
	var causes []error
	if e.cause != nil {
		causes = append(causes, e.cause)
	}
	if e.cleanup != nil {
		causes = append(causes, ErrSessionCleanup, e.cleanup)
	}
	return causes
}

// GoString 业务作用：详细格式化同样保持原业务和驱动材料私有。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e sessionFailure) GoString() string {
	return e.Error()
}

// fromSession 业务作用：识别本包固定的独占会话context，阻止嵌套作用域回退到另一个池。
// 参数说明：
// - ctx：业务传播的原context，可为nil。
// 返回：私有作用域状态，缺失时nil；状态描述不授予新的连接资格。
func fromSession(ctx context.Context) *sessionState {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(sessionKey{}).(*sessionState)
	return s
}

// WithSession 业务作用：在命名来源保留独占物理会话，实际SQL及关闭退出前不归还容量，结束后始终弃置连接。
// 参数说明：
// - ctx：整个作用域的原总期限，不为每条SQL续期。
// - action：同步等待全部SQL、发布及派生工作的闭包；只能通过交付Session执行本会话SQL。
// 返回：闭包、SQL及首次物理关闭均确认时nil；不声明SQL事务提交结果，未确认关闭永久停止来源准入并保留证据。
func (s *Source) WithSession(ctx context.Context, action func(context.Context, *Session) error) (err error) {
	return s.withSessionReport(ctx, ConnectionPurposeDirect, nil, nil, action)
}

// withSessionReport 业务作用：固定原来源并复用独占会话的控制与退役顺序，可选记录单次真实取池事实。
// 参数说明：
// - ctx：原SQL域传播与总预算。
// - purpose：固定取池用途，不表示会话容量排队。
// - report：可选独立报告目标，nil保持旧入口不计时。
// - preflight：显式观察入口冻结的政策资格失败，不能抢在原SQL作用域保护之前处理。
// - action：原会话准备完成后执行的同步正文。
// 返回：原会话裁决，任何报告都不提前归还来源、会话额度或物理连接责任。
func (s *Source) withSessionReport(ctx context.Context, purpose ConnectionPurpose, report *ConnectionAcquireReport, preflight error, action func(context.Context, *Session) error) (err error) {
	if s == nil || s.state == nil {
		return ErrSourceInvalid
	}
	state := s.state
	if ctx == nil || action == nil {
		return ErrInvalidCall
	}
	if connection := fromConnection(ctx); connection != nil {
		return connection.refuse(ErrConnectionInScope)
	}
	if outer := fromSession(ctx); outer != nil {
		return outer.refuse(ErrSessionInScope)
	}
	if outer := fromCtx(ctx); outer != nil {
		// 会话锁与业务事务不能隐式分属两个连接，先撤销原事务提交资格再拒绝，无取池副作用。
		if cause := outer.checkSource(state); cause != nil {
			return cause
		}
		return outer.runNested(ctx, func(context.Context) error {
			return ErrSessionInTransaction
		})
	}
	// 原SQL域拒绝已经保留，政策失败不应取得会话额度或触发实际取池。
	if preflight != nil {
		return preflight
	}
	if purpose < ConnectionPurposeMapper || purpose > ConnectionPurposeDirect {
		return ErrInvalidCall
	}
	if cause, canceled := state.acquireSession(ctx); cause != nil {
		category := 1
		if canceled {
			category = 2
		}
		state.observeSession(cause, category)
		return &sessionFailure{cause: cause}
	}
	defer state.releaseSession()
	var conn *sql.Conn
	var driverCleanup <-chan struct{}
	var scope *sessionState
	category := 0
	returned := false
	err = ErrSessionInterrupted
	defer func() {
		value := recover()
		abnormal := value != nil || !returned && err == ErrSessionInterrupted
		if scope != nil {
			cause, stepAbnormal := scope.seal()
			err = errors.Join(err, cause)
			abnormal = abnormal || stepAbnormal
		}
		defer func() {
			observationPanic := recover()
			cleanup := disposeSession(conn, driverCleanup)
			if cleanup != nil {
				// 关闭未确认先永久撤权，后续成功或第二次Close不能覆盖第一次失去清理证据的事实。
				state.poisonSession(cleanup)
				category = 3
			}
			if err != nil || cleanup != nil {
				err = &sessionFailure{
					cause:   err,
					cleanup: cleanup,
				}
			}
			if driverCleanup != nil {
				observeDriverCleanupComplete()
			}
			if !abnormal || cleanup != nil {
				state.observeSession(err, category)
			}
			if value != nil {
				panic(value)
			}
			if observationPanic != nil {
				panic(observationPanic)
			}
		}()
		if abnormal {
			// 保护已经生效且退役责任已登记为defer；及时观察异常，日志panic或Goexit也必须完成原物理清理。
			state.observeSession(ErrSessionInterrupted, 0)
		}
	}()
	var cause error
	var started time.Time
	if report != nil {
		started = time.Now()
	}
	conn, cause = state.db.Conn(ctx)
	if report != nil {
		// 在任何清理证据、会话动作或取消分类之前固定SDK终点，后续失败不抹去成功取池事实。
		*report = ConnectionAcquireReport{
			Observed: true,
			Source:   state.identity,
			Purpose:  purpose,
			Outcome:  ConnectionAcquireOK,
			Duration: time.Since(started),
		}
		if cause != nil {
			report.Outcome = ConnectionAcquireOther
			switch ctx.Err() {
			case context.DeadlineExceeded:
				report.Outcome = ConnectionAcquireTimeout
			case context.Canceled:
				report.Outcome = ConnectionAcquireCancelled
			}
		}
	}
	if cause != nil {
		err = cause
		return err
	}
	driverCleanup, cause = captureDriverCleanup(conn, state.identity.Driver)
	if cause != nil {
		// 尚未执行业务就发现原清理协议不可用；先永久撤权，不把未认证退役交付为成功。
		state.poisonDriverCleanup(cause)
		err = cause
		observeDriverCleanup(false)
		return err
	}
	if driverCleanup != nil {
		observeDriverCleanup(true)
	}
	scopeCtx, cancel := context.WithCancel(ctx)
	scope = &sessionState{
		conn:   conn,
		cancel: cancel,
		active: true,
		done:   make(chan struct{}),
		driver: state.identity.Driver,
	}
	scope.ctx = context.WithValue(scopeCtx, sessionKey{}, scope)
	// 取池可能消耗全部原期限；闭包尚未进入时拒绝继续，仍完成已取得连接的真实退役。
	if cause := scope.ctx.Err(); cause != nil {
		err = cause
		category = 2
		return err
	}
	err = action(scope.ctx, &Session{state: scope})
	returned = true
	return err
}

// acquireSession 业务作用：取池前为真实独占会话预留独立容量，停用或关闭时不建立内部等待者。
// 参数说明：
// - ctx：原调用预算。
// 返回：获得额度时nil；第二个返回值仅标识发送前取消，不用于降低已经开始副作用的失败等级。
func (s *sourceState) acquireSession(ctx context.Context) (error, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err, true
	}
	if s.closed {
		return ErrSourceClosed, false
	}
	if s.sessions.limit == 0 {
		return ErrSessionsDisabled, false
	}
	if s.sessions.active >= s.sessions.limit {
		return ErrSessionCapacity, false
	}
	s.sessions.active++
	return nil, false
}

// releaseSession 业务作用：仅在真实作用域、驱动关闭和观察全部退出后归还会话额度。
// 参数说明: 无。
// 返回：会话责任减一，停机且全部事务和会话结束时通知关闭等待者。
func (s *sourceState) releaseSession() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessions.active--
	if s.closed && s.active == 0 && s.sessions.active == 0 && s.connections.active == 0 {
		close(s.done)
	}
}

// poisonSession 业务作用：未确认物理关闭时永久停止来源的新事务与新会话，保留首次证据。
// 参数说明：
// - cause：首次真实关闭错误或异常退出分类。
// 返回：状态先于日志保护，不等待其它责任，也不擅自关闭宿主池。
func (s *sourceState) poisonSession(cause error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions.closeErr == nil {
		s.sessions.closeErr = cause
	}
	s.closed = true
}

// sessionCloseResult 业务作用：排干后仍保留首次未确认关闭，避免后续成功让来源冒充已安全结束。
// 参数说明: 无。
// 返回：关闭均已确认时nil，否则每次交付独立安全摘要并保留原原因。
func (s *sourceState) sessionCloseResult() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions.closeErr != nil {
		return &sessionFailure{cleanup: s.sessions.closeErr}
	}
	return nil
}

// begin 业务作用：只允许原作用域内一个实际SQL责任，拒绝重入、并发及之前失败后的新副作用。
// 参数说明: 无。
// 返回：原状态及额度；失败不取得连接，零值Session不能执行SQL。
func (s *Session) begin() (*sessionState, error) {
	if s == nil || s.state == nil {
		return nil, ErrSessionClosed
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if !state.active {
		return nil, ErrSessionClosed
	}
	if state.failure != nil {
		return nil, &sessionFailure{cause: state.failure}
	}
	if state.busy {
		state.failure = ErrSessionBusy
		return nil, ErrSessionBusy
	}
	if err := state.ctx.Err(); err != nil {
		state.failure = err
		return nil, &sessionFailure{cause: err}
	}
	state.busy = true
	return state, nil
}

// end 业务作用：SQL及其行关闭真实返回后归还唯一执行位，失败先撤销本会话的后续SQL资格。
// 参数说明：
// - cause：本次SQL、消费或行关闭结果，异常退出使用固定分类。
// 返回：保留首个失败；已封闭作用域的最后SQL结束时通知真实退出。
func (s *sessionState) end(cause error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cause != nil && s.failure == nil {
		s.failure = cause
	}
	if cause == ErrSessionInterrupted {
		s.interrupted = true
	}
	s.busy = false
	if !s.active {
		close(s.done)
	}
}

// refuse 业务作用：阻止独占context回退为另一个事务或会话，并使被忽略的拒绝仍影响原作用域结果。
// 参数说明：
// - cause：固定的作用域冲突原因。
// 返回：原拒绝原因；已关闭状态不重新开放或改写原结果。
func (s *sessionState) refuse(cause error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active && s.failure == nil {
		s.failure = cause
	}
	return cause
}

// seal 业务作用：先撤销新SQL、取消原作用域，再等待已进入的实际驱动和行关闭退出。
// 参数说明: 无。
// 返回：首错及异常分类；第二值表示实际SQL或取消发生异常，取消不代替实际完成。
func (s *sessionState) seal() (error, bool) {
	s.mu.Lock()
	s.active = false
	if s.busy && s.failure == nil {
		// 回调返回不代表它启动的SQL已经退出，先记录未等待责任，再取消并等待实际驱动结束。
		s.failure = ErrSessionUnjoinedWork
	}
	if !s.busy {
		close(s.done)
	}
	s.mu.Unlock()
	// 外部context的父级停止回调也可能异常；保护真实取消调用后仍等待SQL，不能跳过物理退役。
	cancelErr := cancelSessionContext(s.cancel)
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	var interrupted error
	if s.interrupted {
		interrupted = ErrSessionInterrupted
	}
	return errors.Join(s.failure, interrupted, cancelErr), s.interrupted || cancelErr != nil
}

// cancelSessionContext 业务作用：保留原context取消及父级停止回调的真实责任，异常不能跳过SQL排干与连接关闭。
// 参数说明：
// - cancel：原作用域唯一的取消函数，不创建新的预算。
// 返回：真实取消返回时nil，panic或Goexit为固定分类，等待不因调用者期限先结束。
func cancelSessionContext(cancel context.CancelFunc) error {
	var result error
	done := make(chan struct{})
	go func() {
		normal := false
		defer close(done)
		defer func() {
			if recover() != nil {
				result = ErrSessionCancelPanic
			} else if !normal {
				result = ErrSessionCancelExit
			}
		}()
		cancel()
		normal = true
	}()
	<-done
	return result
}

// InFlightSessions 业务作用：独立观察命名来源当前实际会话责任，不取得或预留后续资格。
// 参数说明: 无。
// 返回：包含取池、正文、关闭及日志的当前会话数；零值返回0。
func (s *Source) InFlightSessions() int {
	if s == nil || s.state == nil {
		return 0
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	return s.state.sessions.active
}

// String 业务作用：避免诊断展开原context、SQL连接或会话错误。
// 参数说明: 无。
// 返回：固定会话类型摘要。
func (s Session) String() string {
	return "natx.Session"
}

// GoString 业务作用：详细格式化也不暴露原连接或业务材料。
// 参数说明: 无。
// 返回：固定会话类型摘要。
func (s Session) GoString() string {
	return s.String()
}
