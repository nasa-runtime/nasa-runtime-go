package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"nasa/nalog"
)

type TransactionMode uint8

const (
	TransactionDefault TransactionMode = iota
	TransactionDeferred
	TransactionImmediate
)

type CommitOutcome uint8

const (
	CommitNotAttempted CommitOutcome = iota
	CommitConfirmed
	CommitRejected
	CommitUnknown
)

type RollbackOutcome uint8

const (
	RollbackNotNeeded RollbackOutcome = iota
	RollbackConfirmed
	RollbackUnconfirmed
)

var ErrTransactionMode = errors.New("natx-sqlite: transaction mode rejected")
var ErrTransactionSource = errors.New("natx-sqlite: transaction datasource mismatch")
var ErrTransactionRollbackOnly = errors.New("natx-sqlite: transaction is rollback-only")
var ErrTransactionContinuity = errors.New("natx-sqlite: transaction continuity unconfirmed")
var ErrTransactionBegin = errors.New("natx-sqlite: transaction begin failed")
var ErrTransactionCommit = errors.New("natx-sqlite: transaction commit failed")
var ErrTransactionRollback = errors.New("natx-sqlite: transaction rollback unconfirmed")

const transactionCleanupTimeout = 5 * time.Second
const maxTransactionCalls = 64

var transactionFaults [3]nalog.EventGate

type transactionState struct {
	scope         *borrowState
	mode          TransactionMode
	nested        map[*transactionCall]struct{}
	businessCause error
	begun         bool
	settled       bool
	commit        CommitOutcome
	rollback      RollbackOutcome
	controlError  error
	notifications []*notificationState
	cacheWrite    *cacheWriteFence
}

type transactionCall struct {
	done       chan struct{}
	connection bool
}

type transactionControl uint8

const (
	controlBeginDeferred transactionControl = iota + 1
	controlBeginImmediate
	controlCommit
	controlRollback
)

type transactionControlResult struct {
	attempted bool
	confirmed bool
	active    bool
	rejected  bool
	err       error
}

type transactionBackend interface {
	// control 业务作用：在原生独占窗口执行固定事务控制，不把该权限授给业务SQL。
	// 参数说明：
	// - command：本包固定BEGIN/COMMIT/ROLLBACK之一。
	// - budget：固定期限与原事务身份，回滚清理可在业务撤权后使用独立有限预算。
	// 返回：真实step、事务连续性及安全恢复证据，不把取消或等待期限当成实际完成。
	control(command transactionControl, budget statementBudget) transactionControlResult
}

type TransactionError struct {
	CommitOutcome   CommitOutcome
	RollbackOutcome RollbackOutcome
	MayHaveWritten  bool
	cause           error
}

// Error 业务作用：事务失败默认展示不展开宿主、SQL、绑定或文件材料。
// 参数说明: 无。
// 返回：固定摘要，提交与回滚事实由显式字段表达。
func (e *TransactionError) Error() string {
	return "natx-sqlite: transaction failed"
}

// GoString 业务作用：详细格式化也不展开事务原原因。
// 参数说明: 无。
// 返回：固定摘要。
func (e *TransactionError) GoString() string {
	return e.Error()
}

// LogValue 业务作用：结构化日志不自动遍历业务错误链。
// 参数说明: 无。
// 返回：固定摘要。
func (e *TransactionError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// Unwrap 业务作用：让业务显式识别事务固定原因及自身错误，不由组件日志展开。
// 参数说明: 无。
// 返回：有界原原因组合，可能含宿主材料；nil接收者为nil。
func (e *TransactionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// beginCall 业务作用：在原事务内登记嵌套正文或SQL包装的真实责任，防止外层提前封闭并提交。
// 参数说明：
// - source：调用入口固定的实际来源。
// - mode：嵌套请求模式，Default继承原模式。
// 返回：活跃同源同模式且未超量才交付原凭证；拒绝先保留rollback-only，不取池。
func (t *transactionState) beginCall(source *dataSourceState, mode TransactionMode) (*transactionCall, error) {
	s := t.scope
	s.mu.Lock()
	if s.sealed {
		s.mu.Unlock()
		return nil, ErrBorrowClosed
	}
	cause := s.failure
	if cause == nil && source != s.source {
		cause = ErrTransactionSource
	}
	if cause == nil && mode != TransactionDefault && mode != t.mode {
		cause = ErrTransactionMode
	}
	if cause == nil && len(t.nested) >= maxTransactionCalls {
		cause = ErrDataSourceCapacity
	}
	if cause != nil {
		failure := s.refuseLocked(cause)
		s.mu.Unlock()
		return nil, failure
	}
	call := &transactionCall{done: make(chan struct{})}
	t.nested[call] = struct{}{}
	s.mu.Unlock()
	return call, nil
}

// refuseTransactionContext 业务作用：来源容量等预检失败也保留已有环境事务的rollback-only，吞掉拒绝不能继续提交。
// 参数说明：
// - ctx：原调用context，仅用于定位已经存在的私有事务。
// - cause：来源预检的固定失败原因。
// 返回：原错误；缺少事务或旧封闭域不授予任何新资格，不取池。
func refuseTransactionContext(ctx context.Context, cause error) error {
	if marked := borrowFromContext(ctx); marked != nil && marked.transaction != nil {
		marked.refuse(cause)
	}
	return cause
}

// finishCall 业务作用：嵌套正文、SQL包装及其同步日志真实退出后才解除原提交等待责任。
// 参数说明：
// - call：本次原私有登记凭证。
// 返回：只结束匹配凭证，不提交、回滚或归还物理池容量。
func (t *transactionState) finishCall(call *transactionCall) {
	t.scope.mu.Lock()
	if _, exists := t.nested[call]; exists {
		// 来源终态和同步诊断已经真实退出，只有本次原凭证才能解除整段连接独占。
		if t.scope.connectionSlot == call {
			t.scope.connectionSlot = nil
		}
		delete(t.nested, call)
		close(call.done)
	}
	t.scope.mu.Unlock()
}

// preserveBusiness 业务作用：只保留首个内层业务失败并撤销提交资格，吞掉内层错误不能提交部分意图。
// 参数说明：
// - cause：宿主原错误，仅持有引用，不查询其方法。
// 返回：原域先保护，原错误材料只在最终显式错误链中提供给业务。
func (t *transactionState) preserveBusiness(cause error) {
	t.scope.mu.Lock()
	if t.businessCause == nil {
		t.businessCause = cause
	}
	t.scope.mu.Unlock()
	t.scope.refuse(ErrTransactionRollbackOnly)
}

// failure 业务作用：冻结最终事务结果与实际写入可能性，不从错误正文推断提交或回滚。
// 参数说明：
// - cause：本次固定或宿主失败原因。
// 返回：包含真实提交/回滚证据的独立错误，首个嵌套业务原因最多保留一次引用。
func (t *transactionState) failure(cause error) *TransactionError {
	t.scope.mu.Lock()
	business := t.businessCause
	t.scope.mu.Unlock()
	return &TransactionError{
		CommitOutcome:   t.commit,
		RollbackOutcome: t.rollback,
		MayHaveWritten:  t.scope.mayWrite.Load(),
		cause:           errors.Join(cause, business, t.controlError),
	}
}

// executeControl 业务作用：在整个事务持有的原生责任内取得唯一执行窗口，控制命令始终同步收口。
// 参数说明：
// - command：固定事务控制命令。
// - budget：原业务总预算；回滚使用独立有限清理预算且不续期业务执行资格。
// 返回：真实原生控制证据；窗口或后端缺席固定拒绝，不交付裸C权限。
func (t *transactionState) executeControl(command transactionControl, budget statementBudget) transactionControlResult {
	state := t.scope.child.owner.state
	// SQL及嵌套工作已经实际排干才控制事务；整个原生活动引用仍保留，停止不能并发Cclose。
	state.operation <- struct{}{}
	defer func() {
		<-state.operation
	}()
	backend, exists := state.backend.(transactionBackend)
	if !exists {
		return transactionControlResult{err: ErrConnectionUnsupported}
	}
	budget.connection, budget.transaction = state, t
	return backend.control(command, budget)
}

// cleanup 业务作用：撤权后仍对原物理事务执行一次真实回滚，确认前不释放原生活动引用或文件权威。
// 参数说明: 无。
// 返回：独立5秒清理预算只限制合作式引擎等待，实际IO不假超时；失败保留Unconfirmed并退役原连接。
func (t *transactionState) cleanup() {
	if !t.begun || t.settled {
		return
	}
	result := t.executeControl(controlRollback, statementBudget{
		ctx:      context.Background(),
		deadline: time.Now().Add(transactionCleanupTimeout),
		cleanup:  true,
	})
	t.settled = true
	if result.confirmed {
		t.rollback = RollbackConfirmed
	} else {
		t.rollback = RollbackUnconfirmed
		t.controlError = ErrTransactionRollback
		t.scope.child.owner.StopAdmission()
	}
}

// retainControlCall 业务作用：在框架控制流程及其终态日志期间保活原生，停止不能并发析构仍承担事务清理或维护的C句柄。
// 参数说明: 无。
// 返回：原连接仍接纳且活动容量足够时登记一次真实责任；失败无C调用，成功须恰一次finishOperation。
func (s *connectionState) retainControlCall() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || s.closed || s.preparing {
		return ErrConnectionClosed
	}
	if s.active >= MaxActiveOperations {
		return ErrStatementCapacity
	}
	s.active++
	return nil
}
