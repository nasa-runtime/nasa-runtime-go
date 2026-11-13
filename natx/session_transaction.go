package natx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"reflect"

	"nasa/nalog"
)

var (
	ErrSessionTransactionUnsupported = errors.New("natx: native session transaction unavailable")
	ErrSessionTransactionDriverPanic = errors.New("natx: native session transaction driver panicked")
	ErrSessionTransactionDriverExit  = errors.New("natx: native session transaction driver exited abnormally")
	sessionTransactionFaults         [3]nalog.EventGate
)

// SessionTransaction只在原Transaction回调中提供同步SQL，不暴露Raw、提交、回滚或新的连接入口。
type SessionTransaction struct {
	session *Session
}

// Transaction 业务作用：在原独占物理会话中原子执行一组同步SQL，保持会话锁并保留结构化提交及回滚证据。
// 参数说明：
// - action：仅使用交付句柄的同步闭包，须等待全部SQL及defer；context保持原总期限，不是REQUIRED事务入口。
// 返回：原驱动COMMIT确认且实际观察结束时nil；失败保留RunError，不重试，异常退出先回滚再继续传播。
func (s *Session) Transaction(action func(context.Context, *SessionTransaction) error) (err error) {
	err = ErrSessionInterrupted
	var parent *sessionState
	accepted := false
	defer func() {
		if accepted {
			defer parent.endTransaction(err)
		}
		observeSessionTransaction(err)
	}()
	var cause error
	parent, cause = s.begin()
	if cause != nil {
		return cause
	}
	accepted = true
	if action == nil {
		return &RunError{
			Kind:          InfrastructureFailure,
			CommitOutcome: CommitNotAttempted,
			Cause:         ErrInvalidCall,
		}
	}
	ctx, cancel := context.WithCancel(parent.ctx)
	defer cancel()
	child := &sessionState{
		conn:   parent.conn,
		cancel: cancel,
		active: true,
		done:   make(chan struct{}),
		driver: parent.driver,
	}
	child.ctx = bindSQLScope(context.WithValue(ctx, sessionKey{}, child), child.refuse)
	native, cause := beginSessionTransaction(child)
	if cause != nil {
		// BEGIN没有交付有效驱动事务时不进入业务；原会话终止并物理退役，不能把未知状态还给下一笔SQL。
		return &RunError{
			Kind:          InfrastructureFailure,
			CommitOutcome: CommitNotAttempted,
			Cause:         cause,
		}
	}
	settled := false
	defer func() {
		if settled {
			return
		}
		value := recover()
		// 异常退出先撤销子SQL准入并等待真实操作，再通过原连接回滚，不能丢下仍在使用会话的工作。
		failure := rollbackSessionTransaction(child, native, errors.Join(ErrInterrupted, child.sealTransaction()), BusinessRollback)
		err = failure
		if value != nil {
			if failure.RollbackError != nil {
				panic(&PanicError{
					Value:   value,
					Failure: failure,
				})
			}
			panic(value)
		}
	}()
	parent.mu.Lock()
	parentCause := parent.failure
	active := parent.active
	parent.mu.Unlock()
	// BEGIN实际结束后重新核对原准入与期限；迟到的驱动成功不能让已退出作用域再次启动业务。
	if !active || parentCause != nil || ctx.Err() != nil {
		settled = true
		if !active {
			parentCause = errors.Join(parentCause, ErrSessionClosed)
		}
		return rollbackSessionTransaction(child, native, errors.Join(parentCause, ctx.Err(), child.sealTransaction()), RollbackOnly)
	}
	cause = action(child.ctx, &SessionTransaction{session: &Session{state: child}})
	childCause := child.sealTransaction()
	parent.mu.Lock()
	parentCause = parent.failure
	active = parent.active
	parent.mu.Unlock()
	if !active {
		parentCause = errors.Join(parentCause, ErrSessionClosed)
	}
	combined := errors.Join(childCause, parentCause)
	if cause != nil {
		settled = true
		return rollbackSessionTransaction(child, native, errors.Join(cause, combined), BusinessRollback)
	}
	if combined != nil {
		settled = true
		return rollbackSessionTransaction(child, native, errors.Join(ErrRollbackOnly, combined), RollbackOnly)
	}
	if cause := ctx.Err(); cause != nil {
		settled = true
		return rollbackSessionTransaction(child, native, cause, BusinessRollback)
	}
	// 一旦进入COMMIT责任即不再用回滚解释失败；原锁仍由外层会话持有，未知回包不会重执闭包。
	settled = true
	if cause := finishSessionTransaction(child, native, true); cause != nil {
		outcome := classifyCommitFailure(parent.driver, cause)
		kind := CommitFailure
		if outcome == CommitRejected {
			kind = CommitRejectedFailure
		}
		observeCommitFailure(outcome)
		return &RunError{
			Kind:          kind,
			CommitOutcome: outcome,
			Cause:         cause,
		}
	}
	return nil
}

// endTransaction 业务作用：保留会话首因与随后真实事务裁决，防止被忽略的重入拒绝掩盖已确认回滚或未知提交。
// 参数说明：
// - cause：实际事务及最终观察结果，异常退出保留固定中断分类。
// 返回：日志真实退出后归还唯一执行位；关闭作用域仅在全部事务责任结束后得到通知。
func (s *sessionState) endTransaction(cause error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cause != nil {
		s.failure = errors.Join(s.failure, cause)
	}
	if cause == ErrSessionInterrupted {
		s.interrupted = true
	}
	s.busy = false
	if !s.active {
		close(s.done)
	}
}

// beginSessionTransaction 业务作用：在原连接的Raw串行区取得驱动事务，避免额外取池或标准库自动回滚脱离会话责任。
// 参数说明：
// - state：覆盖完整事务责任的原子作用域。
// 返回：唯一原生事务；不支持上下文BEGIN、空句柄、异常或驱动失败均拒绝，不自动重试。
func beginSessionTransaction(state *sessionState) (native driver.Tx, err error) {
	var original error
	err = protectSessionTransactionDriver(func() error {
		return state.conn.Raw(func(value any) error {
			begin, ok := value.(driver.ConnBeginTx)
			if !ok {
				return ErrSessionTransactionUnsupported
			}
			native, original = begin.BeginTx(state.ctx, driver.TxOptions{})
			if original != nil {
				// 原错误单独带出，不能让Raw因ErrBadConn吞掉首次驱动Close证据；外层会话负责统一物理退役。
				return nil
			}
			if native == nil {
				return ErrSessionTransactionUnsupported
			}
			valueOf := reflect.ValueOf(native)
			if valueOf.Kind() == reflect.Pointer && valueOf.IsNil() {
				return ErrSessionTransactionUnsupported
			}
			return nil
		})
	})
	if original != nil {
		err = errors.Join(original, err)
	}
	return native, err
}

// finishSessionTransaction 业务作用：在原连接串行区等待真实COMMIT或ROLLBACK，原驱动异常也必须形成可保留的证据。
// 参数说明：
// - state：已经封闭并排干SQL的原作用域。
// - native：本次BEGIN交付的唯一驱动事务。
// - commit：是否尝试COMMIT，false仅执行一次ROLLBACK。
// 返回：真实驱动动作及其defer退出后交付原证据，不取替代连接或建立新预算。
func finishSessionTransaction(state *sessionState, native driver.Tx, commit bool) error {
	var original error
	cause := protectSessionTransactionDriver(func() error {
		return state.conn.Raw(func(any) error {
			if commit {
				original = native.Commit()
			} else {
				original = native.Rollback()
			}
			// 保留Raw连接到外层的统一弃置步骤，避免标准库提前关闭后丢失首次Close错误。
			return nil
		})
	})
	// Raw可能因坏连接继续执行首次驱动关闭，原提交或回滚错误必须与后续关闭异常一同保留。
	if original != nil {
		return errors.Join(original, cause)
	}
	return cause
}

// protectSessionTransactionDriver 业务作用：封闭原生驱动的panic与Goexit，仍等待真实驱动和defer退出而不提前释放会话。
// 参数说明：
// - action：唯一原生事务动作，不接收业务闭包。
// 返回：原错误或固定异常分类；原始panic不进入日志。
func protectSessionTransactionDriver(action func() error) (result error) {
	done := make(chan struct{})
	go func() {
		normal := false
		defer close(done)
		defer func() {
			if recover() != nil {
				result = ErrSessionTransactionDriverPanic
			} else if !normal {
				result = ErrSessionTransactionDriverExit
			}
		}()
		result = action()
		normal = true
	}()
	<-done
	return result
}

// sealTransaction 业务作用：先封闭子SQL准入，再取消未等待的SQL并排干，正常收尾不提前取消驱动事务上下文。
// 参数说明: 无。
// 返回：首个SQL拒绝或未等待责任；不会提交、回滚或释放外层会话。
func (s *sessionState) sealTransaction() error {
	s.mu.Lock()
	if !s.active {
		s.mu.Unlock()
		<-s.done
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.failure
	}
	s.active = false
	busy := s.busy
	if busy && s.failure == nil {
		s.failure = ErrSessionUnjoinedWork
	}
	if !busy {
		close(s.done)
	}
	s.mu.Unlock()
	if busy {
		// 回调退出但SQL尚未结束时不能继续提交；取消只撤销准入，真实执行位仍要等实际结束。
		if cause := cancelSessionContext(s.cancel); cause != nil {
			s.mu.Lock()
			s.failure = errors.Join(s.failure, cause)
			s.mu.Unlock()
		}
	}
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failure
}

// rollbackSessionTransaction 业务作用：在原SQL责任排干后记录明确回滚或回滚失败，保留业务首因。
// 参数说明：
// - state：原封闭事务作用域。
// - native：原驱动事务。
// - cause：原业务、控制或取消原因。
// - kind：回滚成功时的业务或rollback-only分类。
// 返回：COMMIT未尝试的RunError；回滚失败单独保留且不伪装为业务已撤销。
func rollbackSessionTransaction(state *sessionState, native driver.Tx, cause error, kind FailureKind) *RunError {
	failure := &RunError{
		Kind:          kind,
		CommitOutcome: CommitNotAttempted,
		Cause:         cause,
	}
	if err := finishSessionTransaction(state, native, false); err != nil {
		failure.Kind = RollbackFailure
		failure.RollbackError = err
	}
	return failure
}

// Exec 业务作用：在原会话事务与固定期限内同步执行一条业务SQL，首错撤销本事务提交资格。
// 参数说明：
// - query：宿主控制的参数化事务SQL，不得自行提交、回滚或执行隐式提交DDL。
// - args：原参数，调用结束前不得并发修改。
// 返回：原结果或安全错误；失效句柄无SQL，不提供新的取池或事务控制权。
func (t *SessionTransaction) Exec(query string, args ...any) (sql.Result, error) {
	if t == nil || t.session == nil {
		return nil, ErrSessionClosed
	}
	return t.session.Exec(query, args...)
}

// Scan 业务作用：在原会话事务内完成单行读取及实际关闭，不泄漏延迟Scan责任。
// 参数说明：
// - query：原参数化单行查询。
// - args：本次绑定参数。
// - destinations：当前同步调用接收列的目标。
// 返回：扫描与关闭均确认时nil；首错使事务只能回滚，失效句柄拒绝。
func (t *SessionTransaction) Scan(query string, args []any, destinations ...any) error {
	if t == nil || t.session == nil {
		return ErrSessionClosed
	}
	return t.session.Scan(query, args, destinations...)
}

// Query 业务作用：在同步消费及实际Rows.Close结束前保留原会话事务的唯一SQL执行位。
// 参数说明：
// - query：原参数化查询。
// - args：本次绑定参数。
// - consume：须同步等待全部Rows借用的消费闭包。
// 返回：读取、消费与实际关闭均确认时nil，任一拒绝或异常撤销事务提交资格。
func (t *SessionTransaction) Query(query string, args []any, consume func(*sql.Rows) error) error {
	if t == nil || t.session == nil {
		return ErrSessionClosed
	}
	return t.session.Query(query, args, consume)
}

// String 业务作用：默认格式化不展开原连接、上下文或失败材料。
// 参数说明: 无。
// 返回：固定会话事务类型摘要。
func (t SessionTransaction) String() string {
	return "natx.SessionTransaction"
}

// GoString 业务作用：详细格式化同样保持原会话材料私有。
// 参数说明: 无。
// 返回：固定安全摘要。
func (t SessionTransaction) GoString() string {
	return t.String()
}

// observeSessionTransaction 业务作用：按固定分类观察真实事务结果，不输出SQL或原始错误，日志结束前不释放会话执行位。
// 参数说明：
// - cause：原事务裁决。
// 返回：确认DEBUG及恢复INFO，明确业务回滚WARN，其它失败ERROR；不重写已确认的提交事实。
func observeSessionTransaction(cause error) {
	if cause == nil {
		for i := range sessionTransactionFaults {
			if event := sessionTransactionFaults[i].Recovery(); event.Emit {
				transactionLogger.Info("SQL session transaction recovered", "operation", "session_transaction_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		transactionLogger.Debug("SQL session transaction completed", "operation", "session_transaction_complete")
		return
	}
	category := 0
	if failure, ok := cause.(*RunError); ok && failure != nil && (failure.Kind == BusinessRollback || failure.Kind == RollbackOnly) {
		category = 1
	}
	if cause == ErrSessionBusy || cause == ErrSessionClosed {
		category = 2
	}
	if event := sessionTransactionFaults[category].Failure(); event.Emit {
		if category == 0 {
			transactionLogger.Error("SQL session transaction unconfirmed", "operation", "session_transaction_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			transactionLogger.Warn("SQL session transaction declined", "operation", "session_transaction_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
