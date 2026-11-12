// Package natx 提供通过 context.Context 传播的本地数据库事务。
// 嵌套 Run 共享外层事务，内层失败使整个事务只能回滚；连接池由安装方拥有。
// 仅识别指定PostgreSQL驱动的确定性COMMIT拒绝，其它提交错误保守报告Unknown。
// 独占Session支持原连接结构化事务；普通WithConnection提供健康返池的prepared查询，两者均保留真实驱动和关闭责任。
package natx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync"
	"time"
)

// DBTX 使 DAO 显式选择事务连接或池；返回的 Rows 和 Stmt 由调用方在作用域内关闭。
// 调用方不得断言成 *sql.Tx 后自行提交或回滚，也不得将句柄交给未等待完成的后台任务。
type DBTX interface {
	// ExecContext 的业务作用：在选定连接上执行不返回结果集的语句。
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	// QueryContext 的业务作用：返回由调用方负责关闭的行迭代器。
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	// QueryRowContext 的业务作用：执行单行查询，并通过 Scan 交付结果或错误。
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	// PrepareContext 的业务作用：创建受当前连接或事务寿命约束的预编译语句。
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
}

type txKeyType struct{}

var txKey = txKeyType{}

// poolMu 保护默认池引用；替换引用不改变已开启事务绑定的物理连接。
var (
	poolMu sync.RWMutex
	pool   *sql.DB
)

type txState struct {
	tx            *sql.Tx
	source        *sourceState
	mu            sync.Mutex
	cause         error
	closed        bool
	nested        sync.WaitGroup
	running       int
	notifications []*notificationState
}

// Init 的业务作用：安装默认事务入口借用的连接池，不接管池的关闭责任。
// 参数说明:
//   - db: 已由宿主配置的连接池；nil 撤销新的默认事务准入。
//
// 返回: 后续外层 Run 使用该池；已有事务继续使用原连接，旧池须由宿主排干后关闭。
func Init(db *sql.DB) {
	poolMu.Lock()
	pool = db
	poolMu.Unlock()
}

// Run 的业务作用：执行 REQUIRED 事务，并保留业务失败、回滚失败与提交未知的区别。
// 参数说明:
//   - ctx: 整个事务寿命的 context；嵌套必须传递本函数交付的 context。
//   - fn: 顺序执行的业务闭包；须等待所有子调用并关闭 Rows/Stmt 后返回。
//
// 返回: nil 仅表示外层已确认提交或内层正常返回；失败返回 RunError 或嵌套业务错误。
// 业务闭包panic在回滚确认后原样传播，回滚失败则传播PanicError；闭包Goexit无错误返回通道。
// 提交后观察异常不撤销已提交事实，也不会再次执行通知。
func Run(ctx context.Context, fn func(context.Context) error) error {
	if ctx == nil || fn == nil {
		return &RunError{
			Kind:          InfrastructureFailure,
			CommitOutcome: CommitNotAttempted,
			Cause:         ErrInvalidCall,
		}
	}
	if connection := fromConnection(ctx); connection != nil {
		return connection.refuse(ErrConnectionInScope)
	}
	if session := fromSession(ctx); session != nil {
		return session.refuse(ErrSessionInScope)
	}
	if state := fromCtx(ctx); state != nil {
		return state.runNested(ctx, fn)
	}
	poolMu.RLock()
	db := pool
	poolMu.RUnlock()
	if db == nil {
		return &RunError{
			Kind:          InfrastructureFailure,
			CommitOutcome: CommitNotAttempted,
			Cause:         ErrNoPool,
		}
	}
	return runRoot(ctx, db, nil, fn)
}

// runRoot 的业务作用：将物理连接的归还放在事务结果之后，使自动回滚也纳入实际调用寿命。
// 参数说明:
//   - ctx: 获取连接、事务与业务共享的总 context。
//   - db: 本次冻结的连接池。
//   - source: 命名来源的不可伪造身份；默认入口为空。
//   - fn: 不拥有提交权的业务闭包。
//
// 返回: 确认提交时为 nil；其余结果保留分类，物理事务结束后才归还连接。
func runRoot(ctx context.Context, db *sql.DB, source *sourceState, fn func(context.Context) error) (runErr error) {
	return runRootWithAcquireReport(ctx, db, source, ConnectionPurposeDirect, nil, fn)
}

// runRootWithAcquireReport 业务作用：沿原物理事务裁决与清理顺序，可选冻结单次SDK取池事实，不重复计量后续阶段。
// 参数说明：
// - ctx：本次取池、BEGIN及整个事务的原预算。
// - db：已经冻结的原连接池。
// - source：已经取得容量的原来源，默认事务入口为nil且不生成报告。
// - purpose：显式取池用途，调用方已经完成范围验证。
// - report：可选独立报告目标，nil不增加计时或取消读取。
// - fn：BEGIN之后执行的原事务正文。
// 返回：保持原业务、提交及清理结果；报告成功只表示原db.Conn成功，不改写后续事务事实。
func runRootWithAcquireReport(ctx context.Context, db *sql.DB, source *sourceState, purpose ConnectionPurpose, report *ConnectionAcquireReport, fn func(context.Context) error) (runErr error) {
	var started time.Time
	if report != nil {
		started = time.Now()
	}
	conn, err := db.Conn(ctx)
	if report != nil {
		// 先固定SDK调用终点，再分类取消；BEGIN、清理证据及任何宿主动作均不进入取池时长。
		*report = ConnectionAcquireReport{
			Observed: true,
			Source:   source.identity,
			Purpose:  purpose,
			Outcome:  ConnectionAcquireOK,
			Duration: time.Since(started),
		}
		if err != nil {
			report.Outcome = ConnectionAcquireOther
			switch ctx.Err() {
			case context.DeadlineExceeded:
				report.Outcome = ConnectionAcquireTimeout
			case context.Canceled:
				report.Outcome = ConnectionAcquireCancelled
			}
		}
	}
	if err != nil {
		return &RunError{
			Kind:          InfrastructureFailure,
			CommitOutcome: CommitNotAttempted,
			Cause:         err,
		}
	}
	discard := false
	var driverCleanup <-chan struct{}
	requiresCleanup := pgxDriver(driverDescription(db))
	defer func() {
		if discard && requiresCleanup {
			// pgx的逻辑closed可能先于网络退出，原借用责任覆盖首次驱动Close、标准库退役和原CleanupDone。
			cleanupErr := disposeSession(conn, driverCleanup)
			if driverCleanup == nil {
				cleanupErr = errors.Join(ErrDriverCleanup, cleanupErr)
			}
			if cleanupErr != nil {
				if source != nil {
					source.poisonDriverCleanup(cleanupErr)
				}
				if failure, ok := runErr.(*RunError); ok {
					// 清理证据只补充失败原因，不重写原提交未知或明确拒绝的事实。
					failure.Cause = errors.Join(failure.Cause, &driverCleanupFailure{cause: cleanupErr})
				}
				observeDriverCleanup(false)
			}
			_ = conn.Close()
			if driverCleanup != nil {
				observeDriverCleanupComplete()
			}
			return
		}
		if discard {
			// 未确认的事务不能回到池中继续服务；Raw 与驱动操作串行，标记坏连接后等待借用结束。
			_ = conn.Raw(func(any) error {
				return driver.ErrBadConn
			})
		}
		// Conn.Close 等待 BeginTx 持有的连接借用结束，避免 ErrTxDone 先于自动回滚真实退出。
		_ = conn.Close()
	}()
	if requiresCleanup {
		// 在BEGIN或SQL使原连接不可再Raw之前捕获，不能在失败后另借一个连接观察其清理状态。
		discard = true
		driverCleanup, err = captureDriverCleanup(conn, driverDescription(db))
		if err != nil {
			if source != nil {
				source.poisonDriverCleanup(err)
			}
			observeDriverCleanup(false)
			return &RunError{
				Kind:          InfrastructureFailure,
				CommitOutcome: CommitNotAttempted,
				Cause:         err,
			}
		}
		discard = false
		observeDriverCleanup(true)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		// BEGIN 失败也可能留下服务端会话状态；业务尚未开始，但连接不再交给下一笔事务。
		discard = true
		return &RunError{
			Kind:          InfrastructureFailure,
			CommitOutcome: CommitNotAttempted,
			Cause:         err,
		}
	}
	state := &txState{
		tx:     tx,
		source: source,
	}
	defer state.skipNotifications()
	settled := false
	defer func() {
		if settled {
			return
		}
		value := recover()
		// 异常退出不能绕过回滚；先关闭嵌套准入并等待已进入的工作，再处置物理事务。
		state.seal()
		failure := state.rollback(ErrInterrupted, BusinessRollback)
		discard = failure.RollbackError != nil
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
	err = fn(context.WithValue(ctx, txKey, state))
	cause := state.seal()
	if err != nil {
		failure := state.rollback(errors.Join(err, cause), BusinessRollback)
		discard = failure.RollbackError != nil
		settled = true
		return failure
	}
	if cause != nil {
		// 嵌套错误即使被业务吞掉，也不能使此前的部分写入获得提交资格。
		failure := state.rollback(errors.Join(ErrRollbackOnly, cause), RollbackOnly)
		discard = failure.RollbackError != nil
		settled = true
		return failure
	}
	if err := ctx.Err(); err != nil {
		failure := state.rollback(err, BusinessRollback)
		discard = failure.RollbackError != nil
		settled = true
		return failure
	}
	// COMMIT 一旦进入驱动，失败不能改称回滚或触发自动重跑；等待真实调用返回。
	settled = true
	if err := tx.Commit(); err != nil {
		discard = true
		// 只凭实际驱动和结构化拒绝证据缩小未知；连接仍丢弃，业务闭包不会重执。
		description := driverDescription(db)
		outcome := classifyCommitFailure(description, err)
		kind := CommitFailure
		if outcome == CommitRejected {
			kind = CommitRejectedFailure
		}
		observeCommitFailure(outcome)
		return &RunError{
			Kind:          kind,
			CommitOutcome: outcome,
			Cause:         err,
		}
	}
	// 先归还物理连接再执行通知，避免单连接池被已结束事务占住；通知失败不能撤销提交。
	_ = conn.Close()
	state.runNotifications(ctx)
	observeCommitSuccess()
	return nil
}

// runNested 的业务作用：加入同一物理事务，并在错误或异常退出时保留首次回滚原因。
// 参数说明:
//   - ctx: 已绑定此事务的 context。
//   - fn: 不拥有提交权的嵌套业务闭包。
//
// 返回: 原业务错误；已关闭的作用域拒绝执行闭包，异常退出继续向外传播。
func (s *txState) runNested(ctx context.Context, fn func(context.Context) error) error {
	s.mu.Lock()
	if s.closed {
		// 已进入最终裁决的事务不再接受迟到闭包，避免在提交附近追加业务写入。
		s.mu.Unlock()
		return ErrTxClosed
	}
	s.running++
	s.nested.Add(1)
	s.mu.Unlock()
	returned := false
	var err error
	defer func() {
		s.mu.Lock()
		if s.cause == nil {
			if !returned {
				s.cause = ErrInterrupted
			} else if err != nil {
				s.cause = err
			}
		}
		s.running--
		s.mu.Unlock()
		s.nested.Done()
	}()
	err = fn(ctx)
	returned = true
	return err
}

// seal 的业务作用：关闭嵌套准入并等待已进入的嵌套工作，防止提交越过尚未完成的业务。
// 参数说明: 无。
// 返回: 同步读取的首次回滚原因；发现未等待的嵌套工作时撤销提交资格。
func (s *txState) seal() error {
	s.mu.Lock()
	s.closed = true
	if s.running > 0 && s.cause == nil {
		s.cause = ErrUnjoinedWork
	}
	s.mu.Unlock()
	s.nested.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cause
}

// rollback 的业务作用：同时记录回滚裁决来源和物理回滚证据，不把 ErrTxDone 当作成功确认。
// 参数说明:
//   - cause: 业务失败、嵌套失败或取消的原始原因。
//   - kind: 物理回滚成功时采用的业务裁决类别。
//
// 返回: 回滚成功保留裁决类别；失败返回 RollbackFailure 并保留驱动错误。
func (s *txState) rollback(cause error, kind FailureKind) *RunError {
	rollbackErr := s.tx.Rollback()
	if rollbackErr != nil {
		// 标准库取消可能已开始回滚；ErrTxDone 不携带其最终结果，不能据此宣布回滚完成。
		kind = RollbackFailure
	}
	return &RunError{
		Kind:          kind,
		CommitOutcome: CommitNotAttempted,
		Cause:         cause,
		RollbackError: rollbackErr,
	}
}

// Conn 的业务作用：为既有 DAO 选择当前事务，否则借用默认池。
// 参数说明:
//   - ctx: 当前调用的 context；有事务时不会退回新安装的默认池。
//
// 返回: 当前*sql.Tx或*sql.DB；普通借用及独占会话context拒绝默认池回退并返回nil，未安装默认池也为nil，已结束事务SQL返回ErrTxDone。
func Conn(ctx context.Context) DBTX {
	if connection := fromConnection(ctx); connection != nil {
		connection.refuse(ErrConnectionInScope)
		return nil
	}
	if session := fromSession(ctx); session != nil {
		session.refuse(ErrSessionInScope)
		return nil
	}
	if state := fromCtx(ctx); state != nil {
		return state.tx
	}
	poolMu.RLock()
	defer poolMu.RUnlock()
	if pool == nil {
		return nil
	}
	return pool
}

// MandatoryConn 的业务作用：要求 DAO 加入尚未进入最终裁决的事务，阻止意外 autocommit。
// 参数说明:
//   - ctx: 必须由活跃 Run 传播的 context。
//
// 返回: 当前事务连接；普通借用及会话context拒绝并撤销原作用域资格，缺少事务为ErrNoTx，关闭为ErrTxClosed。
func MandatoryConn(ctx context.Context) (DBTX, error) {
	if connection := fromConnection(ctx); connection != nil {
		return nil, connection.refuse(ErrConnectionInScope)
	}
	if session := fromSession(ctx); session != nil {
		// 同连接会话事务不伪装为REQUIRED事务，忽略错误也不能让调用方继续提交部分意图。
		return nil, session.refuse(ErrSessionInScope)
	}
	if state := fromCtx(ctx); state != nil {
		state.mu.Lock()
		defer state.mu.Unlock()
		if state.closed {
			return nil, ErrTxClosed
		}
		return state.tx, nil
	}
	return nil, ErrNoTx
}

// fromCtx 的业务作用：读取本包传播的事务身份，避免与其它 context 值混淆。
// 参数说明:
//   - ctx: 业务传播的 context，可以为空。
//
// 返回: 已绑定的事务状态；缺失时返回 nil。
func fromCtx(ctx context.Context) *txState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(txKey).(*txState)
	return state
}
