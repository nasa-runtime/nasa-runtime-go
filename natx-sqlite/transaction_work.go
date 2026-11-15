package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"nasa/nalog"
)

var ErrTransactionWork = errors.New("natx-sqlite: transaction work handle rejected")
var ErrTransactionWorkBusy = errors.New("natx-sqlite: transaction work already finishing")
var transactionWorkFaults [2]nalog.EventGate

// TransactionWork保留原事务的提交等待与来源引用，不授予连接或SQL权限；真实工作结束后必须显式Finish。
type TransactionWork struct {
	state *transactionWorkState
}

type transactionWorkState struct {
	mu          sync.Mutex
	source      *dataSourceState
	transaction *transactionState
	call        *transactionCall
	reference   *fileReference
	budget      dataSourceBudget
	stopWatch   func()
	done        chan struct{}
	finishing   bool
	finished    bool
	cause       error
}

// RetainTransactionWork 业务作用：同步登记原事务内派生工作的真实责任，使父正文返回或取消后仍等待其显式收尾。
// 参数说明：
// - ctx：活跃原同源环境事务及首次预算；必须在派生工作开始前调用，不接受普通借用、其它后端或旧域。
// 返回：持有原来源引用与提交等待凭证的控制端；不创建BEGIN、不取池、不独占连接、不执行正文。成功后须在全部工作及defer退出后恰一次Finish，取消不代替归还。
func (s *DataSource) RetainTransactionWork(ctx context.Context) (work *TransactionWork, err error) {
	var source *dataSourceState
	if s != nil {
		source = s.state
	}
	started := time.Now()
	state := &transactionWorkState{
		source: source,
		done:   make(chan struct{}),
	}
	published, returned := false, false
	defer func() {
		if !published {
			state.release(&err, !returned)
		}
	}()
	defer func() {
		if !published {
			fixed := err
			if !returned {
				fixed = ErrBorrowInterrupted
			}
			if state.call != nil {
				// 已识别的派生责任在任何拒绝诊断前撤销原提交资格，宿主异常也不能被外层吞掉。
				state.transaction.scope.refuse(ErrTransactionRollbackOnly)
			}
			observeTransactionWork(0, source, fixed, false)
		}
	}()
	if source == nil || ctx == nil {
		returned = true
		return nil, ErrTransactionWork
	}
	state.reference, err = source.beginCall()
	if err != nil {
		returned = true
		return nil, refuseTransactionContext(ctx, err)
	}
	if err = rejectForeignSQLContext(ctx); err != nil {
		returned = true
		return nil, err
	}
	scope := borrowFromContext(ctx)
	if scope == nil {
		returned = true
		return nil, ErrTransactionRequired
	}
	if scope.transaction == nil {
		returned = true
		return nil, scope.refuse(ErrBorrowScope)
	}
	state.transaction = scope.transaction
	// 先登记提交等待，再执行任意宿主Deadline、Done和Err，父域不能越过尚未退出的开始阶段。
	state.call, err = state.transaction.beginCall(source, TransactionDefault)
	if err != nil {
		returned = true
		return nil, err
	}
	deadline := minTime(started.Add(source.options.OperationTimeout), scope.deadline)
	if limit, exists := ctx.Deadline(); exists {
		deadline = minTime(deadline, limit)
	}
	parentDone := ctx.Done()
	// 监督只等待首次通知和原事务私有取消树，后台与Finish都不再调用任意宿主context方法。
	bound, stopWatch := state.transaction.bindJoinedContext(dataSourceBudget{
		ctx:      context.Background(),
		done:     parentDone,
		deadline: deadline,
		source:   source,
	})
	state.stopWatch = stopWatch
	state.budget = dataSourceBudget{
		ctx:      bound,
		done:     bound.Done(),
		deadline: deadline,
		source:   source,
	}
	if err = normalizedDataSourceContext(ctx); err == nil {
		err = scope.checkDelivery(state.budget)
	}
	if err != nil {
		returned = true
		return nil, err
	}
	observeTransactionWork(0, source, nil, true)
	if err = normalizedDataSourceContext(ctx); err == nil {
		err = scope.checkDelivery(state.budget)
	}
	if err != nil {
		returned = true
		return nil, err
	}
	work = &TransactionWork{state: state}
	published, returned = true, true
	return work, nil
}

// Finish 业务作用：在派生工作全部退出后保留其首错、复验原资格并实际归还提交等待，失败不能被吞掉后提交。
// 参数说明：
// - cause：已完成工作的原失败，nil声明正常完成；只保存引用，不格式化或遍历错误方法。
// 返回：原失败或最终来源、事务及首次预算失败；真正归还后重复调用读取同一结果，并发收尾返回Busy。同步日志异常保持原调用栈且仍保护原事务并实际归还。
func (w *TransactionWork) Finish(cause error) (err error) {
	if w == nil || w.state == nil {
		return ErrTransactionWork
	}
	state := w.state
	state.mu.Lock()
	if state.finished {
		err = state.cause
		state.mu.Unlock()
		return err
	}
	if state.finishing {
		state.mu.Unlock()
		return ErrTransactionWorkBusy
	}
	state.finishing = true
	state.mu.Unlock()
	returned := false
	defer func() {
		state.release(&err, !returned)
	}()
	err = cause
	fixed := error(nil)
	if cause != nil {
		// 业务首错先保留在原事务，再进入任何诊断；不让后来的取消掩盖已完成工作的失败。
		if cause == context.Canceled || cause == context.DeadlineExceeded {
			// 标准取消具有明确身份，先按该类别撤权；不能把取消机械记成业务执行错误或展开任意错误链。
			state.transaction.scope.refuse(cause)
		}
		state.transaction.preserveBusiness(cause)
		fixed = ErrTransactionRollbackOnly
		if cause == context.Canceled || cause == context.DeadlineExceeded {
			fixed = cause
		}
	} else {
		err = state.transaction.scope.checkDelivery(state.budget)
		fixed = err
		if err != nil {
			state.transaction.scope.refuse(ErrTransactionRollbackOnly)
		}
	}
	observeTransactionWork(1, state.source, fixed, err == nil)
	if err == nil {
		err = state.transaction.scope.checkDelivery(state.budget)
		if err != nil {
			// 终态诊断同属原工作，迟到完成必须先保护父事务，不能在释放凭证后再补拒绝。
			state.transaction.scope.refuse(ErrTransactionRollbackOnly)
			observeTransactionWork(1, state.source, err, false)
		}
	}
	returned = true
	return err
}

// release 业务作用：按监督、来源引用、原事务凭证的顺序完成真实归还，异常不能令父事务先于保护进入提交。
// 参数说明：
// - cause：本次独占结果位置，异常且无原首错时填入固定中断。
// - interrupted：开始或收尾没有正常返回。
// 返回：Done最后关闭；只处理本次原资源，不接触后来事务或连接持有者。
func (s *transactionWorkState) release(cause *error, interrupted bool) {
	released := s.reference == nil
	defer func() {
		if (interrupted || !released) && *cause == nil {
			*cause = ErrBorrowInterrupted
		}
		s.mu.Lock()
		s.cause, s.finished = *cause, true
		close(s.done)
		s.mu.Unlock()
	}()
	if s.call != nil {
		defer func() {
			if interrupted || !released {
				s.transaction.scope.refuse(ErrBorrowInterrupted)
			} else if *cause != nil {
				s.transaction.scope.refuse(ErrTransactionRollbackOnly)
			}
			s.transaction.finishCall(s.call)
		}()
	}
	if s.reference != nil {
		defer func() {
			s.source.finishCall(s.reference)
			released = true
		}()
	}
	if interrupted && s.call != nil {
		// 异常保护先于停止监督与任何引用归还，取消只撤权而不表示工作已经完成。
		s.transaction.scope.refuse(ErrBorrowInterrupted)
	}
	if s.stopWatch != nil {
		s.stopWatch()
	}
}

// Cancellation 业务作用：提供本次派生责任已取消或封闭的只读通知，不交付可借用父事务的context。
// 参数说明: 无。
// 返回：原标准预算通知；取消、期限、父事务或来源停止及Finish都会关闭，不表示实际工作已退出，真实完成须等待Done。
func (w *TransactionWork) Cancellation() (<-chan struct{}, error) {
	if w == nil || w.state == nil {
		return nil, ErrTransactionWork
	}
	return w.state.budget.done, nil
}

// Done 业务作用：提供原派生工作显式归还的真实完成通知，不自动取消或结束业务。
// 参数说明: 无。
// 返回：Finish的同步日志、监督和来源及事务引用全部退出后关闭的原通知；零句柄拒绝，不证明父事务已提交或回滚。
func (w *TransactionWork) Done() (<-chan struct{}, error) {
	if w == nil || w.state == nil {
		return nil, ErrTransactionWork
	}
	return w.state.done, nil
}

// String 业务作用：默认展示不展开来源、事务、预算或工作错误材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (w TransactionWork) String() string {
	return "natxsqlite.TransactionWork"
}

// GoString 业务作用：详细格式化保持原事务及工作材料封闭。
// 参数说明: 无。
// 返回：固定摘要。
func (w TransactionWork) GoString() string {
	return w.String()
}

// LogValue 业务作用：结构化日志不会自动遍历原工作或宿主原因。
// 参数说明: 无。
// 返回：固定摘要值。
func (w TransactionWork) LogValue() slog.Value {
	return slog.StringValue(w.String())
}

// observeTransactionWork 业务作用：用两个固定门禁记录派生责任取得、归还及拒绝，不按任意工作材料分配状态。
// 参数说明：
// - phase：零为开始，一为归还。
// - source：原来源，入口无效时可为空。
// - cause：本包固定失败或标准取消，不接受任意业务错误。
// - success：本阶段全部实际资格成立。
// 返回：成功及恢复INFO，取消DEBUG，容量或控制拒绝WARN，其它失败ERROR；日志不持控制锁。
func observeTransactionWork(phase int, source *dataSourceState, cause error, success bool) {
	sourceID := uint64(0)
	if source != nil {
		sourceID = source.identity.OwnerID
	}
	operation := "transaction_work_retained"
	if phase == 1 {
		operation = "transaction_work_finished"
	}
	gate := &transactionWorkFaults[phase]
	if success {
		fileLogger.Info("SQLite transaction work responsibility recorded", "operation", operation, "source_id", sourceID)
		if event := gate.Recovery(); event.Emit {
			fileLogger.Info("SQLite subsequent transaction work accepted", "operation", "transaction_work_recovered", "source_id", sourceID, "phase", phase, "suppressed", event.Suppressed)
		}
		return
	}
	level, reason := slog.LevelError, "work_failed"
	if cause == context.Canceled {
		level, reason = slog.LevelDebug, "cancelled"
	} else if cause == context.DeadlineExceeded || cause == ErrTransactionRequired || cause == ErrTransactionSource || cause == ErrBorrowScope || cause == ErrBorrowClosed || cause == ErrDataSourceClosed || cause == ErrDataSourceCapacity || cause == ErrTransactionWork {
		level, reason = slog.LevelWarn, "admission_rejected"
	}
	if event := gate.Failure(); event.Emit {
		fileLogger.Log(context.Background(), level, "SQLite transaction work responsibility rejected", "operation", "transaction_work_rejected", "source_id", sourceID, "phase", phase, "reason", reason, "suppressed", event.Suppressed)
	}
}
