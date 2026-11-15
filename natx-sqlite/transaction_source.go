package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// Transaction 业务作用：在原来源执行一笔环境事务，同源嵌套共享原物理事务，内层失败不能被吞掉后继续提交。
// 参数说明：
// - ctx：与来源TransactionTimeout取早的原总预算，必须传播回调context；取池、BEGIN、业务、提交及日志不重新计时。
// - mode：Default在外层为Deferred、内层继承，显式Deferred/Immediate在嵌套时必须一致。
// - action：同步组织Source.Run及嵌套Transaction的业务正文，必须等待全部派生工作。
// 返回：外层nil仅表示真实提交和最后交付检查均成功；TransactionError区分确认、拒绝、未知与真实回滚，失败不自动重放。
func (s *DataSource) Transaction(ctx context.Context, mode TransactionMode, action func(context.Context) error) (err error) {
	return s.transaction(ctx, mode, action, false)
}

// JoinTransaction 业务作用：只加入已存在的原同源环境事务，保留同步回调及其观察责任，缺失事务绝不独立取池或创建BEGIN。
// 参数说明：
// - ctx：必须携带活跃原同源环境事务，取消和更早期限不恢复执行资格。
// - action：同步处理原SQL及独立Go结果的回调，须传播收到的固定context并等待全部派生工作。
// 返回：回调及原资格完整成立才nil，内层成功不是提交；任一失败或异常保留rollback-only，缺失为ErrTransactionRequired。
func (s *DataSource) JoinTransaction(ctx context.Context, action func(context.Context) error) error {
	return s.transaction(ctx, TransactionDefault, action, true)
}

// transaction 业务作用：统一独立事务与仅加入模式的原来源捕获、提交等待凭证及真实回调责任，不让资格缺失回退成新事务。
// 参数说明：
// - ctx：原SQL身份、取消与期限。
// - mode：新事务模式或嵌套一致性声明，Default继承原模式。
// - action：同步业务正文，不授予裸连接或提交权。
// - joinOnly：true必须已有原同源事务，并向正文固定其私有身份；false保留Transaction独立创建合同。
// 返回：完整回调与最终资格证据；异常也不提前归还原来源或已登记嵌套凭证。
func (s *DataSource) transaction(ctx context.Context, mode TransactionMode, action func(context.Context) error, joinOnly bool) (err error) {
	var original *dataSourceState
	if s != nil {
		original = s.state
	}
	started := time.Now()
	var reference *fileReference
	var nested *transactionState
	var call *transactionCall
	defer func() {
		if call != nil {
			nested.finishCall(call)
		}
	}()
	defer func() {
		if reference != nil {
			original.finishCall(reference)
		}
	}()
	entered := false
	defer func() {
		if !entered {
			if call != nil {
				nested.scope.refuse(ErrBorrowInterrupted)
			}
			observeTransaction(nil, original, "transaction_entry_rejected", err)
			if err != nil {
				err = &TransactionError{cause: err}
			}
		}
	}()
	if original == nil || ctx == nil || action == nil {
		return ErrDataSourceOptions
	}
	reference, err = original.beginCall()
	if err != nil {
		return refuseTransactionContext(ctx, err)
	}
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		return cause
	}
	if marked := borrowFromContext(ctx); marked != nil {
		// 只有原环境事务允许同源嵌套，普通借用与旧域不能退回池中开始另一笔物理事务。
		nested = marked.transaction
		if nested == nil {
			return marked.refuse(ErrBorrowScope)
		}
		call, err = nested.beginCall(original, mode)
		if err != nil {
			return err
		}
	}
	if joinOnly && nested == nil {
		return ErrTransactionRequired
	}
	// 整笔事务有独立总期限，不能被逐条普通操作重新起算，也不能因嵌套取得更晚的根截止。
	deadline := started.Add(original.options.TransactionTimeout)
	if parent, exists := ctx.Deadline(); exists && parent.Before(deadline) {
		deadline = parent
	}
	budget := dataSourceBudget{
		ctx:      ctx,
		done:     ctx.Done(),
		deadline: deadline,
		source:   original,
	}
	if nested != nil {
		entered = true
		if joinOnly {
			// 原身份已由真实凭证固定，宿主后来改写Value只能影响业务值，不能令正文SQL掉回独立自动提交。
			bound, finish := nested.bindJoinedContext(budget)
			defer finish()
			budget.ctx, budget.done = bound, bound.Done()
		}
		return nested.runNested(budget, action)
	}
	if mode > TransactionImmediate {
		return ErrTransactionMode
	}
	if mode == TransactionDefault {
		mode = TransactionDeferred
	}
	if original.file.state.readOnly && mode == TransactionImmediate {
		return ErrStatementAuthority
	}
	if cause := sourceBorrowDelivery(original, budget); cause != nil {
		return cause
	}
	entered = true
	return original.runTransaction(budget, minTime(deadline, started.Add(original.options.AcquireTimeout)), mode, action)
}

// runTransaction 业务作用：把唯一逻辑借用与原生活动引用覆盖到真实事务裁决、异常清理和终态输出之后。
// 参数说明：
// - budget：首次固定的来源与请求总预算。
// - acquireDeadline：首次固定的局部取池期限。
// - mode：已核对的实际Deferred或Immediate。
// - action：同步环境事务正文，不获得提交或裸连接权。
// 返回：成功确认提交才nil；所有异常沿原栈清理，已确认提交不会再次回滚，未知结果不自动重放。
func (s *dataSourceState) runTransaction(budget dataSourceBudget, acquireDeadline time.Time, mode TransactionMode, action func(context.Context) error) (err error) {
	var child *sourceConnection
	var transaction *transactionState
	held, returned := false, false
	phaseCompleted := false
	defer func() {
		if transaction == nil {
			return
		}
		// 物理事务及其引用已经收口；仅来源调用与文件引用继续覆盖通知，单连接池可供回调读取提交事实。
		handled := transaction.finishNotifications(budget)
		if handled && phaseCompleted && transaction.commit == CommitConfirmed {
			if late := sourceBorrowDelivery(s, budget); late != nil {
				err = transaction.failure(errors.Join(err, late))
				observeTransaction(transaction, s, "transaction_delivery_rejected", late)
			}
		}
	}()
	defer func() {
		observed := false
		if child != nil {
			defer func() {
				if transaction != nil {
					transaction.finishCacheWrite()
				}
				if held {
					child.owner.state.finishOperation()
				}
				s.returnNative(child)
				phaseCompleted = observed && returned
			}()
		}
		defer func() {
			if transaction != nil && !observed {
				// 上下文、封闭或日志异常不能跳过真实回滚；原生活动引用到本defer退出之后才允许析构。
				child.owner.StopAdmission()
				transaction.scope.seal(true)
				transaction.cleanup()
				observeTransaction(transaction, s, "transaction_interrupted", ErrBorrowInterrupted)
			}
		}()
		fixed := err
		if transaction != nil {
			if failure := transaction.scope.seal(!returned); failure != nil {
				fixed = failure
				err = errors.Join(err, failure, ErrTransactionRollbackOnly)
			}
			if !returned && err == nil {
				fixed, err = ErrBorrowInterrupted, ErrBorrowInterrupted
			}
			if returned && err == nil {
				fixed = sourceBorrowDelivery(s, budget)
				err = fixed
			}
			if transaction.begun && !transaction.settled && err == nil {
				// 业务资格已经永久封闭且所有已登记工作真实退出，才允许唯一COMMIT进入原生窗口。
				result := transaction.executeControl(controlCommit, statementBudget{
					ctx:      budget.ctx,
					done:     budget.done,
					deadline: budget.deadline,
				})
				transaction.controlError = result.err
				if result.confirmed {
					transaction.commit, transaction.settled = CommitConfirmed, true
				} else if result.attempted {
					transaction.commit = CommitUnknown
				}
				if result.err != nil {
					fixed, err = result.err, result.err
				}
				if !result.confirmed {
					child.owner.StopAdmission()
					transaction.cleanup()
					if result.rejected && transaction.rollback == RollbackConfirmed {
						transaction.commit = CommitRejected
					}
				}
			} else {
				transaction.cleanup()
			}
			if transaction.controlError != nil && err == nil {
				fixed, err = transaction.controlError, transaction.controlError
			}
			if transaction.commit == CommitUnknown || transaction.rollback == RollbackUnconfirmed {
				// 事务事实缺少确认时停止整个来源，后续调用不得把新连接或缓存读取当作原事务已完成的证据。
				s.stop()
			}
			// 先发布本次真实裁决对应的隔离代际，再输出终态、归还连接或运行提交后动作。
			transaction.finishCacheWrite()
			s.cache.observe()
		}
		if err != nil && child != nil {
			child.owner.StopAdmission()
		}
		operation := "transaction_rejected"
		if transaction != nil && transaction.commit == CommitConfirmed {
			operation = "transaction_committed"
		} else if transaction != nil && transaction.rollback == RollbackConfirmed {
			operation = "transaction_rolled_back"
		}
		observeTransaction(transaction, s, operation, fixed)
		if transaction != nil && transaction.commit == CommitConfirmed {
			// 已提交事实先于终态日志保存；日志后取消只拒绝结果交付，不撤回或重放已经确认的提交。
			if late := sourceBorrowDelivery(s, budget); late != nil {
				child.owner.StopAdmission()
				err = errors.Join(err, late)
				observeTransaction(transaction, s, "transaction_delivery_rejected", late)
			}
		}
		if err != nil && transaction != nil {
			err = transaction.failure(err)
		} else if err != nil {
			err = &TransactionError{cause: err}
		}
		observed = true
	}()
	child, err = s.acquireNative(budget, acquireDeadline)
	if err != nil {
		returned = true
		return err
	}
	if err = child.owner.state.retainControlCall(); err != nil {
		returned = true
		return err
	}
	held = true
	scope := &borrowState{
		source:   s,
		child:    child,
		deadline: budget.deadline,
		stopped:  make(chan struct{}),
		revoked:  make(chan struct{}),
	}
	transaction = &transactionState{
		scope:  scope,
		mode:   mode,
		nested: make(map[*transactionCall]struct{}),
	}
	scope.transaction = transaction
	bound := scope.bindContext(budget.ctx, budget.done)
	if cause := sourceBorrowDelivery(s, budget); cause != nil {
		returned = true
		return cause
	}
	command := controlBeginDeferred
	if mode == TransactionImmediate {
		command = controlBeginImmediate
	}
	result := transaction.executeControl(command, statementBudget{
		ctx:      budget.ctx,
		done:     budget.done,
		deadline: budget.deadline,
	})
	transaction.begun = result.active
	if result.err != nil || !result.confirmed {
		child.owner.StopAdmission()
		returned = true
		if result.err != nil {
			return result.err
		}
		return ErrTransactionBegin
	}
	observeTransaction(transaction, s, "transaction_begun", nil)
	if cause := scope.checkDelivery(budget); cause != nil {
		returned = true
		return cause
	}
	err = action(bound)
	returned = true
	return err
}

// runNested 业务作用：在同一物理事务内执行已登记的内层正文，失败或异常先保留rollback-only，内层不直接提交。
// 参数说明：
// - budget：内层首次预算与原根期限取早，不能续期外层。
// - action：同步内层正文，须传播收到的context。
// 返回：内层成功仅表示正文和资格仍成立；失败保留到外层裁决，外层凭证在所有内层日志退出后才归还。
func (t *transactionState) runNested(budget dataSourceBudget, action func(context.Context) error) (err error) {
	returned := false
	defer func() {
		observed := false
		defer func() {
			if !returned || !observed {
				t.scope.refuse(ErrBorrowInterrupted)
			}
		}()
		if !returned {
			t.scope.refuse(ErrBorrowInterrupted)
		} else if err != nil {
			t.preserveBusiness(err)
		}
		if returned && err == nil {
			err = t.scope.checkDelivery(budget)
			if err != nil {
				t.scope.refuse(ErrTransactionRollbackOnly)
			}
		}
		observeTransaction(t, t.scope.source, "transaction_nested_completed", err)
		if returned && err == nil {
			err = t.scope.checkDelivery(budget)
			if err != nil {
				t.scope.refuse(ErrTransactionRollbackOnly)
			}
		}
		observed = true
	}()
	budget.deadline = minTime(budget.deadline, t.scope.deadline)
	if cause := t.scope.checkDelivery(budget); cause != nil {
		returned = true
		return cause
	}
	bound, cancel := context.WithDeadline(budget.ctx, budget.deadline)
	defer cancel()
	err = action(bound)
	returned = true
	return err
}

// observeTransaction 业务作用：以固定有界来源记录事务真实阶段与失败，不遍历宿主错误或输出SQL材料。
// 参数说明：
// - transaction：原事务事实，预检阶段可为nil。
// - source：原来源身份，非法零入口可为nil。
// - operation：本包固定事件名。
// - cause：固定原因或仅用于失败存在性判断的原错误，不执行其方法。
// 返回：真实BEGIN/提交/回滚INFO，取消DEBUG、资格与期限WARN、未知与清理失败ERROR；日志在控制锁外。
func observeTransaction(transaction *transactionState, source *dataSourceState, operation string, cause error) {
	if execution, known := cause.(*ExecutionError); known && execution != nil && execution.reason != nil {
		// 本包SQL的固定预算原因可用于诊断分类，不展开任意业务错误，也不改变事务的真实裁决。
		cause = execution.reason
	}
	sourceID := uint64(0)
	if source != nil {
		sourceID = source.identity.OwnerID
	}
	commit, rollback, mayWrite := CommitNotAttempted, RollbackNotNeeded, false
	if transaction != nil {
		commit, rollback, mayWrite = transaction.commit, transaction.rollback, transaction.scope.mayWrite.Load()
	}
	completedStage := operation == "transaction_committed" || operation == "transaction_rolled_back"
	if completedStage || cause == nil && operation != "transaction_rejected" && operation != "transaction_entry_rejected" {
		fileLogger.Info("SQLite transaction stage completed", "operation", operation, "source_id", sourceID, "commit_outcome", commit, "rollback_outcome", rollback, "may_have_written", mayWrite)
	}
	if cause == nil && operation != "transaction_rejected" && operation != "transaction_entry_rejected" {
		for index := range transactionFaults {
			if decision := transactionFaults[index].Recovery(); decision.Emit {
				fileLogger.Info("SQLite subsequent transaction recovered", "operation", "transaction_recovered", "source_id", sourceID, "category", index, "suppressed", decision.Suppressed)
			}
		}
		return
	}
	index, level := 0, slog.LevelError
	if execution, known := cause.(*ExecutionError); known && execution != nil && execution.reason == ErrStatementColumns {
		// 只识别本包已封闭的列数门禁，业务错误及任意封套不为诊断展开。
		cause = ErrStatementColumns
	}
	if cause == context.Canceled {
		index, level = 1, slog.LevelDebug
	} else if cause == context.DeadlineExceeded || cause == ErrStatementResult || cause == ErrStatementColumns || cause == ErrStoragePressure || cause == ErrBorrowClosed || cause == ErrBorrowScope || cause == ErrBorrowBusy || cause == ErrBorrowRejected || cause == ErrBorrowUnjoined || cause == ErrTransactionRequired || cause == ErrTransactionSource || cause == ErrTransactionMode || cause == ErrTransactionRollbackOnly || cause == ErrDataSourceClosed || cause == ErrDataSourceAcquire || cause == ErrDataSourceCapacity {
		index, level = 1, slog.LevelWarn
	}
	if commit == CommitUnknown || rollback == RollbackUnconfirmed {
		index, level = 2, slog.LevelError
	}
	if decision := transactionFaults[index].Failure(); decision.Emit {
		fileLogger.Log(context.Background(), level, "SQLite transaction stage rejected", "operation", operation, "source_id", sourceID, "commit_outcome", commit, "rollback_outcome", rollback, "may_have_written", mayWrite, "suppressed", decision.Suppressed)
	}
}
