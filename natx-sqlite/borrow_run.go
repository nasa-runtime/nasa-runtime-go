package natxsqlite

import (
	"context"
	"log/slog"
	"time"

	"nasa/nalog"
)

// Run 业务作用：在回调原借用内同步执行唯一SQL，禁止并发、旧句柄或其它context改变物理归属。
// 参数说明：
// - ctx：回调提供或其派生context，必须保留原借用标记，不能延长根期限或本次OperationTimeout；整段独占还须携带本回调许可，父事务context不能替代。
// - statement：原冻结单语句计划，在任何宿主回调之前固定私有状态。
// 返回：完整结果或固定ExecutionError；任一活跃域失败会撤销本域复用权，忽略错误不能恢复资格。
func (c *Connection) Run(ctx context.Context, statement *Statement) (result *SQLResult, err error) {
	return c.runStatement(ctx, statement, nil, nil)
}

// runStatement 业务作用：让普通执行和报告执行共享原借用门禁，诊断输出不能改变真实SQL或事务责任。
// 参数说明：
// - ctx：原回调context及固定总预算。
// - statement：原冻结计划。
// - report：可选本次独占报告位置，入口清零，原生事实不随外层晚失败丢失。
// - observer：已冻结的可选原生观察状态，不影响本借用资格。
// 返回：完整缓冲或游标成功统计及原错误；报告只在原执行及同步收尾实际退出后发布，流可能已交付的行不被错误撤回。
func (c *Connection) runStatement(ctx context.Context, statement *Statement, report *StatementReport, observer *statementObserverState) (result *SQLResult, err error) {
	started := time.Now()
	var nativeReport StatementReport
	var output *StatementReport
	if report != nil {
		*report = StatementReport{}
		output = &nativeReport
		defer func() {
			*report = nativeReport
		}()
	}
	var original *borrowState
	var permission *connectionPermission
	var plan *statementState
	if c != nil {
		original = c.state
		permission = c.permission
	}
	if statement != nil {
		plan = statement.state
	}
	if original != nil {
		plan = boundSourceStatement(original.source, plan)
	}
	if plan != nil && plan.stream != nil {
		// 原借用及许可在任何宿主方法前固定，原生流终态诊断前只能撤销本次范围，不能读取可重赋的公开句柄。
		frozen, stream := *plan, *plan.stream
		if original != nil {
			stream.idleTimeout = original.source.options.StreamIdleTimeout
		}
		stream.guard = &Connection{
			state:      original,
			permission: permission,
		}
		frozen.stream = &stream
		plan = &frozen
	}
	checking := plan != nil && plan.readonlyCheck
	fault := &borrowFaults[0]
	rejectOperation, completionOperation, recoveryOperation, lateOperation := "borrow_run", "borrow_run_completed", "borrow_run_recovered", "borrow_run_late_rejected"
	recoveryMessage := "SQLite subsequent borrowed SQL completed"
	if checking {
		fault = &readonlyBorrowFault
		rejectOperation, completionOperation, recoveryOperation, lateOperation = "borrow_readonly_check", "borrow_readonly_checked", "borrow_readonly_check_recovered", "borrow_readonly_check_late_rejected"
		recoveryMessage = "SQLite subsequent borrowed readonly check accepted"
	}
	var operation *borrowOperation
	permissionHeld := false
	defer func() {
		if permissionHeld {
			permission.finish()
		}
	}()
	var budget dataSourceBudget
	completed, budgetReady := false, false
	defer func() {
		if operation != nil {
			defer original.finish(operation)
			if !completed {
				original.refuse(ErrBorrowInterrupted)
			}
		}
		observed := false
		defer func() {
			if operation != nil && (!completed || !observed) {
				original.refuse(ErrBorrowInterrupted)
			}
		}()
		sourceID := uint64(0)
		if original != nil {
			sourceID = original.source.identity.OwnerID
		}
		if err != nil || !completed {
			logBorrowFailureGate(fault, rejectOperation, sourceID, fixedStatementReason(err), original != nil && original.mayWrite.Load())
		} else {
			if checking {
				fileLogger.Info("SQLite borrowed readonly checked", "operation", completionOperation, "source_id", sourceID, "columns", len(result.Columns))
			} else {
				fileLogger.Info("SQLite borrowed SQL completed", "operation", completionOperation, "source_id", sourceID, "rows", plan.stream.resultRows(result))
			}
			if decision := fault.Recovery(); decision.Emit {
				fileLogger.Info(recoveryMessage, "operation", recoveryOperation, "source_id", sourceID, "suppressed", decision.Suppressed)
			}
		}
		if completed && err == nil && budgetReady {
			late := original.checkDelivery(budget)
			if late != nil {
				original.refuse(late)
				result, err = nil, &ExecutionError{
					reason:         late,
					MayHaveWritten: original.mayWrite.Load(),
				}
				logBorrowFailureGate(fault, lateOperation, sourceID, late, original.mayWrite.Load())
			}
		}
		observed = true
	}()
	if original == nil {
		completed = true
		return nil, &ExecutionError{reason: ErrBorrowClosed}
	}
	if permission != nil {
		if cause := permission.begin(original); cause != nil {
			completed = true
			return nil, &ExecutionError{reason: cause}
		}
		permissionHeld = true
	}
	var slot *transactionCall
	if permission != nil {
		slot = permission.slot
	}
	if slot == nil {
		operation, err = original.begin()
	} else {
		operation, err = original.beginWithSlot(slot)
	}
	if err != nil {
		completed = true
		return nil, &ExecutionError{reason: err}
	}
	if ctx == nil || plan == nil {
		completed = true
		return nil, &ExecutionError{reason: original.refuse(ErrStatement)}
	}
	// 事务根期限可长于普通操作；每条SQL仍须在首次固定的操作和语句预算内收口，不能借根期限扩大执行窗口。
	deadline := minTime(original.deadline, started.Add(min(plan.options.Timeout, original.source.options.OperationTimeout)))
	if slot != nil {
		// 独占的局部期限先于宿主Deadline固定，不能以父事务context或删除期限的派生context延长本次权限。
		deadline = minTime(deadline, permission.deadline)
	}
	if parent, exists := ctx.Deadline(); exists && parent.Before(deadline) {
		deadline = parent
	}
	budget = dataSourceBudget{
		ctx:      ctx,
		done:     ctx.Done(),
		deadline: deadline,
		source:   original.source,
	}
	if slot != nil && budget.done == nil {
		budget.done = permission.done
	}
	budgetReady = true
	// 另一后端的context不属于本物理借用，原域与当前借用都须先保留拒绝。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		completed = true
		return nil, &ExecutionError{reason: original.refuse(cause)}
	}
	// 同一Root身份不能替代本回调许可，父context不得绕过较早局部预算取得独占Connection的SQL权。
	if slot != nil && ctx.Value(connectionPermissionKey{}) != permission {
		completed = true
		return nil, &ExecutionError{reason: original.refuse(ErrBorrowScope)}
	}
	// SQL只允许在原私有域中执行；混入另一个活跃域必须同时撤权，不能让任一方误认为自身仍健康。
	if marked := borrowFromContext(ctx); marked != original {
		if marked != nil {
			marked.refuse(ErrBorrowScope)
		}
		completed = true
		return nil, &ExecutionError{reason: original.refuse(ErrBorrowScope)}
	}
	if cause := original.checkDelivery(budget); cause != nil {
		completed = true
		return nil, &ExecutionError{reason: original.refuse(cause)}
	}
	result, err = original.child.owner.runStatement(sourceDeadlineContext{
		Context:  ctx,
		deadline: deadline,
		done:     budget.done,
	}, &Statement{state: plan}, &original.mayWrite, original.transaction, output, observer)
	if err != nil {
		original.refuse(fixedStatementReason(err))
	}
	completed = true
	return result, err
}

// checkDelivery 业务作用：在日志及宿主回调之后复验原借用、文件权威和预算，封闭后的结果不能迟到交付。
// 参数说明：
// - budget：进入SQL时固定的原请求和总期限。
// 返回：全部事实仍成立才nil；身份失效先停止来源，封闭或首次失败不会重新取得资格。
func (s *borrowState) checkDelivery(budget dataSourceBudget) error {
	if err := budget.check(); err != nil {
		return err
	}
	if err := s.source.file.Check(); err != nil {
		s.source.stop()
		return err
	}
	if err := budget.check(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sealed {
		return ErrBorrowClosed
	}
	return s.failure
}

// logBorrowFailure 业务作用：以固定有界来源记录借用失败，不访问宿主回调错误或SQL材料。
// 参数说明：
// - index：SQL方法或整个借用两个固定来源之一。
// - operation：本包固定事件名。
// - sourceID：原来源的进程身份。
// - reason：本包已收敛的固定类别，不调用其Error或错误链方法。
// - mayWrite：实际非只读step是否可能开始。
// 返回：日志在控制锁外输出，抑制计数留待后续恢复事件。
func logBorrowFailure(index int, operation string, sourceID uint64, reason error, mayWrite bool) {
	logBorrowFailureGate(&borrowFaults[index], operation, sourceID, reason, mayWrite)
}

// logBorrowFailureGate 业务作用：共用固定失败级别而分别保留业务执行和只读检查的门禁，检查成功不能冒充执行恢复。
// 参数说明：
// - gate：调用方选择的固定有界门禁，不按SQL或请求分配。
// - operation：本包固定执行或只读检查事件。
// - sourceID：原来源数字身份。
// - reason：已收敛的本包固定原因，不读取宿主错误方法。
// - mayWrite：整个原域已经保留的可能写入事实，不由本条只读检查清除。
// 返回：原级别与抑制数在锁外输出，不公开材料或调用原生。
func logBorrowFailureGate(gate *nalog.EventGate, operation string, sourceID uint64, reason error, mayWrite bool) {
	level, category := slog.LevelError, "execution_failed"
	if reason == context.Canceled {
		level, category = slog.LevelDebug, "canceled"
	} else if reason == context.DeadlineExceeded || reason == ErrStatementResult || reason == ErrStatementColumns || reason == ErrStoragePressure || reason == ErrBorrowClosed || reason == ErrBorrowScope || reason == ErrBorrowBusy || reason == ErrBorrowUnjoined || reason == ErrBorrowRejected || reason == ErrTransactionRequired || reason == ErrTransactionForbidden || reason == ErrTransactionRequirement || reason == ErrTransactionSource || reason == ErrDataSourceClosed || reason == ErrDataSourceAcquire || reason == ErrDataSourceCapacity {
		level, category = slog.LevelWarn, "admission_rejected"
	}
	if decision := gate.Failure(); decision.Emit {
		fileLogger.Log(context.Background(), level, "SQLite connection borrow rejected", "operation", operation, "source_id", sourceID, "reason", category, "may_have_written", mayWrite, "suppressed", decision.Suppressed)
	}
}
