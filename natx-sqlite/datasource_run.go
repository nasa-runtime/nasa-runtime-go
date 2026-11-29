package natxsqlite

import (
	"context"
	"log/slog"
	"time"
)

// Run 业务作用：执行一次冻结SQL，无环境事务时从有限池借用，有原事务时复用同源物理连接并保留完整提交等待责任。
// 参数说明：
// - ctx：原请求取消和期限，不得延长来源OperationTimeout或语句Timeout。
// - statement：原受检冻结计划，进入任何context回调前固定原私有状态。
// 返回：完整SQL及最终来源/身份/预算复验成功才交付结果；失败不交付部分结果，可能已写入标志禁止盲目重试。
func (s *DataSource) Run(ctx context.Context, statement *Statement) (result *SQLResult, err error) {
	return s.runStatement(ctx, statement, nil, nil)
}

// runStatement 业务作用：让来源普通执行与报告执行共用原取池及事务路径，报告不取得或扩大业务权限。
// 参数说明：
// - ctx：原请求和环境事务标记。
// - statement：原不可变计划；缺失计划在原来源及事务责任登记后拒绝，不取池或执行SQL。
// - report：可选本次独占输出，原生事实与最终来源交付是否成功分别保留。
// - observer：已捕获的可选原生观察状态，不替代实际来源与事务门禁。
// 返回：原Run结果及错误；拒绝不造尝试，异常展开仍在全部同步责任退出后交付已有报告。
func (s *DataSource) runStatement(ctx context.Context, statement *Statement, report *StatementReport, observer *statementObserverState) (result *SQLResult, err error) {
	var nativeReport StatementReport
	var output *StatementReport
	if report != nil {
		*report = StatementReport{}
		output = &nativeReport
		defer func() {
			*report = nativeReport
		}()
	}
	var original *dataSourceState
	var plan *statementState
	var transaction *transactionState
	var transactionCall *transactionCall
	defer func() {
		if transactionCall != nil {
			transaction.finishCall(transactionCall)
		}
	}()
	if s != nil {
		original = s.state
	}
	if statement != nil {
		plan = statement.state
	}
	plan = boundSourceStatement(original, plan)
	checking := plan != nil && plan.readonlyCheck
	fault := &dataSourceFaults[3]
	rejectOperation, completionOperation, recoveryOperation, lateOperation := "source_run", "source_run_completed", "source_run_recovered", "source_run_late_rejected"
	recoveryMessage := "SQLite subsequent datasource SQL completed"
	if checking {
		fault = &readonlySourceFault
		rejectOperation, completionOperation, recoveryOperation, lateOperation = "source_readonly_check", "source_readonly_checked", "source_readonly_check_recovered", "source_readonly_check_late_rejected"
		recoveryMessage = "SQLite subsequent datasource readonly check accepted"
	}
	started := time.Now()
	var reference *fileReference
	var child *sourceConnection
	var budget dataSourceBudget
	active, completed, budgetReady, mayWrite := false, false, false, false
	defer func() {
		if active {
			defer original.finishCall(reference)
			if !completed {
				original.stop()
			}
		}
		observed := false
		defer func() {
			if active && (!completed || !observed) {
				// context或来源日志异常先撤销整个来源，再决定归还或退役原借用，不能把未确认流程留在健康池中。
				original.stop()
			}
			if child != nil {
				original.returnNative(child)
			}
		}()
		sourceID := uint64(0)
		if original != nil {
			sourceID = original.identity.OwnerID
		}
		if err != nil || !completed {
			level, reason := slog.LevelError, "execution_failed"
			fixed := fixedStatementReason(err)
			if fixed == context.Canceled {
				level, reason = slog.LevelDebug, "canceled"
			} else if fixed == context.DeadlineExceeded || fixed == ErrStatementResult || fixed == ErrStatementColumns || fixed == ErrDataSourceAcquire || fixed == ErrDataSourceCapacity || fixed == ErrDataSourceClosed || fixed == ErrBorrowScope || fixed == ErrBorrowClosed || fixed == ErrStoragePressure {
				level, reason = slog.LevelWarn, "admission_rejected"
			}
			if decision := fault.Failure(); decision.Emit {
				possibleWrite := mayWrite || !completed && plan != nil && plan.options.Write
				fileLogger.Log(context.Background(), level, "SQLite datasource SQL rejected", "operation", rejectOperation, "source_id", sourceID, "reason", reason, "may_have_written", possibleWrite, "suppressed", decision.Suppressed)
			}
		} else {
			if checking {
				fileLogger.Info("SQLite datasource readonly checked", "operation", completionOperation, "source_id", sourceID, "columns", len(result.Columns))
			} else {
				fileLogger.Info("SQLite datasource SQL completed", "operation", completionOperation, "source_id", sourceID, "rows", plan.stream.resultRows(result), "read_only", result.ReadOnly)
			}
			if decision := fault.Recovery(); decision.Emit {
				fileLogger.Info(recoveryMessage, "operation", recoveryOperation, "source_id", sourceID, "suppressed", decision.Suppressed)
			}
		}
		if completed && err == nil && budgetReady {
			late := budget.check()
			if late == nil {
				late = original.file.Check()
			}
			if late == nil {
				late = budget.check()
			}
			if late != nil {
				if late == ErrFileIdentity {
					original.stop()
				}
				if child != nil && mayWrite {
					child.owner.StopAdmission()
				}
				result, err = nil, &ExecutionError{
					reason:         late,
					MayHaveWritten: mayWrite,
				}
				if decision := fault.Failure(); decision.Emit {
					level := slog.LevelWarn
					if late == context.Canceled {
						level = slog.LevelDebug
					} else if late == ErrFileIdentity {
						level = slog.LevelError
					}
					fileLogger.Log(context.Background(), level, "SQLite datasource completed delivery rejected", "operation", lateOperation, "source_id", sourceID, "may_have_written", mayWrite, "suppressed", decision.Suppressed)
				}
			}
		}
		observed = true
	}()
	if original == nil || ctx == nil {
		completed = true
		return nil, &ExecutionError{reason: ErrDataSourceOptions}
	}
	reference, err = original.beginCall()
	if err != nil {
		err = refuseTransactionContext(ctx, err)
		completed = true
		return nil, &ExecutionError{reason: err}
	}
	active = true
	// 其它后端的事务不能经本入口静默变成独立SQLite写入，原域先撤权再拒绝取池。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		completed = true
		return nil, &ExecutionError{reason: cause}
	}
	// 定位原事务后先登记包装责任，再进入Deadline等宿主方法；封闭不能越过尚未退出的已受理调用。
	if marked := borrowFromContext(ctx); marked != nil {
		if marked.transaction != nil {
			transaction = marked.transaction
			transactionCall, err = transaction.beginCall(original, TransactionDefault)
			if err != nil {
				completed = true
				return nil, &ExecutionError{reason: err}
			}
			// 来源SQL包装与终态也属于连接范围，独占不能越过已接纳但尚未完成诊断的真实责任。
			if err = transaction.beginConnectionCall(transactionCall, false); err != nil {
				completed = true
				return nil, &ExecutionError{reason: err}
			}
		} else {
			completed = true
			return nil, &ExecutionError{reason: marked.refuse(ErrBorrowScope)}
		}
	}
	if plan == nil {
		// 无效计划也属于原已识别事务的失败；先撤销其提交资格，吞掉参数拒绝不能提交先前写入。
		if transaction != nil {
			transaction.scope.refuse(ErrDataSourceOptions)
			mayWrite = transaction.scope.mayWrite.Load()
		}
		completed = true
		return nil, &ExecutionError{
			reason:         ErrDataSourceOptions,
			MayHaveWritten: mayWrite,
		}
	}
	deadline := started.Add(min(original.options.OperationTimeout, plan.options.Timeout))
	if parent, exists := ctx.Deadline(); exists && parent.Before(deadline) {
		deadline = parent
	}
	budget = dataSourceBudget{
		ctx:      ctx,
		done:     ctx.Done(),
		deadline: deadline,
		source:   original,
	}
	budgetReady = true
	if transaction != nil {
		// 环境事务只使用原物理连接，整个来源包装及日志真实退出前仍保留原提交等待凭证。
		// 来源入口固定的本次操作期限必须原样传入事务连接，不能在下层重新开始计时或只剩较长根期限。
		result, err = (&Connection{state: transaction.scope}).runStatement(sourceDeadlineContext{
			Context:  ctx,
			deadline: deadline,
			done:     budget.done,
		}, &Statement{state: plan}, output, observer)
		mayWrite = transaction.scope.mayWrite.Load()
		completed = true
		return result, err
	}
	if cause := budget.check(); cause != nil {
		completed = true
		return nil, &ExecutionError{reason: cause}
	}
	acquireDeadline := minTime(deadline, started.Add(original.options.AcquireTimeout))
	child, err = original.acquireNative(budget, acquireDeadline)
	if err != nil {
		if cause := budget.check(); cause != nil {
			err = cause
		}
		completed = true
		return nil, &ExecutionError{reason: err}
	}
	bound := sourceDeadlineContext{
		Context:  budget.ctx,
		deadline: deadline,
		done:     budget.done,
	}
	result, err = child.owner.runStatement(bound, &Statement{state: plan}, nil, nil, output, observer)
	if result != nil {
		mayWrite = !result.ReadOnly
	}
	if execution, ok := err.(*ExecutionError); ok {
		mayWrite = execution.MayHaveWritten
	}
	if err != nil {
		if fixedStatementReason(err) == ErrFileIdentity {
			original.stop()
		}
		if cause := budget.check(); cause != nil {
			err = &ExecutionError{
				reason:         cause,
				MayHaveWritten: mayWrite,
			}
		}
		completed = true
		return nil, err
	}
	completed = true
	return result, nil
}

// beginCall 业务作用：在任意宿主context回调之前登记来源调用及独立文件引用，等待阶段同样保留真实责任。
// 参数说明: 无。
// 返回：已准备且仍接纳的来源最多64项调用，成功给出本次独立引用；失败无IO和SQL。
func (s *dataSourceState) beginCall() (*fileReference, error) {
	s.mu.Lock()
	fileLost := false
	defer func() {
		s.mu.Unlock()
		if fileLost {
			s.stop()
		}
	}()
	if !s.prepared || s.stopping {
		return nil, ErrDataSourceClosed
	}
	if s.active >= MaxDataSourceCalls {
		return nil, ErrDataSourceCapacity
	}
	reference, err := s.file.state.retain()
	if err != nil {
		if err == ErrFileClosed {
			fileLost = true
			return nil, ErrDataSourceClosed
		}
		return nil, err
	}
	s.active++
	s.notifyLocked()
	return reference, nil
}

// finishCall 业务作用：来源日志、后置context、真实借用归还全部结束后才减少源调用与文件引用。
// 参数说明：
// - reference：本次beginCall取得的独立文件引用，不代替物理原生引用。
// 返回：恰一次活动结束并唤醒关闭观察，不持来源锁执行文件关闭。
func (s *dataSourceState) finishCall(reference *fileReference) {
	defer reference.release()
	s.mu.Lock()
	s.active--
	s.notifyLocked()
	s.mu.Unlock()
}

// acquireNative 业务作用：按有界FIFO取得逻辑借用与实际原生候选，不让关闭未确认的连接提前返物理容量。
// 参数说明：
// - budget：原操作总预算。
// - deadline：原取池期限，与总预算取早，不随换候选或通知重新开始。
// 返回：唯一已登记借用；等待超时/取消不执行SQL，建连始终同步并由来源监督其真实done。
func (s *dataSourceState) acquireNative(budget dataSourceBudget, deadline time.Time) (child *sourceConnection, err error) {
	if s.waitObserver != nil {
		finish, observationErr := s.waitObserver.BeginSQLiteAcquire()
		if observationErr != nil {
			return nil, observationErr
		}
		// 等待覆盖原 FIFO 入队、真实建连和借用登记。只有已经取得连接才记录成功，正文与返池另行负责。
		defer func() {
			finish(sqliteAcquireOutcome(child, err))
		}()
	}
	ticket := &sourceAcquire{deadline: deadline}
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return nil, ErrDataSourceClosed
	}
	s.pending = append(s.pending, ticket)
	s.notifyLocked()
	s.mu.Unlock()
	reserved, delivered := false, false
	defer func() {
		s.mu.Lock()
		s.removeAcquireLocked(ticket)
		if reserved && !delivered {
			s.leased--
		}
		s.notifyLocked()
		s.mu.Unlock()
	}()
	timer := time.NewTimer(max(0, time.Until(ticket.deadline)))
	defer timer.Stop()
	for {
		if err := budget.check(); err != nil {
			return nil, err
		}
		if !time.Now().Before(ticket.deadline) {
			return nil, ErrDataSourceAcquire
		}
		s.mu.Lock()
		if s.stopping {
			s.mu.Unlock()
			return nil, ErrDataSourceClosed
		}
		if len(s.pending) != 0 && s.pending[0] == ticket && s.leased < s.options.MaxConnections {
			for _, current := range s.children {
				if !current.ready || current.leased || current.unknown {
					continue
				}
				native, _ := current.owner.Snapshot()
				if native.Stopping || native.Closed {
					continue
				}
				current.leased = true
				s.leased++
				s.removeAcquireLocked(ticket)
				s.notifyLocked()
				s.mu.Unlock()
				child, delivered = current, true
				return child, nil
			}
			if len(s.children)+s.building < s.options.MaxConnections {
				s.building++
				s.leased++
				reserved = true
				// 逻辑借用已授予即退出排队，后面的请求可以使用其它空闲连接，不被本次慢建连遮挡。
				s.removeAcquireLocked(ticket)
				s.notifyLocked()
				s.mu.Unlock()
				opening := budget
				opening.deadline = ticket.deadline
				child, err = s.buildNative(opening, true)
				if err != nil {
					return nil, err
				}
				delivered = true
				return child, nil
			}
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-changed:
		case <-budget.done:
			if cause := budget.check(); cause != nil {
				return nil, cause
			}
			return nil, context.Canceled
		case <-s.stopped:
			return nil, ErrDataSourceClosed
		case <-timer.C:
			if cause := budget.check(); cause != nil {
				return nil, cause
			}
			return nil, ErrDataSourceAcquire
		}
	}
}

// removeAcquireLocked 业务作用：只撤销本次独立取池凭证，取消或已授予的旧凭证不能移走其它等待者。
// 参数说明：
// - ticket：携带原绝对期限的非零尺寸独立申请，以私有指针身份裁决。
// 返回：存在则移出并清除旧槽；调用方须持来源mu，重复撤销无副作用。
func (s *dataSourceState) removeAcquireLocked(ticket *sourceAcquire) {
	for index, current := range s.pending {
		if current == ticket {
			copy(s.pending[index:], s.pending[index+1:])
			s.pending[len(s.pending)-1] = nil
			s.pending = s.pending[:len(s.pending)-1]
			return
		}
	}
}

// returnNative 业务作用：来源本次完整责任退出后归还逻辑借用，只有真实健康连接可重新成为空闲候选。
// 参数说明：
// - child：本次实际取得的原子连接记录，关闭或已移除的旧记录不能替代新实例。
// 返回：逻辑容量归还；不健康候选短内存退役，实际物理容量继续等原done监督确认。
func (s *dataSourceState) returnNative(child *sourceConnection) {
	native, _ := child.owner.Snapshot()
	s.mu.Lock()
	child.leased = false
	s.leased--
	retire := s.stopping || native.Stopping || native.Closed || child.unknown
	if retire {
		child.ready = false
	}
	s.notifyLocked()
	s.mu.Unlock()
	if retire {
		child.owner.StopAdmission()
	}
}

// minTime 业务作用：在来源各阶段复用更早的原截止点，不因进入取池或建连重置时间。
// 参数说明：
// - first：原总或请求期限。
// - second：局部预算期限。
// 返回：二者更早值，保留原time.Time单调信息。
func minTime(first, second time.Time) time.Time {
	if first.Before(second) {
		return first
	}
	return second
}
