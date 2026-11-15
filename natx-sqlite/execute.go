package natxsqlite

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

const MaxActiveOperations = 64

var statementSequence atomic.Uint64
var statementFaults [2]nalog.EventGate

type statementBackend interface {
	// execute 业务作用：在独占原生窗口内消费或只读检查单条SQL，并在返回前收口全部原生对象。
	// 参数说明：
	// - plan：已冻结语句、完整绑定及只读检查或同步逐行消费合同。
	// - budget：原固定执行期限、停止及取消通知。
	// 返回：完整缓冲或游标成功统计、可能已写入事实及原错误；失败无成功结果，游标此前可能已经逐行交付。
	execute(plan *statementState, budget statementBudget) (*SQLResult, bool, error)
}

type statementBudget struct {
	ctx          context.Context
	done         <-chan struct{}
	deadline     time.Time
	connection   *connectionState
	authority    *connectionState
	writeStarted *atomic.Bool
	writeEffects *atomic.Bool
	transaction  *transactionState
	cleanup      bool
	evidence     *statementEvidence
	cacheWrite   **cacheWriteFence
}

// Run 业务作用：在原连接准入下同步执行冻结的单语句，真实prepare、消费、finalize及终态日志都保留活动责任。
// 参数说明：
// - ctx：原取消与期限，调用开始时固定，不能延长计划Timeout。
// - statement：已冻结的SQL、绑定与读写/结果预算，公开句柄重赋不更换本次计划。
// 返回：实际原生完整成功且最终预算仍成立才交付独立结果；失败为ExecutionError，MayHaveWritten禁止盲目重试。
func (o *ConnectionOwner) Run(ctx context.Context, statement *Statement) (result *SQLResult, err error) {
	return o.runStatement(ctx, statement, nil, nil, nil, nil)
}

// runStatement 业务作用：保持原生完整执行责任，同时向固定外层借用保留真实写入开始事实，异常退出也不丢失副作用证据。
// 参数说明：
// - ctx：原请求取消与期限。
// - statement：原不可变语句计划。
// - effects：外层借用的独立可能写入标志，nil表示无外层聚合，不向宿主授予改写原生控制权。
// - transaction：原物理事务身份，nil要求自动提交状态，业务不能自行构造。
// - report：可选本次独占报告位置，仅在真实退出时交付固定原生事实，不参与任何准入裁决。
// - observer：可选已捕获的固定观察状态，不接收宿主实现。
// 返回：完整缓冲或游标成功统计及原错误；标志仅在真实非只读step之前置位，不在失败或关闭时回滚。
func (o *ConnectionOwner) runStatement(ctx context.Context, statement *Statement, effects *atomic.Bool, transaction *transactionState, report *StatementReport, observer *statementObserverState) (result *SQLResult, err error) {
	var evidence *statementEvidence
	if report != nil || observer != nil {
		evidence = &statementEvidence{observer: observer}
	}
	if report != nil {
		// 入口拒绝或宿主异常不能让本次输出继承旧SQL的成功证据；报告本身不参与控制权裁决。
		*report = StatementReport{}
		defer func() {
			*report = evidence.report
		}()
	}
	var original *connectionState
	var plan *statementState
	if o != nil {
		original = o.state
	}
	if statement != nil {
		plan = statement.state
	}
	if evidence != nil && plan != nil {
		evidence.stream = plan.stream
	}
	checking := plan != nil && plan.readonlyCheck
	faults := &statementFaults
	rejectOperation, completionOperation, recoveryOperation, lateOperation := "statement_run", "statement_completed", "statement_recovered", "statement_late_rejected"
	recoveryMessage := "SQLite subsequent statement completed"
	if checking {
		faults = &readonlyStatementFaults
		rejectOperation, completionOperation, recoveryOperation, lateOperation = "statement_readonly_check", "statement_readonly_checked", "statement_readonly_check_recovered", "statement_readonly_check_late_rejected"
		recoveryMessage = "SQLite subsequent statement readonly check accepted"
	}
	active, completed := false, false
	var budget statementBudget
	budgetReady, mayWrite := false, false
	var id uint64
	var writeStarted atomic.Bool
	defer func() {
		if plan != nil && plan.stream != nil && (err != nil || !completed) {
			// 消费者、累计预算或原生失败已经成立，先封闭原业务资格再进入任何终态或观察日志。
			plan.stream.refuse()
		}
		if active {
			defer original.finishOperation()
			if !completed {
				original.stop()
			}
		}
		observed := false
		defer func() {
			if active && (!completed || !observed) {
				// 宿主context或终态日志异常时先撤销准入；真实清理与活动计数仍沿各自defer退出。
				original.stop()
			}
		}()
		connectionID := uint64(0)
		if original != nil {
			connectionID = original.id
		}
		if err != nil || !completed {
			level, reason, source := slog.LevelError, "execution_failed", 0
			if fixedStatementReason(err) == context.Canceled {
				level, reason, source = slog.LevelDebug, "canceled", 1
			} else if fixedStatementReason(err) == context.DeadlineExceeded {
				level, reason, source = slog.LevelWarn, "deadline_exceeded", 1
			} else if fixedStatementReason(err) == ErrStatementCapacity || fixedStatementReason(err) == ErrConnectionClosed || fixedStatementReason(err) == ErrStatementResult || fixedStatementReason(err) == ErrStatementColumns || fixedStatementReason(err) == ErrStatementBusy || fixedStatementReason(err) == ErrBorrowScope || fixedStatementReason(err) == ErrBorrowClosed || fixedStatementReason(err) == ErrStoragePressure {
				level, reason, source = slog.LevelWarn, "admission_or_result_rejected", 1
			}
			if decision := faults[source].Failure(); decision.Emit {
				fileLogger.Log(context.Background(), level, "SQLite statement rejected", "operation", rejectOperation, "connection_id", connectionID, "statement_id", id, "reason", reason, "may_have_written", writeStarted.Load(), "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		} else {
			if checking {
				fileLogger.Info("SQLite statement readonly checked", "operation", completionOperation, "connection_id", connectionID, "statement_id", id, "columns", len(result.Columns))
			} else {
				fileLogger.Info("SQLite statement completed", "operation", completionOperation, "connection_id", connectionID, "statement_id", id, "rows", plan.stream.resultRows(result), "read_only", result.ReadOnly)
			}
			for index := range faults {
				if decision := faults[index].Recovery(); decision.Emit {
					fileLogger.Info(recoveryMessage, "operation", recoveryOperation, "connection_id", connectionID, "statement_id", id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
				}
			}
		}
		if original != nil && original.file != nil && original.file.pool != nil {
			original.file.pool.cache.observe()
		}
		evidence.observeRegistration(connectionID)
		// 终态输出与宿主回调可能跨过原期限或停止边界，只有最后复验仍成立才交付成功候选。
		if completed && err == nil && budgetReady {
			late := budget.check()
			if late == nil {
				late = original.file.verifyIdentity()
			}
			if late == nil {
				late = budget.check()
			}
			if late != nil {
				if plan.stream != nil {
					// 原生成功后的迟到取消同样不能在拒绝日志阻塞期间保留父事务提交资格。
					plan.stream.refuse()
				}
				if mayWrite || late == ErrFileIdentity {
					original.stop()
				}
				result, err = nil, &ExecutionError{
					reason:         late,
					MayHaveWritten: mayWrite,
				}
				level, source := slog.LevelWarn, 1
				if late == ErrFileIdentity {
					level, source = slog.LevelError, 0
				}
				if decision := faults[source].Failure(); decision.Emit {
					if late == context.Canceled {
						level = slog.LevelDebug
					}
					fileLogger.Log(context.Background(), level, "SQLite completed statement delivery rejected", "operation", lateOperation, "connection_id", connectionID, "statement_id", id, "may_have_written", writeStarted.Load(), "suppressed", decision.Suppressed)
				}
			}
		}
		observed = true
	}()
	if original == nil || ctx == nil || plan == nil {
		completed = true
		return nil, &ExecutionError{reason: ErrStatement}
	}
	if effects == nil {
		// 独立原生入口不能绕开受管SQL域；借用自己的私有执行路径仍保留原唯一执行责任。
		if cause := rejectForeignSQLContext(ctx); cause != nil {
			completed = true
			return nil, &ExecutionError{reason: cause}
		}
		if marked := borrowFromContext(ctx); marked != nil {
			completed = true
			return nil, &ExecutionError{reason: marked.refuse(ErrBorrowScope)}
		}
	}
	started := time.Now()
	deadline := started.Add(plan.options.Timeout)
	if parent, exists := ctx.Deadline(); exists && parent.Before(deadline) {
		deadline = parent
	}
	budget = statementBudget{
		ctx:          ctx,
		done:         ctx.Done(),
		deadline:     deadline,
		connection:   original,
		writeStarted: &writeStarted,
		writeEffects: effects,
		transaction:  transaction,
		evidence:     evidence,
	}
	budgetReady = true
	if err := budget.check(); err != nil {
		completed = true
		return nil, &ExecutionError{reason: err}
	}
	original.mu.Lock()
	if original.stopping || original.closed || original.preparing {
		original.mu.Unlock()
		completed = true
		return nil, &ExecutionError{reason: ErrConnectionClosed}
	}
	if original.active >= MaxActiveOperations {
		original.mu.Unlock()
		completed = true
		return nil, &ExecutionError{reason: ErrStatementCapacity}
	}
	// 等待原生窗口的调用也保留活动责任；关闭不能越过尚未实际退出的等待、context或日志。
	original.active++
	active = true
	original.mu.Unlock()
	id, err = nextStatementID()
	if err != nil {
		completed = true
		return nil, &ExecutionError{reason: err}
	}
	result, mayWrite, err = original.runCandidate(plan, budget)
	if err != nil {
		if mayWrite || err == ErrFileIdentity {
			// 写入失败不证明未提交，身份失效也不能复用原连接；保护先于诊断，结果保留明确的可能写入标志。
			original.stop()
		}
		completed = true
		return nil, &ExecutionError{
			reason:         err,
			MayHaveWritten: mayWrite,
		}
	}
	completed = true
	return result, nil
}

// runCandidate 业务作用：以同一固定预算取得唯一原生窗口，完整执行及同步流消费后复验原取消与停止状态。
// 参数说明：
// - plan：原冻结计划。
// - budget：原执行总预算与通知。
// 返回：完整缓冲或游标成功统计与可能写入事实；等待取消不启动SQL，迟到成功统计不交付，真实执行始终同步收口。
func (s *connectionState) runCandidate(plan *statementState, budget statementBudget) (*SQLResult, bool, error) {
	timer := time.NewTimer(max(0, time.Until(budget.deadline)))
	defer timer.Stop()
	select {
	case s.operation <- struct{}{}:
		defer func() {
			<-s.operation
		}()
	case <-budget.done:
		return nil, false, budget.check()
	case <-s.stopped:
		return nil, false, ErrConnectionClosed
	case <-timer.C:
		return nil, false, context.DeadlineExceeded
	}
	if err := budget.check(); err != nil {
		return nil, false, err
	}
	if err := s.file.verifyIdentity(); err != nil {
		return nil, false, err
	}
	backend, ok := s.backend.(statementBackend)
	if !ok {
		return nil, false, ErrConnectionUnsupported
	}
	// 原生窗口覆盖同步流消费者及其defer，后置context、身份复验和终态日志仍由原活动责任独立覆盖。
	result, mayWrite, err := executeStatementBackend(backend, plan, budget)
	if err != nil {
		return nil, mayWrite, err
	}
	if err := budget.check(); err != nil {
		return nil, mayWrite, err
	}
	if err := s.file.verifyIdentity(); err != nil {
		return nil, mayWrite, err
	}
	return result, mayWrite, nil
}

// check 业务作用：在原生调用之外复验原宿主取消，并与不调用宿主的原生合作式预算保持同一截止点。
// 参数说明: 无。
// 返回：仍可继续时nil；外部错误只收敛为固定取消或期限，不执行Error、Is或Unwrap。
func (b statementBudget) check() error {
	if err := b.ctx.Err(); err != nil {
		if err == context.DeadlineExceeded {
			return context.DeadlineExceeded
		}
		return context.Canceled
	}
	return b.interrupted()
}

// interrupted 业务作用：供原生progress/busy读取纯框架预算，不在引擎回调内执行任意宿主函数或日志。
// 参数说明: 无。
// 返回：固定停止、期限或取消类别；原预算有效时nil，不取得新执行权限。
func (b statementBudget) interrupted() error {
	if !time.Now().Before(b.deadline) {
		return context.DeadlineExceeded
	}
	select {
	case <-b.done:
		return context.Canceled
	default:
	}
	// 回滚清理不恢复业务资格，只在原活动引用内收口原C事务，必须允许其跨过来源停止与业务取消。
	if b.cleanup {
		return nil
	}
	b.connection.mu.Lock()
	stopped := b.connection.stopping
	b.connection.mu.Unlock()
	b.connection.file.mu.Lock()
	fileStopped := b.connection.file.stopping || b.connection.file.fault != nil
	b.connection.file.mu.Unlock()
	if stopped || fileStopped {
		return ErrConnectionClosed
	}
	// 独立备份目标只能延续原来源的资格，目标自己的新连接不能绕过原来源停止。
	if b.authority != nil {
		original := b
		original.connection, original.authority = b.authority, nil
		return original.interrupted()
	}
	return nil
}

// finishOperation 业务作用：在真实原生、宿主回调与终态日志全部退出后归还一次活动责任。
// 参数说明: 无。
// 返回：最后一项活动退出时才启动已停止连接的唯一原生关闭，不持锁做IO。
func (s *connectionState) finishOperation() {
	s.mu.Lock()
	s.active--
	if s.stopping && !s.preparing && s.active == 0 && !s.closing && !s.finished {
		s.closing = true
		go s.close()
	}
	s.mu.Unlock()
}

// nextStatementID 业务作用：为受理SQL责任分配有限单调身份，耗尽后不与历史操作重号。
// 参数说明: 无。
// 返回：唯一正编号，耗尽固定容量拒绝。
func nextStatementID() (uint64, error) {
	for {
		previous := statementSequence.Load()
		if previous == ^uint64(0) {
			return 0, ErrStatementCapacity
		}
		if statementSequence.CompareAndSwap(previous, previous+1) {
			return previous + 1, nil
		}
	}
}

// fixedStatementReason 业务作用：仅拆开本包私有构造的执行错误，诊断分类不遍历任意错误链。
// 参数说明：
// - err：本包固定类别或ExecutionError。
// 返回：固定原始类别；nil原样返回，不调用宿主错误方法。
func fixedStatementReason(err error) error {
	if execution, ok := err.(*ExecutionError); ok {
		return execution.reason
	}
	return err
}
