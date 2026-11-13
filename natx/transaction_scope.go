package natx

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

// TransactionRequirement 固定一次连接选择的事务要求，不允许从请求或错误正文选择其它来源。
type TransactionRequirement uint8

const (
	TransactionOptional TransactionRequirement = iota + 1
	TransactionRequired
	TransactionForbidden
)

var transactionQualificationFaults [5]nalog.EventGate

// CheckTransactionScope 业务作用：在原来源内裁决可选、必需或禁止事务的连接资格，并记录实际发生的固定拒绝。
// 参数说明：
// - ctx：本次原预算与SQL作用域，已取消的禁止事务操作仍先保留原保护。
// - requirement：启动期冻结的事务要求，未知值不接触SQL作用域。
// 返回：当前可用原事务为true；可选或禁止事务且无SQL作用域为false和nil；拒绝不取池或锁槽，不授予稍后使用的永久权限，错误保持原分类。
func (m *ConnectionWaitMonitor) CheckTransactionScope(ctx context.Context, requirement TransactionRequirement) (available bool, err error) {
	entered := false
	independentCompleted := false
	defer func() {
		if !entered {
			observeTransactionQualification(ctx, independentCompleted && err == nil, err)
		}
	}()
	if m == nil || m.state == nil {
		return false, ErrConnectionWaitObservationInvalid
	}
	if ctx == nil || requirement < TransactionOptional || requirement > TransactionForbidden {
		return false, ErrInvalidCall
	}
	state := m.state
	// 不同后端的原域必须先受保护，不能静默退回独立池或事务。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		return false, cause
	}
	if connection := fromConnection(ctx); connection != nil {
		cause := ErrConnectionInScope
		if requirement == TransactionForbidden {
			cause = ErrActiveSQLScope
		}
		return false, connection.refuse(cause)
	}
	if session := fromSession(ctx); session != nil {
		cause := ErrSessionInScope
		if requirement == TransactionForbidden {
			cause = ErrActiveSQLScope
		}
		return false, session.refuse(cause)
	}
	transaction := fromCtx(ctx)
	if transaction == nil {
		if requirement == TransactionRequired {
			_ = state.observer.Reject(&state.source, ConnectionRejectionTxRequired)
			return false, ErrNoTx
		}
		if requirement == TransactionOptional {
			// 可选模式缺少事务只决定后续原池路径；取消仍由实际调用入口裁决，保留执行前错误归属。
			independentCompleted = true
			return false, nil
		}
		cause := ctx.Err()
		independentCompleted = true
		return false, cause
	}
	err = transaction.runNested(ctx, func(ctx context.Context) (cause error) {
		entered = true
		completed := false
		var reason ConnectionRejection
		defer func() {
			if !completed {
				transaction.refuseConnectionOperation(nil)
			} else if cause != nil {
				transaction.refuseConnectionOperation(cause)
			}
			// 原事务先受保护，再发布拒绝与诊断；该嵌套责任覆盖宿主context及真实日志退出。
			if reason != 0 {
				_ = state.observer.Reject(&state.source, reason)
			}
			observeTransactionQualification(ctx, completed && cause == nil, cause)
		}()
		available, reason, cause = checkTransactionQualification(ctx, transaction, state.source.state, requirement)
		completed = true
		return cause
	})
	if err != nil {
		return false, err
	}
	return available, nil
}

// checkTransactionQualification 业务作用：保留禁止事务先于取消的原门禁顺序，并以实际原来源裁决同源复用资格。
// 参数说明：
// - ctx：原预算，取消不作为拒绝原因标签。
// - transaction：已经计入真实嵌套责任的原事务。
// - source：入口固定的目标Source私有状态。
// - requirement：已验证的固定事务要求。
// 返回：同源活跃事务资格、实际固定拒绝或原错误；不会获取连接槽、读取其它池或推断注册表状态。
func checkTransactionQualification(ctx context.Context, transaction *txState, source *sourceState, requirement TransactionRequirement) (bool, ConnectionRejection, error) {
	if requirement == TransactionForbidden {
		return false, ConnectionRejectionTxForbidden, ErrActiveSQLScope
	}
	if err := transaction.checkSource(source); err != nil {
		if err == ErrSourceMismatch {
			return false, connectionSourceRejection(transaction.source, source), err
		}
		return false, 0, err
	}
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	return true, 0, nil
}

// observeTransactionQualification 业务作用：记录原事务资格拒绝和恢复，不将预检成功解释为已经取得连接或提交许可。
// 参数说明：
// - ctx：原任务元数据，nil仅用于输入拒绝。
// - completed：本次资格裁决是否成功，不清除既有rollback-only。
// - err：固定错误或原context原因，不执行Error、Is或Unwrap。
// 返回：拒绝及期限WARN、取消INFO、未知或异常ERROR；正常成功只在故障后记录恢复INFO，五个固定门禁限频。
func observeTransactionQualification(ctx context.Context, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range transactionQualificationFaults {
			if event := transactionQualificationFaults[category].Recovery(); event.Emit {
				transactionLogger.InfoContext(ctx, "SQL transaction qualification recovered", "operation", "transaction_scope_recovered", "category", category, "suppressed", event.Suppressed)
			}
		}
		return
	}
	category, level, reason := 2, slog.LevelError, "context"
	switch err {
	case ErrConnectionWaitObservationInvalid, ErrInvalidCall, ErrNoTx, ErrTxClosed, ErrActiveSQLScope, ErrConnectionInScope, ErrSessionInScope, ErrSourceMismatch:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case context.Canceled:
		category, level, reason = 1, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 4, "abnormal_exit"
	}
	if event := transactionQualificationFaults[category].Failure(); event.Emit {
		transactionLogger.Log(ctx, level, "SQL transaction qualification declined", "operation", "transaction_scope_rejected", "reason", reason, "suppressed", event.Suppressed)
	}
}
