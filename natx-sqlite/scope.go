package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"nasa/nalog"
)

type TransactionRequirement uint8

const (
	TransactionOptional TransactionRequirement = iota
	TransactionRequired
	TransactionForbidden
)

var ErrTransactionRequired = errors.New("natx-sqlite: ambient transaction required")
var ErrTransactionForbidden = errors.New("natx-sqlite: ambient transaction forbidden")
var ErrTransactionRequirement = errors.New("natx-sqlite: transaction requirement rejected")
var scopeFault nalog.EventGate

// CheckTransactionScope 业务作用：在Mapper等独立控制入口核对原来源与环境事务传播资格，拒绝先保留原域失败而不取池或创建事务。
// 参数说明：
// - ctx：原SQL context、取消与期限；普通借用、其它来源或后端不能冒充可加入的同源事务。
// - requirement：Optional允许无事务，Required要求原同源环境事务，Forbidden拒绝环境事务且先于取消裁决。
// 返回：资格与最终原预算成立时返回当前是否处于同源事务；仅为本次观察，不授予后续执行权，实际SQL仍须复验原域。
func (s *DataSource) CheckTransactionScope(ctx context.Context, requirement TransactionRequirement) (inTransaction bool, err error) {
	var original *dataSourceState
	if s != nil {
		original = s.state
	}
	started := time.Now()
	var reference *fileReference
	var transaction *transactionState
	var call *transactionCall
	var budget dataSourceBudget
	returned, ready := false, false
	defer func() {
		if call != nil {
			transaction.finishCall(call)
		}
	}()
	defer func() {
		if reference != nil {
			original.finishCall(reference)
		}
	}()
	defer func() {
		observed := false
		defer func() {
			if transaction != nil && (!returned || !observed) {
				// 已登记的context或日志异常先撤销原事务，提交仍须等待本次真实凭证退出。
				transaction.scope.refuse(ErrBorrowInterrupted)
			}
		}()
		check := func() error {
			if transaction != nil {
				return transaction.scope.checkDelivery(budget)
			}
			return sourceBorrowDelivery(original, budget)
		}
		if returned && err == nil && ready {
			err = check()
		}
		if err != nil {
			inTransaction = false
			if transaction != nil {
				transaction.scope.refuse(err)
			}
		}
		sourceID := uint64(0)
		if original != nil {
			sourceID = original.identity.OwnerID
		}
		if err != nil || !returned {
			observeScope(sourceID, requirement, err, false)
		} else {
			fileLogger.Debug("SQLite transaction scope checked", "operation", "scope_checked", "source_id", sourceID, "requirement", requirement, "in_transaction", inTransaction)
			observeScope(sourceID, requirement, nil, true)
		}
		if returned && err == nil && ready {
			if cause := check(); cause != nil {
				inTransaction, err = false, cause
				if transaction != nil {
					transaction.scope.refuse(cause)
				}
				observeScope(sourceID, requirement, cause, false)
			}
		}
		observed = true
	}()
	if original == nil || ctx == nil {
		returned = true
		return false, ErrDataSourceOptions
	}
	reference, err = original.beginCall()
	if err != nil {
		returned = true
		return false, refuseTransactionContext(ctx, err)
	}
	// 跨后端或非法声明也不能绕过原SQL域失败，控制拒绝不产生任何独立物理副作用。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		returned = true
		return false, cause
	}
	marked := borrowFromContext(ctx)
	if marked != nil {
		transaction = marked.transaction
		if transaction == nil {
			returned = true
			return false, marked.refuse(ErrBorrowScope)
		}
	}
	if requirement > TransactionForbidden {
		returned = true
		if marked != nil {
			marked.refuse(ErrTransactionRequirement)
		}
		return false, ErrTransactionRequirement
	}
	if transaction != nil {
		if requirement == TransactionForbidden {
			// never不因取消而降级为可继续提交的普通控制失败，必须立即保留原事务rollback-only。
			returned = true
			return false, marked.refuse(ErrTransactionForbidden)
		}
		// 在Deadline/Done/Err等宿主方法前登记，根封闭不能越过尚未退出的资格检查。
		call, err = transaction.beginCall(original, TransactionDefault)
		if err != nil {
			returned = true
			return false, err
		}
	} else if requirement == TransactionRequired {
		returned = true
		return false, ErrTransactionRequired
	}
	deadline := started.Add(original.options.OperationTimeout)
	if parent, exists := ctx.Deadline(); exists && parent.Before(deadline) {
		deadline = parent
	}
	budget = dataSourceBudget{
		ctx:      ctx,
		done:     ctx.Done(),
		deadline: deadline,
		source:   original,
	}
	ready, returned = true, true
	return transaction != nil, nil
}

// observeScope 业务作用：用固定门禁保留事务资格拒绝与后续恢复，不读取宿主错误方法或任意输入材料。
// 参数说明：
// - sourceID：原来源的进程身份。
// - requirement：本次固定传播声明。
// - cause：本包固定失败或取消，异常退出可为nil。
// - recovered：本次资格真实成立，允许解除先前固定拒绝窗口。
// 返回：取消DEBUG、资格或期限WARN、其它失证ERROR，后续恢复INFO；无控制锁IO。
func observeScope(sourceID uint64, requirement TransactionRequirement, cause error, recovered bool) {
	if recovered {
		if decision := scopeFault.Recovery(); decision.Emit {
			fileLogger.Info("SQLite subsequent transaction scope accepted", "operation", "scope_recovered", "source_id", sourceID, "requirement", requirement, "suppressed", decision.Suppressed)
		}
		return
	}
	level := slog.LevelError
	if cause == context.Canceled {
		level = slog.LevelDebug
	} else if cause == context.DeadlineExceeded || cause == ErrTransactionRequired || cause == ErrTransactionForbidden || cause == ErrTransactionRequirement || cause == ErrTransactionSource || cause == ErrBorrowScope || cause == ErrBorrowClosed || cause == ErrDataSourceClosed || cause == ErrDataSourceCapacity {
		level = slog.LevelWarn
	}
	if decision := scopeFault.Failure(); decision.Emit {
		fileLogger.Log(context.Background(), level, "SQLite transaction scope rejected", "operation", "scope_rejected", "source_id", sourceID, "requirement", requirement, "suppressed", decision.Suppressed)
	}
}
