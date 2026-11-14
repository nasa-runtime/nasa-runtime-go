package natxsqlite

import (
	"context"
	"errors"
	"time"
)

// WithConnection 业务作用：在有限池中借用同一物理连接执行同步业务回调，回调退出先封闭资格，再等全部已受理工作真实排干。
// 参数说明：
// - ctx：原请求取消和期限，与来源OperationTimeout取早；回调须传播收到的受管context。
// - action：取得Connection.Run及只撤权Reject的业务回调，不能关闭、替换原生连接或隐式开启事务。
// 返回：回调、全部SQL、最终身份及原预算均成立才nil；BorrowError保留原回调原因和实际可能写入事实，不自动重试或回滚。
func (s *DataSource) WithConnection(ctx context.Context, action func(context.Context, *Connection) error) (err error) {
	var original *dataSourceState
	if s != nil {
		original = s.state
	}
	started := time.Now()
	var reference *fileReference
	var child *sourceConnection
	var scope *borrowState
	var budget dataSourceBudget
	active, completed, budgetReady := false, false, false
	var fixed error
	defer func() {
		if active {
			defer original.finishCall(reference)
		}
		observed := false
		defer func() {
			if child != nil {
				if !completed || !observed {
					// 回调、context或终态日志异常时先退役本次原连接；借用封闭和真实排干仍由原作用域承担。
					child.owner.StopAdmission()
				}
				original.returnNative(child)
			}
		}()
		if scope != nil {
			if err != nil || !completed {
				child.owner.StopAdmission()
			}
			// 先永久封闭旧句柄，再等待已接受的SQL/context/日志；回调返回不等于逃逸操作已经退出。
			if failure := scope.seal(!completed); failure != nil {
				fixed = failure
				err = errors.Join(err, failure)
			}
		}
		if completed && err == nil && budgetReady {
			fixed = sourceBorrowDelivery(original, budget)
			err = fixed
		}
		mayWrite := scope != nil && scope.mayWrite.Load()
		if err != nil && child != nil {
			child.owner.StopAdmission()
		}
		sourceID := uint64(0)
		if original != nil {
			sourceID = original.identity.OwnerID
		}
		if err != nil || !completed {
			logBorrowFailure(1, "source_borrow", sourceID, fixed, mayWrite)
		} else {
			fileLogger.Info("SQLite connection borrow completed", "operation", "source_borrow_completed", "source_id", sourceID, "may_have_written", mayWrite)
			if decision := borrowFaults[1].Recovery(); decision.Emit {
				fileLogger.Info("SQLite subsequent connection borrow completed", "operation", "source_borrow_recovered", "source_id", sourceID, "suppressed", decision.Suppressed)
			}
		}
		// 终态日志也在原借用内；其后仍须核对原期限和权威，不能把迟到成功交付给业务。
		if completed && err == nil && budgetReady {
			if late := sourceBorrowDelivery(original, budget); late != nil {
				fixed, err = late, late
				if child != nil {
					child.owner.StopAdmission()
				}
				logBorrowFailure(1, "source_borrow_late_rejected", sourceID, late, mayWrite)
			}
		}
		if err != nil {
			err = &BorrowError{
				cause:          err,
				MayHaveWritten: mayWrite,
			}
		}
		observed = true
	}()
	if original == nil || ctx == nil || action == nil {
		completed = true
		fixed = ErrDataSourceOptions
		return fixed
	}
	reference, err = original.beginCall()
	if err != nil {
		completed = true
		fixed = err
		return err
	}
	active = true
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
	budgetReady = true
	// 不同后端的原SQL域必须保留失败，不能隐式再借出一个与原提交边界无关的连接。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		fixed, completed = cause, true
		return cause
	}
	// 活跃或旧借用标记都不能退回独立取池路径，避免嵌套死等及失败域借新连接继续业务。
	if marked := borrowFromContext(ctx); marked != nil {
		fixed = marked.refuse(ErrBorrowScope)
		completed = true
		return fixed
	}
	if cause := budget.check(); cause != nil {
		fixed, completed = cause, true
		return cause
	}
	child, err = original.acquireNative(budget, minTime(deadline, started.Add(original.options.AcquireTimeout)))
	if err != nil {
		fixed, completed = err, true
		return err
	}
	scope = &borrowState{
		source:   original,
		child:    child,
		deadline: deadline,
		stopped:  make(chan struct{}),
		revoked:  make(chan struct{}),
	}
	bound := scope.bindContext(ctx, budget.done)
	if cause := sourceBorrowDelivery(original, budget); cause != nil {
		fixed, completed = cause, true
		return cause
	}
	err = action(bound, &Connection{state: scope})
	completed = true
	return err
}

// sourceBorrowDelivery 业务作用：借用封闭后仅按来源原预算和文件证据裁决交付，不复活已经失效的业务句柄。
// 参数说明：
// - source：本次原来源，不读取可重赋公开句柄。
// - budget：借用开始时固定的宿主、取消及期限。
// 返回：全部事实成立才nil；文件失权先停止整个来源，后续恢复同名文件不恢复资格。
func sourceBorrowDelivery(source *dataSourceState, budget dataSourceBudget) error {
	if err := budget.check(); err != nil {
		return err
	}
	if err := source.file.Check(); err != nil {
		source.stop()
		return err
	}
	return budget.check()
}
