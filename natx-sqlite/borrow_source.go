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
	return s.withConnection(ctx, action, false, TransactionOptional, false)
}

// WithExecution 业务作用：按传播声明在原独立池或同源环境事务内保留SQL、结果映射和同步观察，不隐式创建事务。
// 参数说明：
// - ctx：原取消、期限与SQL身份，必须向Run传播回调context。
// - requirement：Optional可独立或加入，Required仅加入，Forbidden只允许独立无事务；跨后端或普通借用拒绝。
// - action：仅取得本回调有效的Connection.Run/Reject，必须等待已经开始的工作真实退出。
// 返回：回调及最终资格完整成立才nil；失败保留原域，回调Connection封闭后不能影响父事务后续使用者。
func (s *DataSource) WithExecution(ctx context.Context, requirement TransactionRequirement, action func(context.Context, *Connection) error) error {
	return s.withConnection(ctx, action, true, requirement, false)
}

// withConnection 业务作用：统一普通借用与事务适配回调的真实Source责任，环境分支只加入原事务且不封闭整个父域。
// 参数说明：
// - ctx：原请求身份与预算。
// - action：同步SQL、映射及观察回调。
// - allowTransaction：true允许按requirement加入原事务；false保持WithConnection独立借用合同。
// - requirement：环境适配分支的固定传播声明，不授予创建新事务权。
// - exclusive：仅原环境事务独占入口使用，覆盖整个回调及来源终态，不排队或接纳其它连接回调。
// 返回：真实回调、已登记工作及终态日志完成后才归还Source；未知失败不伪造回池或提交。
func (s *DataSource) withConnection(ctx context.Context, action func(context.Context, *Connection) error, allowTransaction bool, requirement TransactionRequirement, exclusive bool) (err error) {
	var original *dataSourceState
	if s != nil {
		original = s.state
	}
	started := time.Now()
	var reference *fileReference
	var child *sourceConnection
	var scope *borrowState
	var nested *transactionState
	var transactionCall *transactionCall
	defer func() {
		if transactionCall != nil {
			nested.finishCall(transactionCall)
		}
	}()
	var budget dataSourceBudget
	active, completed, budgetReady := false, false, false
	var fixed error
	defer func() {
		if active {
			defer original.finishCall(reference)
		}
		observed := false
		defer func() {
			if nested != nil && (!completed || !observed) {
				nested.scope.refuse(ErrBorrowInterrupted)
			}
			if child != nil {
				if !completed || !observed {
					// 回调、context或终态日志异常时先退役本次原连接；借用封闭和真实排干仍由原作用域承担。
					child.owner.StopAdmission()
				}
				original.returnNative(child)
			}
		}()
		if nested != nil && (err != nil || !completed) {
			nested.scope.refuse(ErrTransactionRollbackOnly)
		}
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
			if fixed == nil && nested != nil {
				fixed = nested.scope.checkDelivery(budget)
			}
			err = fixed
		}
		mayWrite := scope != nil && scope.mayWrite.Load()
		if nested != nil {
			mayWrite = nested.scope.mayWrite.Load()
		}
		if err != nil && child != nil {
			child.owner.StopAdmission()
		}
		sourceID := uint64(0)
		if original != nil {
			sourceID = original.identity.OwnerID
		}
		if err != nil || !completed {
			diagnostic := fixed
			if execution, known := err.(*ExecutionError); diagnostic == nil && known && execution != nil {
				// 只为日志识别本包已封闭的SQL原因，不能把正文失败补造成当前借用的取消证据。
				diagnostic = execution.reason
			}
			logBorrowFailure(1, "source_borrow", sourceID, diagnostic, mayWrite)
		} else {
			fileLogger.Info("SQLite connection borrow completed", "operation", "source_borrow_completed", "source_id", sourceID, "may_have_written", mayWrite)
			if decision := borrowFaults[1].Recovery(); decision.Emit {
				fileLogger.Info("SQLite subsequent connection borrow completed", "operation", "source_borrow_recovered", "source_id", sourceID, "suppressed", decision.Suppressed)
			}
		}
		// 终态日志也在原借用内；其后仍须核对原期限和权威，不能把迟到成功交付给业务。
		if completed && err == nil && budgetReady {
			late := sourceBorrowDelivery(original, budget)
			if late == nil && nested != nil {
				late = nested.scope.checkDelivery(budget)
			}
			if late != nil {
				fixed, err = late, late
				if nested != nil {
					nested.scope.refuse(ErrTransactionRollbackOnly)
				}
				if child != nil {
					child.owner.StopAdmission()
				}
				logBorrowFailure(1, "source_borrow_late_rejected", sourceID, late, mayWrite)
			}
		}
		if err != nil {
			// fixed只来自原框架门禁与终态复验；任意正文err单独保留，不为观察展开其方法或原因链。
			var cancellation error
			if fixed == context.Canceled || fixed == context.DeadlineExceeded {
				cancellation = fixed
			}
			err = &BorrowError{
				cause:          err,
				cancellation:   cancellation,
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
		if allowTransaction {
			err = refuseTransactionContext(ctx, err)
		}
		completed = true
		fixed = err
		return err
	}
	active = true
	if allowTransaction {
		if cause := rejectForeignSQLContext(ctx); cause != nil {
			fixed, completed = cause, true
			return cause
		}
		marked := borrowFromContext(ctx)
		if marked != nil {
			nested = marked.transaction
			if nested == nil {
				fixed, completed = marked.refuse(ErrBorrowScope), true
				return fixed
			}
		}
		if requirement > TransactionForbidden || nested != nil && requirement == TransactionForbidden {
			fixed = ErrTransactionRequirement
			if requirement == TransactionForbidden {
				fixed = ErrTransactionForbidden
			}
			if nested != nil {
				fixed = nested.scope.refuse(fixed)
			}
			completed = true
			return fixed
		}
		if nested != nil {
			// 先登记提交等待凭证，再进入任意Deadline/Done/Err；缺失分支绝不调用Transaction创建BEGIN。
			transactionCall, err = nested.beginCall(original, TransactionDefault)
			if err != nil {
				fixed, completed = err, true
				return err
			}
			// 连接回调先取得原范围资格，再进入宿主预算；独占窗口不能与另一个已经接纳的回调重叠。
			if err = nested.beginConnectionCall(transactionCall, exclusive); err != nil {
				fixed, completed = err, true
				return err
			}
		} else if requirement == TransactionRequired {
			fixed, completed = ErrTransactionRequired, true
			return fixed
		}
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
	budgetReady = true
	// 不同后端的原SQL域必须保留失败，不能隐式再借出一个与原提交边界无关的连接。
	if nested == nil {
		// 独立分支在宿主预算回调后再核对SQL身份；后来出现的事务不能被新借用标记覆盖成自动提交。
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
	}
	if nested != nil {
		bound, finish := nested.bindJoinedContext(budget)
		defer finish()
		joinedBudget := budget
		joinedBudget.ctx, joinedBudget.done = bound, bound.Done()
		entered := false
		err = nested.runNested(joinedBudget, func(joined context.Context) (cause error) {
			entered = true
			permission := &connectionPermission{}
			if exclusive {
				permission.slot = transactionCall
				joined = bindConnectionPermission(joined, permission, nested.scope)
			}
			returned := false
			defer func() {
				if refusal := permission.seal(nested.scope, !returned); refusal != nil {
					cause = errors.Join(cause, refusal)
				}
			}()
			cause = action(joined, &Connection{
				state:      nested.scope,
				permission: permission,
			})
			returned = true
			return cause
		})
		// 只有原嵌套门禁尚未进入正文时，直接标准取消才是框架证据；正文原因不据此补推。
		if !entered && (err == context.Canceled || err == context.DeadlineExceeded) {
			fixed = err
		}
		completed = true
		return err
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
