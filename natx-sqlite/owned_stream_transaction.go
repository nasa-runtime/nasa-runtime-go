package natxsqlite

import (
	"context"
	"errors"
)

type ownedStreamTransaction struct {
	transaction *transactionState
	call        *transactionCall
	permission  *connectionPermission
}

// NewJoinedOwnedStream 业务作用：预先声明只加入原同源环境事务的单次只读流，消费与收尾均属于原提交边界。
// 参数说明：
// - source：原已准备来源，不能按同名实例替换或转移owner。
// - statement：原完整只读计划，不接纳写、只读检查或已有流计划。
// 返回：未开始控制端；Start缺少事务时拒绝，不创建BEGIN或独立取池；须在父事务正文内消费至EOF并等待真实完成。
func NewJoinedOwnedStream(source *DataSource, statement *Statement) (*OwnedStream, error) {
	return NewJoinedOwnedStreamWithConfig(source, statement, OwnedStreamConfig{})
}

// NewJoinedOwnedStreamWithConfig 业务作用：冻结加入原环境事务的只读流与同步观察，回调不能从活跃父事务取得额外SQL权限。
// 参数说明：
// - source：固定原来源，不接管owner。
// - statement：原完整只读业务计划。
// - config：原观察器和生命周期回调，完成观察收到已封闭的本流SQL许可。
// 返回：未开始控制端，不执行宿主、SQL或IO；Start将先登记原事务提交等待并独占整段连接，争用立即拒绝且保留原事务失败。
func NewJoinedOwnedStreamWithConfig(source *DataSource, statement *Statement, config OwnedStreamConfig) (*OwnedStream, error) {
	return newOwnedStream(source, statement, config, true)
}

// StartWithTransactionWork 业务作用：从已同步保留的原事务责任启动加入型只读流，避免再次查询可变调用方SQL身份。
// 参数说明：
// - work：原同源且尚未开始Finish的派生责任，私有预算与事务身份均已固定。
// 返回：只为加入型声明登记本流原事务凭证和整段连接独占；不转移work，调用方仍须在流及后续处理全部退出后Finish。旧责任拒绝且不影响活跃父事务。
func (s *OwnedStream) StartWithTransactionWork(work *TransactionWork) error {
	if work == nil || work.state == nil {
		return ErrTransactionWork
	}
	return s.start(nil, work.state)
}

// admitWork 业务作用：在同一短门禁内复验派生责任并登记本流原凭证，Finish不能越过尚未固定归属的流。
// 参数说明：
// - work：入口已冻结的原责任，只查询内部状态和标准context。
// 返回：原责任活跃且加入声明成立才尝试独占；门禁内不调用宿主或日志，封闭责任不触碰父事务。
func (s *ownedStreamState) admitWork(work *transactionWorkState) error {
	work.mu.Lock()
	defer work.mu.Unlock()
	if work.finishing || work.finished {
		return ErrBorrowClosed
	}
	if !s.joinOnly {
		// 独立声明不能借已保留责任逃逸为另一笔自动提交，也不能吞掉传播冲突后继续提交原事务。
		return work.transaction.scope.refuse(ErrTransactionRequirement)
	}
	return s.admitTransaction(work.budget.ctx)
}

// refuseStreamStart 业务作用：来源预检失败也按原责任封闭状态裁决撤权，旧work不能借失败路径影响活跃父事务。
// 参数说明：
// - cause：当前来源固定准入失败，不包含任意宿主材料。
// 返回：活跃责任先保留原事务失败，封闭责任只返回Closed，不重新取得SQL或提交权。
func (w *transactionWorkState) refuseStreamStart(cause error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.finishing || w.finished {
		return ErrBorrowClosed
	}
	return w.transaction.scope.refuse(cause)
}

// admitTransaction 业务作用：在读取宿主预算前保留原事务及其整段连接独占，使父正文提前退出也必须等待本流。
// 参数说明：
// - ctx：Start调用方的原SQL身份，只在当前同步栈查询。
// 返回：同源活跃且取得独占才nil；缺失不取池，普通、错源、争用或旧域不能退回独立执行。
func (s *ownedStreamState) admitTransaction(ctx context.Context) error {
	if err := rejectForeignSQLContext(ctx); err != nil {
		return err
	}
	scope := borrowFromContext(ctx)
	if scope == nil {
		return ErrTransactionRequired
	}
	if scope.transaction == nil {
		// 普通借用没有提交等待权威，不能由后台另开连接完成部分业务。
		return scope.refuse(ErrBorrowScope)
	}
	transaction := scope.transaction
	call, err := transaction.beginCall(s.source, TransactionDefault)
	if err != nil {
		return err
	}
	s.joined = &ownedStreamTransaction{
		transaction: transaction,
		call:        call,
		permission:  &connectionPermission{slot: call},
	}
	// 原凭证已登记，后续任意拒绝与异常都由finish实际归还；独占不等待本事务自己释放连接。
	return transaction.beginConnectionCall(call, true)
}

// runJoined 业务作用：只凭Start已取得的原事务和连接许可运行只读游标，后台不重新查询任意调用方context。
// 参数说明：
// - ctx：本流固定标准预算，原事务停止由唯一转发器传播。
// - report：本次worker私有原生报告，实际收尾后才发布。
// 返回：原嵌套正文及终态的完整结果；原生退出先封闭本流许可，提交等待凭证继续覆盖完成观察及来源收尾。
func (s *ownedStreamState) runJoined(ctx context.Context, report *StatementReport) error {
	joined := s.joined
	scope := joined.transaction.scope
	bound := bindConnectionPermission(context.WithValue(ctx, borrowKey{}, scope), joined.permission, scope)
	deadline, _ := ctx.Deadline()
	err := joined.transaction.runNested(dataSourceBudget{
		ctx:      bound,
		done:     ctx.Done(),
		deadline: deadline,
		source:   s.source,
	}, func(current context.Context) (cause error) {
		returned := false
		defer func() {
			// 完成观察和逃逸旧context只能看到本流已撤权的域，不能因父事务还活跃而继续SQL。
			if refusal := joined.permission.seal(scope, !returned); refusal != nil {
				cause = errors.Join(cause, refusal)
			}
		}()
		cause = s.execute(current, &Connection{
			state:      scope,
			permission: joined.permission,
		}, report)
		returned = true
		return cause
	})
	if err == nil {
		return nil
	}
	var cancellation error
	if err == context.Canceled || err == context.DeadlineExceeded {
		cancellation = err
	}
	return &BorrowError{
		cause:          err,
		cancellation:   cancellation,
		MayHaveWritten: scope.mayWrite.Load(),
	}
}

// checkBudget 业务作用：按本流首次预算复验原来源及已固定事务，EOF不能越过父域封闭或首次失败。
// 参数说明：
// - budget：只包含标准context和初次绝对期限的原预算。
// 返回：全部权威仍成立才nil；不取得新连接或改变本流传播方式。
func (s *ownedStreamState) checkBudget(budget dataSourceBudget) error {
	if s.joined != nil {
		return s.joined.transaction.scope.checkDelivery(budget)
	}
	return sourceBorrowDelivery(s.source, budget)
}

// releaseTransaction 业务作用：在本流全部回调、诊断、监督及来源引用真实收尾后解除原提交等待，失败先保留rollback-only。
// 参数说明：
// - cause：本流保留的首错，不查询其方法。
// - interrupted：开始或收尾没有正常返回，不能把异常当作完整EOF。
// 返回：不执行提交或回滚；仅归还本次原凭证，父事务负责最终物理裁决。
func (s *ownedStreamState) releaseTransaction(cause error, interrupted bool) {
	if s.joined == nil {
		return
	}
	transaction := s.joined.transaction
	// 保护先于释放等待责任，父事务不能在失败尚未发布时进入COMMIT。
	if interrupted {
		transaction.scope.refuse(ErrBorrowInterrupted)
	} else if cause != nil {
		transaction.scope.refuse(ErrTransactionRollbackOnly)
	}
	transaction.finishCall(s.joined.call)
}
