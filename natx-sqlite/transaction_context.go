package natxsqlite

import (
	"context"

	"nasa/internal/nasqlscope"
)

// bindJoinedContext 业务作用：固定已加入事务的私有身份与标准取消树，不把后续宿主Value变化当成切换事务或独立SQL的权限。
// 参数说明：
// - budget：已登记真实嵌套凭证后的原调用预算，包含一次捕获的宿主Done。
// 返回：传播业务值但优先保留原SQL标记和内部cancelCtx的context；收尾函数须在真实正文及观察后取消并等待唯一监督退出。
func (t *transactionState) bindJoinedContext(budget dataSourceBudget) (context.Context, func()) {
	deadline := minTime(budget.deadline, t.scope.deadline)
	inner, cancel := context.WithDeadline(context.Background(), deadline)
	bound := context.WithValue(borrowContext{
		Context:  inner,
		parent:   budget.ctx,
		deadline: deadline,
	}, borrowKey{}, t.scope)
	bound = nasqlscope.Mark(bound, nasqlscope.SQLite, t.scope.refuseForeignScope)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer forwardBudgetStop(deadline, cancel)
		select {
		case <-inner.Done():
		case <-budget.done:
		case <-t.scope.ctx.Done():
		}
	}()
	return bound, func() {
		cancel()
		<-done
	}
}
