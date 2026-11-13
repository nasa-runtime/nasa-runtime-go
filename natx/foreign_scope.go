package natx

import (
	"context"

	"nasa/internal/nasqlscope"
	"nasa/nalog"
)

var foreignScopeFault nalog.EventGate

// bindSQLScope 业务作用：使实际事务、会话或普通连接域可被其它后端识别，并只授权原域的短内存保护。
// 参数说明：
// - ctx：已绑定本包私有状态的context。
// - refuse：原域失败保留函数，不能取池、记录日志或执行宿主错误方法。
// 返回：带有共同后端标记的原context；其它后端仍必须按自己的入口规则拒绝。
func bindSQLScope(ctx context.Context, refuse func(error) error) context.Context {
	return nasqlscope.Mark(ctx, nasqlscope.Natx, func(reason error) error {
		refuse(ErrActiveSQLScope)
		return reason
	})
}

// rejectForeignSQLContext 业务作用：在本包独立取池、DAO或控制入口之前拒绝其它后端SQL域，先撤权后有限记录。
// 参数说明：
// - ctx：入口捕获的原context，不替换成背景context裁决。
// 返回：跨后端固定ErrActiveSQLScope；本后端或无标记返回nil，不代表其它本包门禁已通过。
func rejectForeignSQLContext(ctx context.Context) error {
	if err := nasqlscope.RejectForeign(ctx, nasqlscope.Natx, ErrActiveSQLScope); err != nil {
		if decision := foreignScopeFault.Failure(); decision.Emit {
			transactionLogger.Warn("SQL foreign context rejected", "operation", "foreign_scope_rejected", "suppressed", decision.Suppressed)
		}
		return err
	}
	if decision := foreignScopeFault.Recovery(); decision.Emit {
		transactionLogger.Info("SQL independent context recovered", "operation", "foreign_scope_recovered", "suppressed", decision.Suppressed)
	}
	return nil
}

// refuseForeignScope 业务作用：在共同后端门禁拒绝时保留原事务回滚资格，旧事务不得修改已封闭事实。
// 参数说明：
// - cause：本包固定作用域拒绝类别。
// 返回：活跃事务保留首次原因并返回原类别；已经封闭固定Closed，不查询宿主context或执行IO。
func (s *txState) refuseForeignScope(cause error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrTxClosed
	}
	if s.cause == nil {
		s.cause = cause
	}
	return cause
}
