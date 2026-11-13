package natx

import (
	"context"
	"errors"
)

var ErrActiveSQLScope = errors.New("natx: independent context required outside SQL scopes")

// RequireIndependentContext 业务作用：阻止不能随SQL回滚的控制动作在受管事务、会话或连接借用context内生效。
// 参数说明：
// - ctx：控制动作的原context，必须不携带本包或natx-sqlite既有SQL作用域。
// 返回：独立且未取消时nil；作用域内拒绝并保留失败，使忽略错误也不能继续提交原事务或使用原会话。
func RequireIndependentContext(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalidCall
	}
	// 不同后端的原域必须先受保护，不能静默退回独立池或事务。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		return cause
	}
	if connection := fromConnection(ctx); connection != nil {
		// 普通借用内的控制动作同样不能获得独立资格，先停止该作用域后续SQL再拒绝。
		return connection.refuse(ErrActiveSQLScope)
	}
	if session := fromSession(ctx); session != nil {
		// 控制配置不能依赖一个已借出或已经退役的SQL会话context恢复独立资格。
		return session.refuse(ErrActiveSQLScope)
	}
	if transaction := fromCtx(ctx); transaction != nil {
		// 配置不会随事务回滚，先撤销原提交资格，且不得取池或执行任何控制动作正文。
		return transaction.runNested(ctx, func(context.Context) error {
			return ErrActiveSQLScope
		})
	}
	return ctx.Err()
}
