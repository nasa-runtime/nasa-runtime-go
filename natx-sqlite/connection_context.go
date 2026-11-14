package natxsqlite

import (
	"context"

	"nasa/internal/nasqlscope"
)

var closedConnectionScope = &borrowState{sealed: true}

type connectionPermissionKey struct{}

type connectionPermissionContext struct {
	context.Context
	permission *connectionPermission
	scope      *borrowState
}

// bindConnectionPermission 业务作用：把独占回调context绑定到同一可封闭许可，避免旧context绕过旧Connection重新加入活跃父事务。
// 参数说明：
// - ctx：原标准取消树及事务身份。
// - permission：本回调固定许可，封闭先于真实等待。
// - scope：唯一原事务域，不能按来源名称重新选择。
// 返回：活跃时保持原SQL标记，封闭后只呈现无执行权的旧域；跨后端撤权同样受该许可限制，不触碰后来使用者。
func bindConnectionPermission(ctx context.Context, permission *connectionPermission, scope *borrowState) context.Context {
	// 已固定的Joined预算先于业务回调发布，删除调用方期限或取消通知不能延长原独占期限。
	permission.deadline, _ = ctx.Deadline()
	permission.done = ctx.Done()
	bound := connectionPermissionContext{
		Context:    ctx,
		permission: permission,
		scope:      scope,
	}
	return nasqlscope.Mark(bound, nasqlscope.SQLite, func(reason error) error {
		permission.mu.Lock()
		defer permission.mu.Unlock()
		if !permission.sealed {
			scope.refuse(ErrBorrowScope)
		}
		return reason
	})
}

// Value 业务作用：在原事务仍活跃时也隔离已封闭回调的context，防止历史凭证撤销新的连接独占。
// 参数说明：
// - key：context查询键，原私有借用键只由固定许可裁决。
// 返回：活跃原域、封闭无权旧域或父级业务值，不在许可锁内调用宿主。
func (c connectionPermissionContext) Value(key any) any {
	if _, matches := key.(connectionPermissionKey); matches {
		return c.permission
	}
	if _, matches := key.(borrowKey); matches {
		c.permission.mu.Lock()
		sealed := c.permission.sealed
		c.permission.mu.Unlock()
		if sealed {
			return closedConnectionScope
		}
		return c.scope
	}
	return c.Context.Value(key)
}
