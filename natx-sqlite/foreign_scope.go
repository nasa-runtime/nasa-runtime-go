package natxsqlite

import (
	"context"

	"nasa/internal/nasqlscope"
)

// rejectForeignSQLContext 业务作用：独立SQLite入口在取池或原生打开之前拒绝其它后端SQL域，防止跨库隐式自动提交。
// 参数说明：
// - ctx：进入原入口时捕获的context。
// 返回：跨后端先保留原域失败再固定拒绝；无外部标记时nil，不表示SQLite本域资格已通过。
func rejectForeignSQLContext(ctx context.Context) error {
	return nasqlscope.RejectForeign(ctx, nasqlscope.SQLite, ErrBorrowScope)
}

// refuseForeignScope 业务作用：把其它组件的控制冲突收敛成本域固定失败，并保留对方入口的固定拒绝类别。
// 参数说明：
// - reason：对方组件的固定作用域拒绝，不包含宿主材料。
// 返回：原入口类别；封闭后的旧域不接触原生或后续使用者，仍拒绝独立入口。
func (s *borrowState) refuseForeignScope(reason error) error {
	s.refuse(ErrBorrowScope)
	return reason
}
