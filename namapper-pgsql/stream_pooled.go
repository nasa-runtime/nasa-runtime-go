package namapper_pgsql

import (
	"context"
	"errors"

	"nasa/natx"
)

// streamPooled 业务作用：在原受管普通连接上逐行消费，实际Rows及Stmt关闭确认后才交付本条执行终态。
// 参数说明：
// - ctx：原普通借用预算，不创建事务。
// - conn：固定来源交付的受控连接，不泄漏原池。
// - args：已核对并复制外层的prepared参数，Valuer由连接同步求值。
// - category：真实参数、读取、消费或硬关闭失败阶段。
// - consume：同步逐行消费当前受控结果，必须等待全部派生工作。
// 返回：消费事实与真实关闭后的原因，失败不能撤销已经自动提交或消费者产生的效果。
func (s *queryState[T]) streamPooled(ctx context.Context, conn *natx.Connection, args []any, category *int, consume func(queryRows, *int) (StreamResult, error)) (result StreamResult, err error) {
	*category = 2
	err = conn.Query(ctx, s.sql, args, func(rows *natx.Rows) error {
		var cause error
		result, cause = consume(rows, category)
		return cause
	})
	if err != nil {
		if errors.Is(err, natx.ErrConnectionQueryClose) {
			*category = 5
		} else if errors.Is(err, natx.ErrConnectionArguments) {
			*category = 1
			err = errors.Join(ErrArgumentValue, err)
		} else if errors.Is(err, natx.ErrConnectionColumns) {
			*category = 3
			err = errors.Join(ErrColumnCapacity, err)
		}
	}
	return result, err
}
