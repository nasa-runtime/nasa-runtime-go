package namapper_pgsql

import (
	"context"
	"errors"
	"nasa/natx"
)

// readPrepared 业务作用：在原事务连接执行静态prepared读取，结果消费、真实Rows及Stmt关闭完成前保留执行责任。
// 参数说明：
// - ctx：原事务总预算，不刷新期限。
// - conn：已经复验原来源的事务连接。
// - sqlText：本包冻结的静态SQL，不接受请求动态路由。
// - args：已核对数量的稳定参数外层副本，Valuer同步求值。
// - category：保留参数、执行或硬关闭阶段，供原事务锁存失败后观察。
// - consume：同步映射或逐行交付结果，不持有底层关闭权。
// 返回：消费的原值与关闭确认后的失败，宿主异常继续沿原作用域退出。
func readPrepared[T any](ctx context.Context, conn natx.DBTX, sqlText string, args []any, category *int, consume func(queryRows) (T, error)) (value T, err error) {
	*category = 2
	statement, cause := conn.PrepareContext(ctx, sqlText)
	if cause != nil {
		return value, queryFailure{
			stage: "prepare",
			cause: cause,
		}
	}
	defer func() {
		if cause := statement.Close(); cause != nil {
			*category = 5
			err = errors.Join(err, queryFailure{
				stage: "statement_close",
				cause: cause,
			})
		}
	}()
	// 参数回调先于标准库事务借用锁执行，使panic或Goexit仍能完成原事务回滚。
	if cause := resolveArguments(args); cause != nil {
		*category = 1
		return value, queryFailure{
			stage: "argument_value",
			cause: cause,
		}
	}
	rows, cause := statement.QueryContext(ctx, args...)
	if cause != nil {
		return value, queryFailure{
			stage: "query",
			cause: cause,
		}
	}
	defer func() {
		if cause := rows.Close(); cause != nil {
			*category = 5
			err = errors.Join(err, queryFailure{
				stage: "rows_close",
				cause: cause,
			})
		}
	}()
	return consume(rows)
}
