package natx

import (
	"errors"
	"reflect"
)

type postgresSQLState interface {
	// SQLState 业务作用：交付驱动从PostgreSQL错误响应读取的结构化分类，不解析本地化错误正文。
	// 参数说明: 无。
	// 返回：服务端五字符SQLSTATE，不能自行推导为业务已回滚。
	SQLState() string
}

// classifyCommitFailure 业务作用：只在已知驱动与明确COMMIT拒绝证据共同成立时缩小提交不确定性。
// 参数说明：
// - driver：从实际池驱动冻结的类型描述，不使用连接串或来源名称猜测后端。
// - cause：仅来自实际tx.Commit的非nil错误，保持原错误链，不格式化其正文。
// 返回：驱动及其具体服务端错误类型匹配且为指定SQLSTATE时Rejected；其它代码、传输错误、空证据及未知类型一律Unknown。
func classifyCommitFailure(driver string, cause error) CommitOutcome {
	if driver != "github.com/lib/pq.Driver" && driver != "github.com/jackc/pgx/v5/stdlib.Driver" {
		return CommitUnknown
	}
	var state postgresSQLState
	if !errors.As(cause, &state) || state == nil {
		return CommitUnknown
	}
	value := reflect.ValueOf(state)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return CommitUnknown
	}
	typeOf := reflect.TypeOf(state)
	for typeOf.Kind() == reflect.Pointer {
		typeOf = typeOf.Elem()
	}
	errorType := typeOf.PkgPath() + "." + typeOf.Name()
	wanted := "github.com/lib/pq.Error"
	if driver == "github.com/jackc/pgx/v5/stdlib.Driver" {
		wanted = "github.com/jackc/pgx/v5/pgconn.PgError"
	}
	// 网络或用户错误也可能实现同名方法，只有该驱动的服务端错误类型才提供可用证据。
	if errorType != wanted {
		return CommitUnknown
	}
	// 40003明确表示完成未知，不能按整个40类归为回滚；取消和断链也不构成拒绝证据。
	switch state.SQLState() {
	case "23502", "23503", "23505", "23514", "23P01", "40001", "40P01":
		return CommitRejected
	default:
		return CommitUnknown
	}
}
