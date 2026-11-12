package namapper_pgsql

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"reflect"

	core "nasa/namapper-core"
)

type postgresSQLState interface {
	error
	// SQLState 业务作用：交付实际PostgreSQL错误响应的结构化分类，不解析服务端正文。
	// 参数说明: 无。
	// 返回：由固定驱动类型提供的原SQLState，不赋予同名接口实际驱动资格。
	SQLState() string
}

// databaseCompletion 业务作用：在原事务失败已保留后记录PostgreSQL读写的固定阶段，不把错误正文或SQL变成指标标签。
// 参数说明：
// - driverDescription：启动时冻结的实际pq或pgx驱动描述，不来自请求。
// - kind：本包固定的query、stream或command，不从请求推断。
// - err：执行及实际关闭退出后的原原因，分类不使用正文。
// - category：原执行保留的固定阶段，硬关闭失败优先于协作取消。
// - rows：完整成功结果行数或影响量，不表示服务器扫描量或已经提交。
// 返回：后端中立分类及确认行数；失败和未命中不累加部分结果。
func databaseCompletion(driverDescription, kind string, err error, category int, rows uint64) core.MapperDatabaseCompletion {
	return databaseCompletionWithCode(driverDescription, kind, err, category, rows, nil)
}

// databaseCompletionWithCode 业务作用：沿同一次受保护分类保存名义驱动的SQLState，不为日志重复遍历错误链。
// 参数说明：
// - driverDescription：原Source冻结的实际pq或pgx驱动描述。
// - kind：本包固定操作类别。
// - err：保护已生效的原执行及关闭结果。
// - category：原固定执行阶段，关闭失败优先于取消。
// - rows：仅完整成功时确认的行数或影响量。
// - code：可选本次局部接收位置，仅接收原名义类型确认的SQLState。
// 返回：固定分类及确认行数，不读取正文，不因日志需要额外访问错误方法。
func databaseCompletionWithCode(driverDescription, kind string, err error, category int, rows uint64, code *string) core.MapperDatabaseCompletion {
	if err == nil {
		return core.MapperDatabaseCompletion{
			Outcome: core.MapperDatabaseOK,
			Rows:    rows,
		}
	}
	outcome := core.MapperDatabaseOther
	if category == 5 {
		outcome = core.MapperDatabaseDriver
	} else if category == 7 {
		outcome = core.MapperDatabaseNotFound
	} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		outcome = core.MapperDatabaseCancelled
	} else if category == 1 {
		outcome = core.MapperDatabaseEncode
	} else if category == 4 {
		outcome = core.MapperDatabaseInvalidArgument
	} else if category == 3 {
		if kind == "command" {
			outcome = core.MapperDatabaseProtocol
		} else if errors.Is(err, ErrScalarColumns) || errors.Is(err, ErrColumnCapacity) {
			outcome = core.MapperDatabaseSchema
		} else {
			outcome = core.MapperDatabaseDecode
		}
	} else {
		outcome = databaseDriverOutcomeWithCode(driverDescription, err, code)
	}
	return core.MapperDatabaseCompletion{Outcome: outcome}
}

// databaseDriverOutcome 业务作用：从实际pq或pgx结构及标准库证据提取固定分类，不信任任意SQLState接口或服务端正文。
// 参数说明：
// - driverDescription：原Source冻结的实际驱动描述，用于限制SQLState证据来源。
// - err：已经受原事务保护的执行失败，宿主Is、As和Unwrap方法仍须自行收敛。
// 返回：十六类固定结果之一，未知证据保留other，不自动重试或替换原原因。
func databaseDriverOutcome(driverDescription string, err error) core.MapperDatabaseOutcome {
	return databaseDriverOutcomeWithCode(driverDescription, err, nil)
}

// databaseDriverOutcomeWithCode 业务作用：复用原驱动类型和SQLState证据同时确认类别与可选日志代码，不增加错误回调。
// 参数说明：
// - driverDescription：原来源冻结的实际驱动类型。
// - err：原来源已经保留失败保护的原因，沿原分类允许Is、As、Unwrap且宿主须自行收敛。
// - code：本次局部接收位置，仅赋已通过名义类型复验的SQLState。
// 返回：固定数据库类别；任意同名接口不取得代码资格，不替换原原因或自动重试。
func databaseDriverOutcomeWithCode(driverDescription string, err error, code *string) core.MapperDatabaseOutcome {
	if state, known := postgresErrorState(driverDescription, err); known {
		if code != nil {
			*code = state
		}
		switch state {
		case "23505", "23503", "23502", "23514":
			return core.MapperDatabaseConstraint
		default:
			return core.MapperDatabaseError
		}
	}
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, core.ErrMapperNotFound) {
		return core.MapperDatabaseNotFound
	}
	if errors.Is(err, errors.ErrUnsupported) {
		return core.MapperDatabaseConfiguration
	}
	var certificate *tls.CertificateVerificationError
	var record tls.RecordHeaderError
	var alert tls.AlertError
	var authority x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var invalid x509.CertificateInvalidError
	if errors.As(err, &certificate) || errors.As(err, &record) || errors.As(err, &alert) || errors.As(err, &authority) || errors.As(err, &hostname) || errors.As(err, &invalid) {
		return core.MapperDatabaseTLS
	}
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) || errors.Is(err, sql.ErrTxDone) {
		return core.MapperDatabaseDriver
	}
	var network net.Error
	if errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return core.MapperDatabaseIO
	}
	return core.MapperDatabaseOther
}

// postgresErrorState 业务作用：以已绑定驱动及真实名义类型复验SQLState来源，拒绝仅实现同名接口的其它错误。
// 参数说明：
// - driverDescription：原Source的实际驱动描述，只接受pq与pgx固定类型。
// - err：原执行原因，访问宿主错误方法之前事务保护已经生效。
// 返回：受支持驱动的原SQLState及true；空指针、未知驱动或类型不匹配时false，不读取错误正文。
func postgresErrorState(driverDescription string, err error) (string, bool) {
	wanted := ""
	switch driverDescription {
	case "github.com/lib/pq.Driver":
		wanted = "github.com/lib/pq.Error"
	case "github.com/jackc/pgx/v5/stdlib.Driver":
		wanted = "github.com/jackc/pgx/v5/pgconn.PgError"
	default:
		return "", false
	}
	var state postgresSQLState
	if !errors.As(err, &state) {
		return "", false
	}
	value := reflect.ValueOf(state)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return "", false
	}
	actual := reflect.TypeOf(state)
	for actual.Kind() == reflect.Pointer {
		actual = actual.Elem()
	}
	if actual.PkgPath()+"."+actual.Name() != wanted {
		return "", false
	}
	return state.SQLState(), true
}
