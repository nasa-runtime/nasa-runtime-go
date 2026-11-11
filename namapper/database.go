package namapper

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"

	"github.com/go-sql-driver/mysql"
	core "nasa/namapper-core"
)

// databaseCompletion 业务作用：在事务失败已经保留之后分类真实客户端尝试，不把原错误、SQL或生成ID变成指标标签。
// 参数说明：
// - kind：本包固定的query、stream或command。
// - err：实际执行与关闭退出后的原原因，普通格式化不参与分类。
// - category：本次执行保留的固定阶段，关闭失败优先于普通协作取消。
// - rows：仅完整成功结果的行数或影响量，不表示服务器实际扫描量或已经提交。
// 返回：十六类之一及确认行数；失败、取消、异常和未命中不累加部分结果行。
func databaseCompletion(kind string, err error, category int, rows uint64) core.MapperDatabaseCompletion {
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
		outcome = databaseDriverOutcome(err)
	}
	return core.MapperDatabaseCompletion{Outcome: outcome}
}

// databaseDriverOutcome 业务作用：从固定驱动和标准库结构证据分类执行原因，不匹配任意错误正文或约束名称。
// 参数说明：
// - err：已经保护原事务的驱动阶段原因，允许显式Is、As和Unwrap，宿主实现须自行收敛。
// 返回：固定数据库类别；未知包装保留other，原原因不被替换或自动重试。
func databaseDriverOutcome(err error) core.MapperDatabaseOutcome {
	var databaseError *mysql.MySQLError
	if errors.As(err, &databaseError) && databaseError != nil {
		switch databaseError.Number {
		case 1022, 1062, 1169, 1586, 1859, 1216, 1217, 1451, 1452, 1830, 1834, 1048, 1364, 3819:
			return core.MapperDatabaseConstraint
		case 4025:
			if databaseError.SQLState == [5]byte{
				'2',
				'3',
				'0',
				'0',
				'0',
			} {
				return core.MapperDatabaseConstraint
			}
		}
		return core.MapperDatabaseError
	}
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, core.ErrMapperNotFound) {
		return core.MapperDatabaseNotFound
	}
	if errors.Is(err, mysql.ErrMalformPkt) || errors.Is(err, mysql.ErrOldProtocol) || errors.Is(err, mysql.ErrPktSync) || errors.Is(err, mysql.ErrPktSyncMul) || errors.Is(err, mysql.ErrBusyBuffer) {
		return core.MapperDatabaseProtocol
	}
	if errors.Is(err, mysql.ErrPktTooLarge) {
		return core.MapperDatabaseInvalidArgument
	}
	if errors.Is(err, mysql.ErrCleartextPassword) || errors.Is(err, mysql.ErrNativePassword) || errors.Is(err, mysql.ErrOldPassword) || errors.Is(err, mysql.ErrUnknownPlugin) || errors.Is(err, errors.ErrUnsupported) {
		return core.MapperDatabaseConfiguration
	}
	if errors.Is(err, mysql.ErrNoTLS) {
		return core.MapperDatabaseTLS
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
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, mysql.ErrInvalidConn) || errors.Is(err, sql.ErrConnDone) || errors.Is(err, sql.ErrTxDone) {
		return core.MapperDatabaseDriver
	}
	var network net.Error
	if errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return core.MapperDatabaseIO
	}
	return core.MapperDatabaseOther
}
