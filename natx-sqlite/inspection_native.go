//go:build linux || darwin

package natxsqlite

import (
	"math"

	"modernc.org/libc"
	sqlite "modernc.org/sqlite/lib"
)

// inspect 业务作用：固定读取物理、外键和schema标识，逐statement收口，错误行不复制或泄露到宿主。
// 参数说明：
// - budget：原独立维护期限、取消与物理连接身份。
// - effects：原生开始和完整有效结束证据。
// 返回：全部检查实际通过才交付标识；失败不交付部分报告，恢复固定安全策略后才释放原生窗口。
func (b *sqliteConnectionBackend) inspect(budget statementBudget, effects *checkpointState) (result *DatabaseInspection, err error) {
	if b.transaction != nil || sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 1 {
		return nil, ErrTransactionContinuity
	}
	operation := &nativeStatement{
		budget:      budget,
		busyTimeout: b.options.BusyTimeout,
	}
	if _, exists := nativeStatements.LoadOrStore(b.connection, operation); exists {
		return nil, ErrTransactionContinuity
	}
	defer func() {
		operation.finished = true
		sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 0, 0, 0)
		busy := sqlite.Xsqlite3_busy_timeout(b.tls, b.connection, int32(b.options.BusyTimeout.Milliseconds()))
		authorization := sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, nativeFunction(denyNativeAuthorization), 0)
		if busy != sqlite.SQLITE_OK || authorization != sqlite.SQLITE_OK || sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 1 {
			budget.connection.stop()
			result, err = nil, ErrStatementAuthority
			return
		}
		nativeStatements.Delete(b.connection)
	}()
	if sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, nativeFunction(statementAuthorization), b.connection) != sqlite.SQLITE_OK || sqlite.Xsqlite3_busy_handler(b.tls, b.connection, nativeFunction(statementBusy), b.connection) != sqlite.SQLITE_OK {
		return nil, ErrStatementAuthority
	}
	sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 1000, nativeFunction(statementProgress), b.connection)
	version := uint32(0)
	for index, query := range []string{"PRAGMA main.quick_check", "PRAGMA main.foreign_key_check", "PRAGMA main.user_version"} {
		if cause := budget.check(); cause != nil {
			return nil, cause
		}
		operation.inspection = uint8(index + 1)
		effects.started.Store(true)
		value, cause := b.inspectQuery(query, operation.inspection, budget, effects)
		if cause != nil {
			return nil, cause
		}
		if index == 2 {
			version = value
		}
	}
	effects.code.Store(sqlite.SQLITE_OK)
	effects.completed.Store(true)
	return &DatabaseInspection{UserVersion: version}, nil
}

// inspectQuery 业务作用：只消费固定检查要求的最小证据，避免巨大错误行或外键缺失集合造成无界材料保留。
// 参数说明：
// - query：本包固定的单个只读PRAGMA。
// - kind：物理、外键、标识三个固定类别。
// - budget：原固定维护预算。
// - effects：实际SQLite状态码保存位置。
// 返回：物理唯一ok、外键无行、标识唯一非负uint32分别成立才成功，真实finalize失败不被覆盖。
func (b *sqliteConnectionBackend) inspectQuery(query string, kind uint8, budget statementBudget, effects *checkpointState) (version uint32, err error) {
	statement, code := b.prepare(query)
	effects.code.Store(code)
	if code != sqlite.SQLITE_OK {
		return 0, ErrInspection
	}
	defer func() {
		if code := sqlite.Xsqlite3_finalize(b.tls, statement); code != sqlite.SQLITE_OK && err == nil {
			effects.code.Store(code)
			err = ErrInspection
		}
	}()
	rows := 0
	for {
		if cause := budget.interrupted(); cause != nil {
			return 0, cause
		}
		code := sqlite.Xsqlite3_step(b.tls, statement)
		effects.code.Store(code)
		if code == sqlite.SQLITE_DONE {
			break
		}
		if code != sqlite.SQLITE_ROW {
			if cause := budget.interrupted(); cause != nil {
				return 0, cause
			}
			return 0, ErrInspection
		}
		rows++
		if kind == 2 {
			return 0, ErrInspectionForeignKey
		}
		if rows != 1 || sqlite.Xsqlite3_column_count(b.tls, statement) != 1 {
			return 0, ErrInspection
		}
		if kind == 1 {
			if sqlite.Xsqlite3_column_type(b.tls, statement, 0) != sqlite.SQLITE_TEXT || sqlite.Xsqlite3_column_bytes(b.tls, statement, 0) != 2 {
				return 0, ErrInspectionIntegrity
			}
			text := sqlite.Xsqlite3_column_text(b.tls, statement, 0)
			if text == 0 || string(libc.GoBytes(text, 2)) != "ok" {
				return 0, ErrInspectionIntegrity
			}
		} else {
			value := sqlite.Xsqlite3_column_int64(b.tls, statement, 0)
			if sqlite.Xsqlite3_column_type(b.tls, statement, 0) != sqlite.SQLITE_INTEGER || value < 0 || value > math.MaxUint32 {
				return 0, ErrInspectionVersion
			}
			version = uint32(value)
		}
	}
	if kind != 2 && rows != 1 {
		return 0, ErrInspection
	}
	return version, nil
}
