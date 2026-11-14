//go:build linux || darwin

package natxsqlite

import sqlite "modernc.org/sqlite/lib"

// control 业务作用：仅在原物理事务和独占原生窗口内执行固定控制SQL，读取真实autocommit裁决结果。
// 参数说明：
// - command：框架固定的BEGIN模式、COMMIT或ROLLBACK。
// - budget：原事务身份及固定业务或清理期限，不进入宿主context回调。
// 返回：真实step/finalize与权限恢复证据；已确认提交不因后续期限或恢复失败而变成未提交。
func (b *sqliteConnectionBackend) control(command transactionControl, budget statementBudget) (result transactionControlResult) {
	failure, query := ErrTransactionBegin, "BEGIN DEFERRED"
	switch command {
	case controlBeginDeferred:
	case controlBeginImmediate:
		query = "BEGIN IMMEDIATE"
	case controlCommit:
		failure, query = ErrTransactionCommit, "COMMIT"
	case controlRollback:
		failure, query = ErrTransactionRollback, "ROLLBACK"
	default:
		return transactionControlResult{err: ErrTransactionMode}
	}
	if err := budget.interrupted(); err != nil {
		return transactionControlResult{err: err}
	}
	begin := command == controlBeginDeferred || command == controlBeginImmediate
	active := sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) == 0
	if budget.transaction == nil || begin && (active || b.transaction != nil) || !begin && (!active || b.transaction != budget.transaction) {
		budget.connection.stop()
		return transactionControlResult{
			active: active,
			err:    ErrTransactionContinuity,
		}
	}
	operation := &nativeStatement{
		budget:      budget,
		busyTimeout: b.options.BusyTimeout,
		control:     command,
	}
	if _, exists := nativeStatements.LoadOrStore(b.connection, operation); exists {
		budget.connection.stop()
		return transactionControlResult{err: ErrTransactionContinuity}
	}
	var statement uintptr
	defer func() {
		if statement != 0 {
			if code := sqlite.Xsqlite3_finalize(b.tls, statement); code != sqlite.SQLITE_OK && result.err == nil {
				result.err = failure
			}
		}
		// 实际事务事实先于权限恢复和日志保存；提交已确认不能因后续收尾失败而被重新回滚或重放。
		result.active = sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) == 0
		if result.active {
			b.transaction = budget.transaction
		} else {
			b.transaction = nil
		}
		operation.finished = true
		sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 0, 0, 0)
		authorization := sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, nativeFunction(denyNativeAuthorization), 0)
		busy := sqlite.Xsqlite3_busy_timeout(b.tls, b.connection, int32(b.options.BusyTimeout.Milliseconds()))
		if authorization != sqlite.SQLITE_OK || busy != sqlite.SQLITE_OK {
			budget.connection.stop()
			result.err = ErrStatementAuthority
			return
		}
		nativeStatements.Delete(b.connection)
	}()
	if sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, nativeFunction(statementAuthorization), b.connection) != sqlite.SQLITE_OK || sqlite.Xsqlite3_busy_handler(b.tls, b.connection, nativeFunction(statementBusy), b.connection) != sqlite.SQLITE_OK {
		result.err = ErrStatementAuthority
		return result
	}
	sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 1000, nativeFunction(statementProgress), b.connection)
	var code int32
	var consumed int
	statement, consumed, code = b.prepareFirst(query)
	if code != sqlite.SQLITE_OK || statement == 0 || consumed != len(query) {
		result.err = failure
		return result
	}
	if err := budget.interrupted(); err != nil {
		result.err = err
		return result
	}
	result.attempted = true
	code = sqlite.Xsqlite3_step(b.tls, statement)
	active = sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) == 0
	result.confirmed = code == sqlite.SQLITE_DONE && active == begin
	primary := code & 0xff
	result.rejected = command == controlCommit && active && (primary == sqlite.SQLITE_CONSTRAINT || primary == sqlite.SQLITE_BUSY || primary == sqlite.SQLITE_LOCKED)
	if !result.confirmed {
		result.err = failure
	}
	if expired := budget.interrupted(); expired != nil {
		result.err = expired
	}
	return result
}
