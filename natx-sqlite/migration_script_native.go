//go:build linux || darwin

package natxsqlite

import sqlite "modernc.org/sqlite/lib"

// migrationScript 业务作用：仅在原迁移事务内让SQLite逐条解析完整受信脚本，不借字符串切分破坏触发器或引号语义。
// 参数说明：
// - script：已经冻结且有界的原SQL，不含宿主绑定或外部摘要。
// - budget：同一原生迁移事务、固定期限及实际写入证据。
// 返回：所有语句真实step/finalize且原事务连续才成功；丢弃查询行而不复制结果，禁止事务控制、历史写、附加库和业务原有危险能力。
func (b *sqliteConnectionBackend) migrationScript(script string, budget statementBudget) (err error) {
	if err := budget.check(); err != nil {
		return err
	}
	// 脚本只能在原已确认迁移事务接续，身份或物理事务缺席时拒绝，不能另建连接承担剩余副作用。
	if b.transaction != budget.transaction || budget.transaction == nil || sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 0 {
		return ErrTransactionContinuity
	}
	operation := &nativeStatement{
		budget:      budget,
		write:       true,
		busyTimeout: b.options.BusyTimeout,
	}
	if _, exists := nativeStatements.LoadOrStore(b.connection, operation); exists {
		return ErrStatementAuthority
	}
	var statement uintptr
	defer func() {
		if statement != 0 {
			if code := sqlite.Xsqlite3_finalize(b.tls, statement); code != sqlite.SQLITE_OK && err == nil {
				err = migrationScriptFailure(code, budget)
			}
		}
		operation.finished = true
		sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 0, 0, 0)
		authorization := sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, nativeFunction(denyNativeAuthorization), 0)
		busy := sqlite.Xsqlite3_busy_timeout(b.tls, b.connection, int32(b.options.BusyTimeout.Milliseconds()))
		if authorization != sqlite.SQLITE_OK || busy != sqlite.SQLITE_OK || b.transaction != budget.transaction || sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 0 {
			// 物理事务或授权连续性失证先停止原权威，不允许替换连接接续剩余脚本。
			stopMigrationHistoryAuthority(budget.connection)
			if err == nil {
				err = ErrStatementAuthority
			}
			return
		}
		nativeStatements.Delete(b.connection)
	}()
	if sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, nativeFunction(statementAuthorization), b.connection) != sqlite.SQLITE_OK || sqlite.Xsqlite3_busy_handler(b.tls, b.connection, nativeFunction(statementBusy), b.connection) != sqlite.SQLITE_OK {
		return ErrStatementAuthority
	}
	sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 1000, nativeFunction(statementProgress), b.connection)
	for len(script) != 0 {
		if err := budget.check(); err != nil {
			return err
		}
		// 每条真实编译单独取得schema权限，上一条ALTER的内部quick_check许可不得流入下一条。
		operation.schemaChange = false
		var consumed int
		var code int32
		statement, consumed, code = b.prepareStatement(script, budget.evidence)
		if code != sqlite.SQLITE_OK {
			return migrationScriptFailure(code, budget)
		}
		if consumed <= 0 || consumed > len(script) {
			return ErrStatementAuthority
		}
		script = script[consumed:]
		if statement == 0 {
			continue
		}
		if sqlite.Xsqlite3_bind_parameter_count(b.tls, statement) != 0 {
			return ErrStatementBindings
		}
		readonly := sqlite.Xsqlite3_stmt_readonly(b.tls, statement) != 0
		if err := b.file.pool.checkStorage(!readonly); err != nil {
			return err
		}
		for {
			if err := budget.interrupted(); err != nil {
				return err
			}
			if !readonly {
				budget.writeStarted.Store(true)
			}
			budget.evidence.report.StepStarted = true
			code = sqlite.Xsqlite3_step(b.tls, statement)
			if code == sqlite.SQLITE_DONE {
				break
			}
			if code != sqlite.SQLITE_ROW {
				return migrationScriptFailure(code, budget)
			}
		}
		code = sqlite.Xsqlite3_finalize(b.tls, statement)
		statement = 0
		if code != sqlite.SQLITE_OK {
			return migrationScriptFailure(code, budget)
		}
	}
	return budget.check()
}

// migrationScriptFailure 业务作用：将业务脚本被策略明确拒绝与框架自身权限失证区分，已确认回滚的拒绝不停止健康来源。
// 参数说明：
// - code：实际脚本编译、step或finalize返回码。
// - budget：原事务和首个原生失败码位置。
// 返回：明确AUTH/READONLY拒绝使用脚本类别；其它固定引擎或取消类别保持，严重引擎状态仍先撤权。
func migrationScriptFailure(code int32, budget statementBudget) error {
	failure := nativeStatementFailure(code, budget)
	if failure == ErrStatementAuthority {
		return ErrMigrationScriptAuthority
	}
	return failure
}
