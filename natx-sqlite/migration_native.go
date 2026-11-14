//go:build linux || darwin

package natxsqlite

import (
	"context"
	"time"

	sqlite "modernc.org/sqlite/lib"
)

const migrationCreateSQL = "CREATE TABLE main._sqlx_migrations (version BIGINT PRIMARY KEY, description TEXT NOT NULL, installed_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, success BOOLEAN NOT NULL, checksum BLOB NOT NULL, execution_time BIGINT NOT NULL)"
const migrationRecordSQL = "INSERT INTO main._sqlx_migrations(version, description, success, checksum, execution_time) VALUES (?, ?, 1, ?, ?)"
const migrationForeignKeySQL = "PRAGMA main.foreign_key_check"

// migrate 业务作用：在原维护独占连接的同一物理事务内完成历史前缀裁决、受限脚本和固定历史登记，确认提交后才交付应用数。
// 参数说明：
// - request：原冻结完整声明、固定锁/执行预算及真实阶段证据。
// - budget：原Source总期限、取消及原生连接身份。
// - effects：本次完整原生收口和首个实际查询故障码。
// 返回：验证真实回滚或整批确认提交才成功；失败等待受保护回滚，提交或连续性未知先停止来源且不重放。
func (b *sqliteConnectionBackend) migrate(request *migrationBatchRequest, budget statementBudget, effects *checkpointState) (err error) {
	if b.transaction != nil || sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 1 {
		return ErrTransactionContinuity
	}
	transaction := &transactionState{}
	budget.transaction = transaction
	budget.evidence = &statementEvidence{}
	budget.writeStarted = &request.effects.written
	var fence *cacheWriteFence
	finished := false
	defer func() {
		active := sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) == 0
		if request.effects.committed.Load() {
			if active || b.transaction != nil {
				stopMigrationHistoryAuthority(budget.connection)
				if err == nil {
					err = ErrTransactionContinuity
				}
			}
		} else if b.transaction == transaction && active {
			// 取消和业务失败不能撤销原C事务的清理责任；独立清理期限只用于收口，不延长执行或交付。
			cleanup := statementBudget{
				ctx:         context.Background(),
				deadline:    time.Now().Add(transactionCleanupTimeout),
				connection:  budget.connection,
				transaction: transaction,
				cleanup:     true,
			}
			settled := b.control(controlRollback, cleanup)
			request.effects.rolledBack.Store(settled.confirmed && !settled.active)
			if !settled.confirmed || settled.active {
				stopMigrationHistoryAuthority(budget.connection)
				if err == nil {
					err = ErrTransactionRollback
				}
			} else if settled.err != nil {
				if settled.err == ErrStatementAuthority || settled.err == ErrTransactionContinuity {
					stopMigrationHistoryAuthority(budget.connection)
				} else {
					budget.connection.stop()
				}
				if err == nil {
					err = settled.err
				}
			}
		} else if active || b.transaction != nil || request.effects.begun.Load() {
			// BEGIN之后没有同身份活动事务也没有提交收据时，不能把自动回滚猜作已确认裁决。
			stopMigrationHistoryAuthority(budget.connection)
			if err == nil {
				err = ErrTransactionContinuity
			}
		}
		uncertain := request.effects.begun.Load() && !request.effects.committed.Load() && !request.effects.rolledBack.Load()
		fence.finish(uncertain)
		effects.code.Store(int32(budget.evidence.report.FailureCode))
		if finished && err == nil {
			effects.completed.Store(true)
		}
	}()
	command := controlBeginDeferred
	if request.options.Apply {
		command = controlBeginImmediate
	}
	lockBudget := budget
	lockBudget.deadline = minTime(budget.deadline, request.lockDeadline)
	if err := lockBudget.check(); err != nil {
		return err
	}
	// 应用必须先以IMMEDIATE固定整批写入权再读取历史；不能把独立只读快照拼接到另一个写事务。
	started := b.control(command, lockBudget)
	effects.started.Store(started.attempted)
	request.effects.begun.Store(started.confirmed && started.active)
	if started.err != nil {
		return started.err
	}
	if !started.confirmed || !started.active {
		return ErrTransactionContinuity
	}
	// 执行预算只从确认BEGIN后开始；原Source总期限和父context仍是不可延长的上界。
	request.executionDeadline = minTime(budget.deadline, time.Now().Add(request.options.ExecutionTimeout))
	budget.deadline = request.executionDeadline
	history, err := b.readMigrationHistory(MaxMigrationHistoryRecords, budget)
	if err != nil {
		return err
	}
	existing, err := checkMigrationPrefix(request.batch, history, request.options.Apply)
	if err != nil {
		return err
	}
	if !request.options.Apply {
		request.report = MigrationRunReport{Embedded: len(request.batch.scripts)}
		finished = true
		return nil
	}
	if !history.Exists || existing < len(request.batch.scripts) {
		// 在首次实际写之前撤销本来源缓存复用，整个未提交批次到真实COMMIT/ROLLBACK才解除写窗口。
		fence = budget.connection.file.pool.cache.begin()
	}
	if !history.Exists {
		if err := b.migrationHistoryWrite(migrationCreateSQL, nil, 1, budget); err != nil {
			return err
		}
	}
	for _, script := range request.batch.scripts[existing:] {
		started := time.Now()
		if err := b.migrationScript(script.sql, budget); err != nil {
			return err
		}
		elapsed := max(int64(0), time.Since(started).Nanoseconds())
		values := []SQLValue{
			{
				Kind:    Integer,
				Integer: script.version,
			},
			{
				Kind: Text,
				Text: script.description,
			},
			{
				Kind: Blob,
				Blob: script.checksum[:],
			},
			{
				Kind:    Integer,
				Integer: elapsed,
			},
		}
		// 成功记录只在脚本真实结束后写入原未提交事务，不能在提交后补登记或把局部成功发布给其它连接。
		if err := b.migrationHistoryWrite(migrationRecordSQL, values, 2, budget); err != nil {
			return err
		}
	}
	// 整批脚本可能改变schema和约束，提交前重新核验历史及外键，不能只凭先前快照登记完成。
	final, err := b.readMigrationHistory(MaxMigrationHistoryRecords, budget)
	if err != nil {
		return err
	}
	if _, err := checkMigrationPrefix(request.batch, final, false); err != nil {
		return err
	}
	if err := b.migrationForeignKeys(budget); err != nil {
		return err
	}
	if err := budget.check(); err != nil {
		return err
	}
	// 历史及外键已在原事务内复验；必须先取得真实COMMIT收据，再允许报告应用数或解除缓存写窗口。
	settled := b.control(controlCommit, budget)
	request.effects.commitAttempted.Store(settled.attempted)
	request.effects.committed.Store(settled.confirmed && !settled.active)
	if !settled.confirmed && !settled.rejected {
		// 提交可能已经发生而收据不成立时先停止整源；即使随后回滚确认，也不能恢复旧缓存或重放脚本。
		stopMigrationHistoryAuthority(budget.connection)
	}
	if settled.err != nil {
		return settled.err
	}
	if !settled.confirmed || settled.active {
		return ErrTransactionCommit
	}
	request.report = MigrationRunReport{
		Embedded:  len(request.batch.scripts),
		Applied:   len(request.batch.scripts) - existing,
		Committed: true,
	}
	finished = true
	return nil
}

// migrationHistoryWrite 业务作用：只为本批次固定历史DDL和成功记录开放内部写入，业务脚本不能取得该许可。
// 参数说明：
// - query：本包固定创建或INSERT文本。
// - values：创建无绑定，记录为原版本、描述、SHA384和实际耗时。
// - kind：1创建、2登记，不接受其它内部命令。
// - budget：同一未提交事务及固定总期限。
// 返回：完整真实step/finalize成功且无结果集才成功；失败保留整批回滚，不在提交后补写历史。
func (b *sqliteConnectionBackend) migrationHistoryWrite(query string, values []SQLValue, kind uint8, budget statementBudget) error {
	if err := budget.check(); err != nil {
		return err
	}
	options := DefaultStatementOptions()
	options.Write = true
	plan, err := NewStatement(query, values, options)
	if err != nil {
		return err
	}
	plan.state.historyWrite = kind
	result, _, err := b.execute(plan.state, budget)
	if err == nil && (result == nil || len(result.Columns) != 0 || kind == 2 && result.DirectChanges != 1) {
		return ErrMigrationHistory
	}
	return err
}

// migrationForeignKeys 业务作用：在原批次提交前完整核对main外键违规，无违规才允许进入COMMIT。
// 参数说明：
// - budget：同一原事务及固定总期限。
// 返回：完整空违规集才成功；任何违规、结果容量或原生失败均保留原批次回滚责任。
func (b *sqliteConnectionBackend) migrationForeignKeys(budget statementBudget) error {
	if err := budget.check(); err != nil {
		return err
	}
	options := DefaultStatementOptions()
	options.MaxRows, options.MaxBytes = 1, 64*1024
	plan, err := NewStatement(migrationForeignKeySQL, nil, options)
	if err != nil {
		return err
	}
	plan.state.historyForeignKeys = true
	result, _, err := b.execute(plan.state, budget)
	if err == ErrStatementResult || err == nil && len(result.Rows) != 0 {
		return ErrMigrationForeignKey
	}
	return err
}
