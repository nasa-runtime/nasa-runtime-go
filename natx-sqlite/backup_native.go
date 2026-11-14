//go:build linux || darwin

package natxsqlite

import (
	"context"
	"time"

	"modernc.org/libc"
	sqlite "modernc.org/sqlite/lib"
)

// backup 业务作用：在原维护独占窗口复制到独立候选，校验与真实关闭后才持久发布最终名字。
// 参数说明：
// - request：固定目标及候选责任，异常退出仍由原维护frame真实收口。
// - budget：原总预算和来源连接权威，不因创建目标续期。
// - effects：原生复制开始与完整复制证据，不代替发布证据。
// 返回：完整候选校验、真实目标关闭及持久发布均成立才nil；未知归属保留Unknown，不盲目停止源库。
func (b *sqliteConnectionBackend) backup(request *backupRequest, budget statementBudget, effects *checkpointState) error {
	if b.transaction != nil || sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 1 {
		request.origin = BackupOriginSource
		return ErrTransactionContinuity
	}
	if err := budget.check(); err != nil {
		return err
	}
	if request.standalone {
		if err := b.file.files.standalone(); err != nil {
			request.origin = BackupOriginSource
			return err
		}
	}
	request.origin = BackupOriginTarget
	p, err := reservePublication(request.destination)
	request.publication = p
	if err != nil {
		return err
	}
	options := DefaultConnectionOptions()
	options.JournalMode, options.Synchronous = JournalDelete, SyncExtra
	target, err := OpenConnection(backupContext{budget: budget}, p.file, options)
	if err != nil {
		return err
	}
	p.target = target
	if err := b.copyCandidate(p.target, budget, request, effects); err != nil {
		return err
	}
	// 只有实际sqlite3_close完成且关闭观察退出，才允许把仍可能变化的副本变成最终目标。
	request.origin = BackupOriginTarget
	err = p.target.Close(context.Background())
	snapshot, _ := p.target.Snapshot()
	p.targetClosed = snapshot.Closed
	if err != nil || !snapshot.Closed {
		return ErrBackupClose
	}
	stat, err := p.files.database.Stat()
	if err != nil || stat.Size() <= 0 {
		return ErrBackupTarget
	}
	request.origin = BackupOriginPublication
	check := func() error {
		if err := budget.check(); err != nil {
			return err
		}
		if err := budget.connection.file.verifyIdentity(); err != nil {
			request.origin = BackupOriginSource
			return err
		}
		if request.standalone {
			if err := b.file.files.standalone(); err != nil {
				request.origin = BackupOriginSource
				return err
			}
		}
		return nil
	}
	if err := p.publish(check); err != nil {
		return err
	}
	request.report.Path = p.destination
	request.report.Bytes = uint64(stat.Size())
	request.report.JournalMode = request.mode
	return nil
}

// copyCandidate 业务作用：保活目标独占C窗口，完成真实增量复制、日志模式归一和固定完整性检查。
// 参数说明：
// - target：原文件登记中的真实目标owner，不能在本窗口并发关闭。
// - budget：原来源预算。
// - request：归属与页数证据保存位置。
// - effects：原生开始、完整复制与状态码证据。
// 返回：所有原生对象及策略恢复后才退出；目标失败不修改源库健康事实。
func (b *sqliteConnectionBackend) copyCandidate(target *ConnectionOwner, budget statementBudget, request *backupRequest, effects *checkpointState) error {
	state := target.state
	if err := state.retainControlCall(); err != nil {
		return err
	}
	defer state.finishOperation()
	state.operation <- struct{}{}
	defer func() {
		<-state.operation
	}()
	destination, ok := state.backend.(*sqliteConnectionBackend)
	if !ok {
		return ErrConnectionUnsupported
	}
	targetBudget := budget
	targetBudget.connection, targetBudget.authority = state, budget.connection
	request.origin = BackupOriginUnknown
	pages, err := b.copyNative(destination, budget, targetBudget, effects)
	if err != nil {
		return err
	}
	request.report.Pages = pages
	request.origin = BackupOriginTarget
	if err := destination.normalizeBackup(targetBudget, JournalDelete); err != nil {
		return err
	}
	var inspection checkpointState
	if _, err := destination.inspect(targetBudget, &inspection); err != nil {
		effects.code.Store(inspection.code.Load())
		return err
	}
	if request.mode == JournalWAL {
		if err := destination.normalizeBackup(targetBudget, JournalWAL); err != nil {
			return err
		}
	}
	return targetBudget.check()
}

// copyNative 业务作用：每次真实backup_init恰好finish一次，只有DONE和finish OK同时成立才确认复制。
// 参数说明：
// - target：独立目标真实原生连接。
// - sourceBudget：原来源纯框架预算与宿主边界。
// - targetBudget：同时检查目标及原来源停止的预算。
// - effects：真实复制阶段与SQLite状态码。
// 返回：完整副本页数；IO、空间或finish失证保持固定未知归属，不重放业务SQL。
func (b *sqliteConnectionBackend) copyNative(target *sqliteConnectionBackend, sourceBudget, targetBudget statementBudget, effects *checkpointState) (pages uint32, err error) {
	for _, item := range []struct {
		backend *sqliteConnectionBackend
		budget  statementBudget
	}{
		{
			backend: b,
			budget:  sourceBudget,
		},
		{
			backend: target,
			budget:  targetBudget,
		},
	} {
		operation := &nativeStatement{
			budget:      item.budget,
			busyTimeout: item.backend.options.BusyTimeout,
		}
		backend := item.backend
		if _, exists := nativeStatements.LoadOrStore(backend.connection, operation); exists {
			return 0, ErrTransactionContinuity
		}
		defer func() {
			operation.finished = true
			sqlite.Xsqlite3_progress_handler(backend.tls, backend.connection, 0, 0, 0)
			busy := sqlite.Xsqlite3_busy_timeout(backend.tls, backend.connection, int32(backend.options.BusyTimeout.Milliseconds()))
			if busy != sqlite.SQLITE_OK || sqlite.Xsqlite3_get_autocommit(backend.tls, backend.connection) != 1 {
				operation.budget.connection.stop()
				err = ErrStatementAuthority
			}
			nativeStatements.Delete(backend.connection)
		}()
		if sqlite.Xsqlite3_busy_handler(backend.tls, backend.connection, nativeFunction(statementBusy), backend.connection) != sqlite.SQLITE_OK {
			return 0, ErrStatementAuthority
		}
		sqlite.Xsqlite3_progress_handler(backend.tls, backend.connection, 1000, nativeFunction(statementProgress), backend.connection)
	}
	main, err := libc.CString("main")
	if err != nil {
		return 0, ErrBackupCopy
	}
	defer libc.Xfree(target.tls, main)
	if err := sourceBudget.check(); err != nil {
		return 0, err
	}
	effects.started.Store(true)
	handle := sqlite.Xsqlite3_backup_init(target.tls, target.connection, main, b.connection, main)
	if handle == 0 {
		effects.code.Store(sqlite.Xsqlite3_extended_errcode(target.tls, target.connection))
		return 0, ErrBackupCopy
	}
	completed := false
	defer func() {
		// finish是原复制句柄的唯一析构；取消、panic与Goexit都不能让原C访问越过目标关闭。
		code := sqlite.Xsqlite3_backup_finish(target.tls, handle)
		if code != sqlite.SQLITE_OK {
			effects.code.Store(code)
			if err == nil {
				err = ErrBackupCopy
			}
		}
		if completed && code == sqlite.SQLITE_OK {
			effects.completed.Store(true)
		}
	}()
	for {
		if err := sourceBudget.check(); err != nil {
			return 0, err
		}
		code := sqlite.Xsqlite3_backup_step(target.tls, handle, 128)
		effects.code.Store(code)
		if code == sqlite.SQLITE_DONE {
			completed = true
			return uint32(max(0, sqlite.Xsqlite3_backup_pagecount(target.tls, handle))), nil
		}
		if code == sqlite.SQLITE_BUSY || code == sqlite.SQLITE_LOCKED {
			time.Sleep(min(time.Millisecond, max(0, time.Until(sourceBudget.deadline))))
		} else if code != sqlite.SQLITE_OK {
			if cause := sourceBudget.interrupted(); cause != nil {
				return 0, cause
			}
			return 0, ErrBackupCopy
		}
	}
}

// normalizeBackup 业务作用：复制数据库头之后把私有目标归一为明确部署模式，发布前仍须真实关闭并检查sidecar缺失。
// 参数说明：
// - budget：同时受原来源与目标停止约束的固定预算。
// - mode：框架已验证的DELETE或WAL部署模式，不接受任意PRAGMA材料。
// 返回：实际唯一模式回读且恢复deny_authorizer后才成功；没有业务任意PRAGMA权限。
func (b *sqliteConnectionBackend) normalizeBackup(budget statementBudget, mode JournalMode) (err error) {
	if mode != JournalDelete && mode != JournalWAL {
		return ErrConnectionPolicy
	}
	if err := budget.check(); err != nil {
		return err
	}
	operation := &nativeStatement{
		budget:      budget,
		busyTimeout: b.options.BusyTimeout,
	}
	if _, exists := nativeStatements.LoadOrStore(b.connection, operation); exists {
		return ErrTransactionContinuity
	}
	defer func() {
		operation.finished = true
		sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 0, 0, 0)
		busy := sqlite.Xsqlite3_busy_timeout(b.tls, b.connection, int32(b.options.BusyTimeout.Milliseconds()))
		authorizer := sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, nativeFunction(denyNativeAuthorization), 0)
		nativeStatements.Delete(b.connection)
		if busy != sqlite.SQLITE_OK || authorizer != sqlite.SQLITE_OK || sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 1 {
			budget.connection.stop()
			err = ErrStatementAuthority
		}
	}()
	// 仅在私有固定命令的独占窗口撤去默认deny，所有statement在任何宿主回调前实际finalize。
	if sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, 0, 0) != sqlite.SQLITE_OK || sqlite.Xsqlite3_busy_handler(b.tls, b.connection, nativeFunction(statementBusy), b.connection) != sqlite.SQLITE_OK {
		return ErrStatementAuthority
	}
	sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 1000, nativeFunction(statementProgress), b.connection)
	actual, err := b.scalar("PRAGMA journal_mode=" + string(mode))
	if err != nil || actual != string(mode) {
		return ErrBackupCopy
	}
	return nil
}
