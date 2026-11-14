//go:build linux || darwin

package natxsqlite

import (
	"encoding/binary"

	"modernc.org/libc"
	sqlite "modernc.org/sqlite/lib"
)

// checkpoint 业务作用：调用固定main库的真实checkpoint API，帧数与busy仅按原生返回，不通过任意PRAGMA取得维护权。
// 参数说明：
// - mode：已核对的固定模式。
// - budget：原固定维护期限与停止通知，不在原生回调内调用宿主context。
// - effects：本次实际C调用的开始、有效完成与状态码证据。
// 返回：独立结果；策略恢复失败先停止连接，C和输出缓冲真正收口后才返回。
func (b *sqliteConnectionBackend) checkpoint(mode CheckpointMode, budget statementBudget, effects *checkpointState) (result *CheckpointResult, err error) {
	if b.transaction != nil || sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 1 {
		return nil, ErrTransactionContinuity
	}
	if err := budget.interrupted(); err != nil {
		return nil, err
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
	if sqlite.Xsqlite3_busy_handler(b.tls, b.connection, nativeFunction(statementBusy), b.connection) != sqlite.SQLITE_OK {
		return nil, ErrStatementAuthority
	}
	sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 1000, nativeFunction(statementProgress), b.connection)
	main, allocation := libc.CString("main")
	if allocation != nil {
		return nil, ErrCheckpoint
	}
	defer libc.Xfree(b.tls, main)
	output := libc.Xmalloc(b.tls, 8)
	if output == 0 {
		return nil, ErrCheckpoint
	}
	defer libc.Xfree(b.tls, output)
	binary.NativeEndian.PutUint32(libc.GoBytes(output, 4), ^uint32(0))
	binary.NativeEndian.PutUint32(libc.GoBytes(output+4, 4), ^uint32(0))
	if err := budget.interrupted(); err != nil {
		return nil, err
	}
	effects.started.Store(true)
	code := sqlite.Xsqlite3_wal_checkpoint_v2(b.tls, b.connection, main, int32(mode), output, output+4)
	effects.code.Store(code)
	if code != sqlite.SQLITE_OK && code != sqlite.SQLITE_BUSY {
		return nil, ErrCheckpoint
	}
	effects.completed.Store(true)
	result = &CheckpointResult{Busy: code == sqlite.SQLITE_BUSY}
	if frames := nativeRead[int32](output); frames >= 0 {
		value := uint32(frames)
		result.WALFrames = &value
	}
	if frames := nativeRead[int32](output + 4); frames >= 0 {
		value := uint32(frames)
		result.CheckpointedFrames = &value
	}
	return result, nil
}
