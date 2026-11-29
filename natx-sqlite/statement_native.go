//go:build linux || darwin

package natxsqlite

import (
	"context"
	"math"
	"unicode/utf8"
	"unsafe"

	"modernc.org/libc"
	sqlite "modernc.org/sqlite/lib"
)

// execute 业务作用：在唯一真实原生窗口中编译、绑定并按原计划完整缓冲、同步逐行交付或仅核对只读资格，所有对象收口前不归还活动责任。
// 参数说明：
// - plan：原冻结SQL、绑定及读写/结果预算，可选同步流消费者；只读检查计划禁止进入step。
// - budget：原固定执行预算，原生回调只读取其纯框架状态。
// 返回：完整缓冲或游标累计逻辑字节与行数，或只读列元数据；逐行交付可能先于最终失败，检查不执行step，失败无成功统计，取消等待实际finalize退出。
func (b *sqliteConnectionBackend) execute(plan *statementState, budget statementBudget) (result *SQLResult, mayWrite bool, err error) {
	if plan.historyWrite != 0 && (plan.historyWrite != 1 && plan.historyWrite != 2 || plan.historyWrite == 1 && (plan.sql != migrationCreateSQL || len(plan.values) != 0) || plan.historyWrite == 2 && (plan.sql != migrationRecordSQL || len(plan.values) != 4) || !plan.options.Write || plan.readonlyCheck || plan.stream != nil || plan.historyLayout || plan.historyForeignKeys) {
		return nil, false, ErrStatementAuthority
	}
	if plan.historyForeignKeys && (plan.sql != migrationForeignKeySQL || plan.options.Write || len(plan.values) != 0 || plan.readonlyCheck || plan.stream != nil || plan.historyLayout) {
		return nil, false, ErrStatementAuthority
	}
	if plan.historyLayout && (plan.sql != migrationHistoryLayoutSQL || plan.options.Write || len(plan.values) != 0 || plan.readonlyCheck || plan.stream != nil) {
		return nil, false, ErrStatementAuthority
	}
	if b.transaction != budget.transaction || (sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 0) != (budget.transaction == nil) {
		budget.connection.stop()
		return nil, false, ErrTransactionContinuity
	}
	if plan.options.Write && b.file.readOnly {
		return nil, false, ErrStatementAuthority
	}
	if err := budget.interrupted(); err != nil {
		return nil, false, err
	}
	operation := &nativeStatement{
		budget:       budget,
		write:        plan.options.Write,
		busyTimeout:  b.options.BusyTimeout,
		historyWrite: plan.historyWrite,
	}
	if plan.historyLayout {
		operation.inspection = 4
	} else if plan.historyForeignKeys {
		operation.inspection = 2
	}
	if _, exists := nativeStatements.LoadOrStore(b.connection, operation); exists {
		budget.connection.stop()
		return nil, false, ErrStatementAuthority
	}
	var statement uintptr
	defer func() {
		// 流消费者及其defer已经退出后，先收口真实statement再撤销原生回调权限；外层终态日志仍不得越过该责任。
		if statement != 0 {
			if code := sqlite.Xsqlite3_finalize(b.tls, statement); code != sqlite.SQLITE_OK && err == nil {
				result, err = nil, b.recordStatementFailure(code, budget)
			}
		}
		operation.schemaChange = false
		operation.finished = true
		sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 0, 0, 0)
		authorization := sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, nativeFunction(denyNativeAuthorization), 0)
		busy := sqlite.Xsqlite3_busy_timeout(b.tls, b.connection, int32(b.options.BusyTimeout.Milliseconds()))
		if authorization != sqlite.SQLITE_OK || busy != sqlite.SQLITE_OK || (sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 0) != (budget.transaction == nil) {
			// 收尾策略或事务连续性未确认时不能复用连接；回调状态仍保活到原生析构，避免悬空执行权。
			budget.connection.stop()
			result = nil
			if err == nil || budget.transaction == nil {
				err = ErrStatementAuthority
			}
			return
		}
		nativeStatements.Delete(b.connection)
	}()
	if sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, nativeFunction(statementAuthorization), b.connection) != sqlite.SQLITE_OK || sqlite.Xsqlite3_busy_handler(b.tls, b.connection, nativeFunction(statementBusy), b.connection) != sqlite.SQLITE_OK {
		return nil, false, ErrStatementAuthority
	}
	sqlite.Xsqlite3_progress_handler(b.tls, b.connection, 1000, nativeFunction(statementProgress), b.connection)
	var code int32
	var consumed int
	statement, consumed, code = b.prepareStatementMode(plan.sql, budget.evidence, plan.checkColumns)
	if code != sqlite.SQLITE_OK {
		return nil, false, nativeStatementFailure(code, budget)
	}
	if statement == 0 {
		return nil, false, ErrStatementAuthority
	}
	readonly := sqlite.Xsqlite3_stmt_readonly(b.tls, statement) != 0
	if !plan.options.Write && !readonly {
		return nil, false, ErrStatementAuthority
	}
	if count := int(sqlite.Xsqlite3_bind_parameter_count(b.tls, statement)); count != len(plan.values) || count > int(sqlite.Xsqlite3_limit(b.tls, b.connection, sqlite.SQLITE_LIMIT_VARIABLE_NUMBER, -1)) {
		return nil, false, ErrStatementBindings
	}
	if consumed != len(plan.sql) {
		// 尾部只允许SQLite自己识别的注释和空白；第一条ALTER的临时schema权限不得传给尾部编译。
		schemaChange := operation.schemaChange
		operation.schemaChange = false
		extra, tail, tailCode := b.prepareFirst(plan.sql[consumed:])
		operation.schemaChange = schemaChange
		if extra != 0 {
			sqlite.Xsqlite3_finalize(b.tls, extra)
		}
		if tailCode != sqlite.SQLITE_OK || extra != 0 || tail != len(plan.sql)-consumed {
			return nil, false, ErrStatementAuthority
		}
	}
	anonymous := 0
	for index := range plan.values {
		position := 0
		name := sqlite.Xsqlite3_bind_parameter_name(b.tls, statement, int32(index+1))
		if name == 0 {
			anonymous++
			position = anonymous
		} else {
			var valid bool
			position, valid = statementParameter(libc.GoString(name))
			if !valid {
				return nil, false, ErrStatementBindings
			}
		}
		// 明确拒绝越界编号，不能把遗漏绑定静默解释为NULL或继承上一轮参数。
		if position <= 0 || position > len(plan.values) {
			return nil, false, ErrStatementBindings
		}
		if code := b.bindValue(statement, int32(index+1), plan.values[position-1]); code != sqlite.SQLITE_OK {
			return nil, false, nativeStatementFailure(code, budget)
		}
	}
	remaining := plan.options.MaxBytes
	columns, err := b.statementColumns(statement, &remaining)
	if err != nil {
		return nil, false, err
	}
	// 结果形状属于整条语句合同，空结果也须先核对；首个写step、缓存写窗口和业务行交付前拒绝部分意图。
	if plan.checkColumns && len(columns) != plan.resultColumns {
		if budget.evidence != nil {
			budget.evidence.report.ColumnsRejected = true
		}
		return nil, false, ErrStatementColumns
	}
	result = &SQLResult{
		Columns:  columns,
		ReadOnly: readonly,
	}
	if source := b.file.pool; source != nil {
		// 只按实际编译的读写事实裁决压力；已接受事务的提交/回滚另走清理权，不能让压力阻断恢复。
		if err := source.checkStorage(!readonly); err != nil {
			return nil, false, err
		}
	}
	// 缓存等资格入口只能在真实编译、绑定及压力核对后结束，不能为了证明只读而执行查询或保留原生句柄。
	if plan.readonlyCheck {
		return result, false, nil
	}
	var streamContext context.Context
	if plan.stream != nil {
		if !readonly || plan.options.Write {
			return nil, false, ErrStatementAuthority
		}
		var finish func()
		streamContext, finish = budget.streamContext()
		defer finish()
	}
	before := sqlite.Xsqlite3_total_changes64(b.tls, b.connection)
	cacheStarted := false
	rows := 0
	for {
		if err := budget.interrupted(); err != nil {
			return nil, mayWrite, err
		}
		mayWrite = !readonly
		if mayWrite {
			if !cacheStarted {
				// 先撤销共享复用条件再进入首个真实写step；事务保护不能随本条SQL返回而提前结束。
				cacheStarted = true
				beginCacheWrite(budget)
			}
			budget.writeStarted.Store(true)
			if budget.writeEffects != nil {
				budget.writeEffects.Store(true)
			}
		}
		if budget.evidence != nil {
			budget.evidence.report.StepStarted = true
		}
		code := sqlite.Xsqlite3_step(b.tls, statement)
		if code == sqlite.SQLITE_DONE {
			break
		}
		if code != sqlite.SQLITE_ROW {
			return nil, mayWrite, b.recordStatementFailure(code, budget)
		}
		if rows >= plan.options.MaxRows || !claimStatementBytes(&remaining, int(unsafe.Sizeof([]SQLValue{}))+len(columns)*int(unsafe.Sizeof(SQLValue{}))) {
			return nil, mayWrite, ErrStatementResult
		}
		row := make([]SQLValue, len(columns))
		for index := range row {
			value, err := b.statementValue(statement, int32(index), &remaining)
			if err != nil {
				return nil, mayWrite, err
			}
			row[index] = value
		}
		rows++
		if plan.stream != nil {
			// 先完成本行复制与累计预算再交付；消费者及其defer真实退出前保留statement，不提前step或交付下一行。
			if err := plan.stream.deliver(streamContext, budget.deadline, columns, row); err != nil {
				return nil, mayWrite, err
			}
			if err := budget.check(); err != nil {
				return nil, mayWrite, err
			}
			plan.stream.progress.rows = uint64(rows)
		} else {
			result.Rows = append(result.Rows, row)
		}
	}
	result.Changes = sqlite.Xsqlite3_total_changes64(b.tls, b.connection) - before
	if result.Changes < 0 {
		return nil, mayWrite, ErrStatementResult
	}
	if result.Changes > 0 {
		// 无本条变更的SELECT或DDL会保留连接上次DML计数，只在本条累计变更成立时读取直接影响量。
		// trigger及外键动作只进入累计值，INSTEAD OF视图写入的直接影响量仍为零。
		result.DirectChanges = sqlite.Xsqlite3_changes64(b.tls, b.connection)
		if result.DirectChanges < 0 || result.DirectChanges > result.Changes {
			return nil, mayWrite, ErrStatementResult
		}
	}
	result.MaterializedBytes = uint64(plan.options.MaxBytes - remaining)
	return result, mayWrite, nil
}

// statementParameter 业务作用：只接纳明确正编号参数，保持有序元组的?NNN/$NNN选择语义，不猜测任意命名参数。
// 参数说明：
// - name：SQLite实际返回的参数名称；匿名参数不进入本函数。
// 返回：1至32766的明确位置；非ASCII数字、零或溢出固定拒绝，不发生整数环绕或隐式NULL绑定。
func statementParameter(name string) (int, bool) {
	if len(name) < 2 || name[0] != '?' && name[0] != '$' {
		return 0, false
	}
	position := 0
	for _, digit := range []byte(name[1:]) {
		if digit < '0' || digit > '9' || position > (MaxStatementBindings-int(digit-'0'))/10 {
			return 0, false
		}
		position = position*10 + int(digit-'0')
	}
	return position, position > 0
}

// bindValue 业务作用：以显式SQLite存储类型绑定冻结值，原生复制结束后立即释放本次中间材料。
// 参数说明：
// - statement：当前独占且尚未step的原生statement。
// - index：从1开始的实际SQLite参数索引。
// - value：完整验证并冻结的值，不运行宿主编码接口。
// 返回：固定SQLite状态码；空BLOB不变成NULL，文本中的NUL按显式长度保留，无隐式数值转换。
func (b *sqliteConnectionBackend) bindValue(statement uintptr, index int32, value SQLValue) int32 {
	switch value.Kind {
	case Null:
		return sqlite.Xsqlite3_bind_null(b.tls, statement, index)
	case Integer:
		return sqlite.Xsqlite3_bind_int64(b.tls, statement, index, value.Integer)
	case Real:
		return sqlite.Xsqlite3_bind_double(b.tls, statement, index, value.Real)
	case Text:
		text, err := libc.CString(value.Text)
		if err != nil {
			return sqlite.SQLITE_NOMEM
		}
		defer libc.Xfree(b.tls, text)
		return sqlite.Xsqlite3_bind_text(b.tls, statement, index, text, int32(len(value.Text)), ^uintptr(0))
	case Blob:
		if len(value.Blob) == 0 {
			return sqlite.Xsqlite3_bind_zeroblob(b.tls, statement, index, 0)
		}
		blob := libc.Xmalloc(b.tls, libc.Tsize_t(len(value.Blob)))
		if blob == 0 {
			return sqlite.SQLITE_NOMEM
		}
		defer libc.Xfree(b.tls, blob)
		copy(libc.GoBytes(blob, len(value.Blob)), value.Blob)
		return sqlite.Xsqlite3_bind_blob(b.tls, statement, index, blob, int32(len(value.Blob)), ^uintptr(0))
	default:
		return sqlite.SQLITE_MISMATCH
	}
}

// statementColumns 业务作用：在执行前把列名与列数量计入结果预算，防止巨大元数据绕过逐行限制。
// 参数说明：
// - statement：当前已编译且未finalize的原生statement。
// - remaining：本次完整结果剩余逻辑字节，包含结构与有效载荷。
// 返回：独立UTF-8列名；超过MaxStatementColumns、字节不足或原生材料异常时固定拒绝，尚不执行step。
func (b *sqliteConnectionBackend) statementColumns(statement uintptr, remaining *int) ([]string, error) {
	count := int(sqlite.Xsqlite3_column_count(b.tls, statement))
	if count < 0 || count > MaxStatementColumns || !claimStatementBytes(remaining, count*int(unsafe.Sizeof(""))) {
		return nil, ErrStatementResult
	}
	columns := make([]string, count)
	for index := range columns {
		name := sqlite.Xsqlite3_column_name(b.tls, statement, int32(index))
		if name == 0 {
			return nil, ErrStatementResult
		}
		length := libc.Xstrlen(b.tls, name)
		if length > libc.Tsize_t(*remaining) || !claimStatementBytes(remaining, int(length)) {
			return nil, ErrStatementResult
		}
		columns[index] = string(libc.GoBytes(name, int(length)))
		if !utf8.ValidString(columns[index]) {
			return nil, ErrStatementResult
		}
	}
	return columns, nil
}

// statementValue 业务作用：按引擎实际存储类型复制当前单元格，不把大BLOB或文本分配放在结果额度检查之前。
// 参数说明：
// - statement：当前确有一行结果的原生statement。
// - column：本行有效列索引。
// - remaining：本次完整结果剩余逻辑字节，结构成本已由行边界扣除。
// 返回：独立SQLite值；非有限实数、无效UTF-8文本、原生读取或字节额度不成立时固定拒绝。
func (b *sqliteConnectionBackend) statementValue(statement uintptr, column int32, remaining *int) (SQLValue, error) {
	switch sqlite.Xsqlite3_column_type(b.tls, statement, column) {
	case sqlite.SQLITE_NULL:
		return SQLValue{Kind: Null}, nil
	case sqlite.SQLITE_INTEGER:
		return SQLValue{
			Kind:    Integer,
			Integer: sqlite.Xsqlite3_column_int64(b.tls, statement, column),
		}, nil
	case sqlite.SQLITE_FLOAT:
		value := sqlite.Xsqlite3_column_double(b.tls, statement, column)
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return SQLValue{}, ErrStatementResult
		}
		return SQLValue{
			Kind: Real,
			Real: value,
		}, nil
	case sqlite.SQLITE_TEXT, sqlite.SQLITE_BLOB:
		kind := sqlite.Xsqlite3_column_type(b.tls, statement, column)
		length := int(sqlite.Xsqlite3_column_bytes(b.tls, statement, column))
		if !claimStatementBytes(remaining, length) {
			return SQLValue{}, ErrStatementResult
		}
		if kind == sqlite.SQLITE_TEXT {
			text := sqlite.Xsqlite3_column_text(b.tls, statement, column)
			if text == 0 {
				return SQLValue{}, ErrStatementResult
			}
			value := string(libc.GoBytes(text, length))
			if !utf8.ValidString(value) {
				return SQLValue{}, ErrStatementResult
			}
			return SQLValue{
				Kind: Text,
				Text: value,
			}, nil
		}
		blob := sqlite.Xsqlite3_column_blob(b.tls, statement, column)
		if blob == 0 && length != 0 {
			return SQLValue{}, ErrStatementResult
		}
		return SQLValue{
			Kind: Blob,
			Blob: append([]byte{}, libc.GoBytes(blob, length)...),
		}, nil
	default:
		return SQLValue{}, ErrStatementResult
	}
}

// claimStatementBytes 业务作用：在复制结果结构或载荷之前扣除同一完整逻辑字节预算，防止只限制单元格而放大总结果。
// 参数说明：
// - remaining：本次结果剩余额度。
// - size：下一步实际结构或载荷字节数。
// 返回：非负且额度足够才扣除并true；不足false且不改变剩余额度。
func claimStatementBytes(remaining *int, size int) bool {
	if size < 0 || size > *remaining {
		return false
	}
	*remaining -= size
	return true
}

// recordStatementFailure 业务作用：在原句柄尚未被收尾覆盖时为统计记录扩展约束证据，业务报告保留原调用结果码。
// 参数说明：
// - code：本次 step 或 finalize 刚返回的数值结果。
// - budget：本次可选原生报告和已保留的首个失败事实。
// 返回：原固定错误或取消结果；同一主码的扩展状态仅供原观察器分类，不读取引擎错误正文。
func (b *sqliteConnectionBackend) recordStatementFailure(code int32, budget statementBudget) error {
	if code == sqlite.SQLITE_CONSTRAINT && budget.evidence != nil && budget.evidence.report.FailureCode == 0 && budget.evidence.observer != nil {
		extended := sqlite.Xsqlite3_extended_errcode(b.tls, b.connection)
		if extended&0xff == code {
			// 同一个引擎调用的主码吻合才保留扩展证据，后续收尾或其它错误不得覆盖本次分类。
			budget.evidence.constraintCode = uint32(extended)
		}
	}
	return nativeStatementFailure(code, budget)
}

// nativeStatementFailure 业务作用：把引擎失败映射为固定业务类别，严重引擎状态先撤销复用，错误材料不离开组件。
// 参数说明：
// - code：实际SQLite返回码，含扩展状态时仅按固定主类别裁决。
// - budget：当前原预算，用于区别合作式取消与真正执行失败。
// 返回：固定失败或原取消/期限；可选报告保留本条首个实际失败码，不读取引擎错误正文、SQL或绑定，不进行SQL重放。
func nativeStatementFailure(code int32, budget statementBudget) error {
	if budget.evidence != nil && budget.evidence.report.FailureCode == 0 && code > 0 && code != sqlite.SQLITE_ROW && code != sqlite.SQLITE_DONE {
		// 先保留引擎实际返回的数值证据，再裁决取消归类；后续取消或收尾不能覆盖本条首因，也不借此推断提交。
		budget.evidence.report.FailureCode = uint32(code)
	}
	primary := code & 0xff
	expired := budget.interrupted()
	switch primary {
	case sqlite.SQLITE_IOERR, sqlite.SQLITE_CORRUPT, sqlite.SQLITE_NOTADB, sqlite.SQLITE_MISUSE:
		budget.connection.stop()
	}
	if expired != nil {
		return expired
	}
	switch primary {
	case sqlite.SQLITE_AUTH, sqlite.SQLITE_READONLY:
		return ErrStatementAuthority
	case sqlite.SQLITE_RANGE, sqlite.SQLITE_MISMATCH:
		return ErrStatementBindings
	case sqlite.SQLITE_TOOBIG:
		return ErrStatementResult
	case sqlite.SQLITE_BUSY, sqlite.SQLITE_LOCKED:
		return ErrStatementBusy
	default:
		return ErrStatementExecute
	}
}
