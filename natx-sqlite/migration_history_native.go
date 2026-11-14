//go:build linux || darwin

package natxsqlite

import (
	"context"
	"strings"
	"time"

	sqlite "modernc.org/sqlite/lib"
)

// migrationHistory 业务作用：在原维护独占连接上创建只读一致快照，固定核验schema及记录并确认ROLLBACK后交付历史。
// 参数说明：
// - maximum：原固定条数上限，1至1024。
// - budget：整个读取的固定来源期限、取消和原连接身份。
// - effects：原生完整成功及首个实际查询故障码，取消不能替代真实清理。
// 返回：缺表或完整有序历史；不写历史或提交，失败无部分报告，真实回滚和策略恢复未确认时停止原权威。
func (b *sqliteConnectionBackend) migrationHistory(maximum int, budget statementBudget, effects *checkpointState) (report *MigrationHistory, err error) {
	if b.transaction != nil || sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 1 {
		return nil, ErrTransactionContinuity
	}
	// 该私有身份只供原生连续性核对，不向业务context发布事务标记或开放历史写入权。
	transaction := &transactionState{}
	budget.transaction = transaction
	evidence := &statementEvidence{}
	budget.evidence = evidence
	success := false
	defer func() {
		active := sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) == 0
		if b.transaction == transaction && active {
			// 取消或来源停止不能跳过原C快照的真实回滚；独立清理预算不延长业务读取或交付资格。
			cleanup := statementBudget{
				ctx:         context.Background(),
				deadline:    time.Now().Add(transactionCleanupTimeout),
				connection:  budget.connection,
				transaction: transaction,
				cleanup:     true,
			}
			settled := b.control(controlRollback, cleanup)
			if !settled.confirmed || settled.active {
				// 未确认解除物理事务时保护整个原来源，不能换连接掩盖仍持快照或锁的责任。
				stopMigrationHistoryAuthority(budget.connection)
				if err == nil {
					err = ErrTransactionRollback
				}
			} else if settled.err != nil {
				if settled.err == ErrStatementAuthority || settled.err == ErrTransactionContinuity {
					// 即使原元数据已先失败，清理期间新增的策略失证也不能被该首错掩盖后继续使用来源。
					stopMigrationHistoryAuthority(budget.connection)
				} else {
					budget.connection.stop()
				}
				if err == nil {
					err = settled.err
				}
			}
		} else if active || b.transaction != nil {
			stopMigrationHistoryAuthority(budget.connection)
			if err == nil {
				err = ErrTransactionContinuity
			}
		}
		effects.code.Store(int32(evidence.report.FailureCode))
		if success && err == nil {
			effects.completed.Store(true)
		} else {
			report = nil
		}
	}()
	started := b.control(controlBeginDeferred, budget)
	effects.started.Store(started.attempted)
	if started.err != nil {
		return nil, started.err
	}
	if !started.confirmed || !started.active {
		return nil, ErrTransactionContinuity
	}
	report, err = b.readMigrationHistory(maximum, budget)
	success = err == nil
	return report, err
}

// readMigrationHistory 业务作用：在调用方已经固定的原迁移事务内核验完整SQLx布局与记录，不自行结束事务或授予写权限。
// 参数说明：
// - maximum：已验证的完整历史条数上限。
// - budget：同一原生事务身份、固定期限与取消。
// 返回：同一快照内的完整独立历史；失败无部分记录，不创建或更新历史。
func (b *sqliteConnectionBackend) readMigrationHistory(maximum int, budget statementBudget) (*MigrationHistory, error) {
	// schema、布局、类型核对和记录读取共用本快照，跨连接写入不能把不同查询拼成虚假的兼容历史。
	objects, err := b.migrationHistoryQuery("SELECT type,name,tbl_name FROM main.sqlite_schema WHERE name = '_sqlx_migrations' COLLATE NOCASE OR tbl_name = '_sqlx_migrations' COLLATE NOCASE", 64, 64*1024, false, budget)
	if err != nil {
		return nil, err
	}
	if len(objects.Rows) == 0 {
		return &MigrationHistory{Records: []MigrationRecord{}}, nil
	}
	tables := 0
	for _, row := range objects.Rows {
		if len(row) != 3 || row[0].Kind != Text || row[1].Kind != Text || row[2].Kind != Text {
			return nil, ErrMigrationHistory
		}
		switch {
		case row[0].Text == "table" && migrationHistoryNameEqual(row[1].Text, "_sqlx_migrations"):
			tables++
		case row[0].Text == "index" && strings.HasPrefix(row[1].Text, "sqlite_autoindex_"):
		default:
			// 同名view、触发器或额外用户index不构成SQLx历史权威，不能继续通过查询结果猜测其语义。
			return nil, ErrMigrationHistory
		}
	}
	if tables != 1 {
		return nil, ErrMigrationHistory
	}
	layout, err := b.migrationHistoryQuery(migrationHistoryLayoutSQL, 7, 64*1024, true, budget)
	if err != nil {
		return nil, err
	}
	expected := [6][2]string{
		{
			"version",
			"BIGINT",
		},
		{
			"description",
			"TEXT",
		},
		{
			"installed_on",
			"TIMESTAMP",
		},
		{
			"success",
			"BOOLEAN",
		},
		{
			"checksum",
			"BLOB",
		},
		{
			"execution_time",
			"BIGINT",
		},
	}
	if len(layout.Rows) != len(expected) {
		return nil, ErrMigrationHistory
	}
	for index, row := range layout.Rows {
		if len(row) != 7 || row[1].Kind != Text || row[2].Kind != Text || row[3].Kind != Integer || row[5].Kind != Integer || row[6].Kind != Integer {
			return nil, ErrMigrationHistory
		}
		primary := int64(0)
		if index == 0 {
			primary = 1
		}
		// 列名保留SQLx默认小写合同，避免空表通过后却无法按规范列名读取真实记录；类型仍按ASCII大小写核对。
		if row[1].Text != expected[index][0] || !migrationHistoryNameEqual(row[2].Text, expected[index][1]) || row[5].Integer != primary || row[6].Integer != 0 || index != 0 && row[3].Integer != 1 {
			return nil, ErrMigrationHistory
		}
	}
	counts, err := b.migrationHistoryQuery("SELECT count(*),coalesce(sum(typeof(version) <> 'integer' OR version <= 0 OR typeof(success) <> 'integer' OR success NOT IN (0,1) OR typeof(checksum) <> 'blob' OR length(checksum) <> 48 OR typeof(description) <> 'text' OR typeof(installed_on) <> 'text' OR typeof(execution_time) <> 'integer' OR execution_time < -1),0) FROM main._sqlx_migrations", 1, 4096, false, budget)
	if err != nil {
		return nil, err
	}
	if len(counts.Rows) != 1 || len(counts.Rows[0]) != 2 || counts.Rows[0][0].Kind != Integer || counts.Rows[0][1].Kind != Integer || counts.Rows[0][0].Integer < 0 || counts.Rows[0][1].Integer != 0 {
		return nil, ErrMigrationHistory
	}
	if counts.Rows[0][0].Integer > int64(maximum) {
		return nil, ErrMigrationHistoryCapacity
	}
	rows, err := b.migrationHistoryQuery("SELECT version,checksum,success FROM main._sqlx_migrations ORDER BY version", maximum, 512*1024, false, budget)
	if err != nil {
		return nil, err
	}
	if int64(len(rows.Rows)) != counts.Rows[0][0].Integer {
		return nil, ErrMigrationHistory
	}
	records := make([]MigrationRecord, 0, len(rows.Rows))
	var previous int64
	for _, row := range rows.Rows {
		if len(row) != 3 || row[0].Kind != Integer || row[1].Kind != Blob || row[2].Kind != Integer || row[0].Integer <= previous || len(row[1].Blob) != 48 || row[2].Integer < 0 || row[2].Integer > 1 {
			return nil, ErrMigrationHistory
		}
		previous = row[0].Integer
		record := MigrationRecord{
			Version: previous,
			Success: row[2].Integer == 1,
		}
		copy(record.Checksum[:], row[1].Blob)
		records = append(records, record)
	}
	return &MigrationHistory{
		Exists:  true,
		Records: records,
	}, nil
}

// migrationHistoryQuery 业务作用：只在原快照的独占窗口执行本包固定只读查询，复用原类型、字节、只读和真实finalize门禁。
// 参数说明：
// - query：本包固定schema、布局、统计或记录SQL，不接收请求文本。
// - maximum：本查询完整结果的固定条数上限。
// - bytes：本查询复制到Go的完整逻辑字节上限。
// - layout：仅精确固定main.table_xinfo语句取得内部布局许可。
// - budget：同一原物理事务身份及固定总期限。
// 返回：完整独立只读结果；容量拒绝归历史容量，任何可能写入或只读失证先停止原权威。
func (b *sqliteConnectionBackend) migrationHistoryQuery(query string, maximum, bytes int, layout bool, budget statementBudget) (*SQLResult, error) {
	if err := budget.check(); err != nil {
		return nil, err
	}
	options := DefaultStatementOptions()
	options.MaxRows, options.MaxBytes = maximum, bytes
	plan, err := NewStatement(query, nil, options)
	if err != nil {
		return nil, err
	}
	plan.state.historyLayout = layout
	result, mayWrite, err := b.execute(plan.state, budget)
	if mayWrite || err == nil && (result == nil || !result.ReadOnly) {
		stopMigrationHistoryAuthority(budget.connection)
		return nil, ErrStatementAuthority
	}
	if err == ErrStatementResult {
		return nil, ErrMigrationHistoryCapacity
	}
	return result, err
}

// migrationHistoryNameEqual 业务作用：保持SQLx的ASCII名称与类型大小写合同，Unicode折叠不能替换真实SQLite标识。
// 参数说明：
// - actual：引擎返回的有限元数据。
// - expected：本包固定ASCII名称或类型。
// 返回：字节长度与不区分大小写均一致才true，不改写实际schema。
func migrationHistoryNameEqual(actual, expected string) bool {
	return len(actual) == len(expected) && strings.EqualFold(actual, expected)
}

// stopMigrationHistoryAuthority 业务作用：历史快照的物理事务或策略失证时先保护原连接及来源，未知责任不能通过换连接继续业务。
// 参数说明：
// - connection：本次实际保活的原物理连接状态。
// 返回：永久停止本次原权威的新业务准入；真实原生关闭仍等待原活动及维护frame退出。
func stopMigrationHistoryAuthority(connection *connectionState) {
	connection.stop()
	if connection.file.pool != nil {
		connection.file.pool.stop()
	}
}
