package natxsqlite

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

const MaxMigrationHistoryRecords = 1024
const migrationHistoryLayoutSQL = "PRAGMA main.table_xinfo('_sqlx_migrations')"

var ErrMigrationHistory = errors.New("natx-sqlite: migration history rejected")
var ErrMigrationHistoryOptions = errors.New("natx-sqlite: invalid migration history budget")
var ErrMigrationHistoryCapacity = errors.New("natx-sqlite: migration history capacity exceeded")
var migrationHistoryFault nalog.EventGate

type MigrationHistoryOptions struct {
	MaxRecords int
}

type MigrationRecord struct {
	Version  int64
	Checksum [48]byte
	Success  bool
}

// MigrationHistory仅表达同一只读快照内已核验的SQLx历史，不保留原事务或授予后续迁移执行权。
type MigrationHistory struct {
	Exists  bool
	Records []MigrationRecord
}

type MigrationHistoryError struct {
	Completed  bool
	NativeCode int32
	cause      error
}

type migrationHistoryRequest struct {
	maximum int
	report  MigrationHistory
}

type migrationHistoryBackend interface {
	// migrationHistory 业务作用：在原生独占窗口的同一只读事务内核验并读取SQLx历史，返回前确认回滚和安全策略恢复。
	// 参数说明：
	// - maximum：原固定历史条数上限，已核对为1至1024。
	// - budget：原Source总期限、取消及真实原生身份。
	// - effects：本次完整原生读取与收口证据，不作为业务SQL执行计数。
	// 返回：完整独立快照或固定拒绝；失败无部分历史，回滚未确认停止原来源，不重放读取或开放业务权限。
	migrationHistory(maximum int, budget statementBudget, effects *checkpointState) (*MigrationHistory, error)
}

// DefaultMigrationHistoryOptions 业务作用：为SQLx历史读取提供明确有界的条数声明，不默认开放无界数据库扫描结果。
// 参数说明: 无。
// 返回：最多1024条，仍受原Source总期限与固定元数据复制预算核对，不创建数据库或维护任务。
func DefaultMigrationHistoryOptions() MigrationHistoryOptions {
	return MigrationHistoryOptions{MaxRecords: MaxMigrationHistoryRecords}
}

// ReadMigrationHistory 业务作用：在原Source维护互斥与真实只读事务内核验SQLx历史布局和数据，避免不同查询拼成不一致快照。
// 参数说明：
// - ctx：独立取消与期限；业务借用、环境事务及其它后端SQL域拒绝并保留原域失败。
// - options：MaxRecords为1至1024，原值在任何宿主方法前固定；不按请求更换表名或PRAGMA。
// 返回：缺表时Exists=false，有表时完整有序记录；失败无部分报告，真实ROLLBACK、策略恢复及Source终态结束前不归还责任，快照不授Apply权。
func (s *DataSource) ReadMigrationHistory(ctx context.Context, options MigrationHistoryOptions) (*MigrationHistory, error) {
	var state *dataSourceState
	if s != nil {
		state = s.state
	}
	request := &migrationHistoryRequest{maximum: options.MaxRecords}
	_, err := (&DataSourceOwner{state: state}).maintain(ctx, CheckpointPassive, nil, nil, request, nil)
	if failure, ok := err.(*CheckpointError); ok {
		return nil, &MigrationHistoryError{
			Completed:  failure.Completed,
			NativeCode: failure.NativeCode,
			cause:      failure.cause,
		}
	}
	if err != nil {
		return nil, err
	}
	return &request.report, nil
}

// observeMigrationHistory 业务作用：用固定来源记录历史读取完成、容量/资格拒绝及历史失证，诊断不展开版本、摘要或schema材料。
// 参数说明：
// - sourceID：原来源进程身份。
// - request：原固定预算及已经完整读取的私有报告。
// - cause：固定框架拒绝或取消，不调用任意错误方法。
// - completed：整个维护正文是否正常成功，不把等待取消当成实际收口。
// 返回：完整成功INFO，取消DEBUG，期限/资格/容量WARN，其余ERROR；抑制和恢复有界且无控制锁IO。
func observeMigrationHistory(sourceID uint64, request *migrationHistoryRequest, cause error, completed bool) {
	if completed && cause == nil {
		fileLogger.Info("SQLite migration history observed", "operation", "migration_history_observed", "source_id", sourceID, "exists", request.report.Exists, "records", len(request.report.Records))
		if decision := migrationHistoryFault.Recovery(); decision.Emit {
			fileLogger.Info("SQLite subsequent migration history observed", "operation", "migration_history_recovered", "source_id", sourceID, "suppressed", decision.Suppressed)
		}
		return
	}
	level := slog.LevelError
	if cause == context.Canceled {
		level = slog.LevelDebug
	} else if cause == context.DeadlineExceeded || cause == ErrBorrowScope || cause == ErrBorrowClosed || cause == ErrConnectionClosed || cause == ErrStatementBusy || cause == ErrDataSourceOptions || cause == ErrDataSourceAcquire || cause == ErrDataSourceClosed || cause == ErrDataSourceCapacity || cause == ErrMigrationHistoryOptions || cause == ErrMigrationHistoryCapacity {
		level = slog.LevelWarn
	}
	if decision := migrationHistoryFault.Failure(); decision.Emit {
		fileLogger.Log(context.Background(), level, "SQLite migration history rejected", "operation", "migration_history_rejected", "source_id", sourceID, "suppressed", decision.Suppressed)
	}
}

// Error 业务作用：默认历史错误不展开数据库文件、schema、版本或原错误材料。
// 参数说明: 无。
// 返回：固定摘要，原生是否完整收口由Completed单独表达。
func (e *MigrationHistoryError) Error() string {
	return "natx-sqlite: migration history failed"
}

// GoString 业务作用：调试格式同样保持历史材料封闭。
// 参数说明: 无。
// 返回：固定摘要。
func (e *MigrationHistoryError) GoString() string {
	return e.Error()
}

// LogValue 业务作用：日志不自动遍历历史错误或数据库材料。
// 参数说明: 无。
// 返回：固定摘要值。
func (e *MigrationHistoryError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// Unwrap 业务作用：让业务显式识别原固定历史、资格或取消类别，默认诊断不遍历原因。
// 参数说明: 无。
// 返回：原原因；nil接收者返回nil，不代表读取成功。
func (e *MigrationHistoryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// String 业务作用：默认历史快照格式化不展开业务版本或checksum。
// 参数说明: 无。
// 返回：固定类型摘要，不代表数据库当前仍一致。
func (h MigrationHistory) String() string {
	return "natx-sqlite.MigrationHistory"
}

// GoString 业务作用：详细格式同样不展开历史内容。
// 参数说明: 无。
// 返回：固定类型摘要。
func (h MigrationHistory) GoString() string {
	return h.String()
}

// LogValue 业务作用：结构日志不隐式输出历史身份材料。
// 参数说明: 无。
// 返回：固定摘要。
func (h MigrationHistory) LogValue() slog.Value {
	return slog.StringValue(h.String())
}
