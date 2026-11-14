package natxsqlite

import (
	"context"
	"crypto/sha512"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"nasa/nalog"
	core "nasa/namigrate-core"
)

const MaxMigrationSQLBytes = 1 << 20
const MaxMigrationDescriptionBytes = 1024
const MaxMigrationBatchBytes = 16 << 20

var ErrMigrationBatch = errors.New("natx-sqlite: invalid migration batch")
var ErrMigrationOptions = errors.New("natx-sqlite: invalid migration execution budget")
var ErrMigrationPrefix = errors.New("natx-sqlite: migration history is not a prefix")
var ErrMigrationForeignKey = errors.New("natx-sqlite: migration foreign key check rejected")
var ErrMigrationScriptAuthority = errors.New("natx-sqlite: migration script authority rejected")
var migrationFault nalog.EventGate

type MigrationDefinition struct {
	Version     int64
	Description string
	SQL         string
}

// MigrationBatch仅保留冻结的有序事务脚本，不持有数据源或实际执行权。
type MigrationBatch struct {
	state *migrationBatchState
}

type migrationBatchState struct {
	scripts []migrationDefinition
}

type migrationDefinition struct {
	version     int64
	description string
	sql         string
	checksum    [48]byte
}

type MigrationRunOptions struct {
	Apply            bool
	Disabled         bool
	LockTimeout      time.Duration
	ExecutionTimeout time.Duration
}

type MigrationRunReport struct {
	Embedded  int
	Applied   int
	Committed bool
}

// MigrationRunError保留真实物理阶段；Committed为true的错误不得触发脚本重放。
type MigrationRunError struct {
	Begun           bool
	MayHaveChanged  bool
	CommitAttempted bool
	Committed       bool
	RolledBack      bool
	NativeCode      int32
	cause           error
}

type migrationEffects struct {
	begun           atomic.Bool
	written         atomic.Bool
	commitAttempted atomic.Bool
	committed       atomic.Bool
	rolledBack      atomic.Bool
}

type migrationBatchRequest struct {
	batch             *migrationBatchState
	options           MigrationRunOptions
	lockDeadline      time.Time
	executionDeadline time.Time
	report            MigrationRunReport
	effects           migrationEffects
}

type migrationBackend interface {
	// migrate 业务作用：在同一独占物理事务内比较完整历史、执行受限脚本并共同提交历史，不向业务传播内部写权限。
	// 参数说明：
	// - request：原冻结整批声明、固定预算及真实阶段位置。
	// - budget：原Source总期限、取消和原生连接身份。
	// - effects：原生完整收口与首个查询故障码。
	// 返回：实际校验回滚或应用提交后成功；失败保留真实阶段，未知物理结果先停止原权威，不重放。
	migrate(request *migrationBatchRequest, budget statementBudget, effects *checkpointState) error
}

// NewMigrationBatch 业务作用：在任何宿主或数据库动作前冻结有界正序脚本，并以原文SHA384固定其SQLx身份。
// 参数说明：
// - definitions：最多1024个严格递增正版本，描述1至1024字节、SQL1至1MiB且总SQL不超过16MiB；文本须UTF8无NUL，调用期间须稳定。
// 返回：包括空批次的不可变声明；非法输入拒绝，不接受外部摘要或非事务声明，不解析或执行SQL。
func NewMigrationBatch(definitions []MigrationDefinition) (*MigrationBatch, error) {
	if len(definitions) > MaxMigrationHistoryRecords {
		return nil, ErrMigrationBatch
	}
	scripts := make([]migrationDefinition, 0, len(definitions))
	bytes := 0
	var previous int64
	for _, definition := range definitions {
		if definition.Version <= previous || len(definition.Description) < 1 || len(definition.Description) > MaxMigrationDescriptionBytes || len(definition.SQL) < 1 || len(definition.SQL) > MaxMigrationSQLBytes || len(definition.SQL) > MaxMigrationBatchBytes-bytes || !utf8.ValidString(definition.Description) || !utf8.ValidString(definition.SQL) || strings.IndexByte(definition.Description, 0) >= 0 || strings.IndexByte(definition.SQL, 0) >= 0 {
			return nil, ErrMigrationBatch
		}
		previous = definition.Version
		bytes += len(definition.SQL)
		scripts = append(scripts, migrationDefinition{
			version:     definition.Version,
			description: strings.Clone(definition.Description),
			sql:         strings.Clone(definition.SQL),
			checksum:    sha512.Sum384([]byte(definition.SQL)),
		})
	}
	return &MigrationBatch{state: &migrationBatchState{scripts: scripts}}, nil
}

// DefaultMigrationRunOptions 业务作用：提供明确的迁移锁等待和整批执行上限，默认只验证不应用。
// 参数说明: 无。
// 返回：30秒锁等待与30秒执行候选；原Source总期限和父context仍可进一步收紧。
func DefaultMigrationRunOptions() MigrationRunOptions {
	return MigrationRunOptions{
		LockTimeout:      30 * time.Second,
		ExecutionTimeout: 30 * time.Second,
	}
}

// RunMigrations 业务作用：在原Source维护门及同一物理事务中验证或应用整批迁移，使业务DDL与SQLx历史共同提交。
// 参数说明：
// - ctx：独立原预算，任何业务借用或SQL事务域拒绝并保留原域失败。
// - batch：原已冻结批次，公开句柄在宿主方法前固定；脚本只取得业务DDL/DML权限，不取得历史或事务控制权。
// - options：Apply选择IMMEDIATE且需要可写来源，验证使用DEFERRED；Disabled只跳过数据库，不能同时Apply；两个时长各1毫秒至1小时，执行预算从确认BEGIN后开始。
// 返回：有效Disabled无物理连接报告、验证真实回滚或应用确认提交后的完整报告；失败无部分报告，MigrationRunError保留提交事实，取消不跳过真实清理。
func (s *DataSource) RunMigrations(ctx context.Context, batch *MigrationBatch, options MigrationRunOptions) (*MigrationRunReport, error) {
	var source *dataSourceState
	if s != nil {
		source = s.state
	}
	request := &migrationBatchRequest{options: options}
	if batch != nil {
		request.batch = batch.state
	}
	_, err := (&DataSourceOwner{state: source}).maintain(ctx, CheckpointPassive, nil, nil, nil, request)
	if err != nil {
		code := int32(0)
		if failure, ok := err.(*CheckpointError); ok {
			err, code = failure.cause, failure.NativeCode
		}
		return nil, &MigrationRunError{
			Begun:           request.effects.begun.Load(),
			MayHaveChanged:  request.effects.written.Load(),
			CommitAttempted: request.effects.commitAttempted.Load(),
			Committed:       request.effects.committed.Load(),
			RolledBack:      request.effects.rolledBack.Load(),
			NativeCode:      code,
			cause:           err,
		}
	}
	return &request.report, nil
}

// checkMigrationPrefix 业务作用：先按核心dirty、drift、extra顺序核对历史，再要求已执行项构成冻结计划连续前缀。
// 参数说明：
// - batch：原冻结完整脚本身份。
// - history：同一原生迁移事务内核验的完整历史。
// - apply：验证模式须同时拒绝pending，应用模式才允许连续接续。
// 返回：可接续的既有条数；失败不授予任何脚本或历史写入权。
func checkMigrationPrefix(batch *migrationBatchState, history *MigrationHistory, apply bool) (int, error) {
	embedded := make([]core.EmbeddedMigration, len(batch.scripts))
	for index, script := range batch.scripts {
		embedded[index] = core.EmbeddedMigration{
			Version:       script.version,
			Checksum:      script.checksum[:],
			Transactional: true,
		}
	}
	applied := make([]core.AppliedMigration, len(history.Records))
	for index, record := range history.Records {
		applied[index] = core.AppliedMigration{
			Version:  record.Version,
			Checksum: record.Checksum[:],
			Success:  record.Success,
		}
	}
	comparison, err := core.CompareMigrations(embedded, applied)
	if err != nil {
		return 0, err
	}
	if err := comparison.EnsureApplicable(false); err != nil {
		return 0, err
	}
	for index, record := range history.Records {
		// 较新历史不能授权回插旧脚本，即使集合比较只发现pending也必须拒绝。
		if index >= len(batch.scripts) || record.Version != batch.scripts[index].version {
			return 0, ErrMigrationPrefix
		}
	}
	if !apply {
		if err := comparison.EnsureValid(false); err != nil {
			return 0, err
		}
	}
	return len(history.Records), nil
}

// observeMigration 业务作用：按真实提交/回滚阶段记录整批迁移终态，固定来源限频且不展开SQL、版本、摘要或任意错误材料。
// 参数说明：
// - sourceID：原来源固定身份。
// - request：原批次及真实原生阶段。
// - cause：框架错误或取消，不遍历宿主方法。
// - returned：维护正文是否正常返回。
// 返回：完整成功INFO、取消DEBUG、资格/容量/预算WARN，其余ERROR；提交事实在失败日志中保留，IO不持控制锁。
func observeMigration(sourceID uint64, request *migrationBatchRequest, cause error, returned bool) {
	if returned && cause == nil {
		fileLogger.Info("SQLite migration batch completed", "operation", "migration_completed", "source_id", sourceID, "apply", request.options.Apply, "disabled", request.options.Disabled, "embedded", request.report.Embedded, "applied", request.report.Applied, "committed", request.effects.committed.Load())
		if decision := migrationFault.Recovery(); decision.Emit {
			fileLogger.Info("SQLite subsequent migration completed", "operation", "migration_recovered", "source_id", sourceID, "suppressed", decision.Suppressed)
		}
		return
	}
	level := slog.LevelError
	if cause == context.Canceled {
		level = slog.LevelDebug
	} else if cause == context.DeadlineExceeded || cause == ErrMigrationBatch || cause == ErrMigrationOptions || cause == ErrBorrowScope || cause == ErrBorrowClosed || cause == ErrStatementBusy || cause == ErrStatementAuthority || cause == ErrMigrationScriptAuthority || cause == ErrDataSourceClosed || cause == ErrDataSourceAcquire || cause == ErrDataSourceCapacity || cause == ErrDataSourceOptions {
		level = slog.LevelWarn
	}
	if decision := migrationFault.Failure(); decision.Emit {
		fileLogger.Log(context.Background(), level, "SQLite migration batch rejected", "operation", "migration_rejected", "source_id", sourceID, "begun", request.effects.begun.Load(), "may_have_changed", request.effects.written.Load(), "commit_attempted", request.effects.commitAttempted.Load(), "committed", request.effects.committed.Load(), "rolled_back", request.effects.rolledBack.Load(), "suppressed", decision.Suppressed)
	}
}

// Error 业务作用：默认迁移错误不泄露SQL、路径、历史或宿主材料。
// 参数说明: 无。
// 返回：固定摘要；真实物理阶段须显式读取字段。
func (e *MigrationRunError) Error() string {
	return "natx-sqlite: migration batch failed"
}

// String 业务作用：迁移错误的值副本不展开原生或宿主错误材料。
// 参数说明: 无。
// 返回：固定错误摘要，物理阶段仍须显式读取字段。
func (e MigrationRunError) String() string {
	return "natx-sqlite: migration batch failed"
}

// GoString 业务作用：值或指针的详细格式保持迁移材料封闭。
// 参数说明: 无。
// 返回：固定错误摘要。
func (e MigrationRunError) GoString() string {
	return e.String()
}

// LogValue 业务作用：结构日志不隐式遍历迁移错误或材料。
// 参数说明: 无。
// 返回：固定摘要。
func (e *MigrationRunError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// Unwrap 业务作用：让显式业务判断固定迁移或取消类别，不根据错误正文猜测提交。
// 参数说明: 无。
// 返回：原固定原因；nil接收者为nil。
func (e *MigrationRunError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// String 业务作用：默认批次格式不展开受信脚本和历史身份。
// 参数说明: 无。
// 返回：固定类型摘要，不代表已执行。
func (b MigrationBatch) String() string {
	return "natx-sqlite.MigrationBatch"
}

// GoString 业务作用：详细批次格式同样不展开内部材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (b MigrationBatch) GoString() string {
	return b.String()
}
