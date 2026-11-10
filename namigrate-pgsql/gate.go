// Package namigrate_pgsql 提供绑定原生PostgreSQL独占会话的迁移门禁、事务应用与有完成证据的非事务应用。
package namigrate_pgsql

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"nasa/nalog"
	core "nasa/namigrate-core"
	"nasa/natx"
)

var ErrInvalid = errors.New("namigrate-pgsql: invalid PostgreSQL gate declaration")
var ErrBusy = errors.New("namigrate-pgsql: PostgreSQL gate already active")
var ErrApplyUnsupported = errors.New("namigrate-pgsql: PostgreSQL apply execution unavailable")
var ErrAuthority = errors.New("namigrate-pgsql: session lock authority unconfirmed")

type SessionTopology uint8

const (
	DirectSession SessionTopology = iota + 1
	SessionPool
)

type PostgreSQLMigrationGateConfig struct {
	Source      *natx.Source
	Settings    *core.MigrationSettings
	Embedded    []core.EmbeddedMigration
	Scripts     []*MigrationScript
	Evidence    []NonTransactionalEvidenceConfig
	IgnoreExtra bool
	Schema      string
	Topology    SessionTopology
}

// PostgreSQLMigrationGate的值副本共享一个执行位，不拥有来源池或业务开放权。
type PostgreSQLMigrationGate struct {
	state *pgsqlGateState
}

type pgsqlGateState struct {
	source        natx.Source
	identity      natx.SourceIdentity
	mode          core.MigrationMode
	embedded      []core.EmbeddedMigration
	scripts       []MigrationScriptSnapshot
	evidence      map[int64]NonTransactionalEvidenceConfig
	ignoreExtra   bool
	schema        string
	lockTimeoutMS uint64
	active        atomic.Bool
	faults        [5]nalog.EventGate
}

// NewPostgreSQLMigrationGate 业务作用：冻结迁移门禁和原PostgreSQL来源，避免启动期间候选修改改变历史裁决。
// 参数说明：
// - ctx：独立准备预算，已有SQL作用域拒绝并撤销原提交资格。
// - config：已准备原生来源、模式、schema及互斥的元数据或真实脚本；非事务脚本须另绑定完成证据。
// 返回：显式门禁；非法来源或声明拒绝，不取池、执行DDL、启动后台任务或关闭宿主资源。
func NewPostgreSQLMigrationGate(ctx context.Context, config PostgreSQLMigrationGateConfig) (*PostgreSQLMigrationGate, error) {
	if err := natx.RequireIndependentContext(ctx); err != nil {
		observePreparation(ctx, false)
		return nil, backend(err)
	}
	settings := config.Settings.Snapshot()
	if config.Source == nil || !settings.Valid {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	if !validSchema(config.Schema) {
		observePreparation(ctx, false)
		return nil, migrationError(core.InvalidSchema)
	}
	if config.Topology != DirectSession && config.Topology != SessionPool {
		// 会话锁不能依靠事务级代理维持权威，必须由宿主明确声明直连或session affinity。
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || (identity.Driver != "github.com/lib/pq.Driver" && identity.Driver != "github.com/jackc/pgx/v5/stdlib.Driver") {
		// 未证明原生会话来源时不建立门禁，池名称相同不能代替驱动及代际证据。
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	if settings.Mode == core.Apply && len(config.Embedded) != 0 {
		observePreparation(ctx, false)
		return nil, ErrApplyUnsupported
	}
	embedded, scripts, err := freezeInputs(config.Embedded, config.Scripts)
	if err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	evidence, err := freezeEvidence(scripts, config.Evidence)
	if err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	state := &pgsqlGateState{
		source:        *config.Source,
		identity:      identity,
		mode:          settings.Mode,
		embedded:      embedded,
		ignoreExtra:   config.IgnoreExtra,
		schema:        strings.Clone(config.Schema),
		lockTimeoutMS: settings.LockTimeoutMS,
	}
	if settings.Mode == core.Apply {
		state.scripts = scripts
		state.evidence = evidence
	}
	observePreparation(ctx, true)
	gateLogger.InfoContext(ctx, "PostgreSQL migration gate prepared", "operation", "prepared", "mode", settings.Mode.String(), "embedded", len(embedded))
	if err := ctx.Err(); err != nil {
		return nil, backend(err)
	}
	return &PostgreSQLMigrationGate{state: state}, nil
}

// Run 业务作用：在业务开放前持原会话锁核对历史，并按显式Apply声明执行脚本及发布已确认完成事实。
// 参数说明：
// - ctx：取池、查询、真实行关闭、物理退役与日志共用的原取消及期限，不得携带SQL作用域。
// 返回：Validate或Disabled摘要；Apply失败可保留此前已确认应用下界，必须先检查错误，提交未知不能解释为已经回滚。
func (g *PostgreSQLMigrationGate) Run(ctx context.Context) (report core.MigrationReport, err error) {
	started := time.Now()
	if g == nil || g.state == nil {
		if cause := natx.RequireIndependentContext(ctx); cause != nil {
			return report, backend(cause)
		}
		return report, ErrInvalid
	}
	s := g.state
	accepted, category := false, 0
	err = natx.ErrSessionInterrupted
	defer func() {
		if accepted {
			defer s.active.Store(false)
		}
		s.observe(ctx, err, category, report)
	}()
	// 原业务事务不能忽略独立门禁拒绝后继续提交；保护由原作用域在日志之前锁存。
	if cause := natx.RequireIndependentContext(ctx); cause != nil {
		if cause == context.Canceled || cause == context.DeadlineExceeded {
			category = 2
		}
		return report, backend(cause)
	}
	if !s.active.CompareAndSwap(false, true) {
		category = 1
		return report, backend(ErrBusy)
	}
	accepted = true
	if s.mode == core.Disabled {
		return core.MigrationReport{
			Mode:     core.Disabled,
			Embedded: len(s.embedded),
		}, nil
	}
	var verdict error
	var executionFailure *core.MigrationError
	budget := newLockBudget(ctx, started, s.lockTimeoutMS)
	defer budget.cancel()
	defer budget.finish()
	err = s.source.WithSession(budget.ctx, func(scopeCtx context.Context, session *natx.Session) error {
		database, pid, cause := sessionIdentity(session, s.schema)
		if cause != nil {
			if known, ok := cause.(*core.MigrationError); ok {
				verdict = known
				return nil
			}
			return cause
		}
		key := advisoryLockKey(database, s.schema)
		if cause := acquireLock(scopeCtx, session, key, pid); cause != nil {
			return cause
		}
		// 同会话取锁已确认后停止附加期限，后续历史查询只受原父预算约束，不刷新父期限。
		if budget.finish() || scopeCtx.Err() != nil {
			return ErrAuthority
		}
		gateLogger.InfoContext(ctx, "PostgreSQL migration session lock acquired", "operation", "locked")
		applied, cause := readApplied(session, s.schema)
		if cause != nil {
			if known, ok := cause.(*core.MigrationError); ok {
				verdict = known
			} else {
				return cause
			}
		}
		if verdict == nil {
			comparison, cause := core.CompareMigrations(s.embedded, applied)
			if cause != nil {
				verdict = cause
			} else {
				if s.mode == core.Apply {
					verdict = comparison.EnsureApplicable(s.ignoreExtra)
					if verdict == nil {
						if cause := s.applyScripts(scopeCtx, session, database, key, pid, comparison, &report, budget.cancel); cause != nil {
							if known, ok := cause.(*core.MigrationError); ok {
								executionFailure = known
							}
							return cause
						}
					}
				} else {
					verdict = comparison.EnsureValid(s.ignoreExtra)
				}
			}
		}
		var released bool
		var actualPID int64
		// 只有原backend确认释放才允许门禁成功；失败或取消不再发补偿SQL，原Source始终退役物理连接兜底。
		if cause := session.Scan("SELECT pg_catalog.pg_advisory_unlock($1),pg_catalog.pg_backend_pid()", []any{key}, &released, &actualPID); cause != nil {
			return cause
		}
		if !released || actualPID != pid {
			return ErrAuthority
		}
		gateLogger.InfoContext(ctx, "PostgreSQL migration session lock released", "operation", "unlocked")
		// 只读裁决与物理清理分开确认；门禁拒绝不能掩盖首次Close失败或提前归还执行位。
		return nil
	})
	if budget.finish() {
		category = 3
		failure, _ := core.NewMigrationError(core.MigrationErrorDetails{
			Kind:      core.LockTimeout,
			TimeoutMS: s.lockTimeoutMS,
		}, err)
		return report, failure
	}
	if err != nil {
		if executionFailure != nil {
			if executionFailure.Kind() == core.NonTransactionalTimeout {
				category = 4
			}
			failure, _ := core.NewMigrationError(executionFailure.Details(), err)
			return report, failure
		}
		if ctx.Err() != nil {
			category = 2
		}
		return report, backend(err)
	}
	if cause := ctx.Err(); cause != nil {
		category = 2
		return report, backend(cause)
	}
	if verdict != nil {
		return report, verdict
	}
	if s.mode == core.Apply {
		return report, nil
	}
	return core.MigrationReport{
		Mode:     core.Validate,
		Embedded: len(s.embedded),
	}, nil
}

// backend 业务作用：保留原会话失败供显式核对，默认诊断不展开SQL、连接材料或任意原错误。
// 参数说明：
// - cause：未经格式化的原失败。
// 返回：稳定Backend分类，不遍历原错误方法或推断提交、取消和关闭结果。
func backend(cause error) error {
	err, _ := core.NewMigrationError(core.MigrationErrorDetails{Kind: core.Backend}, cause)
	return err
}

// migrationError 业务作用：为无版本的元数据或容量拒绝创建固定安全门禁事实。
// 参数说明：
// - kind：InvalidMetadata或Capacity的已知封闭类别。
// 返回：不携带原数据库材料的稳定错误。
func migrationError(kind core.MigrationErrorKind) error {
	err, _ := core.NewMigrationError(core.MigrationErrorDetails{Kind: kind}, nil)
	return err
}

// SourceIdentity 业务作用：让宿主核对门禁借用的原生来源，不暴露连接池或转移关闭权。
// 参数说明: 无。
// 返回：冻结来源代际；空门禁返回零描述。
func (g *PostgreSQLMigrationGate) SourceIdentity() natx.SourceIdentity {
	if g == nil || g.state == nil {
		return natx.SourceIdentity{}
	}
	return g.state.identity
}

// InFlight 业务作用：观察包含物理关闭与最终日志的真实门禁责任，不以context取消提前归零。
// 参数说明: 无。
// 返回：共享执行位仍占用时为1，否则为0。
func (g *PostgreSQLMigrationGate) InFlight() int {
	if g != nil && g.state != nil && g.state.active.Load() {
		return 1
	}
	return 0
}

// String 业务作用：默认诊断不展开SQL来源、历史摘要或宿主声明。
// 参数说明: 无。
// 返回：固定门禁类型摘要。
func (g PostgreSQLMigrationGate) String() string {
	return "namigrate_pgsql.PostgreSQLMigrationGate"
}

// GoString 业务作用：详细格式化同样保护原数据库与迁移材料。
// 参数说明: 无。
// 返回：固定门禁类型摘要。
func (g PostgreSQLMigrationGate) GoString() string {
	return g.String()
}
