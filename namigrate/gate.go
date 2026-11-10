// Package namigrate 提供绑定原生MySQL独占会话的迁移启动门禁、历史核验与显式脚本应用。
package namigrate

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"sync/atomic"
	"time"

	"nasa/nalog"
	core "nasa/namigrate-core"
	"nasa/natx"
)

var ErrInvalid = errors.New("namigrate: invalid migration declaration")
var ErrBusy = errors.New("namigrate: MySQL gate already active")
var ErrApplyUnsupported = errors.New("namigrate: MySQL apply execution unavailable")
var ErrNonTransactionalUnsupported = errors.New("namigrate: MySQL nontransactional execution declaration unsupported")

type MySQLMigrationGateConfig struct {
	Source      *natx.Source
	Settings    *core.MigrationSettings
	Embedded    []core.EmbeddedMigration
	Scripts     []*MigrationScript
	IgnoreExtra bool
}

// MySQLMigrationGate的值副本共享一个执行位，不拥有来源池或业务开放权。
type MySQLMigrationGate struct {
	state *mysqlGateState
}

type mysqlGateState struct {
	source        natx.Source
	identity      natx.SourceIdentity
	mode          core.MigrationMode
	embedded      []core.EmbeddedMigration
	ignoreExtra   bool
	scripts       []MigrationScript
	lockTimeoutMS uint64
	active        atomic.Bool
	faults        [4]nalog.EventGate
}

// NewMySQLMigrationGate 业务作用：冻结迁移门禁和原MySQL来源，避免启动期间候选修改改变历史裁决。
// 参数说明：
// - ctx：独立准备预算，已有SQL作用域拒绝并撤销原提交资格。
// - config：已准备原生来源、冻结模式及互斥的Embedded或Scripts，Apply不能使用只有元数据的Embedded。
// 返回：显式门禁；非法来源或声明拒绝，不取池、执行DDL、启动后台任务或关闭宿主资源。
func NewMySQLMigrationGate(ctx context.Context, config MySQLMigrationGateConfig) (*MySQLMigrationGate, error) {
	if err := natx.RequireIndependentContext(ctx); err != nil {
		observePreparation(ctx, false)
		return nil, backend(err)
	}
	settings := config.Settings.Snapshot()
	if config.Source == nil || !settings.Valid {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || identity.Driver != "github.com/go-sql-driver/mysql.MySQLDriver" {
		// 未证明原生会话来源时不建立门禁，池名称相同不能代替驱动及代际证据。
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	if settings.Mode == core.Apply && len(config.Embedded) != 0 {
		observePreparation(ctx, false)
		return nil, ErrApplyUnsupported
	}
	embedded, err := migrationInputs(config.Embedded, config.Scripts)
	if err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	state := &mysqlGateState{
		source:        *config.Source,
		identity:      identity,
		mode:          settings.Mode,
		embedded:      embedded,
		ignoreExtra:   config.IgnoreExtra,
		lockTimeoutMS: settings.LockTimeoutMS,
	}
	if settings.Mode == core.Apply {
		state.scripts = make([]MigrationScript, len(config.Scripts))
		for i, script := range config.Scripts {
			if script.state.nonTransactional {
				// 本后端按SQLx普通包装维护dirty与提交事实，不能把该包装当作已经提供无事务执行合同。
				observePreparation(ctx, false)
				return nil, ErrNonTransactionalUnsupported
			}
			state.scripts[i] = *script
		}
		sort.Slice(state.scripts, func(i, j int) bool {
			return state.scripts[i].state.version < state.scripts[j].state.version
		})
	}
	observePreparation(ctx, true)
	gateLogger.InfoContext(ctx, "MySQL migration gate prepared", "operation", "prepared", "mode", settings.Mode.String(), "embedded", len(embedded))
	if err := ctx.Err(); err != nil {
		return nil, backend(err)
	}
	return &MySQLMigrationGate{state: state}, nil
}

// Run 业务作用：在业务开放前核对迁移历史，Apply只在原会话锁内执行真实脚本并记录已确认提交。
// 参数说明：
// - ctx：取池、查询、真实行关闭、物理退役与日志共用的原取消及期限，不得携带SQL作用域。
// 返回：Validate或Disabled摘要；Apply失败可保留此前已确认应用下界，必须先检查错误，取消或超时不能证明DDL已回滚。
func (g *MySQLMigrationGate) Run(ctx context.Context) (report core.MigrationReport, err error) {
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
	if s.mode == core.Apply {
		err, category = s.apply(ctx, started, &report)
		return report, err
	}
	var verdict error
	err = s.source.WithSession(ctx, func(scopeCtx context.Context, session *natx.Session) error {
		applied, cause := readApplied(session)
		if cause != nil {
			if known, ok := cause.(*core.MigrationError); ok {
				verdict = known
				return nil
			}
			return cause
		}
		comparison, cause := core.CompareMigrations(s.embedded, applied)
		if cause != nil {
			verdict = cause
			return nil
		}
		verdict = comparison.EnsureValid(s.ignoreExtra)
		// 只读裁决与物理清理分开确认；门禁拒绝不能掩盖首次Close失败或提前归还执行位。
		return nil
	})
	if err != nil {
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
	return core.MigrationReport{
		Mode:     core.Validate,
		Embedded: len(s.embedded),
	}, nil
}

const catalogQuery = `SELECT
CASE WHEN OCTET_LENGTH(CAST(version AS CHAR)) <= 20 THEN version ELSE NULL END,
CASE WHEN OCTET_LENGTH(checksum) BETWEEN 1 AND 128 THEN checksum ELSE NULL END,
CASE WHEN OCTET_LENGTH(CAST(success AS CHAR)) = 1 AND success IN (0, 1) THEN success ELSE NULL END
FROM _sqlx_migrations ORDER BY version LIMIT 16385`

// readApplied 业务作用：只读原会话当前数据库的SQLx历史，限制物化行数和字段字节，缺表保持首次启动语义。
// 参数说明：
// - session：原来源负责实际关闭的独占物理会话，不允许替换连接或执行其它SQL副作用。
// 返回：有界历史或稳定失败；视图、无默认库、非autocommit、非法字段及超限均拒绝，不创建catalog。
func readApplied(session *natx.Session) ([]core.AppliedMigration, error) {
	var database sql.NullString
	var autocommit int
	if err := session.Scan("SELECT DATABASE(),@@autocommit", nil, &database, &autocommit); err != nil {
		return nil, err
	}
	if !database.Valid || database.String == "" || autocommit != 1 {
		// 隐式事务会使历史成为未确认快照；没有明确数据库也不能批准随后业务使用另一个目标。
		return nil, migrationError(core.InvalidMetadata)
	}
	var tables, baseTables int
	if err := session.Scan("SELECT COUNT(*),COALESCE(SUM(TABLE_TYPE='BASE TABLE'),0) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='_sqlx_migrations'", nil, &tables, &baseTables); err != nil {
		return nil, err
	}
	if tables == 0 {
		return nil, nil
	}
	if tables != 1 || baseTables != 1 {
		// 视图不能代替原catalog的执行事实，额外对象也不能通过名称相似取得同一身份。
		return nil, migrationError(core.InvalidMetadata)
	}
	applied := make([]core.AppliedMigration, 0)
	metadataBytes := 0
	var verdict error
	err := session.Query(catalogQuery, nil, func(rows *sql.Rows) error {
		for rows.Next() {
			if len(applied) == core.MaxMigrations {
				verdict = migrationError(core.Capacity)
				return nil
			}
			var version sql.NullInt64
			var checksum []byte
			var success sql.NullBool
			if err := rows.Scan(&version, &checksum, &success); err != nil {
				return err
			}
			if !version.Valid || !success.Valid || len(checksum) == 0 || len(checksum) > core.MaxChecksumBytes {
				verdict = migrationError(core.InvalidMetadata)
				return nil
			}
			metadataBytes += 32 + len(checksum)
			if metadataBytes > core.MaxMetadataBytes {
				verdict = migrationError(core.Capacity)
				return nil
			}
			applied = append(applied, core.AppliedMigration{
				Version:  version.Int64,
				Checksum: checksum,
				Success:  success.Bool,
			})
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return applied, verdict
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
func (g *MySQLMigrationGate) SourceIdentity() natx.SourceIdentity {
	if g == nil || g.state == nil {
		return natx.SourceIdentity{}
	}
	return g.state.identity
}

// InFlight 业务作用：观察包含物理关闭与最终日志的真实门禁责任，不以context取消提前归零。
// 参数说明: 无。
// 返回：共享执行位仍占用时为1，否则为0。
func (g *MySQLMigrationGate) InFlight() int {
	if g != nil && g.state != nil && g.state.active.Load() {
		return 1
	}
	return 0
}

// String 业务作用：默认诊断不展开SQL来源、历史摘要或宿主声明。
// 参数说明: 无。
// 返回：固定门禁类型摘要。
func (g MySQLMigrationGate) String() string {
	return "namigrate.MySQLMigrationGate"
}

// GoString 业务作用：详细格式化同样保护原数据库与迁移材料。
// 参数说明: 无。
// 返回：固定门禁类型摘要。
func (g MySQLMigrationGate) GoString() string {
	return g.String()
}
