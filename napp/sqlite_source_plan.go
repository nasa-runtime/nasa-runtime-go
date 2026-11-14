package napp

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"time"

	"nasa/nalog"
	core "nasa/namigrate-core"
	"nasa/naml"
	sqlite "nasa/natx-sqlite"
)

const MaxSQLiteSourceDeclarations = 64

var ErrSQLiteSourcePlanInvalid = errors.New("napp: invalid SQLite source configuration plan")
var ErrSQLiteSourcePlanCapacity = errors.New("napp: SQLite source configuration capacity exceeded")
var ErrSQLiteSourcePlanUnsupported = errors.New("napp: SQLite source policy is not supported")
var sqliteSourceConfigFaults [6]nalog.EventGate

// SQLiteSourcePlan只冻结已求值配置的完整来源声明，不代表文件、迁移或业务已经准备。
type SQLiteSourcePlan struct {
	state *sqliteSourcePlanState
}

type SQLiteSourcePlanFields struct {
	SnapshotVersion uint64
	Sources         []SQLiteSourceDeclaration
}

type SQLiteSourceDeclaration struct {
	Name      string
	Source    sqlite.DataSourceOptions
	Migration SQLiteMigrationDeclaration
}

// SQLiteMigrationDeclaration区分显式策略与缺省设置，不包含SQL正文或实际迁移权限。
type SQLiteMigrationDeclaration struct {
	Declared           bool
	Settings           core.MigrationSettingsConfig
	ExecutionTimeoutMS uint64
}

type sqliteSourcePlanState struct {
	fields SQLiteSourcePlanFields
}

type sqliteSourceConfigBudget struct {
	context.Context
	deadline time.Time
	limited  bool
}

// ParseSQLiteSourcePlan 业务作用：从同一已求值配置整批冻结命名SQLite来源及迁移策略，在任何文件动作前拒绝无效或未实现的声明。
// 参数说明：
// - ctx：完整投影、诊断及交付的原总预算，不读取运行期环境。
// - source：原Resolution，只读取互斥database或datasources，所有条目须明确driver为sqlite。
// 返回：1至64个按名称排序的完整私有计划；失败不交付前缀，不打开文件、创建准备控制端或装配组件，不接受尚未实现的来源级事务、闲置流或结果政策。
func ParseSQLiteSourcePlan(ctx context.Context, source *naml.Resolution) (*SQLiteSourcePlan, error) {
	if source == nil || source.Report().Nodes == 0 {
		observeSQLiteSourceConfig(ctx, 0, false, ErrSQLiteSourcePlanInvalid)
		return nil, ErrSQLiteSourcePlanInvalid
	}
	frozen := *source
	return parseSQLiteSourcePlan(ctx, &frozen, 0)
}

// SQLiteSourcePlan 业务作用：把完整SQLite声明绑定当前原配置快照，避免从多个配置版本拼接来源与迁移预算。
// 参数说明：
// - ctx：整份读取、验证、诊断及交付共用的预算。
// 返回：原快照版本的完整计划；零快照或无效声明拒绝，不修改活动来源或自动重载文件库。
func (s *ConfigSnapshot) SQLiteSourcePlan(ctx context.Context) (*SQLiteSourcePlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil {
		observeSQLiteSourceConfig(ctx, 0, false, ErrConfigSnapshotInvalid)
		return nil, ErrConfigSnapshotInvalid
	}
	frozen, version := *s.resolution, s.version
	return parseSQLiteSourcePlan(ctx, &frozen, version)
}

// parseSQLiteSourcePlan 业务作用：在固定原配置和首次期限中完整验证全部来源，未全部通过之前不取得任何运行资源。
// 参数说明：
// - ctx：原预算及任务身份。
// - source：宿主方法之前捕获的原不可变结果。
// - version：原快照版本，独立Resolution入口为零。
// 返回：完整冻结计划或原原因，终态日志退出后再次核对原期限，不读取迁移文件或补造代码计划。
func parseSQLiteSourcePlan(ctx context.Context, source *naml.Resolution, version uint64) (plan *SQLiteSourcePlan, err error) {
	var budget sqliteSourceConfigBudget
	defer func() {
		observeSQLiteSourceConfig(ctx, version, plan != nil && err == nil, err)
		if plan != nil && err == nil {
			if cause := budget.check(); cause != nil {
				plan, err = nil, cause
				observeSQLiteSourceConfig(ctx, version, false, cause)
			}
		}
	}()
	if ctx == nil {
		return nil, ErrSQLiteSourcePlanInvalid
	}
	deadline, limited := ctx.Deadline()
	budget = sqliteSourceConfigBudget{
		Context:  ctx,
		deadline: deadline,
		limited:  limited,
	}
	if err := budget.check(); err != nil {
		return nil, err
	}
	database, single, err := source.Lookup(budget, "database")
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	datasources, multiple, err := source.Lookup(budget, "datasources")
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	// 根级可选null与缺失等价，但两个非null根不能通过任意优先级掩盖冲突声明。
	single = single && database != nil
	multiple = multiple && datasources != nil
	if single == multiple {
		return nil, ErrSQLiteSourcePlanInvalid
	}
	var values map[string]any
	if single {
		values = map[string]any{"default": database}
	} else {
		var valid bool
		values, valid = datasources.(map[string]any)
		if !valid || len(values) == 0 {
			return nil, ErrSQLiteSourcePlanInvalid
		}
	}
	if len(values) > MaxSQLiteSourceDeclarations {
		return nil, ErrSQLiteSourcePlanCapacity
	}
	names := make([]string, 0, len(values))
	for name := range values {
		if !validSQLiteSourceDeclarationName(name) {
			return nil, ErrSQLiteSourcePlanInvalid
		}
		names = append(names, name)
	}
	sort.Strings(names)
	declarations := make([]SQLiteSourceDeclaration, 0, len(names))
	for _, name := range names {
		if err := budget.check(); err != nil {
			return nil, err
		}
		declaration, err := parseSQLiteSourceDeclaration(name, values[name])
		if err != nil {
			return nil, err
		}
		declarations = append(declarations, declaration)
	}
	if err := budget.check(); err != nil {
		return nil, err
	}
	return &SQLiteSourcePlan{state: &sqliteSourcePlanState{fields: SQLiteSourcePlanFields{
		SnapshotVersion: version,
		Sources:         declarations,
	}}}, nil
}

// check 业务作用：在原预算的同步边界核对首次固定期限，宿主后续修改Deadline不能延长配置资格。
// 参数说明: 无。
// 返回：原错误或固定期限，不执行错误方法；host.Err实际返回之后仍复验期限，避免迟到成功。
func (b sqliteSourceConfigBudget) check() error {
	if b.Context == nil {
		return ErrSQLiteSourcePlanInvalid
	}
	if b.limited && !time.Now().Before(b.deadline) {
		return context.DeadlineExceeded
	}
	err := b.Context.Err()
	if b.limited && !time.Now().Before(b.deadline) {
		return context.DeadlineExceeded
	}
	return err
}

// Err 业务作用：让原Resolution逐节点复制遵守固定预算，同时隔离其诊断对任意宿主错误方法的访问。
// 参数说明: 无。
// 返回：空值、标准取消或固定外壳，调用入口只移除本外壳后归还原原因。
func (b sqliteSourceConfigBudget) Err() error {
	return shieldMetricsFailure(b.check())
}

// Deadline 业务作用：向原子树读取交付同一首次截止，不重新调用宿主Deadline或续期。
// 参数说明: 无。
// 返回：原固定截止及是否存在，不创建计时器。
func (b sqliteSourceConfigBudget) Deadline() (time.Time, bool) {
	return b.deadline, b.limited
}

// validSQLiteSourceDeclarationName 业务作用：在来源工厂创建之前限定与Native一致的来源身份，不把对象键当成可解析路径。
// 参数说明：
// - name：原区分大小写的命名来源键。
// 返回：1至128个ASCII字母、数字、点、下划线或连字符时true，不执行路径IO或分配来源身份。
func validSQLiteSourceDeclarationName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for _, value := range []byte(name) {
		if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '.' || value == '_' || value == '-') {
			return false
		}
	}
	return true
}

// Fields 业务作用：显式交付原配置版本和完整独立声明，调用者修改投影不能改变后续读取的原计划。
// 参数说明: 无。
// 返回：来源、文件选项和迁移设置的值副本；不代表已经准备或确认文件身份，零计划拒绝。
func (p *SQLiteSourcePlan) Fields() (SQLiteSourcePlanFields, error) {
	if p == nil || p.state == nil {
		return SQLiteSourcePlanFields{}, ErrSQLiteSourcePlanInvalid
	}
	fields := p.state.fields
	fields.Sources = append([]SQLiteSourceDeclaration(nil), fields.Sources...)
	return fields, nil
}

// String 业务作用：默认计划展示不展开来源名称、文件或配置正文。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p SQLiteSourcePlan) String() string {
	return "napp.SQLiteSourcePlan"
}

// GoString 业务作用：详细计划展示同样保护原配置材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p SQLiteSourcePlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不自动读取或展开来源声明。
// 参数说明: 无。
// 返回：固定摘要，不访问文件或配置。
func (p SQLiteSourcePlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// observeSQLiteSourceConfig 业务作用：以固定类别记录SQLite声明验证和恢复，不执行宿主错误方法或输出配置材料。
// 参数说明：
// - ctx：原任务身份，nil用于非法输入。
// - version：原配置快照版本。
// - completed：全部声明是否通过，不证明资源已准备。
// - err：原失败引用，只比较固定哨兵。
// 返回：成功及恢复INFO、取消INFO、声明/容量/期限WARN、未知或异常ERROR；六类限频，不按来源扩张。
func observeSQLiteSourceConfig(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range sqliteSourceConfigFaults {
			if event := sqliteSourceConfigFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "SQLite source configuration validation recovered", "operation", "sqlite_source_config_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "SQLite source configuration validated", "operation", "sqlite_source_config_validated", "version", version)
		return
	}
	category, level, reason := 4, slog.LevelError, "source"
	switch err {
	case ErrSQLiteSourcePlanInvalid, ErrSQLiteSourcePlanUnsupported, ErrConfigSnapshotInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case context.Canceled:
		category, level, reason = 1, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 2, slog.LevelWarn, "deadline_exceeded"
	case ErrSQLiteSourcePlanCapacity:
		category, level, reason = 3, slog.LevelWarn, "capacity"
	case nil:
		category, reason = 5, "abnormal_exit"
	}
	if event := sqliteSourceConfigFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "SQLite source configuration rejected", "operation", "sqlite_source_config_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
