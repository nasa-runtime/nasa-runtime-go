package napp

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"nasa/nalog"
	core "nasa/namigrate-core"
	migration "nasa/namigrate-sqlite"
)

var ErrSQLiteMigrationBinding = errors.New("napp: invalid SQLite source migration bindings")
var sqliteSourceAssemblyFaults [6]nalog.EventGate

// SQLiteMigrationBinding把受信代码计划显式登记到配置中的一个来源，不从文件名、SQL正文或默认来源推断目标。
type SQLiteMigrationBinding struct {
	SourceName string
	Plan       *migration.MigrationPlan
}

// Components 业务作用：先完整核对原配置与全部代码迁移登记，再创建同批单次来源工厂，避免前缀来源已经打开后才发现遗漏门禁。
// 参数说明：
// - ctx：整批构造、诊断及交付共用的首次固定期限和任务身份。
// - bindings：最多64个唯一且属于原配置的来源登记；代码计划必须有效，合法空计划同样须显式提供，调用期间输入须稳定。
// 返回：按原配置名称排序的全部独立Component描述；任何失败不交付前缀，不打开文件、执行SQL或安装组件，每个描述只能交给一个应用。
func (p *SQLiteSourcePlan) Components(ctx context.Context, bindings []SQLiteMigrationBinding) (components []Component, err error) {
	// 在任何宿主context或日志之前冻结公开计划及每个代码计划句柄，后续改写不能替换本批权限。
	options, version, err := freezeSQLiteSourceAssembly(p, bindings)
	var budget sqliteSourceConfigBudget
	defer func() {
		observeSQLiteSourceAssembly(ctx, version, components != nil && err == nil, err)
		if components != nil && err == nil {
			if cause := budget.check(); cause != nil {
				components, err = nil, cause
				observeSQLiteSourceAssembly(ctx, version, false, cause)
			}
		}
	}()
	if err != nil {
		return nil, err
	}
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
	candidates := make([]Component, 0, len(options))
	for _, option := range options {
		if err := budget.check(); err != nil {
			return nil, err
		}
		component, err := NewSQLiteSourceFactoryComponent(option)
		if err != nil {
			return nil, err
		}
		candidates = append(candidates, component)
	}
	if err := budget.check(); err != nil {
		return nil, err
	}
	return candidates, nil
}

// BatchResources 业务作用：让有限工作负载使用与服务完全相同的整批来源及代码门禁声明，不在装配阶段取得文件权威。
// 参数说明：
// - ctx：传给同一Components构造的完整预算和任务身份。
// - bindings：与Components相同的完整受信代码登记，不能登记配置之外的来源。
// 返回：全部单次BatchResource或原错误，不执行Prepare；返回资源不能同时交给多个Batch或应用。
func (p *SQLiteSourcePlan) BatchResources(ctx context.Context, bindings []SQLiteMigrationBinding) ([]BatchResource, error) {
	components, err := p.Components(ctx, bindings)
	if err != nil {
		return nil, err
	}
	resources := make([]BatchResource, len(components))
	for index, component := range components {
		resources[index] = BatchResource{
			Name:          component.Name,
			Prepare:       component.Prepare,
			StopAdmission: component.StopAdmission,
			Drain:         component.Drain,
			Close:         component.Close,
		}
	}
	return resources, nil
}

// freezeSQLiteSourceAssembly 业务作用：在创建任何准备控制端之前冻结并核对完整代码目录及各来源迁移政策，缺省与显式停用保持不同边界。
// 参数说明：
// - plan：原不可变配置计划，零值拒绝。
// - bindings：完整有界代码登记，计划值先于宿主方法捕获，不接受nil代替明确空计划。
// 返回：完整独立工厂选项、原快照版本或固定拒绝；显式非Disabled策略必须登记，未声明且未登记不隐式读取历史。
func freezeSQLiteSourceAssembly(plan *SQLiteSourcePlan, bindings []SQLiteMigrationBinding) ([]SQLiteSourceFactoryOptions, uint64, error) {
	if plan == nil || plan.state == nil {
		return nil, 0, ErrSQLiteSourcePlanInvalid
	}
	fields := plan.state.fields
	if len(bindings) > MaxSQLiteSourceDeclarations {
		return nil, fields.SnapshotVersion, ErrSQLiteSourcePlanCapacity
	}
	registered := make(map[string]migration.MigrationPlan, len(bindings))
	for _, binding := range bindings {
		if !validSQLiteSourceDeclarationName(binding.SourceName) || binding.Plan == nil {
			return nil, fields.SnapshotVersion, ErrSQLiteMigrationBinding
		}
		if _, duplicate := registered[binding.SourceName]; duplicate {
			return nil, fields.SnapshotVersion, ErrSQLiteMigrationBinding
		}
		frozen := *binding.Plan
		if _, err := frozen.Metadata(); err != nil {
			return nil, fields.SnapshotVersion, ErrSQLiteMigrationBinding
		}
		registered[strings.Clone(binding.SourceName)] = frozen
	}
	options := make([]SQLiteSourceFactoryOptions, 0, len(fields.Sources))
	for _, source := range fields.Sources {
		option := SQLiteSourceFactoryOptions{
			Name:   source.Name,
			Source: source.Source,
		}
		code, found := registered[source.Name]
		// 显式启用的门禁必须有业务明确登记的完整代码计划，不能把遗漏当作空历史已验证。
		if !found && source.Migration.Declared && source.Migration.Settings.Mode != core.Disabled {
			return nil, fields.SnapshotVersion, ErrSQLiteMigrationBinding
		}
		if found {
			settings, err := core.NewMigrationSettings(source.Migration.Settings)
			if err != nil {
				return nil, fields.SnapshotVersion, ErrSQLiteMigrationBinding
			}
			option.Migration = &SQLiteMigrationOptions{
				Plan:               &code,
				Settings:           settings,
				ExecutionTimeoutMS: source.Migration.ExecutionTimeoutMS,
			}
			if _, err := freezeSQLiteSourceMigration(option.Migration, source.Source.File.ReadOnly); err != nil {
				return nil, fields.SnapshotVersion, ErrSQLiteMigrationBinding
			}
			delete(registered, source.Name)
		}
		options = append(options, option)
	}
	// 多余登记不能回退到default或其它同名运行实例；整批合法之前不创建任一来源工厂。
	if len(registered) != 0 {
		return nil, fields.SnapshotVersion, ErrSQLiteMigrationBinding
	}
	return options, fields.SnapshotVersion, nil
}

// observeSQLiteSourceAssembly 业务作用：按固定类别记录整批来源描述的交付或拒绝，不把纯装配成功记成数据库已准备。
// 参数说明：
// - ctx：原任务身份，nil输入使用独立空context。
// - version：原配置快照版本。
// - completed：是否完整构造所有描述，尚未取得文件或执行迁移。
// - err：原失败引用，只比较固定哨兵，不执行宿主错误方法。
// 返回：完整交付及恢复INFO、取消INFO、声明/容量/期限WARN、未知及异常ERROR；六类有界限频，不输出来源、脚本或文件材料。
func observeSQLiteSourceAssembly(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range sqliteSourceAssemblyFaults {
			if event := sqliteSourceAssemblyFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "SQLite source assembly recovered", "operation", "sqlite_source_assembly_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "SQLite source descriptors assembled", "operation", "sqlite_source_assembly_ready", "version", version)
		return
	}
	category, level, reason := 4, slog.LevelError, "source"
	switch err {
	case ErrSQLiteSourcePlanInvalid, ErrSQLiteMigrationBinding:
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
	if event := sqliteSourceAssemblyFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "SQLite source assembly rejected", "operation", "sqlite_source_assembly_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
