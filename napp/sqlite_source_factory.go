package napp

import (
	"strings"

	core "nasa/namigrate-core"
	migration "nasa/namigrate-sqlite"
	sqlite "nasa/natx-sqlite"
)

// SQLiteSourceFactoryOptions声明应用Prepare时才打开的固定本地来源，不接受宿主任意工厂或DSN。
type SQLiteSourceFactoryOptions struct {
	Name      string
	Source    sqlite.DataSourceOptions
	Migration *SQLiteMigrationOptions
}

// NewSQLiteSourceFactoryComponent 业务作用：冻结本地SQLite打开及可选迁移声明，把未交付owner的初始化责任也纳入原应用生命周期。
// 参数说明：
// - options：固定来源名称、完整原生及文件声明与可选启动迁移；构造时不打开文件，同一描述只能用于一个应用。
// 返回：以Name命名的单次组件，实际Prepare同步打开→保活→同源迁移→发布窄资源；失败及异常仍由原准备端真实收尾，不安装全局来源或自动发现配置。
func NewSQLiteSourceFactoryComponent(options SQLiteSourceFactoryOptions) (component Component, err error) {
	defer func() {
		observeSQLiteSourceDeclaration(err)
	}()
	plan, err := freezeSQLiteSourceMigration(options.Migration, options.Source.File.ReadOnly)
	if err != nil {
		return Component{}, err
	}
	preparation, err := sqlite.NewDataSourcePreparation(options.Name, options.Source)
	if err != nil {
		return Component{}, err
	}
	state := &sqliteSourceOwner{
		name:        strings.Clone(options.Name),
		preparation: preparation,
		migration:   plan,
	}
	return Component{
		Name:          state.name,
		Prepare:       state.prepare,
		StopAdmission: state.stop,
		Drain:         state.drain,
		Close:         state.close,
	}, nil
}

// NewSQLiteSourceFactoryResource 业务作用：让有限Batch在正文前同步打开冻结SQLite来源并完成同源门禁，未交付初始化也保留真实关闭观察。
// 参数说明：
// - options：与来源工厂组件相同的固定声明，不能跨应用或Batch共享描述。
// 返回：使用同一Prepare、停止、资源排干、保活归还及准备Close协议的资源；构造不创建文件。
func NewSQLiteSourceFactoryResource(options SQLiteSourceFactoryOptions) (BatchResource, error) {
	component, err := NewSQLiteSourceFactoryComponent(options)
	if err != nil {
		return BatchResource{}, err
	}
	return BatchResource{
		Name:          component.Name,
		Prepare:       component.Prepare,
		StopAdmission: component.StopAdmission,
		Drain:         component.Drain,
		Close:         component.Close,
	}, nil
}

// freezeSQLiteSourceMigration 业务作用：在来源接管或文件打开前整体冻结原迁移计划、模式及预算，停用不绕过声明校验。
// 参数说明：
// - options：可选迁移声明，nil不隐式读取历史。
// - readOnly：原来源或冻结文件声明的只读事实，Apply必须在任何准备IO之前拒绝。
// 返回：独立冻结状态或原错误；执行预算零取30秒，锁与显式执行预算均不超过一小时。
func freezeSQLiteSourceMigration(options *SQLiteMigrationOptions, readOnly bool) (*sqliteMigrationState, error) {
	if options == nil {
		return nil, nil
	}
	config := *options
	settings := config.Settings.Snapshot()
	if config.Plan == nil || !settings.Valid || settings.LockTimeoutMS < 1 || settings.LockTimeoutMS > migration.MaxMigrationTimeoutMS {
		return nil, ErrSQLiteSourceOptions
	}
	if _, err := config.Plan.Metadata(); err != nil {
		return nil, err
	}
	if config.ExecutionTimeoutMS == 0 {
		config.ExecutionTimeoutMS = migration.DefaultMigrationExecutionTimeoutMS
	}
	if config.ExecutionTimeoutMS > migration.MaxMigrationTimeoutMS {
		return nil, ErrSQLiteSourceOptions
	}
	if readOnly && settings.Mode == core.Apply {
		return nil, sqlite.ErrStatementAuthority
	}
	return &sqliteMigrationState{
		plan:               *config.Plan,
		settings:           *config.Settings,
		executionTimeoutMS: config.ExecutionTimeoutMS,
	}, nil
}

// observeSQLiteSourceDeclaration 业务作用：按固定类别记录原来源组件声明的拒绝及后续有效声明，不展开文件、迁移或owner材料。
// 参数说明：
// - err：只判别声明是否失败，不执行未知错误方法。
// 返回：拒绝WARN、恢复INFO及抑制数，不取得或关闭宿主资源，不按来源名称建立日志状态。
func observeSQLiteSourceDeclaration(err error) {
	if err != nil {
		if decision := sqliteSourcePlanFault.Failure(); decision.Emit {
			applicationLogger.Warn("SQLite source component declaration rejected", "operation", "sqlite_source_plan_rejected", "suppressed", decision.Suppressed)
		}
	} else if decision := sqliteSourcePlanFault.Recovery(); decision.Emit {
		applicationLogger.Info("SQLite source component declaration accepted", "operation", "sqlite_source_plan_recovered", "suppressed", decision.Suppressed)
	}
}
