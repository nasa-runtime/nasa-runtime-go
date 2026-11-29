package napp

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"nasa/nalog"
	metrics "nasa/nametrics-core"
	sqlite "nasa/natx-sqlite"
)

var ErrSQLitePoolMetricsBinding = errors.New("napp: invalid SQLite pool metrics binding")
var sqlitePoolMetricsBindingFaults [5]nalog.EventGate

// BindSQLiteConnectionPoolMetrics 业务作用：在原准备窗口从实际受管SQLite来源构造固定池指标读者，不转授原Source或关闭权。
// 参数说明：
// - ctx：原准备总预算，构造、权限复验及诊断共享，不因阶段切换续期。
// - scope：实际未封口的原Prepare对象，须直接依赖每个来源owner。
// - sourceOwners：最多64个唯一原来源组件名，进入任何宿主方法前冻结，空列表生成合法空目录。
// - config：原完整目录及标签域预算，Sources必须为空，由本次私有来源权威提供。
// 返回：复用Native四gauge合同的只读历史读者；全部权限、目录预算和终态复验成功才交付，不执行SQL、保活文件、安装采样或HTTP，关闭后不按名称重绑。
func BindSQLiteConnectionPoolMetrics(ctx context.Context, scope *Scope, sourceOwners []string, config sqlite.ConnectionPoolMetricsConfig) (reader *sqlite.ConnectionPoolMetricsSource, err error) {
	return bindSQLiteConnectionPoolMetrics(ctx, scope, sourceOwners, config, nil)
}

// bindSQLiteConnectionPoolMetrics 业务作用：在同一已验证原池借用内冻结池目录及需要的其它原来源观察事实。
// 参数说明：
// - ctx：原准备、所有真实借用及交付边界的预算。
// - scope：对所有原来源有显式直接依赖的准备作用域。
// - sourceOwners：已经冻结的原来源名称列表。
// - config：池目录及标签预算；来源从原资源权威取得。
// - observe：可选内部观察动作，只读取同一原 SQLite 身份和观测入口。
// 返回：原物理池只读目录；任一借用、权限或观察失败时拒绝整个交付。
func bindSQLiteConnectionPoolMetrics(ctx context.Context, scope *Scope, sourceOwners []string, config sqlite.ConnectionPoolMetricsConfig, observe func(sqlite.DataSource) error) (reader *sqlite.ConnectionPoolMetricsSource, err error) {
	entered := false
	defer func() {
		if !entered {
			observeSQLitePoolMetricsBinding(ctx, false, err)
		}
	}()
	if ctx == nil || len(config.Sources) != 0 || len(sourceOwners) > sqlite.MaxConnectionPoolMetricSources {
		return nil, ErrSQLitePoolMetricsBinding
	}
	names := make([]string, len(sourceOwners))
	seen := make(map[string]struct{}, len(names))
	for index, name := range sourceOwners {
		if !validResourceName(name) {
			return nil, ErrSQLitePoolMetricsBinding
		}
		if _, exists := seen[name]; exists {
			return nil, ErrSQLitePoolMetricsBinding
		}
		seen[name] = struct{}{}
		names[index] = strings.Clone(name)
	}
	config.Sources = nil
	// 固定预算先完整核对，不能把空来源当作绕过标签域或目录容量声明的入口。
	if _, err := sqlite.NewConnectionPoolMetricsSource(config); err != nil {
		return nil, err
	}
	if !validResourceScope(scope) {
		return nil, ErrResourceInvalid
	}
	scope.mu.Lock()
	prepared := sqlNotificationPrepareScope{
		scope:     scope,
		gate:      scope.gate,
		owner:     scope.owner,
		directory: scope.directory,
		name:      scope.name,
	}
	scope.mu.Unlock()
	if err := prepared.validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := prepared.validate(); err != nil {
		return nil, err
	}
	sources := make([]sqlite.DataSource, len(names))
	// 嵌套借用的深度由64项声明上限限定；实际构造及其诊断发生在已取得原来源的准备责任内。
	var bind func(int) error
	bind = func(index int) error {
		if err := prepared.validate(); err != nil {
			return err
		}
		if index == len(names) {
			entered = true
			complete := false
			var cause error
			defer func() {
				observeSQLitePoolMetricsBinding(ctx, complete && cause == nil, cause)
			}()
			config.Sources = sources
			reader, cause = sqlite.NewConnectionPoolMetricsSource(config)
			if cause == nil {
				cause = ctx.Err()
			}
			if cause == nil {
				cause = prepared.validate()
			}
			complete = cause == nil
			return cause
		}
		handle, err := Lookup[SQLiteSource](scope, names[index], SQLiteSourceResource)
		if err != nil {
			return err
		}
		if err := prepared.validate(); err != nil {
			return err
		}
		return handle.Use(ctx, func(value SQLiteSource) error {
			original, valid := value.(sqliteSourceResource)
			if !valid || original.authority == nil {
				// 任意业务接口不能证明原池权威，拒绝前不调用其Identity或Snapshot等宿主方法。
				return ErrSQLitePoolMetricsBinding
			}
			authority := original.authority
			if authority.owner != handle.owner || authority.gate != prepared.gate || authority.source != original.source || authority.identity.Name != names[index] {
				return ErrSQLitePoolMetricsBinding
			}
			identity, err := original.source.Identity()
			if err != nil || identity != authority.identity {
				return ErrSQLitePoolMetricsBinding
			}
			sources[index] = authority.source
			if observe != nil {
				if err := observe(authority.source); err != nil {
					return err
				}
			}
			return bind(index + 1)
		})
	}
	if err := bind(0); err != nil {
		return nil, err
	}
	// 各资源的终态日志可能触发停止或改写公开Scope，全部借用实际退出后再次拒绝迟到的准备结果。
	if err := ctx.Err(); err != nil {
		observeSQLitePoolMetricsBinding(ctx, false, err)
		return nil, err
	}
	if err := prepared.validate(); err != nil {
		observeSQLitePoolMetricsBinding(ctx, false, err)
		return nil, err
	}
	return reader, nil
}

// observeSQLitePoolMetricsBinding 业务作用：以固定类别记录SQLite原池目录的接线、拒绝与恢复，不展开文件、来源名或宿主错误。
// 参数说明：
// - ctx：原准备任务身份，nil用于声明拒绝。
// - completed：原目录及准备权限是否完整通过。
// - err：只判别固定哨兵或标准取消，不执行未知错误方法。
// 返回：准备及恢复INFO、取消INFO、资格和期限WARN、其它失败及异常ERROR；五类限频不按来源扩张。
func observeSQLitePoolMetricsBinding(ctx context.Context, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range sqlitePoolMetricsBindingFaults {
			if event := sqlitePoolMetricsBindingFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "SQLite pool metrics binding recovered", "operation", "sqlite_pool_metrics_recovered", "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "SQLite pool metrics prepared", "operation", "sqlite_pool_metrics_prepared")
		return
	}
	category, level, reason := 2, slog.LevelError, "source"
	switch err {
	case ErrSQLitePoolMetricsBinding, ErrResourceInvalid, ErrResourceRegistrationClosed, ErrResourceDependency, ErrResourceMissing, ErrResourceType, ErrResourceUseInvalid, ErrClosed, sqlite.ErrConnectionPoolMetricsInvalid, metrics.ErrInvalid, metrics.ErrCapacity:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case context.Canceled:
		category, level, reason = 1, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 4, "abnormal_exit"
	}
	if event := sqlitePoolMetricsBindingFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "SQLite pool metrics binding rejected", "operation", "sqlite_pool_metrics_rejected", "reason", reason, "suppressed", event.Suppressed)
	}
}
