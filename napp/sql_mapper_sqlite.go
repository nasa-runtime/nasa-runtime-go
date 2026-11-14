package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	core "nasa/namapper-core"
	mapper "nasa/namapper-sqlite"
	sqlite "nasa/natx-sqlite"
)

var ErrSQLiteMapperBinding = errors.New("napp: invalid SQLite Mapper source binding")
var sqliteMapperBindingFaults [5]nalog.EventGate

// BindSQLiteMapper 业务作用：在原组件准备窗口把强类型Mapper固定到实际受管SQLite来源，禁止按名称重建或转授外来资源。
// 参数说明：
// - ctx：独立准备预算，不得携带任何受管SQL域。
// - scope：实际未封口的原Prepare对象，须直接依赖sourceOwner。
// - sourceOwner：本应用已经准备的SQLite来源组件名。
// - config：原方法目录及可选原生慢阈值、日志和通知政策；Source必须为空，由原组件私有权威提供。
// 返回：固定原来源及冻结政策的client；构造和诊断在真实资源借用内完成，不执行SQL或取得关闭、维护权，旧client不会重绑同名新owner。
func BindSQLiteMapper(ctx context.Context, scope *Scope, sourceOwner string, config mapper.ClientConfig) (client *mapper.Client, err error) {
	entered := false
	defer func() {
		if !entered {
			observeSQLiteMapperBinding(ctx, false, err)
		}
	}()
	if ctx == nil || config.Source != nil || config.Catalog == nil {
		return nil, ErrSQLiteMapperBinding
	}
	catalog := *config.Catalog
	config.Catalog = &catalog
	// 原目录和全部政策在宿主context或资源日志之前冻结，后续公开指针改写不能换入其它来源、阈值或队列。
	if config.NativeSlowThresholds != nil {
		frozen := *config.NativeSlowThresholds
		config.NativeSlowThresholds = &frozen
	}
	if config.NativeSlowLog != nil {
		frozen := *config.NativeSlowLog
		config.NativeSlowLog = &frozen
	}
	if config.AlertPolicy != nil {
		frozen := *config.AlertPolicy
		config.AlertPolicy = &frozen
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
	handle, err := Lookup[SQLiteSource](scope, sourceOwner, SQLiteSourceResource)
	if err != nil {
		return nil, err
	}
	err = handle.Use(ctx, func(value SQLiteSource) (cause error) {
		entered = true
		complete := false
		defer func() {
			observeSQLiteMapperBinding(ctx, complete && cause == nil, cause)
		}()
		original, valid := value.(sqliteSourceResource)
		if !valid || original.authority == nil {
			// 业务接口和转发包装不能证明原来源权威，拒绝前不调用其Identity、Snapshot或其它宿主方法。
			return ErrSQLiteMapperBinding
		}
		authority := original.authority
		if authority.owner != handle.owner || authority.gate != prepared.gate || authority.source != original.source || authority.identity.Name != sourceOwner {
			return ErrSQLiteMapperBinding
		}
		identity, err := original.source.Identity()
		if err != nil || identity != authority.identity {
			return ErrSQLiteMapperBinding
		}
		if err := prepared.validate(); err != nil {
			return err
		}
		source := authority.source
		config.Source = &source
		candidate, err := mapper.NewClient(ctx, config)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := prepared.validate(); err != nil {
			return err
		}
		client, complete = candidate, true
		return nil
	})
	if err != nil {
		return nil, err
	}
	// 资源归还日志也可能阻塞或触发停止；其实际退出后复验准备资格，不能交付迟到client。
	if err := ctx.Err(); err != nil {
		observeSQLiteMapperBinding(ctx, false, err)
		return nil, err
	}
	if err := prepared.validate(); err != nil {
		observeSQLiteMapperBinding(ctx, false, err)
		return nil, err
	}
	return client, nil
}

// observeSQLiteMapperBinding 业务作用：按固定类别记录原来源Mapper接线及恢复，不展开SQL、文件、目录或宿主错误。
// 参数说明：
// - ctx：原准备任务身份，nil用于声明拒绝。
// - completed：原client和准备权限是否完整通过复验。
// - err：仅判别固定错误，不执行未知Error、Is或Unwrap。
// 返回：接线与恢复INFO、取消INFO、资格和期限WARN、其它失败及异常ERROR；五类限频不按来源或方法扩张。
func observeSQLiteMapperBinding(ctx context.Context, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range sqliteMapperBindingFaults {
			if event := sqliteMapperBindingFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "SQLite Mapper binding recovered", "operation", "sqlite_mapper_recovered", "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "SQLite Mapper prepared", "operation", "sqlite_mapper_prepared")
		return
	}
	category, level, reason := 2, slog.LevelError, "source"
	switch err {
	case ErrSQLiteMapperBinding, ErrResourceInvalid, ErrResourceRegistrationClosed, ErrResourceDependency, ErrResourceMissing, ErrResourceType, ErrResourceUseInvalid, ErrClosed, mapper.ErrInvalid, mapper.ErrMethodMismatch, sqlite.ErrBorrowScope, sqlite.ErrBorrowClosed, sqlite.ErrTransactionRequired, sqlite.ErrTransactionForbidden, core.ErrMapperAlertPolicyInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case context.Canceled:
		category, level, reason = 1, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 4, "abnormal_exit"
	}
	if event := sqliteMapperBindingFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "SQLite Mapper binding rejected", "operation", "sqlite_mapper_rejected", "reason", reason, "suppressed", event.Suppressed)
	}
}
