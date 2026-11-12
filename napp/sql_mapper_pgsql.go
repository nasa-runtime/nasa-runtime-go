package napp

import (
	"context"
	"log/slog"

	"nasa/nalog"
	core "nasa/namapper-core"
	pgsql "nasa/namapper-pgsql"
	"nasa/natx"
)

var sqlPostgreSQLMapperBindingFaults [5]nalog.EventGate

// BindPostgreSQLMapper 业务作用：在原组件准备阶段把实际SQL来源、统一通知规则和PostgreSQL客户端一次绑定，拒绝按名称重建来源或转授外来资源。
// 参数说明：
// - ctx：原准备预算，不得包含事务或独占会话。
// - scope：实际组件的原Prepare作用域，须直接依赖sourceOwner及启用通知的原owner。
// - sourceOwner：已经准备的SQLSource组件名，必须属于本计划的原池与完整容量目录。
// - config：原Catalog及可选日志、等待观察政策；Source、AlertPolicy、SlowThresholds必须为空，由本计划和实际来源提供，显式慢日志须共用原完整阈值。
// 返回：固定原Source与规则的PostgreSQL client或原错误；构造及诊断在真实来源借用内完成，不取池、不执行SQL，不取得池或队列关闭权。
func (p *SQLNotificationPlan) BindPostgreSQLMapper(ctx context.Context, scope *Scope, sourceOwner string, config pgsql.ClientConfig) (client *pgsql.Client, err error) {
	version := uint64(0)
	if p != nil && p.state != nil {
		version = p.state.version
	}
	entered := false
	defer func() {
		if !entered {
			observeSQLPostgreSQLMapperBinding(ctx, version, false, err)
		}
	}()
	if p == nil || p.state == nil || config.Catalog == nil || *config.Catalog != p.state.catalog || config.Source != nil || config.AlertPolicy != nil || config.SlowThresholds != nil || ctx == nil {
		return nil, ErrSQLNotificationConfigInvalid
	}
	state, plan, catalog := p.state, *p, *config.Catalog
	config.Catalog = &catalog
	// 可选政策也是本次准备材料，必须在任意宿主context或诊断回调前按值捕获。
	if config.SlowLogPolicy != nil {
		frozen := *config.SlowLogPolicy
		config.SlowLogPolicy = &frozen
	}
	if config.ErrorLogPolicy != nil {
		frozen := *config.ErrorLogPolicy
		config.ErrorLogPolicy = &frozen
	}
	if config.WaitLogPolicy != nil {
		frozen := *config.WaitLogPolicy
		config.WaitLogPolicy = &frozen
	}
	if config.WaitObserver != nil {
		frozen := *config.WaitObserver
		config.WaitObserver = &frozen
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
	handle, err := Lookup[SQLTransactions](scope, sourceOwner, SQLTransactionsResource)
	if err != nil {
		return nil, err
	}
	err = handle.Use(ctx, func(value SQLTransactions) (cause error) {
		entered = true
		complete := false
		defer func() {
			observeSQLPostgreSQLMapperBinding(ctx, state.version, complete && cause == nil, cause)
		}()
		original, valid := value.(sqlTransactions)
		if !valid || original.mapperAuthority == nil {
			// 任意业务窄接口不能提供原池权威，拒绝前不调用其Identity或其它宿主方法。
			return ErrSQLNotificationConfigInvalid
		}
		authority := original.mapperAuthority
		if authority.source == nil || authority.source != original.source || authority.owner != handle.owner || authority.gate != prepared.gate || authority.config.Name != sourceOwner {
			return ErrSQLNotificationConfigInvalid
		}
		rule, err := state.acquire.sourceRule(authority.config)
		if err != nil {
			return err
		}
		if authority.acquire != nil && authority.acquire != state.acquire.state || rule.Enabled && authority.acquire != state.acquire.state {
			// 已启用的取池通知必须在原Source准备时使用同份子计划，不能把Mapper接到另一队列掩盖来源混代。
			return ErrSQLNotificationConfigInvalid
		}
		if err := prepared.validate(); err != nil {
			return err
		}
		alerts, err := plan.BindMapperAlerts(ctx, scope, &catalog)
		if err != nil {
			return err
		}
		source := *authority.source
		config.Source, config.AlertPolicy = &source, alerts
		if config.SlowLogPolicy == nil {
			thresholds := state.thresholds
			config.SlowThresholds = &thresholds
		}
		candidate, err := pgsql.NewClient(ctx, config)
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
	// Handle.Use的终态日志也属于来源责任，真实归还后再次拒绝已经停止或改写的准备权限。
	if err := ctx.Err(); err != nil {
		observeSQLPostgreSQLMapperBinding(ctx, state.version, false, err)
		return nil, err
	}
	if err := prepared.validate(); err != nil {
		observeSQLPostgreSQLMapperBinding(ctx, state.version, false, err)
		return nil, err
	}
	return client, nil
}

// observeSQLPostgreSQLMapperBinding 业务作用：以固定类别记录原来源PostgreSQL客户端的准备、拒绝及恢复，不展开来源或规则材料。
// 参数说明：
// - ctx：原准备任务元数据，nil用于输入拒绝。
// - version：原通知计划配置版本。
// - completed：完整客户端是否已通过原权限复验。
// - err：固定哨兵或原context原因，不执行任意错误方法。
// 返回：准备与恢复INFO、取消INFO、资格和期限WARN、未知和异常ERROR；固定五类限频，不包含SQL、池、方法或部署身份。
func observeSQLPostgreSQLMapperBinding(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range sqlPostgreSQLMapperBindingFaults {
			if event := sqlPostgreSQLMapperBindingFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "SQL PostgreSQL Mapper binding recovered", "operation", "sql_postgresql_mapper_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "SQL PostgreSQL Mapper prepared", "operation", "sql_postgresql_mapper_prepared", "version", version)
		return
	}
	category, level, reason := 2, slog.LevelError, "source"
	switch err {
	case ErrSQLNotificationConfigInvalid, ErrResourceInvalid, ErrResourceRegistrationClosed, ErrResourceDependency, ErrResourceMissing, ErrResourceType, ErrResourceUseInvalid, ErrClosed, natx.ErrInvalidCall, pgsql.ErrInvalid, pgsql.ErrDriverUnsupported, core.ErrMapperAlertPolicyInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case context.Canceled:
		category, level, reason = 1, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 4, "abnormal_exit"
	}
	if event := sqlPostgreSQLMapperBindingFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "SQL PostgreSQL Mapper binding rejected", "operation", "sql_postgresql_mapper_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
