package napp

import (
	"context"
	"log/slog"

	"nasa/nalog"
	core "nasa/namapper-core"
	"nasa/natx"
)

var sqlMapperAlertBindingFaults [5]nalog.EventGate

type sqlNotificationPrepareScope struct {
	scope     *Scope
	gate      *Gate
	owner     *resourceOwner
	directory *directory
	name      string
}

// BindMapperAlerts 业务作用：在原准备作用域内将统一计划的Mapper规则接到原Service队列，禁止同名目录、同版本新计划或外来应用转授路由。
// 参数说明：
// - ctx：本次准备的原预算，不创建投递期限或调用渠道。
// - scope：应用实际交付的未封口组件Prepare对象，不接受值副本或初始化阶段的另一个视图；启用规则须有原通知owner直接依赖。
// - catalog：实际client使用的原方法目录，须与计划持有的完整目录相同。
// 返回：同原目录、阈值、部署身份及具体队列的核心政策；全部Mapper规则停用时无需通知资源，失败不交付半份政策，不创建SQL来源或client。
func (p *SQLNotificationPlan) BindMapperAlerts(ctx context.Context, scope *Scope, catalog *core.MapperMethodCatalog) (policy *core.MapperAlertPolicy, err error) {
	version := uint64(0)
	if p != nil && p.state != nil {
		version = p.state.version
	}
	entered := false
	defer func() {
		if !entered {
			observeSQLMapperAlertBinding(ctx, version, false, err)
		}
	}()
	if p == nil || p.state == nil || catalog == nil || *catalog != p.state.catalog {
		return nil, ErrSQLNotificationConfigInvalid
	}
	state := p.state
	if ctx == nil {
		return nil, natx.ErrInvalidCall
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
	// context属于宿主，可能同步改写公开作用域；取得路由前复验原权限，不能跟随新身份。
	if err := prepared.validate(); err != nil {
		return nil, err
	}
	enabled := false
	for _, rule := range state.methods {
		enabled = enabled || rule.SlowSQL.Enabled || rule.ExecutionError.Enabled
	}
	if !enabled {
		entered = true
		policy, err = state.bindMapperAlerts(ctx, prepared, nil)
	} else {
		handle, cause := LookupNotificationRoutes(scope)
		if cause != nil {
			return nil, cause
		}
		err = handle.Use(ctx, func(value NotificationRoutes) error {
			entered = true
			routes, valid := value.(serviceNotificationRoutes)
			if !valid || routes.gate != prepared.gate || routes.runtime.state == nil || routes.runtime.state.registry.state.plan != state.acquire.state.notifications.state {
				// 字段或版本相同不能代替原私有计划和应用Gate，转授窄接口也不能扩大通知权限。
				observeSQLMapperAlertBinding(ctx, state.version, false, ErrSQLNotificationConfigInvalid)
				return ErrSQLNotificationConfigInvalid
			}
			var err error
			policy, err = state.bindMapperAlerts(ctx, prepared, &routes)
			return err
		})
	}
	if err != nil {
		return nil, err
	}
	// 准备日志及资源借用真实结束后再复验，输出堵塞期间发生的停止不能交付新的可用政策。
	if err := ctx.Err(); err != nil {
		observeSQLMapperAlertBinding(ctx, state.version, false, err)
		return nil, err
	}
	if err := prepared.validate(); err != nil {
		observeSQLMapperAlertBinding(ctx, state.version, false, err)
		return nil, err
	}
	return policy, nil
}

// validate 业务作用：复验本次准备仍属于入口捕获的原作用域，封口、停止或公开句柄改写后不交付新政策。
// 参数说明: 无。
// 返回：原身份完整且未封口未停止时成功，拒绝不读取配置、队列或执行外部context方法。
func (s sqlNotificationPrepareScope) validate() error {
	if s.scope == nil || s.gate == nil || s.owner == nil || s.directory == nil {
		return ErrResourceInvalid
	}
	s.scope.mu.Lock()
	valid := s.owner.prepareScope == s.scope && s.scope.gate == s.gate && s.scope.owner == s.owner && s.scope.directory == s.directory && s.scope.name == s.name
	frozen := s.scope.frozen
	s.scope.mu.Unlock()
	if !valid {
		return ErrResourceInvalid
	}
	s.gate.mu.RLock()
	closed := s.gate.closed
	s.gate.mu.RUnlock()
	if frozen || closed || s.owner.prepareClosed.Load() {
		// 准备权限在封口或应用保护后结束，不能借留存Scope重新取得生产路由。
		return ErrResourceRegistrationClosed
	}
	return nil
}

// bindMapperAlerts 业务作用：在原路由借用内完整构造固定方法政策，诊断结束前保留原通知资源责任。
// 参数说明：
// - ctx：原准备预算，逐项验证不刷新。
// - scope：入口捕获的原准备权限。
// - routes：启用时已经证明原计划和Gate的具体实现，全部停用时为nil。
// 返回：完整核心政策或原原因，原阈值和目录不重绑，不预先构造消息、发送、访问数据库或转移关闭权。
func (s *sqlNotificationPlanState) bindMapperAlerts(ctx context.Context, scope sqlNotificationPrepareScope, routes *serviceNotificationRoutes) (policy *core.MapperAlertPolicy, err error) {
	defer func() {
		observeSQLMapperAlertBinding(ctx, s.version, policy != nil && err == nil, err)
	}()
	if err := scope.validate(); err != nil {
		return nil, err
	}
	configs := make([]core.MapperAlertMethodConfig, len(s.methods))
	for index, rule := range s.methods {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		slow, err := bindSQLNotificationRule(rule.SlowSQL, routes)
		if err != nil {
			return nil, err
		}
		execution, err := bindSQLNotificationRule(rule.ExecutionError, routes)
		if err != nil {
			return nil, err
		}
		configs[index] = core.MapperAlertMethodConfig{
			Method:         rule.Method,
			SlowSQL:        slow,
			ExecutionError: execution,
		}
	}
	slow, execution := core.DefaultMapperAlertRules()
	prepared, err := core.NewMapperAlertPolicyWithMethods(&s.catalog, &s.thresholds, s.identity, slow, execution, configs)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := scope.validate(); err != nil {
		return nil, err
	}
	return prepared, nil
}

// bindSQLNotificationRule 业务作用：仅为已启用的原规则取得具体队列路由，停用引用不产生隐藏输出权限。
// 参数说明：
// - rule：已完整验证的单路冻结规则。
// - routes：原Service的同计划路由，停用规则允许nil。
// 返回：完整核心规则，启用但路由缺失时拒绝，不发送探测消息或调用通知实现。
func bindSQLNotificationRule(rule SQLNotificationRule, routes *serviceNotificationRoutes) (core.MapperAlertRuleConfig, error) {
	config := core.MapperAlertRuleConfig{
		Enabled:              rule.Enabled,
		Severity:             rule.Severity,
		CooldownMilliseconds: rule.CooldownMilliseconds,
		IncludeSQL:           rule.IncludeSQL,
		MaxSQLCharacters:     rule.MaxSQLCharacters,
	}
	if !rule.Enabled {
		return config, nil
	}
	if routes == nil {
		return core.MapperAlertRuleConfig{}, ErrSQLNotificationConfigInvalid
	}
	route, found, err := routes.Route(rule.ProviderRef)
	if err != nil || !found || !route.Valid() {
		return core.MapperAlertRuleConfig{}, ErrSQLNotificationConfigInvalid
	}
	config.Route = route
	return config, nil
}

// observeSQLMapperAlertBinding 业务作用：以固定类别记录原Mapper路由绑定及拒绝恢复，不把许可准备解释为通知送达。
// 参数说明：
// - ctx：原准备任务身份，nil仅用于输入拒绝。
// - version：原配置快照版本。
// - completed：完整政策是否已构造并通过权限复验。
// - err：固定错误或原context结果，不访问Error、Is或Unwrap。
// 返回：准备及恢复INFO，取消INFO，资格或期限WARN，未知及异常ERROR；固定五类限频，不包含方法、SQL、渠道或身份材料。
func observeSQLMapperAlertBinding(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range sqlMapperAlertBindingFaults {
			if event := sqlMapperAlertBindingFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Mapper alert route binding recovered", "operation", "mapper_alert_routes_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "Mapper alert routes prepared", "operation", "mapper_alert_routes_prepared", "version", version)
		return
	}
	category, level, reason := 2, slog.LevelError, "routes"
	switch err {
	case ErrSQLNotificationConfigInvalid, core.ErrMapperAlertPolicyInvalid, ErrResourceInvalid, ErrResourceRegistrationClosed, ErrResourceDependency, ErrResourceMissing, ErrResourceType, ErrResourceUseInvalid, ErrClosed, natx.ErrInvalidCall:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case context.Canceled:
		category, level, reason = 1, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 4, "abnormal_exit"
	}
	if event := sqlMapperAlertBindingFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Mapper alert route binding rejected", "operation", "mapper_alert_routes_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
