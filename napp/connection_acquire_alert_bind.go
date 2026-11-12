package napp

import (
	"context"

	"nasa/natx"
)

// sourceRule 业务作用：按原池指针、来源名称及完整容量配置取得规则，不能用同名或同版本描述替换原绑定。
// 参数说明：
// - source：本次将实际构造的原SourceConfig，已有取池通知政策不能被本计划覆盖。
// 返回：原冻结规则，复制配置合法，任何池、名称、容量或政策差异都拒绝，不读取驱动或连接数据库。
func (p *ConnectionAcquireAlertPlan) sourceRule(source natx.SourceConfig) (ConnectionAcquireAlertRule, error) {
	if p == nil || p.state == nil {
		return ConnectionAcquireAlertRule{}, ErrConnectionAcquireAlertConfigInvalid
	}
	for index, original := range p.state.sources {
		if source == original {
			return p.state.rules[index], nil
		}
	}
	return ConnectionAcquireAlertRule{}, ErrConnectionAcquireAlertConfigInvalid
}

// bindSourcePolicy 业务作用：在原Prepare作用域内验证同代通知资源后构造具体队列政策，所有门禁先于SQL Ping。
// 参数说明：
// - ctx：原应用启动预算及任务元数据，不建立新的取池或投递期限。
// - scope：本SQL组件的原准备作用域，需要原Service通知owner的直接依赖。
// - source：与本计划冻结声明完全相同的原池配置。
// 返回：启用时的具体不可变政策，停用为零值；上下文、阶段、Gate、计划或路由不符拒绝，不关闭借用资源或创建SQL来源。
func (p *ConnectionAcquireAlertPlan) bindSourcePolicy(ctx context.Context, scope *Scope, source natx.SourceConfig) (natx.ConnectionAcquireAlertPolicy, error) {
	rule, err := p.sourceRule(source)
	if err != nil {
		return natx.ConnectionAcquireAlertPolicy{}, err
	}
	state := p.state
	if ctx == nil {
		return natx.ConnectionAcquireAlertPolicy{}, natx.ErrInvalidCall
	}
	if !validResourceScope(scope) || scope.name != source.Name {
		return natx.ConnectionAcquireAlertPolicy{}, ErrResourceInvalid
	}
	scope.mu.Lock()
	frozen := scope.frozen
	scope.mu.Unlock()
	scope.gate.mu.RLock()
	closed := scope.gate.closed
	scope.gate.mu.RUnlock()
	if frozen || closed {
		// 过期作用域或已保护应用没有准备新来源的资格，不能借留存资源重新开放通知或连接。
		return natx.ConnectionAcquireAlertPolicy{}, ErrResourceRegistrationClosed
	}
	if err := ctx.Err(); err != nil {
		return natx.ConnectionAcquireAlertPolicy{}, err
	}
	if !rule.Enabled {
		return natx.ConnectionAcquireAlertPolicy{}, nil
	}
	handle, err := LookupNotificationRoutes(scope)
	if err != nil {
		return natx.ConnectionAcquireAlertPolicy{}, err
	}
	var policy natx.ConnectionAcquireAlertPolicy
	err = handle.Use(ctx, func(value NotificationRoutes) error {
		routes, valid := value.(serviceNotificationRoutes)
		if !valid || routes.gate != scope.gate || routes.runtime.state == nil || routes.runtime.state.registry.state.plan != state.notifications.state {
			// 名称和版本相同不能替代原配置与原Gate；外来或转授接口也不能把来源接到另一队列。
			return ErrConnectionAcquireAlertConfigInvalid
		}
		route, found, err := routes.Route(rule.ProviderRef)
		if err != nil || !found {
			return ErrConnectionAcquireAlertConfigInvalid
		}
		policy, err = natx.NewConnectionAcquireAlertPolicy(natx.ConnectionAcquireAlertConfig{
			Route:                route,
			Identity:             state.identity,
			Severity:             rule.Severity,
			CooldownMilliseconds: rule.CooldownMilliseconds,
			Purposes:             rule.Purposes,
		})
		return err
	})
	return policy, err
}
