package napp

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	consul "nasa/nadisc-consul"
)

const defaultDiscoveryEligibilityOwner = "discovery"

type discoveryRegistrationBinding struct {
	plan        *DiscoveryEligibilityPlan
	name        string
	listener    string
	eligibility string
}

// assembleDiscoveryRegistrations 业务作用：在应用取得资源前为同代声明固定唯一的实际发布者和启动确认。
// 参数说明：
// - components：宿主提供的监听、资格与可选显式注册组件。
// 返回：包含缺省资格和 Consul HTTP 发布者的独立组件列表，以及必需确认的注册名称。声明缺少可用监听或发布者时拒绝。
func assembleDiscoveryRegistrations(components []Component) ([]Component, []string, error) {
	var runtime *DiscoveryRuntime
	for _, component := range components {
		if component.discoveryRuntime != nil {
			runtime = component.discoveryRuntime
			break
		}
	}
	if runtime == nil {
		return components, nil, nil
	}
	plan := runtime.plan
	fields := plan.eligibility.declaration.(map[string]any)
	registrations, _ := fields["registrations"].(map[string]any)
	if len(registrations) == 0 {
		return components, nil, nil
	}
	byName := make(map[string]Component, len(components))
	explicit := make(map[string]*discoveryRegistrationBinding)
	var eligibilityOwner string
	for _, component := range components {
		byName[component.Name] = component
		if binding := component.discoveryBinding; binding != nil {
			if explicit[binding.name] != nil {
				return nil, nil, fmt.Errorf("%w: duplicate publisher for %q", ErrDiscoveryRuntime, binding.name)
			}
			explicit[binding.name] = binding
			if _, declared := registrations[binding.name]; declared {
				if eligibilityOwner != "" && eligibilityOwner != binding.eligibility {
					// 统一声明使用固定资格目录，跨目录的发布者无法共享本代声明的目标归属。
					return nil, nil, fmt.Errorf("%w: registration publishers must share eligibility", ErrDiscoveryRuntime)
				}
				eligibilityOwner = binding.eligibility
			}
		}
	}
	if eligibilityOwner == "" {
		eligibilityOwner = defaultDiscoveryEligibilityOwner
	}
	managed := make(map[string]DiscoveryRegistrationReadiness)
	var pending []string
	var generated []Component
	for _, name := range slices.Sorted(maps.Keys(registrations)) {
		registration := registrations[name].(map[string]any)
		qualifier, _ := discoveryRegistrationQualifier(registration)
		provider := plan.connections[qualifier].(map[string]any)["provider"]
		required, _ := readNacosStartupRequired(registration)
		critical, _ := registration["readiness_critical"].(bool)
		policy := DiscoveryRegistrationReadiness{StartupRequired: required, ReadinessCritical: critical}
		if required {
			pending = append(pending, name)
		}
		if binding := explicit[name]; binding != nil {
			// 显式发布者必须来自完整相同的启动声明，借用同名资格或监听不能替代本代注册。
			installed, present := byName[binding.eligibility].discoveryManaged[name]
			listener, listening := byName[binding.listener]
			if binding.plan == nil || !reflect.DeepEqual(binding.plan.declaration, plan.eligibility.declaration) || !present || installed != policy ||
				!listening || (listener.httpListener == nil && binding.listener != serviceGRPCName) {
				return nil, nil, fmt.Errorf("%w: incompatible publisher for %q", ErrDiscoveryRuntime, name)
			}
			continue
		}
		if provider != "consul" {
			// 将缺席的注册写入者作为装配错误，查询来源可用不能替代注册确认。
			return nil, nil, fmt.Errorf("%w: registration %q requires an explicit managed publisher", ErrDiscoveryRuntime, name)
		}
		file, err := plan.eligibility.ConsulHTTPRegistration(name)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: registration %q: %w", ErrDiscoveryRuntime, name, err)
		}
		listener := byName[file.options.ListenerOwner].httpListener
		if listener == nil {
			return nil, nil, fmt.Errorf("%w: registration %q has no matching HTTP listener", ErrDiscoveryRuntime, name)
		}
		if file.options.TTL == 0 {
			authority := byName[listener.options.AuthorizationOwner].httpAuthorization
			if authority == nil || authority.options.DiscoveryEligibilityOwner != eligibilityOwner {
				return nil, nil, fmt.Errorf("%w: registration %q has no matching eligibility probe", ErrDiscoveryRuntime, name)
			}
		}
		if owner, exists := byName[eligibilityOwner]; exists {
			if installed, present := owner.discoveryManaged[name]; !present || installed != file.readiness {
				return nil, nil, fmt.Errorf("%w: incompatible eligibility for %q", ErrDiscoveryRuntime, name)
			}
		} else {
			managed[name] = file.readiness
		}
		generated = append(generated, runtime.consulRegistration(file, eligibilityOwner))
	}
	if len(managed) != 0 {
		options, err := plan.eligibility.RegistrationEligibilityOptions()
		if err != nil {
			return nil, nil, err
		}
		options.Managed = managed
		options.Name = eligibilityOwner
		eligibility, err := NewDiscoveryEligibilityComponent(*options)
		if err != nil {
			return nil, nil, err
		}
		generated = append(generated, eligibility)
	}
	return append(slices.Clone(components), generated...), pending, nil
}

// collectExplicitDiscoveryStartup 业务作用：把实际发布组件需要确认的目标纳入同一应用启动屏障。
// 参数说明：
// - components：已装配的发布组件和资格目录。
// - pending：统一声明已经纳入的必需目标。
// 返回：包含显式发布者目标的有序集合；独立资格声明本身不代表存在发布者。
func collectExplicitDiscoveryStartup(components map[string]Component, pending []string) []string {
	for _, component := range components {
		binding := component.discoveryBinding
		if binding == nil || slices.Contains(pending, binding.name) {
			continue
		}
		if components[binding.eligibility].discoveryManaged[binding.name].StartupRequired {
			pending = append(pending, binding.name)
		}
	}
	slices.Sort(pending)
	return pending
}

// consulRegistration 业务作用：用本代 Consul 池和实际 HTTP 监听装配原注册监督，令摘流先于连接池释放。
// 参数说明：
// - file：已冻结的 Consul HTTP 注册、连接和探针策略。
// - eligibilityOwner：统一注册实际使用的本地资格目录名。
// 返回：可交给原应用生命周期的发布组件，仅准备阶段读取已取得的本代连接。
func (runtime *DiscoveryRuntime) consulRegistration(file *ConsulHTTPRegistrationFilePlan, eligibilityOwner string) Component {
	options := file.options
	options.Name = "consul-http:" + options.Registration
	options.DiscoveryEligibilityOwner = eligibilityOwner
	options.expectedReadiness = &file.readiness
	var registrar Component
	return Component{
		Name:         options.Name,
		Dependencies: []string{DiscoveryRuntimeComponent, options.ListenerOwner, options.DiscoveryEligibilityOwner},
		Prepare: func(ctx context.Context, scope *Scope) error {
			// 必须由本代连接持有传输和读写端点，避免另建归属及凭据不同的 agent。
			binding := runtime.consul[file.qualifier]
			if binding == nil || binding.openAgent == nil {
				return ErrConsulHTTPRegistration
			}
			openAgent := func(ctx context.Context) (*consul.Agent, error) {
				agent, err := binding.openAgent(ctx)
				if err != nil {
					return nil, err
				}
				if !agent.MatchesRegistrationSource(binding.catalog, file.source) {
					return nil, ErrConsulHTTPRegistration
				}
				return agent, nil
			}
			var err error
			registrar, err = newConsulHTTPRegistrationComponent(nil, openAgent, binding.catalog, options)
			if err != nil {
				return err
			}
			return registrar.Prepare(ctx, scope)
		},
		Start: func(ctx context.Context) error {
			return registrar.Start(ctx)
		},
		StopAdmission: func() {
			if registrar.StopAdmission != nil {
				registrar.StopAdmission()
			}
		},
		Drain: func(ctx context.Context) error {
			if registrar.Drain != nil {
				return registrar.Drain(ctx)
			}
			return nil
		},
	}
}

// waitDiscoveryStartup 业务作用：实际监听开放供资格探测后，等原注册的真实健康确认再交付启动成功。
// 参数说明：
// - ctx：本次应用启动的取消与期限，未设期限时沿用注册监督的缺省启动预算。
// 返回：全部必需目标确认后为 nil；超时或原应用停止时返回失败。
func (a *Application) waitDiscoveryStartup(ctx context.Context) error {
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}
	a.mu.Lock()
	registry := a.initializerReadiness
	a.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return errors.Join(ErrDiscoveryRuntime, err)
		}
		// 同时复验全部必需目标。先完成的实例失权后，仍需重新确认才可交付应用启动成功。
		if a.discoveryStartupReady(registry) {
			if err := a.publishStartupAdmission(ctx, registry); err != errDiscoveryStartupPending {
				return err
			}
		}
		select {
		case <-a.discoveryChanged:
		case <-ctx.Done():
			return errors.Join(ErrDiscoveryRuntime, ctx.Err())
		}
	}
}

// discoveryRequiredReadyLocked 业务作用：复验来自显式及统一发布路径的所有必要确认。
// 参数说明：
// - registry：包含本应用各实际发布者证据的目录，调用者持有其锁。
// - now：同一轮验证使用的单调时刻。
// 返回：所有必需远端注册均具备当前确认时为 true。
func (a *Application) discoveryRequiredReadyLocked(registry *ReadinessRegistry, now time.Time) bool {
	if a.grpcRegistrationStartup && !registry.grpcRegistrationReadyLocked(now) {
		return false
	}
	return registry.discoveryStartupReadyLocked(a.discoveryStartup, now)
}

// grpcRegistrationAwaitingConfirmation 业务作用：在关门前确定本代超时是否仍缺固定 gRPC 注册证据。
// 参数说明：
// - registry：本代实际注册发布目录。
// 返回：仅在框架已开放传输、业务尚未开放且证据缺失时为 true。
func (a *Application) grpcRegistrationAwaitingConfirmation(registry *ReadinessRegistry) bool {
	a.gate.mu.RLock()
	defer a.gate.mu.RUnlock()
	if a.gate.closed || a.gate.open || !a.gate.transport || registry == nil {
		return false
	}
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return !registry.grpcRegistrationReadyLocked(time.Now())
}

// grpcRegistrationReadyLocked 业务作用：使启动发布和期限归因使用同一 gRPC 确认证据。
// 参数说明：
// - now：在同一目录读锁下取得的证据复验时刻。
// 返回：已登记且当前有效的确认才返回 true。调用方持目录锁。
func (registry *ReadinessRegistry) grpcRegistrationReadyLocked(now time.Time) bool {
	index, exists := registry.byName[serviceGRPCRegistrationName]
	if !exists {
		return false
	}
	state, _ := registry.entries[index].effectiveReadiness(now)
	return state == DependencyReady
}

// discoveryStartupReady 业务作用：用同一时刻的远端观察复验全部必需注册，禁止组合曾经各自通过的过期证据。
// 参数说明：
// - registry：本代注册证据目录，尚未安装时为空。
// 返回：在同一目录读锁下均曾确认并仍然可用时为 true。
func (a *Application) discoveryStartupReady(registry *ReadinessRegistry) bool {
	if registry == nil {
		return false
	}
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return a.discoveryRequiredReadyLocked(registry, time.Now())
}

// discoveryStartupReadyLocked 业务作用：在发布业务准入时以同一单调时刻复验本代全部目标。
// 参数说明：
// - names：装配时冻结的必需注册名称。
// - now：锁内取得的本次证据时刻。
// 返回：历史确认和当前健康同时成立时为 true。调用者持有原目录锁。
func (registry *ReadinessRegistry) discoveryStartupReadyLocked(names []string, now time.Time) bool {
	for _, name := range names {
		for _, dependency := range []string{discoveryStartupPrefix + name, discoveryRegistrationPrefix + name} {
			index, exists := registry.byName[dependency]
			if !exists {
				return false
			}
			if state, _ := registry.entries[index].effectiveReadiness(now); state != DependencyReady {
				return false
			}
		}
	}
	return true
}
