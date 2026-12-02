package napp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sync/atomic"

	"nasa/nadisc"
)

const DiscoveryRuntimeComponent = "discovery.runtime"

var (
	ErrDiscoveryRuntime      = errors.New("napp: invalid managed discovery runtime")
	ErrDiscoveryRuntimeOwned = errors.New("napp: managed discovery component already belongs to an application")
)

// DiscoveryRuntimePlan 保有同一配置代的具名发现来源和共享资源限制。
type DiscoveryRuntimePlan struct {
	eligibility *DiscoveryEligibilityPlan
	connections map[string]any
	required    map[string]bool
	limits      nadisc.OwnerLimits
	primary     string
}

// DiscoveryRuntime 是只允许查找同代发现连接的应用观察入口。
type DiscoveryRuntime struct {
	claimed atomic.Bool
	plan    *DiscoveryRuntimePlan
	owner   atomic.Pointer[nadisc.Owner]
	closers []func(context.Context) error
	consul  map[string]*discoveryConsulBinding
}

// DiscoveryRuntimePlan 业务作用：冻结整个 discovery 目录及共享额度，供同一组件装配全部 provider。
// 参数说明：
// - ctx：读取配置快照的应用预算。
// 返回：启用时交付同代计划，关闭时返回 nil 和 nil，未知额度及无效配置拒绝。
func (s *ConfigSnapshot) DiscoveryRuntimePlan(ctx context.Context) (*DiscoveryRuntimePlan, error) {
	eligibility, err := s.DiscoveryEligibilityPlan(ctx)
	if err != nil || eligibility.options == nil {
		return nil, err
	}
	fields := eligibility.declaration.(map[string]any)
	connections, _ := fields["connections"].(map[string]any)
	registrations, _ := fields["registrations"].(map[string]any)
	limits := struct {
		nadisc.OwnerLimits
		MaxRegistrations int `json:"max_registrations"`
	}{
		OwnerLimits:      nadisc.DefaultOwnerLimits(),
		MaxRegistrations: 64,
	}
	if raw, exists := fields["limits"]; exists && !decodeDiscoveryRuntimeSection(raw, &limits) {
		return nil, ErrDiscoveryRuntime
	}
	if limits.MaxRegistrations < 1 || limits.MaxRegistrations > 65536 || len(registrations) > limits.MaxRegistrations {
		return nil, ErrDiscoveryRuntime
	}
	primary, _ := fields["default_connection"].(string)
	required := make(map[string]bool)
	for _, raw := range registrations {
		registration, _ := raw.(map[string]any)
		qualifier, _ := discoveryRegistrationQualifier(registration)
		needed, valid := readNacosStartupRequired(registration)
		if !valid {
			return nil, ErrDiscoveryRuntime
		}
		required[qualifier] = required[qualifier] || needed
	}
	return &DiscoveryRuntimePlan{
		eligibility: eligibility,
		connections: connections,
		required:    required,
		limits:      limits.OwnerLimits,
		primary:     primary,
	}, nil
}

// Component 业务作用：为一个应用独占准备、摘流、实际退出及连接池释放责任，装配时核对同代注册。
// 参数说明: 无。
// 返回：独占应用组件和只读运行入口。空计划拒绝，后端直到 Prepare 才创建。
func (plan *DiscoveryRuntimePlan) Component() (Component, *DiscoveryRuntime, error) {
	if plan == nil || plan.eligibility == nil {
		return Component{}, nil, ErrDiscoveryRuntime
	}
	runtime := &DiscoveryRuntime{
		plan:   plan,
		consul: make(map[string]*discoveryConsulBinding),
	}
	return Component{
		Name:             DiscoveryRuntimeComponent,
		discoveryRuntime: runtime,
		Prepare: func(ctx context.Context, scope *Scope) error {
			specs := make([]nadisc.ConnectionSpec, 0, len(plan.connections))
			for _, name := range slices.Sorted(maps.Keys(plan.connections)) {
				// 保留已取得的连接池责任，后续配置无效时由原组件逆序清理。
				spec, closeProvider, err := runtime.openConnection(ctx, name)
				if closeProvider != nil {
					runtime.closers = append(runtime.closers, closeProvider)
				}
				if err != nil {
					return errors.Join(ErrDiscoveryRuntime, err)
				}
				specs = append(specs, spec)
			}
			owner, err := nadisc.NewOwner(specs, plan.primary, plan.limits)
			if err != nil {
				return err
			}
			runtime.owner.Store(owner)
			// 全部必需来源确认之前不公布资源，避免上层客户端看到半准备的目录。
			if err := owner.Prepare(ctx); err != nil {
				return err
			}
			return Provide(scope, DiscoveryRuntimeComponent, runtime)
		},
		StopAdmission: func() {
			runtime.owner.Load().StopAdmission()
		},
		Drain: runtime.drain,
	}, runtime, nil
}

// Connection 业务作用：按确切 qualifier 取得由应用托管的共享发现来源。
// 参数说明：
// - name：已声明的 qualifier，空字符串选择配置默认值或 primary。
// 返回：原连接。准备未完成、来源不匹配或停止时拒绝。
func (r *DiscoveryRuntime) Connection(name string) (*nadisc.Connection, error) {
	if r == nil {
		return nil, ErrDiscoveryRuntime
	}
	return r.owner.Load().Connection(name)
}

// drain 业务作用：先确认发现实际工作全部结束，再归还其独占传输池。
// 参数说明：
// - ctx：应用本次停机的绝对期限。
// 返回：全部关闭成功才释放原组件。任何实际未完成任务保留原责任。
func (r *DiscoveryRuntime) drain(ctx context.Context) error {
	if owner := r.owner.Load(); owner != nil {
		if err := owner.Close(ctx); err != nil {
			return err
		}
	}
	for len(r.closers) > 0 {
		last := len(r.closers) - 1
		if err := r.closers[last](ctx); err != nil {
			return err
		}
		r.closers = r.closers[:last]
	}
	return nil
}

// decodeDiscoveryRuntimeSection 业务作用：把已限制大小的同代配置投影到严格固定的后端字段。
// 参数说明：
// - raw：配置快照已验证的原对象。
// - target：当前待冻结的目标声明。
// 返回：全部未知字段、类型错配及非对象均拒绝。
func decodeDiscoveryRuntimeSection(raw any, target any) bool {
	if _, valid := raw.(map[string]any); !valid {
		return false
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target) == nil
}
