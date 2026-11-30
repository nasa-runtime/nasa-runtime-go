package nagrpc

import (
	"errors"
	"maps"
	"slices"
	"sync"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
)

var ErrServiceRegistryClosed = errors.New("nagrpc: service registry closed")

// ServerRegistry 收集一个监听器的生成服务。复制句柄共享原窗口，封口最多交付一份计划。
type ServerRegistry struct {
	state *serverRegistryState
}

type serverRegistryState struct {
	mu          sync.Mutex
	draft       *serverPlanState
	names       map[string]struct{}
	methodsLeft int
}

// NewServerRegistry 业务作用：在业务登记前冻结监听器配置，并为系统服务保留协议身份。
// 参数说明：
// - config：调用方提交的原监听器配置，复制完成前保持方法策略稳定。
// 返回：不占用网络端口的登记窗口；预算、TLS 或模式无效时拒绝。
func NewServerRegistry(config ServerConfig) (*ServerRegistry, error) {
	frozen, memoryBytes, err := freezeServerConfig(config)
	if err != nil {
		return nil, err
	}
	return &ServerRegistry{
		state: &serverRegistryState{
			draft: &serverPlanState{
				config:      frozen,
				memoryBytes: memoryBytes,
			},
			names: map[string]struct{}{
				healthpb.Health_ServiceDesc.ServiceName:               {},
				reflectionpb.ServerReflection_ServiceDesc.ServiceName: {},
			},
			methodsLeft: MaxMethods,
		},
	}, nil
}

// Register 业务作用：为业务服务冻结标准生成描述和接口实现，保持协议路径、服务数量和方法总量的边界。
// 参数说明：
// - service：标准生成描述与对应实现，登记期间由调用方保持描述稳定。
// 返回：完整登记成功或保持原目录；窗口关闭、重复、非法实现、仅健康模式和超限均拒绝。
func (r *ServerRegistry) Register(service Service) error {
	if r == nil || r.state == nil {
		return ErrServiceRegistryClosed
	}
	state := r.state
	state.mu.Lock()
	defer state.mu.Unlock()
	// 封口与登记共用同一权威，任何服务都不能在冻结路由后加入。
	if state.draft == nil {
		return ErrServiceRegistryClosed
	}
	if state.draft.config.HealthOnly || len(state.draft.services) == MaxServices {
		return ErrService
	}
	entry, err := freezeService(service, state.methodsLeft)
	if err != nil {
		return err
	}
	name := entry.descriptor.ServiceName
	if _, exists := state.names[name]; exists {
		return ErrService
	}
	state.names[name] = struct{}{}
	state.methodsLeft -= len(entry.descriptor.Methods) + len(entry.descriptor.Streams)
	state.draft.services = append(state.draft.services, entry)
	return nil
}

// Seal 业务作用：收回登记权，并在装配和绑定前复核完整路由、配置策略和可选反射目录。
// 参数说明: 无。
// 返回：合法完整目录交付唯一不可变计划；验证失败仍永久封口，未发布监听器。
func (r *ServerRegistry) Seal() (*ServerPlan, error) {
	if r == nil || r.state == nil {
		return nil, ErrServiceRegistryClosed
	}
	state := r.state
	state.mu.Lock()
	// 先永久收回窗口，再在唯一草案上验证全局关系，失败不能重新开放旧目录。
	plan := state.draft
	state.draft, state.names = nil, nil
	state.mu.Unlock()
	if plan == nil {
		return nil, ErrServiceRegistryClosed
	}
	if plan.config.HealthOnly != (len(plan.services) == 0) {
		return nil, ErrService
	}
	plan.shapes = freezeRPCShapes(plan.services, plan.config.Reflection)
	plan.rpcMethods = make([]RPCMethod, 0, len(plan.shapes))
	for _, path := range slices.Sorted(maps.Keys(plan.shapes)) {
		plan.rpcMethods = append(plan.rpcMethods, plan.shapes[path])
	}
	if plan.config.Reflection {
		directory, err := prepareReflection(plan.services)
		if err != nil {
			return nil, err
		}
		plan.reflection = directory
	}
	if err := validateMethodPolicies(plan.config, plan.shapes); err != nil {
		return nil, err
	}
	return &ServerPlan{state: plan}, nil
}
