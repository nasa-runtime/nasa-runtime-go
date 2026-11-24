package nagrpc

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
)

var ErrMethodPolicy = errors.New("nagrpc: invalid policy for registered RPC method")

// MethodPolicy 为一个完整的 gRPC 方法路径设置可选的身份、在途数和速率限制。
type MethodPolicy struct {
	RequirePeerIdentity bool
	MaxConcurrentRPCs   int
	RequestsPerSecond   uint32
	Burst               uint32
}

type methodAdmission struct {
	policy     MethodPolicy
	active     int
	tokens     float64
	lastRefill time.Time
}

// freezeMethodPolicies 业务作用：仅允许当前实际装配的方法持有独立准入规则，并隔离调用方后续修改。
// 参数说明：
// - config：本 listener 预算及宿主提交的方法策略。
// - shapes：当前已经冻结的全部实际方法形状。
// 返回：完整路径对应的策略快照；路径未装配、并发超出总额度或速率组合不合法时返回 ErrMethodPolicy。
func freezeMethodPolicies(config ServerConfig, shapes map[string]bool) (map[string]MethodPolicy, error) {
	if len(config.MethodPolicies) == 0 {
		return nil, nil
	}
	if len(config.MethodPolicies) > MaxMethods {
		return nil, ErrMethodPolicy
	}
	policies := make(map[string]MethodPolicy, len(config.MethodPolicies))
	for path, policy := range config.MethodPolicies {
		if _, known := shapes[path]; !known || policy.MaxConcurrentRPCs < 0 || policy.MaxConcurrentRPCs > config.MaxConcurrentRPCs ||
			(policy.RequestsPerSecond == 0) != (policy.Burst == 0) ||
			policy.RequestsPerSecond > 1_000_000 || policy.Burst > 2_000_000 || policy.Burst < policy.RequestsPerSecond {
			return nil, ErrMethodPolicy
		}
		policies[path] = policy
	}
	return policies, nil
}

// freezeRPCShapes 业务作用：为实际业务、health 与可选反射冻结完整路径及调用形状。
// 参数说明：
// - services：当前节点已验证的全部业务描述。
// - reflectServices：当前节点是否开放标准反射流。
// 返回：完整方法路径映射，值为该方法是否采用流式执行期限。
func freezeRPCShapes(services []registeredService, reflectServices bool) map[string]bool {
	shapes := make(map[string]bool)
	addRPCPaths(shapes, &healthpb.Health_ServiceDesc)
	if reflectServices {
		addRPCPaths(shapes, &reflectionpb.ServerReflection_ServiceDesc)
	}
	for i := range services {
		addRPCPaths(shapes, &services[i].descriptor)
	}
	return shapes
}

// addRPCPaths 业务作用：用实际装配的 gRPC 描述登记可执行的标准方法名和形状。
// 参数说明：
// - shapes：本计划接受的标准方法路径和流形状。
// - service：经过验证且将实际注册的服务描述。
// 返回：登记服务的单次和流式方法路径，无额外路由。
func addRPCPaths(shapes map[string]bool, service *grpc.ServiceDesc) {
	prefix := "/" + service.ServiceName + "/"
	for _, method := range service.Methods {
		shapes[prefix+method.MethodName] = false
	}
	for _, stream := range service.Streams {
		shapes[prefix+stream.StreamName] = true
	}
}

// newMethodAdmission 业务作用：为绑定的节点实例独立初始化方法容量和速率状态。
// 参数说明：
// - policies：已校验的固定路径与策略。
// 返回：每个配置的方法都有私有在途状态和初始满桶，跨 Bind 不共享额度。
func newMethodAdmission(policies map[string]MethodPolicy) map[string]*methodAdmission {
	if len(policies) == 0 {
		return nil
	}
	now := time.Now()
	methods := make(map[string]*methodAdmission, len(policies))
	for path, policy := range policies {
		methods[path] = &methodAdmission{
			policy:     policy,
			tokens:     float64(policy.Burst),
			lastRefill: now,
		}
	}
	return methods
}

// checkTransportAdmission 业务作用：在 gRPC 读取和解码业务消息之前确认原连接、身份及准入预约。
// 参数说明：
// - ctx：包含实际认证状态的原传输上下文。
// - info：HTTP/2 交付的完整方法路径和请求头。
// 返回：实际路由得到带执行期限的原预约。失去资格、身份或容量时立即拒绝。
func (s *serverState) checkTransportAdmission(ctx context.Context, info *tap.Info) (context.Context, error) {
	path := info.FullMethodName
	// 准入和方法策略只使用规范路径，避免传输接受不同路径拼法后进入同一个受保护处理器。
	if len(path) == 0 || path[0] != '/' {
		return ctx, status.Error(codes.Unimplemented, "invalid gRPC method path")
	}
	if !s.admitConnectionRequest(ctx) {
		return ctx, status.Error(codes.Unavailable, "server connection is not serving")
	}
	streaming, known := s.shapes[path]
	if !known {
		return ctx, nil
	}
	method := s.methods[path]
	// 在消息进入解码之前拒绝缺少真实证书证据的调用，避免自报身份占用业务处理额度。
	if method != nil && method.policy.RequirePeerIdentity && verifiedPeerLeaf(ctx) == nil {
		return ctx, status.Error(codes.Unauthenticated, "verified gRPC peer identity is required")
	}
	return s.reserveCall(ctx, path, streaming)
}

// takeRateToken 业务作用：在确认业务容量之后对方法消耗一次速率令牌。
// 参数说明：
// - now：当前节点准入锁内取得的单调时刻。
// 返回：未启用速率或令牌充足时允许；令牌耗尽时立即拒绝且不排队。调用者持有准入锁。
func (m *methodAdmission) takeRateToken(now time.Time) bool {
	if m.policy.RequestsPerSecond == 0 {
		return true
	}
	m.tokens = min(float64(m.policy.Burst), m.tokens+now.Sub(m.lastRefill).Seconds()*float64(m.policy.RequestsPerSecond))
	m.lastRefill = now
	if m.tokens < 1 {
		return false
	}
	m.tokens--
	return true
}
