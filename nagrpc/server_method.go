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
	policy MethodPolicy
	active int
	rate   tokenBucket
}

// valid 业务作用：确保方法并发和令牌限制收紧监听器预算，且补回速率和突发容量一致。
// 参数说明：
// - maxRPCs：当前监听器的在途 RPC 总上限。
// 返回：可安全安装的策略为 true。零并发沿全局上限，速率与突发同时为零时停用令牌限制。
func (policy MethodPolicy) valid(maxRPCs int) bool {
	return policy.MaxConcurrentRPCs >= 0 && policy.MaxConcurrentRPCs <= maxRPCs &&
		(policy.RequestsPerSecond == 0) == (policy.Burst == 0) &&
		policy.RequestsPerSecond <= 1_000_000 && policy.Burst <= 2_000_000 && policy.Burst >= policy.RequestsPerSecond
}

// validateMethodPolicies 业务作用：仅允许当前实际装配的方法持有独立准入规则。
// 参数说明：
// - config：监听器预算及已经冻结的宿主策略。
// - shapes：当前已经冻结的全部实际方法形状。
// 返回：全部策略对应已冻结路径时成功，任何未知路径拒绝发布整个计划。
func validateMethodPolicies(config ServerConfig, shapes map[string]RPCMethod) error {
	for path := range config.MethodPolicies {
		if _, known := shapes[path]; !known {
			return ErrMethodPolicy
		}
	}
	return nil
}

// freezeRPCShapes 业务作用：为实际业务、health 与可选反射冻结完整路径及调用形状。
// 参数说明：
// - services：当前节点已验证的全部业务描述。
// - reflectServices：当前节点是否开放标准反射流。
// 返回：完整方法路径与生成服务声明的调用形状，用于业务准入和指标身份。
func freezeRPCShapes(services []registeredService, reflectServices bool) map[string]RPCMethod {
	shapes := make(map[string]RPCMethod)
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
func addRPCPaths(shapes map[string]RPCMethod, service *grpc.ServiceDesc) {
	prefix := "/" + service.ServiceName + "/"
	for _, method := range service.Methods {
		shapes[prefix+method.MethodName] = RPCMethod{
			Service: service.ServiceName,
			Method:  method.MethodName,
			RPCType: "unary",
		}
	}
	for _, stream := range service.Streams {
		shape := "server_streaming"
		if stream.ClientStreams {
			shape = "client_streaming"
			if stream.ServerStreams {
				shape = "bidirectional_streaming"
			}
		}
		shapes[prefix+stream.StreamName] = RPCMethod{
			Service: service.ServiceName,
			Method:  stream.StreamName,
			RPCType: shape,
		}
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
			policy: policy,
			rate:   newTokenBucket(policy.RequestsPerSecond, policy.Burst, now),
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
	connection := s.admitConnectionRequest(ctx)
	if connection == nil {
		return ctx, status.Error(codes.Unavailable, "server connection is not serving")
	}
	shape, known := s.shapes[path]
	if !known {
		return ctx, nil
	}
	method := s.methods[path]
	// 在消息进入解码之前拒绝缺少真实证书证据的调用，避免自报身份占用业务处理额度。
	if method != nil && method.policy.RequirePeerIdentity && verifiedPeerLeaf(ctx) == nil {
		s.mu.Lock()
		s.rpcCounters[path].reject(rpcPeerIdentity)
		s.mu.Unlock()
		return ctx, status.Error(codes.Unauthenticated, "verified gRPC peer identity is required")
	}
	return s.reserveHostCall(ctx, connection, path, shape.RPCType != "unary")
}
