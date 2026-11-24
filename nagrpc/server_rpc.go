package nagrpc

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type healthStream struct {
	grpc.ServerStream
	ctx context.Context
}

// Context 业务作用：让标准健康订阅随节点撤销健康资格一起退出。
// 参数说明: 无。
// 返回：保留原传输上下文及健康停机信号的流生命期。
func (s *healthStream) Context() context.Context {
	return s.ctx
}

// unaryRPC 业务作用：在当前节点开放且总容量可用时执行单次 RPC，直到实际处理器退出才归还许可。
// 参数说明：
// - ctx：由 gRPC 传输交付的原请求上下文。
// - request：本次由生成代码解码的消息。
// - info：当前实际路由的完整方法路径。
// - handler：生成服务绑定的实际调用入口。
// 返回：原业务回复或错误。关闭和容量耗尽在进入业务前拒绝。
func (s *serverState) unaryRPC(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	method, err := s.admitRPC(info.FullMethod)
	if err != nil {
		return nil, err
	}
	defer s.releaseRPC(method)
	return handler(ctx, request)
}

// streamRPC 业务作用：为真实流生命期保留共享总容量，并把健康订阅绑定到节点的健康撤销。
// 参数说明：
// - service：生成流处理器的原服务实例。
// - stream：客户端流、服务端流或双向流的传输。
// - info：gRPC 交付的完整方法路径和流向。
// - handler：生成服务的实际流处理入口。
// 返回：流处理完成或固定拒绝。业务流随原传输排干，健康订阅随健康状态停止。
func (s *serverState) streamRPC(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	method, err := s.admitRPC(info.FullMethod)
	if err != nil {
		return err
	}
	defer s.releaseRPC(method)
	if info.FullMethod == healthpb.Health_Watch_FullMethodName {
		ctx, cancel := context.WithCancel(stream.Context())
		defer cancel()
		stop := context.AfterFunc(s.healthContext, cancel)
		defer stop()
		stream = &healthStream{
			ServerStream: stream,
			ctx:          ctx,
		}
	}
	return handler(service, stream)
}

// admitRPC 业务作用：在同一节点锁内复验激活资格、全局容量、方法容量和方法速率。
// 参数说明：
// - path：实际生成方法的规范路径。
// 返回：受理时交付需要保留到 Handler 结束的可选方法额度。停止或容量耗尽返回固定拒绝。
func (s *serverState) admitRPC(path string) (*methodAdmission, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 停机先于所有后续受理，无论请求来自新连接或已经建立的 HTTP/2 连接。
	if s.phase != Running {
		return nil, status.Error(codes.Unavailable, "server is not serving")
	}
	if s.active == s.config.MaxConcurrentRPCs {
		return nil, status.Error(codes.ResourceExhausted, "server RPC capacity exhausted")
	}
	method := s.methods[path]
	if method != nil {
		if method.policy.MaxConcurrentRPCs > 0 && method.active == method.policy.MaxConcurrentRPCs {
			return nil, status.Error(codes.ResourceExhausted, "gRPC method concurrency exhausted")
		}
		// 先保证全局与方法还有容量再消费速率，容量拒绝不能用掉下一次业务受理的令牌。
		if !method.takeRateToken(time.Now()) {
			return nil, status.Error(codes.ResourceExhausted, "gRPC method rate exhausted")
		}
		method.active++
	}
	s.active++
	return method, nil
}

// releaseRPC 业务作用：已受理处理器及其 defer 实际结束后归还当前节点和方法容量。
// 参数说明：
// - method：本次实际取得的方法状态，未配置独立规则时为 nil。
// 返回：实际在途数减少，无论宿主已请求排干或传输已取消。
func (s *serverState) releaseRPC(method *methodAdmission) {
	s.mu.Lock()
	s.active--
	if method != nil {
		method.active--
	}
	s.mu.Unlock()
}
