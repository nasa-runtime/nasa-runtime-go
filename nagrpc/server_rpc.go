package nagrpc

import (
	"context"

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
// - handler：生成服务绑定的实际调用入口。
// 返回：原业务回复或错误。关闭和容量耗尽在进入业务前拒绝。
func (s *serverState) unaryRPC(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := s.admitRPC(); err != nil {
		return nil, err
	}
	defer s.releaseRPC()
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
	if err := s.admitRPC(); err != nil {
		return err
	}
	defer s.releaseRPC()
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

// admitRPC 业务作用：在同一节点锁内复验激活资格并取得一份真实 RPC 容量。
// 参数说明: 无。
// 返回：接受时增加在途数，停止交付 Unavailable，容量耗尽交付 ResourceExhausted。
func (s *serverState) admitRPC() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 停机先于所有后续受理，无论请求来自新连接或已经建立的 HTTP/2 连接。
	if s.phase != Running {
		return status.Error(codes.Unavailable, "server is not serving")
	}
	if s.active == s.config.MaxConcurrentRPCs {
		return status.Error(codes.ResourceExhausted, "server RPC capacity exhausted")
	}
	s.active++
	return nil
}

// releaseRPC 业务作用：已受理处理器及其 defer 实际结束后归还当前节点容量。
// 参数说明: 无。
// 返回：在途数减少，无论宿主已请求排干或传输已取消。
func (s *serverState) releaseRPC() {
	s.mu.Lock()
	s.active--
	s.mu.Unlock()
}
