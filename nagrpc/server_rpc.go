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

// unaryRPC 业务作用：执行已经通过传输准入的单次 RPC，并在交付响应前复验原执行期限。
// 参数说明：
// - ctx：由 gRPC 传输交付的原请求上下文。
// - request：本次由生成代码解码的消息。
// - handler：生成服务绑定的实际调用入口。
// 返回：期限内交付原业务回复或错误，迟到回复返回期限或取消结局。
func (s *serverState) unaryRPC(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	reservation, err := s.claimCall(ctx)
	if err != nil {
		return nil, err
	}
	if err := reservation.acceptDecodedBytes(); err != nil {
		return nil, err
	}
	reply, err := handler(ctx, request)
	if expired := callContextError(ctx); expired != nil {
		return nil, expired
	}
	if err != nil {
		return reply, err
	}
	size, err := protobufPayloadSize(reply)
	if err != nil {
		return nil, err
	}
	if _, err := reservation.beginSendBytes(size); err != nil {
		return nil, err
	}
	return reply, nil
}

// streamRPC 业务作用：为真实流生命期保留共享总容量，并把健康订阅绑定到节点的健康撤销。
// 参数说明：
// - service：生成流处理器的原服务实例。
// - stream：客户端流、服务端流或双向流的传输。
// - info：gRPC 交付的完整方法路径和流向。
// - handler：生成服务的实际流处理入口。
// 返回：流处理完成或固定拒绝。业务流随原传输排干，健康订阅随健康状态停止。
func (s *serverState) streamRPC(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	ctx := stream.Context()
	reservation, err := s.claimCall(ctx)
	if err != nil {
		return err
	}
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
	err = handler(service, &messageLimitedStream{
		ServerStream:  stream,
		reservation:   reservation,
		pauseAfterEOF: info.IsClientStream && !info.IsServerStream,
		singleRequest: !info.IsClientStream,
	})
	if expired := callContextError(ctx); expired != nil {
		return expired
	}
	return err
}

// admitRPC 业务作用：在同一节点锁内复验激活资格、原连接、全局和方法容量及速率。
// 参数说明：
// - connection：原传输交付的 TCP 连接，调用前已初步验证。
// - path：实际生成方法的规范路径。
// - receiveBytes：进入一元解码前需要立即获得的接收预留，流到实际读取时再获得。
// 返回：受理时交付需要保留到 Handler 结束的可选方法额度。停止或容量耗尽返回固定拒绝。
func (s *serverState) admitRPC(connection *acceptedConnection, path string, receiveBytes uint64) (*methodAdmission, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 停机或连接退役可能发生在初次验证与宿主受理之间，失权连接不能取得新的业务预约。
	if s.phase != Running || s.connections[connection.address] != connection {
		return nil, status.Error(codes.Unavailable, "server is not serving")
	}
	if connection.activeRPCs == s.config.Connections.MaxConcurrentRPCs {
		s.rpcCounters[path].reject(rpcConnectionConcurrency)
		return nil, status.Error(codes.ResourceExhausted, "gRPC connection RPC capacity exhausted")
	}
	if s.active == s.config.MaxConcurrentRPCs {
		s.rpcCounters[path].reject(rpcProcessConcurrency)
		return nil, status.Error(codes.ResourceExhausted, "server RPC capacity exhausted")
	}
	if receiveBytes > s.config.RPC.MaxInflightMessageBytes-s.inflightBytes {
		return nil, status.Error(codes.ResourceExhausted, "gRPC message budget exhausted")
	}
	method := s.methods[path]
	if method != nil {
		if method.policy.MaxConcurrentRPCs > 0 && method.active == method.policy.MaxConcurrentRPCs {
			s.rpcCounters[path].reject(rpcMethodConcurrency)
			return nil, status.Error(codes.ResourceExhausted, "gRPC method concurrency exhausted")
		}
		// 先保证连接、监听器和方法容量再消费速率，容量拒绝不能用掉下一次受理的令牌。
		if !method.rate.take(time.Now()) {
			s.rpcCounters[path].reject(rpcMethodRate)
			return nil, status.Error(codes.ResourceExhausted, "gRPC method rate exhausted")
		}
		method.active++
	}
	connection.activeRPCs++
	s.active++
	s.inflightBytes += receiveBytes
	s.calls.Add(1)
	return method, nil
}
