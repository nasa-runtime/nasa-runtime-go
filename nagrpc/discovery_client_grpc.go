package nagrpc

import (
	"context"
	"io"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var _ grpc.ClientConnInterface = (*DiscoveryClient)(nil)

type managedDiscoveryStream struct {
	grpc.ClientStream
	serverStreaming bool
	mu              sync.Mutex
	request         *managedDiscoveryCall
	operations      int
	terminal        error
}

// Invoke 业务作用：为标准生成客户端执行一次受限的一元发现调用。
// 参数说明：
// - ctx：原调用的取消与期限。
// - method：生成客户端的完整 RPC 路径。
// - args：交给 grpc-go 编码的请求。
// - reply：交给 grpc-go 解码的响应目标。
// - opts：本次调用使用的标准 grpc-go 选项。
// 返回：业务和发现的原最终结果，整个调用结束后才归还当前连接。
func (c *DiscoveryClient) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	return c.Use(ctx, func(budget context.Context, conn grpc.ClientConnInterface) error {
		return conn.Invoke(budget, method, args, reply, opts...)
	})
}

// NewStream 业务作用：为标准生成客户端取得一次受发现权威管理的实际流，并把连接责任保存到流终态。
// 参数说明：
// - ctx：原调用取消与期限，内部预算覆盖实际流。
// - desc：生成客户端提供的流方向描述。
// - method：生成客户端提供的完整 RPC 路径。
// - opts：本次流的 grpc-go 选项。
// 返回：真实流。初始化或提交失败时取消原请求，正常结束或取消后等待实际 I/O 归还连接。
func (c *DiscoveryClient) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	if desc == nil {
		return nil, ErrDiscoveryClientOptions
	}
	description := *desc
	request, err := c.beginCall(ctx)
	if err != nil {
		return nil, err
	}
	delivered := false
	defer func() {
		if !delivered {
			request.release()
		}
	}()
	var native grpc.ClientStream
	err = request.owner.submitCall(request.ctx, request.candidate, request.observed, func() error {
		var err error
		native, err = request.conn.NewStream(request.ctx, &description, method, opts...)
		return err
	})
	if err != nil {
		return nil, err
	}
	if err := request.ctx.Err(); err != nil {
		return nil, err
	}
	stream := &managedDiscoveryStream{
		ClientStream:    native,
		serverStreaming: description.ServerStreams,
		request:         request,
	}
	// deadline 或调用者取消都会收回流资格。仍在读写的原操作负责继续保留请求。
	delivered = true
	context.AfterFunc(request.ctx, func() {
		stream.completeOperation(status.FromContextError(request.ctx.Err()).Err(), false)
	})
	return stream, nil
}

// Header 业务作用：在读取当前流的初始元数据期间保留其真实连接责任。
// 参数说明: 无。
// 返回：标准 grpc-go 初始元数据和结果。终态后的读取使用底层流保留的元数据。
func (s *managedDiscoveryStream) Header() (metadata.MD, error) {
	if err := s.beginOperation(); err == nil {
		defer s.completeOperation(nil, true)
	}
	return s.ClientStream.Header()
}

// CloseSend 业务作用：结束客户端发送方向，同时等待接收方向的实际终态。
// 参数说明: 无。
// 返回：与 grpc-go 相同的关闭发送结果。
func (s *managedDiscoveryStream) CloseSend() error {
	if err := s.beginOperation(); err != nil {
		return nil
	}
	defer s.completeOperation(nil, true)
	return s.ClientStream.CloseSend()
}

// SendMsg 业务作用：让实际发送的编解码、流控等待和网络状态共同占有原借用。
// 参数说明：
// - message：待交给实际传输的 protobuf 消息。
// 返回：原发送结局。流的最后状态仍通过接收确定。
func (s *managedDiscoveryStream) SendMsg(message any) error {
	if err := s.beginOperation(); err != nil {
		return err
	}
	defer s.completeOperation(nil, true)
	return s.ClientStream.SendMsg(message)
}

// RecvMsg 业务作用：让实际接收保留原连接，并识别流的真实结束和最终单一响应。
// 参数说明：
// - message：实际解码的响应目标。
// 返回：原消息或终态错误。最后响应或错误后，已经进入的其他操作退出才收回借用。
func (s *managedDiscoveryStream) RecvMsg(message any) error {
	if err := s.beginOperation(); err != nil {
		return err
	}
	var terminal error
	defer func() {
		s.completeOperation(terminal, true)
	}()
	err := s.ClientStream.RecvMsg(message)
	if err != nil {
		terminal = err
	} else if !s.serverStreaming {
		terminal = io.EOF
	}
	return err
}

// beginOperation 业务作用：在流终态锁下登记仍允许执行的真实 I/O 责任。
// 参数说明: 无。
// 返回：可开始时登记一次，流已经终止时返回先前固定的终态。
func (s *managedDiscoveryStream) beginOperation() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.terminal != nil {
		return s.terminal
	}
	s.operations++
	return nil
}

// completeOperation 业务作用：裁决流终态，并在真实使用归零后移交唯一收尾控制。
// 参数说明：
// - terminal：真实收到的终态或原预算取消原因，nil 表示仍可继续使用。
// - used：本次是否实际完成了一个已登记读写操作。
// 返回：最后责任归还后结束原连接借用和预算，其他操作持续持有原责任。
func (s *managedDiscoveryStream) completeOperation(terminal error, used bool) {
	s.mu.Lock()
	if used {
		s.operations--
	}
	if s.terminal == nil {
		s.terminal = terminal
	}
	var request *managedDiscoveryCall
	// 取消只撤销新 I/O，等原并行的发送或接收全部退出才能释放原连接。
	if s.terminal != nil && s.operations == 0 {
		request = s.request
		s.request = nil
	}
	s.mu.Unlock()
	if request != nil {
		request.release()
	}
}
