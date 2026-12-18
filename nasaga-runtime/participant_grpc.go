package nasaga_runtime

import (
	"context"
	"errors"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"nasa/nagrpc"
	outbox "nasa/naoutbox-core"
	"nasa/nasaga-runtime/sagapb"
)

const (
	commandService    = "nasa.saga.transport.v1.SagaCommandTransport"
	GRPCCommandMethod = "/" + commandService + "/Deliver"
	GRPCResultMethod  = "/nasa.saga.transport.v1.SagaResultTransport/Deliver"
)

type GRPCCommandBinding struct {
	Principal string
	Route     ParticipantCommandRoute
}

type grpcCommandHandler interface {
	// deliver 业务作用：验证握手身份并处理一条原始 Saga 命令。
	// 参数说明：
	// - ctx：服务端实际 RPC 上下文。
	// - request：原始投递请求。
	// 返回：认证失败返回 RPC 状态，认证成功返回业务收据。
	deliver(ctx context.Context, request *sagapb.SagaDeliveryRequest) (*sagapb.SagaDeliveryReceipt, error)
}

type grpcCommandServer struct {
	peers map[string]*grpcCommandPeer
}

type grpcCommandPeer struct {
	producer string
	limit    int
	payload  int
	routes   map[capabilityStepKey]ParticipantCommandRoute
}

// NewGRPCCommandService 业务作用：冻结已验证叶证书指纹与生产者、命令路由的一致映射。
// 参数说明：
// - bindings：同一指纹只能对应一个生产者，每个定义步骤只能登记一次。
// 返回：可交给 nagrpc 的服务声明，空表、无效指纹或路由冲突时拒绝。
func NewGRPCCommandService(bindings []GRPCCommandBinding) (nagrpc.Service, error) {
	if len(bindings) == 0 {
		return nagrpc.Service{}, ErrParticipantExecutionConfig
	}
	server := &grpcCommandServer{peers: make(map[string]*grpcCommandPeer)}
	for _, binding := range bindings {
		digest, ok := strings.CutPrefix(binding.Principal, "sha256:")
		route := binding.Route
		if !ok || !lowerHex(digest, 64) || !route.valid() {
			return nagrpc.Service{}, ErrParticipantExecutionConfig
		}
		peer := server.peers[binding.Principal]
		if peer == nil {
			peer = &grpcCommandPeer{
				producer: route.Producer,
				routes:   make(map[capabilityStepKey]ParticipantCommandRoute),
			}
			server.peers[binding.Principal] = peer
		}
		key := capabilityStepKey{
			definition: route.Definition,
			step:       route.Step,
		}
		// 同一证书不可同时代表两个命令源，同一目标也不可由登记顺序选出执行器。
		if _, exists := peer.routes[key]; exists || peer.producer != route.Producer {
			return nagrpc.Service{}, ErrParticipantExecutionConfig
		}
		peer.routes[key] = route
		peer.limit = max(peer.limit, route.MaxCommandBytes)
		peer.payload = max(peer.payload, route.MaxPayloadBytes)
	}
	return nagrpc.Service{
		Descriptor: &grpc.ServiceDesc{
			ServiceName: commandService,
			HandlerType: (*grpcCommandHandler)(nil),
			Methods: []grpc.MethodDesc{{
				MethodName: "Deliver",
				Handler:    handleGRPCCommand,
			}},
			Metadata: "saga_transport.proto",
		},
		Implementation: server,
	}, nil
}

// handleGRPCCommand 业务作用：在标准 unary 拦截器范围内执行原始命令入口。
// 参数说明：
// - server：冻结的服务实现。
// - ctx：本次传输上下文。
// - decode：gRPC 提供的 protobuf 解码入口。
// - interceptor：监听器已有的治理和准入拦截器。
// 返回：解码、拦截或业务投递结果，失败不伪造业务回执。
func handleGRPCCommand(server any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	request := new(sagapb.SagaDeliveryRequest)
	if err := decode(request); err != nil {
		return nil, err
	}
	handler := server.(grpcCommandHandler)
	if interceptor == nil {
		return handler.deliver(ctx, request)
	}
	info := &grpc.UnaryServerInfo{
		Server:     server,
		FullMethod: GRPCCommandMethod,
	}
	return interceptor(ctx, request, info, func(ctx context.Context, req any) (any, error) {
		return handler.deliver(ctx, req.(*sagapb.SagaDeliveryRequest))
	})
}

// deliver 业务作用：仅向握手身份绑定的执行器投递，未确认的事务保持可重试。
// 参数说明：
// - ctx：携带已验证证书链及入站 metadata 的 RPC 上下文。
// - request：protobuf 封装的原始 JSON。
// 返回：缺少可信身份时返回 Unauthenticated，其余返回确定拒绝、重试、提交或重复。
func (s *grpcCommandServer) deliver(ctx context.Context, request *sagapb.SagaDeliveryRequest) (*sagapb.SagaDeliveryReceipt, error) {
	principal, ok := nagrpc.PeerPrincipal(ctx)
	peer := s.peers[principal]
	// metadata 中的 producer 或指纹不能替代监听器实际验证的证书。
	if !ok || peer == nil {
		return nil, status.Error(codes.Unauthenticated, "untrusted saga producer")
	}
	reject := &sagapb.SagaDeliveryReceipt{
		Kind:   sagapb.SagaReceiptKind_SAGA_RECEIPT_KIND_DETERMINISTIC_REJECT,
		Reason: "saga_command_payload_undecodable",
	}
	raw := request.GetEnvelopeJson()
	command, err := DecodeParticipantCommand(raw, peer.limit, peer.payload)
	if err != nil {
		return reject, nil
	}
	id := command.Identity()
	route, ok := peer.routes[capabilityStepKey{
		definition: id.Definition,
		step:       id.Step,
	}]
	// 外层上限只用于选路，必须重新执行确切目标的字节预算和定义摘要校验。
	if !ok {
		reject.Reason = "saga_command_route_unauthorized"
		return reject, nil
	}
	trace := ""
	if values := metadata.ValueFromIncomingContext(ctx, "traceparent"); len(values) == 1 && validTraceparent(values[0]) {
		trace = values[0]
	}
	outcome, err := route.deliver(ctx, raw, "", trace)
	switch {
	case errors.Is(err, ErrParticipantExecutionContract):
		reject.Reason = "saga_command_route_unauthorized"
		return reject, nil
	case err == nil && outcome == ParticipantDeliveryCommitted:
		return &sagapb.SagaDeliveryReceipt{Kind: sagapb.SagaReceiptKind_SAGA_RECEIPT_KIND_COMMITTED}, nil
	case err == nil && outcome == ParticipantDeliveryDuplicate:
		return &sagapb.SagaDeliveryReceipt{Kind: sagapb.SagaReceiptKind_SAGA_RECEIPT_KIND_DUPLICATE}, nil
	default:
		return &sagapb.SagaDeliveryReceipt{Kind: sagapb.SagaReceiptKind_SAGA_RECEIPT_KIND_RETRYABLE}, nil
	}
}

type GRPCResultPublisher struct {
	conn    *grpc.ClientConn
	timeout time.Duration
}

type verifiedSagaTransport struct{}

// RequireTransportSecurity 业务作用：禁止在明文通道发送参与方的结果正文。
// 参数说明：无。
// 返回：始终要求加密的传输。
func (verifiedSagaTransport) RequireTransportSecurity() bool {
	return true
}

// GetRequestMetadata 业务作用：发送前核实当前物理连接具有可验证的服务端证书链。
// 参数说明：
// - ctx：由 gRPC 为本次实际连接创建的请求信息。
// - uri：框架传入的服务地址，仅由连接负责选址。
// 返回：通过后不追加身份头，缺少已验证的链时拒绝本次发送。
func (verifiedSagaTransport) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	request, ok := credentials.RequestInfoFromContext(ctx)
	info, tlsOK := request.AuthInfo.(credentials.TLSInfo)
	if !ok || !tlsOK || len(info.State.VerifiedChains) == 0 {
		return nil, status.Error(codes.Unauthenticated, "unverified saga transport")
	}
	return nil, nil
}

// NewGRPCResultPublisher 业务作用：固定宿主持有的协调端连接和每次结果尝试的期限。
// 参数说明：
// - conn：已配置客户端证书和服务端信任根的 gRPC 连接。
// - timeout：每次 RPC 的正超时上限。
// 返回：有效配置返回 Outbox 发布器，空连接或无效期限时拒绝。
func NewGRPCResultPublisher(conn *grpc.ClientConn, timeout time.Duration) (*GRPCResultPublisher, error) {
	if conn == nil || timeout <= 0 {
		return nil, ErrParticipantExecutionConfig
	}
	return &GRPCResultPublisher{
		conn:    conn,
		timeout: timeout,
	}, nil
}

// Publish 业务作用：向协调服务的结果入口提交持久原文，仅采用经过验证通道的业务收据。
// 参数说明：
// - ctx：本轮投递的取消与剩余预算。
// - event：待投递的原结果 Outbox 事件。
// 返回：提交、重复为成功，合同破损或明确拒绝终止，未知和可重试结局保留责任。
func (p *GRPCResultPublisher) Publish(ctx context.Context, event outbox.OutboxEvent) error {
	if p == nil || p.conn == nil || ctx == nil {
		return outbox.NewTransientPublishError(ErrParticipantExecutionConfig)
	}
	result, trace, err := readParticipantResultEvent(event)
	if err != nil {
		return outbox.NewTerminalPublishError(err)
	}
	attempt, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	md, _ := metadata.FromOutgoingContext(attempt)
	if md == nil {
		md = metadata.MD{}
	}
	md.Delete("traceparent")
	if trace != "" {
		md.Set("traceparent", trace)
	}
	attempt = metadata.NewOutgoingContext(attempt, md)
	receipt := new(sagapb.SagaDeliveryReceipt)
	request := &sagapb.SagaDeliveryRequest{EnvelopeJson: result.body}
	// 失去应答不能推断协调服务未提交，只能按原事件标识重投。
	if err := p.conn.Invoke(attempt, GRPCResultMethod, request, receipt, grpc.PerRPCCredentials(verifiedSagaTransport{})); err != nil {
		return outbox.NewTransientPublishError(ErrParticipantResultReceipt)
	}
	switch receipt.Kind {
	case sagapb.SagaReceiptKind_SAGA_RECEIPT_KIND_COMMITTED, sagapb.SagaReceiptKind_SAGA_RECEIPT_KIND_DUPLICATE:
		return nil
	case sagapb.SagaReceiptKind_SAGA_RECEIPT_KIND_DETERMINISTIC_REJECT:
		return outbox.NewTerminalPublishError(ErrParticipantResultReceipt)
	default:
		return outbox.NewTransientPublishError(ErrParticipantResultReceipt)
	}
}
