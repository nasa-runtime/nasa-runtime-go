// Package nagrpc 装配标准 gRPC 服务，并管理 TCP 绑定、接流、健康与实际排干。
package nagrpc

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	MaxServices = 64
	MaxMethods  = 256
	// MaxMessageBytes 是未声明部署上界时允许的单消息字节数。
	MaxMessageBytes            = 64 << 20
	MaxActiveRPCs              = 4096
	MaxDrainTimeout            = 2 * time.Minute
	defaultUnaryTimeoutCeiling = 5 * time.Minute
)

var (
	ErrServerPlan            = errors.New("nagrpc: invalid server plan")
	ErrService               = errors.New("nagrpc: invalid or duplicate service")
	ErrServerBind            = errors.New("nagrpc: server bind failed")
	ErrServerState           = errors.New("nagrpc: server lifecycle rejected")
	ErrServerServe           = errors.New("nagrpc: server transport exited")
	ErrServerTransportPolicy = errors.New("nagrpc: invalid listener transport policy")
)

// ServerCeilings 限定部署允许的单消息和一元调用上界，字段为零时沿用组件默认值。
type ServerCeilings struct {
	MessageSizeBytes int
	UnaryTimeout     time.Duration
}

type ServerConfig struct {
	Listen                   netip.AddrPort
	Authority                string
	AllowInsecureRemote      bool
	HealthOnly               bool
	Reflection               bool
	MaxReceiveMessageBytes   int
	MaxSendMessageBytes      int
	MaxConcurrentRPCs        int
	DrainTimeout             time.Duration
	ManagedMemoryBudgetBytes uint64
	Connections              ConnectionLimits
	HTTP2                    HTTP2Limits
	RPC                      RPCLimits
	Ceilings                 ServerCeilings
	MethodPolicies           map[string]MethodPolicy
	TLS                      TLSAcceptor
	TLSOwner                 TLSAcceptorOwner
	TLSCertificateWarning    time.Duration
}

type Service struct {
	Descriptor     *grpc.ServiceDesc
	Implementation any
}

type ServerPlan struct {
	state *serverPlanState
}

type serverPlanState struct {
	config      ServerConfig
	services    []registeredService
	reflection  *reflectionPlan
	shapes      map[string]RPCMethod
	rpcMethods  []RPCMethod
	memoryBytes uint64
}

type registeredService struct {
	descriptor     grpc.ServiceDesc
	implementation any
}

// DefaultServerConfig 业务作用：为指定监听地址提供统一的消息、调用和停机预算。
// 参数说明：
// - listen：本机 TCP 地址，端口为 0 时由操作系统分配。
// 返回：尚未绑定的配置。收发各 4 MiB，最多 1024 个在途 RPC，排干期限为 20 秒。
func DefaultServerConfig(listen netip.AddrPort) ServerConfig {
	return ServerConfig{
		Listen:                   listen,
		MaxReceiveMessageBytes:   4 << 20,
		MaxSendMessageBytes:      4 << 20,
		MaxConcurrentRPCs:        1024,
		DrainTimeout:             20 * time.Second,
		ManagedMemoryBudgetBytes: defaultManagedMemoryBudget,
		Connections:              defaultConnectionLimits(),
		HTTP2:                    defaultHTTP2Limits(),
		RPC:                      defaultRPCLimits(),
		Ceilings: ServerCeilings{
			MessageSizeBytes: MaxMessageBytes,
			UnaryTimeout:     defaultUnaryTimeoutCeiling,
		},
	}
}

// NewServerPlan 业务作用：在网络开放前校验并冻结服务路由、标准健康服务、可选反射与运行限制。
// 参数说明：
// - config：监听地址、业务服务模式及共享预算。
// - services：标准生成服务描述及对应实现，构造期间由调用方保持稳定。
// 返回：纯内存计划。无业务且未显式选择 HealthOnly、描述冲突或实现类型不满足接口时拒绝。
func NewServerPlan(config ServerConfig, services ...Service) (*ServerPlan, error) {
	registry, err := NewServerRegistry(config)
	if err != nil {
		return nil, err
	}
	if len(services) > MaxServices {
		return nil, ErrService
	}
	for _, service := range services {
		if err := registry.Register(service); err != nil {
			return nil, err
		}
	}
	return registry.Seal()
}

// DrainTimeout 业务作用：向持有者报告绑定前已冻结的监听排干预算，供应用核对共享停机期限。
// 参数说明: 无。
// 返回：有效计划的完整排干时长，空计划返回零。
func (p *ServerPlan) DrainTimeout() time.Duration {
	if p == nil || p.state == nil {
		return 0
	}
	return p.state.config.DrainTimeout
}

// freezeServerConfig 业务作用：固定监听器预算、TLS 模式和调用方配置，允许服务身份在同一启动窗口稍后登记。
// 参数说明：
// - config：原监听器配置；调用方在复制完成前保持方法策略稳定。
// 返回：补齐默认值的私有配置和内存上界；不满足全局预算或模式边界时拒绝。
func freezeServerConfig(config ServerConfig) (ServerConfig, uint64, error) {
	config.Connections = config.Connections.withDefaults()
	if config.HTTP2 == (HTTP2Limits{}) {
		config.HTTP2 = defaultHTTP2Limits()
	}
	config.HTTP2 = config.HTTP2.withTransportDefaults()
	if config.HTTP2.Control == (ControlFrameLimits{}) {
		config.HTTP2.Control = defaultControlFrameLimits()
	}
	if config.HTTP2.MaxConcurrentStreams == 0 {
		config.HTTP2.MaxConcurrentStreams = uint32(min(config.Connections.MaxConcurrentRPCs, config.MaxConcurrentRPCs))
	} else if uint64(config.Connections.MaxConcurrentRPCs) > uint64(config.HTTP2.MaxConcurrentStreams) {
		// 显式传输上限必须覆盖每连接业务承诺，否则底层会先拒绝合法业务额度。
		return ServerConfig{}, 0, ErrServerPlan
	}
	if config.RPC == (RPCLimits{}) {
		config.RPC = defaultRPCLimits()
	}
	if config.RPC.StreamMessages == (StreamMessageLimits{}) {
		config.RPC.StreamMessages = defaultStreamMessageLimits()
	}
	if config.RPC.StreamIdleTimeout == 0 {
		config.RPC.StreamIdleTimeout = defaultStreamIdleTimeout
	}
	if config.RPC.MaxInflightMessageBytes == 0 {
		config.RPC.MaxInflightMessageBytes = defaultInflightMessageBytes
	}
	if config.ManagedMemoryBudgetBytes == 0 {
		config.ManagedMemoryBudgetBytes = defaultManagedMemoryBudget
	}
	if config.Ceilings.MessageSizeBytes == 0 {
		config.Ceilings.MessageSizeBytes = MaxMessageBytes
	}
	if config.Ceilings.UnaryTimeout == 0 {
		config.Ceilings.UnaryTimeout = defaultUnaryTimeoutCeiling
	}
	// 部署上界必须能写入 gRPC 帧长度和 Go 计时器，实际值另受共享内存及并发预算保护。
	if !config.Listen.IsValid() || config.Ceilings.MessageSizeBytes < 1 || uint64(config.Ceilings.MessageSizeBytes) > math.MaxUint32 ||
		config.Ceilings.UnaryTimeout <= 0 ||
		config.MaxReceiveMessageBytes < 1 || config.MaxReceiveMessageBytes > config.Ceilings.MessageSizeBytes ||
		config.MaxSendMessageBytes < 1 || config.MaxSendMessageBytes > config.Ceilings.MessageSizeBytes ||
		config.MaxConcurrentRPCs < 1 || config.MaxConcurrentRPCs > MaxActiveRPCs ||
		config.DrainTimeout <= 0 || config.DrainTimeout > MaxDrainTimeout || !config.Connections.valid(config.DrainTimeout) ||
		!config.HTTP2.valid() ||
		!config.RPC.valid(config.MaxReceiveMessageBytes, config.Ceilings.UnaryTimeout) {
		return ServerConfig{}, 0, ErrServerPlan
	}
	memoryBytes := managedMemoryBytes(config)
	// 部署只承诺使用预算的四分之三，为分配器与当前配置未纳入会计的协议状态保留空间。
	if config.ManagedMemoryBudgetBytes > MaxManagedMemoryBudgetBytes || memoryBytes > config.ManagedMemoryBudgetBytes*3/4 {
		return ServerConfig{}, 0, ErrServerMemoryBudget
	}
	if config.TLS.state != nil && config.TLSOwner.current != nil {
		return ServerConfig{}, 0, ErrTLSConfiguration
	}
	hasTLS := config.UsesTLS()
	// 明文默认限于本机回环，通配地址也必须明确授权。TLS 已定义安全模式时拒绝矛盾的明文授权。
	if hasTLS && config.AllowInsecureRemote ||
		!hasTLS && !config.AllowInsecureRemote && !config.Listen.Addr().Unmap().IsLoopback() {
		return ServerConfig{}, 0, ErrServerTransportPolicy
	}
	if config.TLSCertificateWarning < 0 || config.TLSCertificateWarning > 365*24*time.Hour {
		return ServerConfig{}, 0, ErrTLSConfiguration
	}
	if hasTLS && config.TLSCertificateWarning == 0 {
		config.TLSCertificateWarning = 30 * 24 * time.Hour
	}
	if config.Authority != "" {
		authority, err := NormalizeAuthority(config.Authority)
		if err != nil {
			return ServerConfig{}, 0, err
		}
		config.Authority = authority
	}
	if config.HealthOnly && config.Reflection {
		return ServerConfig{}, 0, ErrReflection
	}
	// 健康和反射属于系统服务，配置其策略不占用业务方法的名额。
	if len(config.MethodPolicies) > MaxMethods &&
		len(config.MethodPolicies)-MaxMethods > len(freezeRPCShapes(nil, config.Reflection)) {
		return ServerConfig{}, 0, ErrMethodPolicy
	}
	for _, policy := range config.MethodPolicies {
		if !policy.valid(config.MaxConcurrentRPCs) {
			return ServerConfig{}, 0, ErrMethodPolicy
		}
	}
	config.MethodPolicies = maps.Clone(config.MethodPolicies)
	return config, memoryBytes, nil
}

// freezeService 业务作用：复验生成服务身份及所有方法指针，复制路由材料以隔离调用方后续修改。
// 参数说明：
// - service：待登记的单个生成服务描述与接口实现。
// - methodsLeft：当前计划允许的剩余业务方法数量。
// 返回：业务方法与流路由完整时返回私有副本。异常实现或方法冲突交付固定错误。
func freezeService(service Service, methodsLeft int) (registeredService, error) {
	d := service.Descriptor
	if d == nil || len(d.ServiceName) > 256 || !protoreflect.FullName(d.ServiceName).IsValid() ||
		len(d.Methods) > methodsLeft || len(d.Streams) > methodsLeft-len(d.Methods) || len(d.Methods)+len(d.Streams) == 0 {
		return registeredService{}, ErrService
	}
	handler := reflect.TypeOf(d.HandlerType)
	implementation := reflect.ValueOf(service.Implementation)
	// grpc-go 注册错误会结束进程，组装前先验证生成接口与实际实现的完整身份。
	if handler == nil || handler.Kind() != reflect.Pointer || handler.Elem().Kind() != reflect.Interface ||
		!implementation.IsValid() || !implementation.Type().Implements(handler.Elem()) {
		return registeredService{}, ErrService
	}
	switch implementation.Kind() {
	case reflect.Pointer, reflect.Chan, reflect.Func, reflect.Map, reflect.Slice, reflect.Interface:
		if implementation.IsNil() {
			return registeredService{}, ErrService
		}
	}
	seen := make(map[string]struct{}, len(d.Methods)+len(d.Streams))
	for _, method := range d.Methods {
		if method.Handler == nil || !reserveMethodName(seen, method.MethodName) {
			return registeredService{}, ErrService
		}
	}
	for _, stream := range d.Streams {
		if stream.Handler == nil || !(stream.ClientStreams || stream.ServerStreams) || !reserveMethodName(seen, stream.StreamName) {
			return registeredService{}, ErrService
		}
	}
	metadata, _ := d.Metadata.(string)
	return registeredService{
		descriptor: grpc.ServiceDesc{
			ServiceName: d.ServiceName,
			HandlerType: d.HandlerType,
			Methods:     slices.Clone(d.Methods),
			Streams:     slices.Clone(d.Streams),
			Metadata:    metadata,
		},
		implementation: service.Implementation,
	}, nil
}

// reserveMethodName 业务作用：为同服务的单次 RPC 与流式 RPC 保留唯一协议路径。
// 参数说明：
// - seen：正在冻结的单服务方法集合。
// - name：生成器提供的 protobuf 方法末段名称。
// 返回：规范且首次出现的名称获准，冲突与非法名称不加入路由。
func reserveMethodName(seen map[string]struct{}, name string) bool {
	if len(name) > 256 || !protoreflect.Name(name).IsValid() {
		return false
	}
	if _, exists := seen[name]; exists {
		return false
	}
	seen[name] = struct{}{}
	return true
}

// Bind 业务作用：为冻结计划组装唯一服务 owner 并绑定 TCP 端口，接流资格留待宿主显式激活。
// 参数说明：
// - ctx：本次 TCP 绑定的取消和期限。
// 返回：完成绑定的服务及实际地址。失败时没有发布 RPC，端口冲突保留底层错误供宿主判断。
func (p *ServerPlan) Bind(ctx context.Context) (*Server, error) {
	return p.bind(ctx, nil)
}

// BindWithAdmission 业务作用：绑定监听器并让宿主应用的业务门禁共同拥有解码前准入。
// 参数说明：
// - ctx：本次 TCP 绑定使用的独立期限和取消。
// - admit：宿主的同步本地门禁，允许时调用并返回受理动作。回调不得执行 I/O 或重入监听器。
// 返回：已绑定且等待显式激活的服务。缺少门禁时拒绝，宿主关闭后既有预约保留原排干责任。
func (p *ServerPlan) BindWithAdmission(ctx context.Context, admit func(func() error) error) (*Server, error) {
	if admit == nil {
		return nil, ErrServerPlan
	}
	return p.bind(ctx, admit)
}

// bind 业务作用：为同一冻结计划组装服务并预绑定端口，同时固定可选的宿主准入来源。
// 参数说明：
// - ctx：本次 TCP 绑定使用的独立期限和取消。
// - admit：本次运行代使用的宿主同步门禁，独立模式为空。
// 返回：拥有实际地址的 Bound 服务。失败时未发布传输和业务。
func (p *ServerPlan) bind(ctx context.Context, admit func(func() error) error) (*Server, error) {
	if p == nil || p.state == nil || ctx == nil {
		return nil, ErrServerPlan
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	plan := p.state
	identity := plan.config.tlsIdentity()
	// 冻结计划可延后绑定，开放端口前用当前时刻复验原快照仍有足够有效期。
	if identity != nil && !identity.validAt(time.Now()) {
		return nil, ErrTLSConfiguration
	}
	state := newBoundServer(plan)
	state.hostAdmission = admit
	for i := range plan.services {
		service := &plan.services[i]
		state.health.SetServingStatus(service.descriptor.ServiceName, healthpb.HealthCheckResponse_NOT_SERVING)
		state.rpc.RegisterService(&service.descriptor, service.implementation)
	}
	if plan.reflection != nil {
		state.health.SetServingStatus(reflectionpb.ServerReflection_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_NOT_SERVING)
		plan.reflection.register(state.rpc)
	}
	var network net.ListenConfig
	listener, err := network.Listen(ctx, "tcp", plan.config.Listen.String())
	if err != nil {
		state.cancelHealth()
		return nil, fmt.Errorf("%w: %w", ErrServerBind, err)
	}
	// 绑定结束后仍复验宿主取消，失败时马上归还已经取得的端口。
	if err := ctx.Err(); err != nil {
		state.cancelHealth()
		_ = listener.Close()
		return nil, err
	}
	state.listener = listener
	state.address = listener.Addr().(*net.TCPAddr).AddrPort()
	return &Server{state: state}, nil
}

// newBoundServer 业务作用：创建统一的 gRPC 传输、待激活健康状态及 RPC 总额度。
// 参数说明：
// - plan：已经校验的配置和实际生成方法目录。
// 返回：尚未持有监听器的私有 owner，全部生成方法共享消息和调用限制。
func newBoundServer(plan *serverPlanState) *serverState {
	config := plan.config
	healthContext, stopHealth := context.WithCancel(context.Background())
	counts := make(map[string]*rpcMethodCounters, len(plan.shapes))
	for method := range plan.shapes {
		counts[method] = new(rpcMethodCounters)
	}
	s := &serverState{
		config:        config,
		phase:         Bound,
		ready:         make(chan struct{}),
		stopping:      make(chan struct{}),
		drainChanged:  make(chan struct{}, 1),
		serveDone:     make(chan struct{}),
		done:          make(chan struct{}),
		connections:   make(map[net.Addr]*acceptedConnection),
		methods:       newMethodAdmission(config.MethodPolicies),
		shapes:        plan.shapes,
		rpcMethods:    plan.rpcMethods,
		rpcCounters:   counts,
		health:        health.NewServer(),
		healthContext: healthContext,
		cancelHealth:  stopHealth,
		credentials:   withControlFrameLimits(serverCredentials(config), config.HTTP2.Control),
	}
	s.health.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	s.health.SetServingStatus(healthpb.Health_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_NOT_SERVING)
	options := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(config.MaxReceiveMessageBytes),
		grpc.MaxSendMsgSize(config.MaxSendMessageBytes),
		grpc.WaitForHandlers(true),
		grpc.StatsHandler(s),
		grpc.UnaryInterceptor(s.unaryRPC),
		grpc.StreamInterceptor(s.streamRPC),
	}
	s.rpc = grpc.NewServer(options...)
	healthpb.RegisterHealthServer(s.rpc, s.health)
	return s
}
