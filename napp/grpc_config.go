package napp

import (
	"context"
	"errors"
	"math"
	"net/netip"
	"time"

	"nasa/nagrpc"
)

var ErrGRPCConfigInvalid = errors.New("napp: invalid gRPC configuration")

type grpcSettingDecoder func(any) bool

type grpcSettingInteger interface {
	~int | ~int32 | ~uint32 | ~uint64
}

// GRPCServerConfig 业务作用：从本代应用配置读取监听器、运行边界及同代 TLS 身份，交给 ServiceRunner 装配。
// 参数说明：
// - ctx：配置读取、材料准备和交付前的原取消与期限。
// 返回：当前 grpc 对象的独立配置。缺失时返回 nil 和 nil，空对象沿用 127.0.0.1:50051。非法值或不可用材料在绑定前拒绝。
func (s *ConfigSnapshot) GRPCServerConfig(ctx context.Context) (*nagrpc.ServerConfig, error) {
	if ctx == nil {
		return nil, ErrGRPCConfigInvalid
	}
	if s == nil || s.version == 0 || s.resolution == nil {
		return nil, ErrConfigSnapshotInvalid
	}
	// 先固定配置与材料句柄，配置读取调用的上下文不能让 TLS 解析换用另一代秘密。
	frozen := *s
	resolution := *s.resolution
	frozen.resolution = &resolution
	if s.secrets != nil {
		secrets := *s.secrets
		frozen.secrets = &secrets
	}
	raw, found, err := frozen.Lookup(ctx, "grpc")
	if err != nil || !found {
		return nil, err
	}
	section, ok := raw.(map[string]any)
	if !ok {
		return nil, ErrGRPCConfigInvalid
	}
	config := nagrpc.DefaultServerConfig(netip.MustParseAddrPort("127.0.0.1:50051"))
	tlsOptions, err := decodeGRPCSettings(section, &config)
	if err != nil {
		return nil, err
	}
	config.TLS, err = frozen.GRPCTLS(ctx, tlsOptions)
	if err != nil {
		return nil, err
	}
	// 复用真实监听器的组合预算和传输规则。生成方法的存在性仍由业务登记封口确认。
	if _, err := nagrpc.NewServerRegistry(config); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &config, nil
}

// decodeGRPCSettings 业务作用：把配置中有明确运行语义的键投影到真实 gRPC 监听配置。
// 参数说明：
// - section：同一代 grpc 根对象。
// - config：供合法字段覆盖的缺省配置，任何错误时由调用方丢弃。
// 返回：合法时交付单独的 TLS 材料意图，未知字段、错误类型或无效值拒绝。
func decodeGRPCSettings(section map[string]any, config *nagrpc.ServerConfig) (GRPCTLSOptions, error) {
	numbers := grpcNumericSettings(config)
	var tlsOptions GRPCTLSOptions
	hasEvictionGrace := false
	for name, value := range section {
		if decode, exists := numbers[name]; exists {
			if !decode(value) {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			continue
		}
		switch name {
		case "bind":
			address, ok := value.(string)
			if !ok {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			bind, err := netip.ParseAddrPort(address)
			if err != nil {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			config.Listen = bind
		case "authority":
			if value == nil {
				continue
			}
			authority, ok := value.(string)
			if !ok {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			normalized, err := nagrpc.NormalizeAuthority(authority)
			if err != nil {
				return GRPCTLSOptions{}, err
			}
			config.Authority = normalized
		case "max_connection_age_ms":
			if value != nil && !grpcPositiveMilliseconds(&config.Connections.MaxAge)(value) {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
		case "connection_eviction_grace_ms":
			if value != nil {
				if !grpcPositiveMilliseconds(&config.Connections.EvictionGrace)(value) {
					return GRPCTLSOptions{}, ErrGRPCConfigInvalid
				}
				hasEvictionGrace = true
			}
		case "allow_insecure_remote", "health_only", "tcp_nodelay":
			flag, ok := value.(bool)
			if !ok {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			switch name {
			case "allow_insecure_remote":
				config.AllowInsecureRemote = flag
			case "health_only":
				config.HealthOnly = flag
			case "tcp_nodelay":
				config.Connections.TCP.EnableNagle = !flag
			}
		case "reflection":
			entry, ok := value.(map[string]any)
			if !ok || len(entry) > 1 {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			if len(entry) == 1 {
				config.Reflection, ok = entry["enabled"].(bool)
				if !ok {
					return GRPCTLSOptions{}, ErrGRPCConfigInvalid
				}
			}
		case "methods":
			methods, err := decodeGRPCMethods(value)
			if err != nil {
				return GRPCTLSOptions{}, err
			}
			config.MethodPolicies = methods
		case "tls":
			var err error
			tlsOptions, err = decodeGRPCTLSSettings(value, &config.TLSCertificateWarning)
			if err != nil {
				return GRPCTLSOptions{}, err
			}
		default:
			return GRPCTLSOptions{}, ErrGRPCConfigInvalid
		}
	}
	if !hasEvictionGrace {
		config.Connections.EvictionGrace = config.DrainTimeout / 4 * 3
	}
	return tlsOptions, nil
}

// grpcNumericSettings 业务作用：把可配置的容量和毫秒字段直接绑定到监听器的实际预算。
// 参数说明：
// - config：本次候选监听配置。
// 返回：有限的已知字段及其强类型解码器，未知字段不获得写入权限。
func grpcNumericSettings(config *nagrpc.ServerConfig) map[string]grpcSettingDecoder {
	return map[string]grpcSettingDecoder{
		"max_connections":                         grpcPositiveInteger(&config.Connections.MaxOpen),
		"concurrency_limit_per_connection":        grpcPositiveInteger(&config.Connections.MaxConcurrentRPCs),
		"connection_handshake_timeout_ms":         grpcPositiveMilliseconds(&config.Connections.HandshakeTimeout),
		"first_request_timeout_ms":                grpcPositiveMilliseconds(&config.Connections.FirstRequestTimeout),
		"idle_connection_timeout_ms":              grpcPositiveMilliseconds(&config.Connections.IdleTimeout),
		"keepalive_interval_ms":                   grpcPositiveMilliseconds(&config.Connections.KeepaliveInterval),
		"keepalive_timeout_ms":                    grpcPositiveMilliseconds(&config.Connections.KeepaliveTimeout),
		"tcp_keepalive_ms":                        grpcPositiveMilliseconds(&config.Connections.TCP.KeepaliveIdle),
		"tcp_keepalive_interval_ms":               grpcPositiveMilliseconds(&config.Connections.TCP.KeepaliveInterval),
		"tcp_keepalive_retries":                   grpcPositiveInteger(&config.Connections.TCP.KeepaliveProbes),
		"drain_timeout_ms":                        grpcPositiveMilliseconds(&config.DrainTimeout),
		"unary_timeout_ms":                        grpcPositiveMilliseconds(&config.RPC.UnaryTimeout),
		"unary_timeout_ceiling_ms":                grpcPositiveMilliseconds(&config.Ceilings.UnaryTimeout),
		"message_size_ceiling_bytes":              grpcPositiveInteger(&config.Ceilings.MessageSizeBytes),
		"stream_idle_timeout_ms":                  grpcPositiveMilliseconds(&config.RPC.StreamIdleTimeout),
		"max_stream_duration_ms":                  grpcPositiveMilliseconds(&config.RPC.MaxStreamDuration),
		"max_received_messages_per_stream":        grpcPositiveInteger(&config.RPC.StreamMessages.MaxReceivedMessages),
		"max_sent_messages_per_stream":            grpcPositiveInteger(&config.RPC.StreamMessages.MaxSentMessages),
		"max_received_stream_bytes":               grpcPositiveInteger(&config.RPC.StreamMessages.MaxReceivedBytes),
		"max_sent_stream_bytes":                   grpcPositiveInteger(&config.RPC.StreamMessages.MaxSentBytes),
		"max_inflight_rpcs":                       grpcPositiveInteger(&config.MaxConcurrentRPCs),
		"max_inflight_message_bytes":              grpcPositiveInteger(&config.RPC.MaxInflightMessageBytes),
		"managed_memory_budget_bytes":             grpcPositiveInteger(&config.ManagedMemoryBudgetBytes),
		"max_decoding_bytes":                      grpcPositiveInteger(&config.MaxReceiveMessageBytes),
		"max_encoding_bytes":                      grpcPositiveInteger(&config.MaxSendMessageBytes),
		"max_concurrent_streams":                  grpcPositiveInteger(&config.HTTP2.MaxConcurrentStreams),
		"initial_stream_window_size":              grpcPositiveInteger(&config.HTTP2.InitialStreamWindowBytes),
		"initial_connection_window_size":          grpcPositiveInteger(&config.HTTP2.InitialConnectionWindowBytes),
		"http2_max_header_list_size":              grpcPositiveInteger(&config.HTTP2.MaxHeaderListBytes),
		"http2_header_table_size":                 grpcPositiveInteger(&config.HTTP2.HeaderTableBytes),
		"max_frame_size":                          grpcPositiveInteger(&config.HTTP2.MaxFrameSize),
		"http2_max_send_buffer_size":              grpcPositiveInteger(&config.HTTP2.MaxSendBufferSize),
		"http2_max_pending_accept_reset_streams":  grpcPositiveInteger(&config.HTTP2.MaxPendingAcceptResetStreams),
		"http2_max_local_error_reset_streams":     grpcPositiveInteger(&config.HTTP2.MaxLocalErrorResetStreams),
		"http2_control_frames_per_second":         grpcPositiveInteger(&config.HTTP2.Control.FramesPerSecond),
		"http2_control_frames_burst":              grpcPositiveInteger(&config.HTTP2.Control.Burst),
		"http2_process_control_frames_per_second": grpcPositiveInteger(&config.HTTP2.Control.TotalFramesPerSecond),
		"http2_process_control_frames_burst":      grpcPositiveInteger(&config.HTTP2.Control.TotalBurst),
	}
}

// grpcSettingNumber 业务作用：保留配置的严格非负整数语义，不从文本、浮点或布尔值推断额度。
// 参数说明：
// - value：naml 求值后的原字段。
// 返回：可安全投影的 uint64 值及 true，其它类型或负数拒绝。
func grpcSettingNumber(value any) (uint64, bool) {
	switch number := value.(type) {
	case uint64:
		return number, true
	case int64:
		if number >= 0 {
			return uint64(number), true
		}
	}
	return 0, false
}

// grpcPositiveInteger 业务作用：将有业务下限的容量写入实际使用的整数类型，防止截断与带符号溢出。
// 参数说明：
// - target：本次候选预算字段。
// 返回：只在原值可精确表示且大于零时写入并返回 true。
func grpcPositiveInteger[T grpcSettingInteger](target *T) grpcSettingDecoder {
	return func(value any) bool {
		number, ok := grpcSettingNumber(value)
		converted := T(number)
		if !ok || converted <= 0 || uint64(converted) != number {
			return false
		}
		*target = converted
		return true
	}
}

// grpcMilliseconds 业务作用：在换算毫秒配置之前验证数值宽度，避免期限环绕。
// 参数说明：
// - value：固定为毫秒单位的配置字段。
// 返回：可表示的非负 duration 与 true，溢出和非整数字段拒绝。
func grpcMilliseconds(value any) (time.Duration, bool) {
	number, ok := grpcSettingNumber(value)
	if !ok || number > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return 0, false
	}
	return time.Duration(number) * time.Millisecond, true
}

// grpcPositiveMilliseconds 业务作用：只有期限为正且可精确换算时才覆盖启动缺省值。
// 参数说明：
// - target：本次候选的计时字段。
// 返回：合法写入时为 true，拒绝时保留原字段。
func grpcPositiveMilliseconds(target *time.Duration) grpcSettingDecoder {
	return func(value any) bool {
		duration, ok := grpcMilliseconds(value)
		if !ok || duration == 0 {
			return false
		}
		*target = duration
		return true
	}
}
