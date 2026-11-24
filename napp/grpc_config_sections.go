package napp

import (
	"time"

	"nasa/nagrpc"
)

// decodeGRPCTLSSettings 业务作用：解码 TLS 子对象的模式、同代秘密引用和证书时间策略。
// 参数说明：
// - value：grpc.tls 的原生配置节点。
// - warning：监听器证书预警窗口，只在模式和时间全部合法时更新。
// 返回：TLS 声明或配置错误。该阶段不读取秘密正文。
func decodeGRPCTLSSettings(value any, warning *time.Duration) (GRPCTLSOptions, error) {
	section, ok := value.(map[string]any)
	if !ok {
		return GRPCTLSOptions{}, ErrGRPCConfigInvalid
	}
	options := GRPCTLSOptions{
		Mode:     GRPCTLSDisabled,
		Lifetime: nagrpc.DefaultTLSLifetimePolicy(),
	}
	window := 30 * 24 * time.Hour
	for name, value := range section {
		switch name {
		case "mode":
			mode, ok := value.(string)
			if !ok || mode == "" {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			options.Mode = GRPCTLSMode(mode)
		case "certificate", "private_key", "client_ca":
			if value == nil {
				continue
			}
			reference, ok := value.(string)
			if !ok || reference == "" {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			switch name {
			case "certificate":
				options.Certificate = reference
			case "private_key":
				options.PrivateKey = reference
			case "client_ca":
				options.ClientCA = reference
			}
		case "certificate_warning_window_ms":
			duration, ok := grpcMilliseconds(value)
			if !ok {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			window = duration
		case "certificate_minimum_remaining_ms":
			duration, ok := grpcMilliseconds(value)
			if !ok {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			options.Lifetime.MinimumRemaining = duration
		case "clock_skew_ms":
			skew, ok := grpcMilliseconds(value)
			if !ok {
				return GRPCTLSOptions{}, ErrGRPCConfigInvalid
			}
			options.Lifetime.ClockSkew = skew
		default:
			return GRPCTLSOptions{}, ErrGRPCConfigInvalid
		}
	}
	if _, err := grpcTLSSecretIDs(options); err != nil {
		return GRPCTLSOptions{}, err
	}
	if options.Mode != GRPCTLSDisabled {
		// 准备时要求的最低剩余期不得大于预警窗口。先拒绝无效时间策略，再允许读取秘密。
		if window <= 0 || window > 365*24*time.Hour || options.Lifetime.MinimumRemaining <= 0 ||
			options.Lifetime.MinimumRemaining > window || options.Lifetime.ClockSkew > time.Hour {
			return GRPCTLSOptions{}, ErrGRPCConfigInvalid
		}
		*warning = window
	}
	return options, nil
}

// decodeGRPCMethods 业务作用：解析方法的身份、并发与速率约束。实际服务目录封口时复验路径存在。
// 参数说明：
// - value：grpc.methods 的原生配置节点，键为标准 RPC 完整路径。
// 返回：独立策略表，结构、字段或数值类型非法时拒绝整体交付。
func decodeGRPCMethods(value any) (map[string]nagrpc.MethodPolicy, error) {
	section, ok := value.(map[string]any)
	if !ok {
		return nil, ErrGRPCConfigInvalid
	}
	methods := make(map[string]nagrpc.MethodPolicy, min(len(section), nagrpc.MaxMethods))
	for path, value := range section {
		entry, ok := value.(map[string]any)
		if !ok {
			return nil, ErrGRPCConfigInvalid
		}
		policy, err := decodeGRPCMethodPolicy(entry)
		if err != nil {
			return nil, err
		}
		methods[path] = policy
	}
	return methods, nil
}

// decodeGRPCMethodPolicy 业务作用：为单个方法保留明确的认证要求和正数容量覆盖。
// 参数说明：
// - section：某个完整 RPC 路径下的策略字段。
// 返回：固定策略，未知键、非法类型和超出整数宽度的值拒绝。
func decodeGRPCMethodPolicy(section map[string]any) (nagrpc.MethodPolicy, error) {
	var policy nagrpc.MethodPolicy
	for name, value := range section {
		switch name {
		case "require_peer_identity":
			required, ok := value.(bool)
			if !ok {
				return nagrpc.MethodPolicy{}, ErrGRPCConfigInvalid
			}
			policy.RequirePeerIdentity = required
		case "max_inflight_rpcs":
			if value != nil && !grpcPositiveInteger(&policy.MaxConcurrentRPCs)(value) {
				return nagrpc.MethodPolicy{}, ErrGRPCConfigInvalid
			}
		case "requests_per_second":
			if value != nil && !grpcPositiveInteger(&policy.RequestsPerSecond)(value) {
				return nagrpc.MethodPolicy{}, ErrGRPCConfigInvalid
			}
		case "burst":
			if value != nil && !grpcPositiveInteger(&policy.Burst)(value) {
				return nagrpc.MethodPolicy{}, ErrGRPCConfigInvalid
			}
		default:
			return nagrpc.MethodPolicy{}, ErrGRPCConfigInvalid
		}
	}
	return policy, nil
}
