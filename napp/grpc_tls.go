package napp

import (
	"context"
	"errors"
	"strings"

	"nasa/nagrpc"
)

// GRPCTLSMode 是受管监听器的传输身份模式。
type GRPCTLSMode = nagrpc.TLSMode

const (
	GRPCTLSDisabled = nagrpc.TLSModeDisabled
	GRPCTLSServer   = nagrpc.TLSModeServer
	GRPCTLSMutual   = nagrpc.TLSModeMutual
)

var (
	ErrGRPCTLSConfig        = errors.New("napp: invalid gRPC TLS secret configuration")
	ErrGRPCTLSSecretMissing = errors.New("napp: required gRPC TLS secret is missing")
)

// GRPCTLSOptions 声明监听器的 TLS 模式和同代材料引用。零模式为明文，时间策略零值采用 nagrpc 默认值。
type GRPCTLSOptions struct {
	Mode        GRPCTLSMode
	Certificate string
	PrivateKey  string
	ClientCA    string
	Lifetime    nagrpc.TLSLifetimePolicy
}

// GRPCTLS 业务作用：从本配置绑定的同代秘密材料准备可交给 gRPC 监听计划的完整 TLS 或 mTLS 身份。
// 参数说明：
// - ctx：本次材料读取、验证和交付的取消与期限。
// - options：固定传输模式、严格 secret:// 引用和证书时间策略。
// 返回：独立 TLS 接收资源，明文返回零值。材料非法、缺失、已销毁或取消时拒绝。临时副本在返回前清除。
func (s *ConfigSnapshot) GRPCTLS(ctx context.Context, options GRPCTLSOptions) (nagrpc.TLSAcceptor, error) {
	if ctx == nil {
		return nagrpc.TLSAcceptor{}, ErrGRPCTLSConfig
	}
	if s == nil || s.version == 0 || s.resolution == nil {
		return nagrpc.TLSAcceptor{}, ErrConfigSnapshotInvalid
	}
	// 在进入宿主回调前捕获同代身份，后续分别读取证书、私钥和信任根时不能切换材料来源。
	frozen := *s
	if s.secrets != nil {
		secrets := *s.secrets
		frozen.secrets = &secrets
	}
	if err := ctx.Err(); err != nil {
		return nagrpc.TLSAcceptor{}, err
	}
	ids, err := grpcTLSSecretIDs(options)
	if err != nil || ids[0] == "" {
		return nagrpc.TLSAcceptor{}, err
	}
	state, bound := frozen.SecretState()
	if !bound || state.Destroyed || state.Generation != frozen.version {
		return nagrpc.TLSAcceptor{}, ErrConfigSecretBinding
	}
	var material [3][]byte
	defer func() {
		for _, data := range material {
			clear(data)
		}
	}()
	for index, id := range ids {
		if id == "" {
			continue
		}
		data, found, err := frozen.CopySecret(ctx, id)
		material[index] = data
		if err != nil {
			if cause := ctx.Err(); cause != nil {
				return nagrpc.TLSAcceptor{}, cause
			}
			return nagrpc.TLSAcceptor{}, ErrConfigSecretBinding
		}
		// 本代材料缺席或为空时必须保持失败，不能改为明文或略去双向认证。
		if !found || len(data) == 0 {
			return nagrpc.TLSAcceptor{}, ErrGRPCTLSSecretMissing
		}
	}
	lifetime := options.Lifetime
	if lifetime == (nagrpc.TLSLifetimePolicy{}) {
		lifetime = nagrpc.DefaultTLSLifetimePolicy()
	}
	acceptor, err := nagrpc.PrepareServerTLS(material[0], material[1], material[2], lifetime)
	if err != nil {
		return nagrpc.TLSAcceptor{}, err
	}
	if err := ctx.Err(); err != nil {
		return nagrpc.TLSAcceptor{}, err
	}
	return acceptor, nil
}

// grpcTLSSecretIDs 业务作用：按模式检查必需材料，限制引用只指向已经准备的应用秘密身份。
// 参数说明：
// - options：业务侧提交的传输模式和三类材料引用。
// 返回：依次为证书、私钥、可选客户端信任根 ID。模式或引用无效时拒绝。本函数不读取材料。
func grpcTLSSecretIDs(options GRPCTLSOptions) ([3]string, error) {
	var ids [3]string
	switch options.Mode {
	case "", GRPCTLSDisabled:
		if options.Certificate != "" || options.PrivateKey != "" || options.ClientCA != "" {
			return ids, ErrGRPCTLSConfig
		}
		return ids, nil
	case GRPCTLSServer:
		if options.ClientCA != "" {
			return ids, ErrGRPCTLSConfig
		}
	case GRPCTLSMutual:
		if options.ClientCA == "" {
			return ids, ErrGRPCTLSConfig
		}
	default:
		return ids, ErrGRPCTLSConfig
	}
	references := [3]string{
		options.Certificate,
		options.PrivateKey,
		options.ClientCA,
	}
	for index, reference := range references {
		if index == 2 && options.Mode == GRPCTLSServer {
			break
		}
		id, ok := strings.CutPrefix(reference, "secret://")
		if !ok || !validApplicationSecretID(id) {
			return [3]string{}, ErrGRPCTLSConfig
		}
		ids[index] = id
	}
	return ids, nil
}
