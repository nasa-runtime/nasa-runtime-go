package nagrpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

const (
	maxTLSChainBytes = 1 << 20
	maxTLSKeyBytes   = 64 << 10
	maxTLSCerts      = 64
)

var ErrTLSConfiguration = errors.New("nagrpc: invalid TLS configuration")
var errTLSALPN = errors.New("nagrpc: TLS requires HTTP/2")

// TLSLifetimePolicy 约束证书在准备、绑定和发布时的剩余期与生效时钟偏差。
type TLSLifetimePolicy struct {
	MinimumRemaining time.Duration
	ClockSkew        time.Duration
}

// TLSAcceptor 持有已准备的证书、密钥及可选客户端信任根。零值表示未指定 TLS。
type TLSAcceptor struct {
	state *tlsAcceptorState
}

type tlsAcceptorState struct {
	config         *tls.Config
	policy         TLSLifetimePolicy
	latestStart    time.Time
	earliestEnd    time.Time
	identityExpiry time.Time
}

// TLSAcceptorOwner 原子发布供新握手使用的完整接收快照。有效值的副本共享同一个发布位置。
type TLSAcceptorOwner struct {
	current *atomic.Pointer[tlsAcceptorState]
}

// UsesTLS 业务作用：说明声明的监听器是否要求 TLS，供宿主在启动前保留证书就绪条目。
// 参数说明: 无。
// 返回：声明了固定接收资源或可轮换身份时为 true，不读取证书材料。
func (c ServerConfig) UsesTLS() bool {
	return c.TLS.state != nil || c.TLSOwner.current != nil
}

// UsesTLS 业务作用：从冻结的计划确定监听器身份模式，避免宿主从可变配置推断。
// 参数说明: 无。
// 返回：存在 TLS 身份时为 true，空计划为 false。
func (p *ServerPlan) UsesTLS() bool {
	return p != nil && p.state != nil && p.state.config.UsesTLS()
}

// tlsIdentity 业务作用：用新握手实际使用的来源取得完整证书状态。
// 参数说明: 无。
// 返回：当前原子发布的身份或固定身份，明文无证书时为 nil。
func (c ServerConfig) tlsIdentity() *tlsAcceptorState {
	if c.TLSOwner.current != nil {
		return c.TLSOwner.current.Load()
	}
	return c.TLS.state
}

// DefaultTLSLifetimePolicy 业务作用：给服务证书保留发布替换窗口及合理的时钟偏差。
// 参数说明: 无。
// 返回：至少剩余 24 小时，允许证书生效时刻领先本地时间 5 分钟。
func DefaultTLSLifetimePolicy() TLSLifetimePolicy {
	return TLSLifetimePolicy{
		MinimumRemaining: 24 * time.Hour,
		ClockSkew:        5 * time.Minute,
	}
}

// PrepareServerTLS 业务作用：一次性校验证书、私钥和客户端信任根，冻结为 HTTP/2 接收资源。
// 参数说明：
// - chainPEM：叶证书在前的服务端 PEM 链，准备期间必须保持稳定。
// - keyPEM：匹配叶证书的 PKCS#8、PKCS#1 或 SEC1 私钥 PEM，准备期间必须保持稳定。
// - clientCAPEM：nil 选择单向 TLS；非 nil 时为唯一批准的客户端 CA 集合。
// - policy：发布最低剩余期与允许的证书生效时钟偏差。
// 返回：独立接收资源。解析、配对、用途和期限失败均返回不含材料的 ErrTLSConfiguration。
func PrepareServerTLS(chainPEM, keyPEM, clientCAPEM []byte, policy TLSLifetimePolicy) (TLSAcceptor, error) {
	if policy.MinimumRemaining <= 0 || policy.MinimumRemaining > 365*24*time.Hour ||
		policy.ClockSkew < 0 || policy.ClockSkew > time.Hour || len(keyPEM) > maxTLSKeyBytes {
		return TLSAcceptor{}, ErrTLSConfiguration
	}
	chain, err := readTLSCertificates(chainPEM)
	if err != nil || !supportsServerAuth(chain[0]) {
		return TLSAcceptor{}, ErrTLSConfiguration
	}
	key, rest := readTLSPEMBlock(keyPEM)
	if key == nil {
		return TLSAcceptor{}, ErrTLSConfiguration
	}
	defer clear(key.Bytes)
	if len(rest) != 0 || (key.Type != "PRIVATE KEY" && key.Type != "RSA PRIVATE KEY" && key.Type != "EC PRIVATE KEY") {
		return TLSAcceptor{}, ErrTLSConfiguration
	}
	pair, err := tls.X509KeyPair(chainPEM, keyPEM)
	if err != nil {
		return TLSAcceptor{}, ErrTLSConfiguration
	}
	state := &tlsAcceptorState{
		config: &tls.Config{
			Certificates:           []tls.Certificate{pair},
			MinVersion:             tls.VersionTLS12,
			NextProtos:             []string{"h2"},
			SessionTicketsDisabled: true,
		},
		policy:         policy,
		latestStart:    chain[0].NotBefore,
		earliestEnd:    chain[0].NotAfter,
		identityExpiry: chain[0].NotAfter,
	}
	for index, certificate := range chain {
		if certificate.NotBefore.After(state.latestStart) {
			state.latestStart = certificate.NotBefore
		}
		if certificate.NotAfter.Before(state.earliestEnd) {
			state.earliestEnd = certificate.NotAfter
		}
		// 链尾信任锚仍参加启动期限门禁，但其期限不计入实际服务身份的到期时间。
		anchor := index > 0 && index == len(chain)-1 && bytes.Equal(certificate.RawSubject, certificate.RawIssuer)
		if !anchor && certificate.NotAfter.Before(state.identityExpiry) {
			state.identityExpiry = certificate.NotAfter
		}
	}
	if !state.validAt(time.Now()) {
		return TLSAcceptor{}, ErrTLSConfiguration
	}
	if clientCAPEM != nil {
		roots, err := readTLSCertificates(clientCAPEM)
		if err != nil {
			return TLSAcceptor{}, err
		}
		pool := x509.NewCertPool()
		for _, root := range roots {
			// 显式信任集合逐张通过 CA 门禁，防止部分成功或把客户端叶证书当作签发者。
			if !root.IsCA || (root.KeyUsage != 0 && root.KeyUsage&x509.KeyUsageCertSign == 0) {
				return TLSAcceptor{}, ErrTLSConfiguration
			}
			pool.AddCert(root)
		}
		state.config.ClientAuth = tls.RequireAndVerifyClientCert
		state.config.ClientCAs = pool
	}
	return TLSAcceptor{state: state}, nil
}

// CertificateExpiry 业务作用：提供服务证书身份的最早到期时间以便宿主安排轮换。
// 参数说明: 无。
// 返回：已准备身份的期限与 true；零值返回零时刻与 false。
func (a TLSAcceptor) CertificateExpiry() (time.Time, bool) {
	if a.state == nil {
		return time.Time{}, false
	}
	return a.state.identityExpiry, true
}

// NewTLSAcceptorOwner 业务作用：以一套完整且仍满足发布门禁的身份建立唯一轮换来源。
// 参数说明：
// - initial：要为新握手提供的初始接收资源。
// 返回：可复制的发布句柄；零值身份、期限不足或尚未到允许生效时刻时报错。
func NewTLSAcceptorOwner(initial TLSAcceptor) (TLSAcceptorOwner, error) {
	if !initial.state.validAt(time.Now()) {
		return TLSAcceptorOwner{}, ErrTLSConfiguration
	}
	current := &atomic.Pointer[tlsAcceptorState]{}
	current.Store(initial.state)
	return TLSAcceptorOwner{current: current}, nil
}

// Publish 业务作用：在同一认证模式下原子替换服务身份及客户端信任根。
// 参数说明：
// - candidate：独立准备的新接收资源。
// 返回：成功后新握手读取候选；认证模式不符或期限不足时保留现有快照并返回错误。
func (o TLSAcceptorOwner) Publish(candidate TLSAcceptor) error {
	if o.current == nil || !candidate.state.validAt(time.Now()) ||
		o.current.Load().config.ClientAuth != candidate.state.config.ClientAuth {
		return ErrTLSConfiguration
	}
	// 整体发布确保并发握手只读取一代证书、私钥与信任根，已建立连接保留原认证。
	o.current.Store(candidate.state)
	return nil
}

// PeerPrincipal 业务作用：向服务端 Handler 提供来自实际 mTLS 验证链的对端身份。
// 参数说明：
// - ctx：gRPC 传输交付的实际 RPC 上下文。
// 返回：已验证客户端叶证书的 sha256:<hex> 指纹与 true；明文、单向 TLS 或无验证证据时返回空值与 false。
func PeerPrincipal(ctx context.Context) (string, bool) {
	leaf := verifiedPeerLeaf(ctx)
	if leaf == nil {
		return "", false
	}
	digest := sha256.Sum256(leaf.Raw)
	return "sha256:" + hex.EncodeToString(digest[:]), true
}

// verifiedPeerLeaf 业务作用：给传输准入和业务身份统一提供握手已验证的客户端叶证书。
// 参数说明：
// - ctx：原 gRPC 传输上下文。
// 返回：存在由 TLS 验证的真实客户端链时返回叶证书，其余情况返回 nil。
func verifiedPeerLeaf(ctx context.Context) *x509.Certificate {
	if ctx == nil {
		return nil
	}
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil {
		return nil
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	// 只采用握手验证后的证书链，客户端自报 metadata 不具备身份效力。
	if !ok || len(info.State.VerifiedChains) == 0 || len(info.State.VerifiedChains[0]) == 0 {
		return nil
	}
	return info.State.VerifiedChains[0][0]
}

// validAt 业务作用：在准备、绑定或发布时复验候选证书链仍满足相同时间门禁。
// 参数说明：
// - now：当前门禁检查的本机时刻。
// 返回：至少还剩规定期限且在时钟容差内生效时返回 true，零值不具备发布资格。
func (s *tlsAcceptorState) validAt(now time.Time) bool {
	return s != nil && !s.latestStart.After(now.Add(s.policy.ClockSkew)) &&
		!s.earliestEnd.Before(now.Add(s.policy.MinimumRemaining))
}

// readTLSCertificates 业务作用：完整读取有界证书集合，禁止忽略损坏或异类 PEM 块。
// 参数说明：
// - source：服务端证书链或客户端 CA PEM。
// 返回：至少一张且全部可解析时保留输入顺序，否则交付脱敏配置错误。
func readTLSCertificates(source []byte) ([]*x509.Certificate, error) {
	if len(source) > maxTLSChainBytes {
		return nil, ErrTLSConfiguration
	}
	rest := bytes.TrimSpace(source)
	var certificates []*x509.Certificate
	for len(rest) != 0 {
		block, remaining := readTLSPEMBlock(rest)
		if block == nil || block.Type != "CERTIFICATE" || len(certificates) == maxTLSCerts {
			return nil, ErrTLSConfiguration
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, ErrTLSConfiguration
		}
		certificates = append(certificates, certificate)
		rest = remaining
	}
	if len(certificates) == 0 {
		return nil, ErrTLSConfiguration
	}
	return certificates, nil
}

// readTLSPEMBlock 业务作用：只读取当前位置完整的 PEM 块，防止解析器跳过损坏材料继续寻找下一张。
// 参数说明：
// - source：尚未消费的候选材料。
// 返回：无额外头且开头连续的 PEM 块与剩余输入，任何跳读或格式失败都返回 nil。
func readTLSPEMBlock(source []byte) (*pem.Block, []byte) {
	source = bytes.TrimSpace(source)
	marker := []byte("-----BEGIN ")
	if !bytes.HasPrefix(source, marker) {
		return nil, nil
	}
	block, rest := pem.Decode(source)
	if block == nil || len(block.Headers) != 0 || bytes.Count(source[:len(source)-len(rest)], marker) != 1 {
		return nil, nil
	}
	return block, bytes.TrimSpace(rest)
}

// supportsServerAuth 业务作用：按叶证书声明的用途决定其能否充当服务端身份。
// 参数说明：
// - leaf：证书链的服务端叶证书。
// 返回：允许 serverAuth、anyExtendedKeyUsage 或未限制扩展用途时返回 true。
func supportsServerAuth(leaf *x509.Certificate) bool {
	for _, extension := range leaf.Extensions {
		if extension.Id.String() == "2.5.29.37" {
			return slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth) ||
				slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny)
		}
	}
	return true
}

// serverCredentials 业务作用：在握手时读取一份完整接收快照并强制协商 HTTP/2。
// 参数说明：
// - config：已经绑定合法静态身份或启动轮换来源的服务端配置。
// 返回：TLS 凭证；配置为明文时返回 nil。
func serverCredentials(config ServerConfig) credentials.TransportCredentials {
	if !config.UsesTLS() {
		return nil
	}
	return credentials.NewTLS(&tls.Config{
		MinVersion:             tls.VersionTLS12,
		NextProtos:             []string{"h2"},
		SessionTicketsDisabled: true,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			// ALPN 缺失也拒绝，防止在协商 h2 前开放 gRPC。
			if !slices.Contains(hello.SupportedProtos, "h2") {
				return nil, errTLSALPN
			}
			return config.tlsIdentity().config, nil
		},
	})
}
