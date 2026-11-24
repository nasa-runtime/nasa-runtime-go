package nagrpc

import (
	"crypto/tls"
	"errors"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

const (
	discoveryProtocolKey  = "nasa.grpc.protocol"
	discoveryPortKey      = "nasa.grpc.port"
	discoveryTLSModeKey   = "nasa.grpc.tls_mode"
	discoveryAuthorityKey = "nasa.grpc.authority"
)

var ErrDiscoveryAuthority = errors.New("nagrpc: invalid gRPC discovery authority")

// TLSMode 表达发现提供者发布的实际握手身份模式。
type TLSMode string

const (
	TLSModeDisabled TLSMode = "disabled"
	TLSModeServer   TLSMode = "server"
	TLSModeMutual   TLSMode = "mutual"
)

// DiscoveryEndpoint 记录从真实监听器取得的端口和证书验证身份，供注册提供者使用。
type DiscoveryEndpoint struct {
	Address   netip.AddrPort
	Authority string
	TLSMode   TLSMode
}

// NormalizeAuthority 业务作用：把发现声明限制为单个 DNS 名或 IP 身份，防止使用 URI 组件改写验证目标。
// 参数说明：
// - authority：使用者声明的明确验证身份。
// 返回：规范小写 DNS 名或原 IP 文本，非法形式返回固定错误。
func NormalizeAuthority(authority string) (string, error) {
	if len(authority) == 0 || len(authority) > 253 {
		return "", ErrDiscoveryAuthority
	}
	if address, err := netip.ParseAddr(authority); err == nil && address.Zone() == "" {
		return strings.Clone(authority), nil
	}
	for _, label := range strings.Split(authority, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", ErrDiscoveryAuthority
		}
		for index := range len(label) {
			char := label[index]
			if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '-') {
				return "", ErrDiscoveryAuthority
			}
		}
	}
	return strings.ToLower(authority), nil
}

// Metadata 业务作用：以跨服务发现提供者通用的键表示真实 gRPC 传输信息。
// 参数说明: 无。
// 返回：独立元数据副本，包含协议、实际端口、TLS 模式与可选验证身份。
func (e DiscoveryEndpoint) Metadata() map[string]string {
	return map[string]string{
		discoveryProtocolKey:  "grpc",
		discoveryPortKey:      strconv.FormatUint(uint64(e.Address.Port()), 10),
		discoveryTLSModeKey:   string(e.TLSMode),
		discoveryAuthorityKey: e.Authority,
	}
}

// DiscoveryEndpoint 业务作用：只从仍在接流的真实监听器投影端口及传输身份。
// 参数说明: 无。
// 返回：当前端点存在时返回快照和 true。未激活、证书到期或已停止时返回 false。
func (n *Server) DiscoveryEndpoint() (DiscoveryEndpoint, bool) {
	if n == nil || n.state == nil {
		return DiscoveryEndpoint{}, false
	}
	s := n.state
	s.mu.Lock()
	defer s.mu.Unlock()
	// 失去监听或证书资格后禁止取得新发布所需的端点证据。
	if s.phase != Running {
		return DiscoveryEndpoint{}, false
	}
	mode := TLSModeDisabled
	if identity := s.config.tlsIdentity(); identity != nil {
		if !time.Now().Before(identity.identityExpiry) {
			return DiscoveryEndpoint{}, false
		}
		mode = TLSModeServer
		if identity.config.ClientAuth == tls.RequireAndVerifyClientCert {
			mode = TLSModeMutual
		}
	}
	return DiscoveryEndpoint{
		Address:   s.address,
		Authority: s.config.Authority,
		TLSMode:   mode,
	}, true
}
