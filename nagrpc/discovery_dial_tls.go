package nagrpc

import (
	"bytes"
	"context"
	"crypto/tls"
	"net"
	"slices"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

type discoveryTLSCredentials struct {
	credentials.TransportCredentials
	serverName string
}

// discoveryCredentials 业务作用：根据客户端信任和发现模式构造同一协议的凭证，阻止明文降级和身份替代。
// 参数说明：
// - authority：规范后的协议 authority，TLS 必须在可信名单中。
// - mode：实例声明的三种协议模式之一。
// - config：可信宿主 TLS 配置，允许显式设置独立证书验证名。
// - allowed：可信 authority 名单，DNS 名按规范小写比较。
// 返回：固定明文或 TLS 凭证。模式冲突、未经授权的身份和缺失 mTLS 私钥拒绝。
func discoveryCredentials(authority string, mode TLSMode, config *tls.Config, allowed []string) (credentials.TransportCredentials, error) {
	if mode == TLSModeDisabled && config == nil {
		return insecure.NewCredentials(), nil
	}
	if config == nil || config.InsecureSkipVerify || mode != TLSModeServer && mode != TLSModeMutual {
		return nil, ErrDiscoveryTLS
	}
	authorized := false
	for _, candidate := range allowed {
		normalized, err := NormalizeAuthority(candidate)
		if err != nil {
			return nil, ErrDiscoveryTLS
		}
		authorized = authorized || normalized == authority
	}
	hasCertificate := config.GetClientCertificate != nil
	for _, cert := range config.Certificates {
		hasCertificate = hasCertificate || len(cert.Certificate) != 0 && cert.PrivateKey != nil
	}
	if !authorized || mode == TLSModeMutual && !hasCertificate {
		return nil, ErrDiscoveryTLS
	}
	serverName := authority
	if config.ServerName != "" {
		var err error
		serverName, err = NormalizeAuthority(config.ServerName)
		if err != nil {
			return nil, ErrDiscoveryTLS
		}
	}
	tlsConfig := cloneDiscoveryTLSConfig(config)
	tlsConfig.MinVersion = max(tlsConfig.MinVersion, tls.VersionTLS12)
	if tlsConfig.MaxVersion != 0 && tlsConfig.MaxVersion < tlsConfig.MinVersion {
		return nil, ErrDiscoveryTLS
	}
	tlsConfig.NextProtos = []string{"h2"}
	verify := tlsConfig.VerifyConnection
	tlsConfig.VerifyConnection = func(state tls.ConnectionState) error {
		// 即使底层允许兼容模式，未协商 HTTP/2 的 TLS 连接也不能作为受管 gRPC 通道。
		if state.NegotiatedProtocol != "h2" {
			return errTLSALPN
		}
		if verify != nil {
			return verify(state)
		}
		return nil
	}
	return discoveryTLSCredentials{
		TransportCredentials: credentials.NewTLS(tlsConfig),
		serverName:           serverName,
	}, nil
}

// cloneDiscoveryTLSConfig 业务作用：为连接池或单次拨号固定完整信任材料，避免外部改写证书或信任根。
// 参数说明：
// - config：宿主的固定 TLS 参数和材料。
// 返回：独立配置，私钥实现与受信回调仍由宿主维持稳定。
func cloneDiscoveryTLSConfig(config *tls.Config) *tls.Config {
	tlsConfig := config.Clone()
	tlsConfig.CipherSuites = slices.Clone(tlsConfig.CipherSuites)
	tlsConfig.CurvePreferences = slices.Clone(tlsConfig.CurvePreferences)
	if tlsConfig.RootCAs != nil {
		tlsConfig.RootCAs = tlsConfig.RootCAs.Clone()
	}
	tlsConfig.Certificates = slices.Clone(tlsConfig.Certificates)
	for index := range tlsConfig.Certificates {
		certificate := &tlsConfig.Certificates[index]
		certificate.Certificate = slices.Clone(certificate.Certificate)
		for part := range certificate.Certificate {
			certificate.Certificate[part] = bytes.Clone(certificate.Certificate[part])
		}
		certificate.OCSPStaple = bytes.Clone(certificate.OCSPStaple)
		certificate.SignedCertificateTimestamps = slices.Clone(certificate.SignedCertificateTimestamps)
		for part := range certificate.SignedCertificateTimestamps {
			certificate.SignedCertificateTimestamps[part] = bytes.Clone(certificate.SignedCertificateTimestamps[part])
		}
		certificate.SupportedSignatureAlgorithms = slices.Clone(certificate.SupportedSignatureAlgorithms)
		certificate.Leaf = nil
	}
	return tlsConfig
}

// ClientHandshake 业务作用：使用固定的证书验证名完成握手，保留业务协议 authority 供 HTTP/2 路由。
// 参数说明：
// - ctx：本次握手的取消和期限。
// - raw：待握手的原 TCP 连接。
// 返回：验证并协商 h2 后交付认证连接，否则返回握手失败。
func (c discoveryTLSCredentials) ClientHandshake(ctx context.Context, _ string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return c.TransportCredentials.ClientHandshake(ctx, c.serverName, raw)
}

// Info 业务作用：向通道公开凭证属性，使通道使用单独冻结的 HTTP/2 authority。
// 参数说明: 无。
// 返回：底层属性，证书验证名由握手闭包固定。
func (c discoveryTLSCredentials) Info() credentials.ProtocolInfo {
	info := c.TransportCredentials.Info()
	info.ServerName = ""
	return info
}

// Clone 业务作用：让新通道独立持有凭证对象并保持原验证名。
// 参数说明: 无。
// 返回：等价的凭证副本。
func (c discoveryTLSCredentials) Clone() credentials.TransportCredentials {
	return discoveryTLSCredentials{
		TransportCredentials: c.TransportCredentials.Clone(),
		serverName:           c.serverName,
	}
}
