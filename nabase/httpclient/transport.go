package httpclient

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"slices"
	"time"
)

type TransportConfig struct {
	ConnectTimeout      time.Duration
	TLSHandshakeTimeout time.Duration
	IdleTimeout         time.Duration
	MaxIdleConnections  int
	MaxIdlePerHost      int
	MaxConnectionsHost  int
}

// DefaultTransportConfig 业务作用：为组件自有连接池提供独立有限配置，不读取环境代理或修改标准库全局传输。
// 参数说明: 无。
// 返回：2秒连接及TLS握手、90秒空闲、100总空闲/10每主机空闲/64每主机连接；不建立任何连接。
func DefaultTransportConfig() TransportConfig {
	return TransportConfig{
		ConnectTimeout:      2 * time.Second,
		TLSHandshakeTimeout: 2 * time.Second,
		IdleTimeout:         90 * time.Second,
		MaxIdleConnections:  100,
		MaxIdlePerHost:      10,
		MaxConnectionsHost:  64,
	}
}

// NewOwnedClient 业务作用：创建由客户端生命周期独占管理的标准HTTP连接池，提供无需宿主另建传输的普通远程调用。
// 参数说明：
// - config：调用总预算与容量。
// - transport：独立连接与空闲预算；TLS使用系统信任，需自定义信任或代理时借用宿主传输。
// 返回：无网络动作的自有客户端；完整校验失败不发布句柄，关闭只在真实调用排干后清理池连接。
func NewOwnedClient(config Config, transport TransportConfig) (*Client, error) {
	return newOwnedClient(config, transport, nil, nil, nil, false)
}

// NewOwnedTLSClient 业务作用：为使用专属 CA 的外部服务建立受同一容量和关闭合同管理的 HTTPS 池。
// 参数说明：
// - config：原 HTTP 客户端调用总预算及容量。
// - transport：独立连接池预算。
// - roots：唯一 TLS 信任集合，构造期间不得并发修改。
// - identity：可选客户端证书链及签名密钥，仍由原签名者保持有效。
// 返回：尚未建立连接的独占客户端。使用指定 CA 与 TLS 主机名验证，关闭等待原调用退出。
func NewOwnedTLSClient(config Config, transport TransportConfig, roots *x509.CertPool, identity *tls.Certificate) (*Client, error) {
	if roots == nil {
		return nil, ErrConfig
	}
	tlsConfig, err := clientTLSConfig(roots, identity)
	if err != nil {
		return nil, err
	}
	return newOwnedClient(config, transport, nil, nil, tlsConfig, false)
}

// NewOwnedHTTPSClient 业务作用：以独立标准池交付只允许 HTTPS 的客户端，固定其信任根和可选身份。
// 参数说明：
// - config：目标为明确 HTTPS URL 的调用预算，请求和响应各可明确配置至 64 MiB。
// - transport：独占池的连接及空闲额度。
// - roots：显式私有信任集合，nil 使用系统根。
// - identity：可选的客户端证书链与签名者，底层签名者须保持可用。
// 返回：未拨号的客户端。所有请求在实际发送前拒绝非 HTTPS，关闭等待真实调用。
func NewOwnedHTTPSClient(config Config, transport TransportConfig, roots *x509.CertPool, identity *tls.Certificate) (*Client, error) {
	tlsConfig, err := clientTLSConfig(roots, identity)
	if err != nil {
		return nil, err
	}
	return newOwnedClient(config, transport, nil, nil, tlsConfig, true)
}

// MatchesOwnedTLSRoots 业务作用：验证文件声明的私有根已交由当前独占传输执行。
// 参数说明：
// - roots：原配置要求的完整根集合，调用期间不得修改。
// 返回：当前私有 TLS 池的根集合一致时为 true。系统根、无根和借入外部传输均不能提供该证明。
func (c *Client) MatchesOwnedTLSRoots(roots *x509.CertPool) bool {
	return c != nil && c.state != nil && c.state.tlsRoots != nil && roots != nil && c.state.tlsRoots.Equal(roots)
}

// clientTLSConfig 业务作用：复制已解析的客户端信任和证书链，防止宿主修改配置后换用其它根或身份。
// 参数说明：
// - roots：可选私有根集合，nil 保留标准系统信任。
// - identity：可选完整证书链和独立签名材料。
// 返回：最低 TLS 1.2 的私有传输配置；缺少证书或签名者时拒绝。
func clientTLSConfig(roots *x509.CertPool, identity *tls.Certificate) (*tls.Config, error) {
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}
	if roots != nil {
		tlsConfig.RootCAs = roots.Clone()
	}
	if identity != nil {
		if len(identity.Certificate) == 0 || identity.PrivateKey == nil {
			return nil, ErrConfig
		}
		certificate := tls.Certificate{
			Certificate:                  slices.Clone(identity.Certificate),
			PrivateKey:                   identity.PrivateKey,
			SupportedSignatureAlgorithms: slices.Clone(identity.SupportedSignatureAlgorithms),
		}
		for index, part := range certificate.Certificate {
			certificate.Certificate[index] = slices.Clone(part)
		}
		tlsConfig.Certificates = []tls.Certificate{certificate}
	}
	return tlsConfig, nil
}

// NewOwnedDiscoveryClient 业务作用：组合自有HTTP连接池与宿主发现能力，同时提供内部和普通远程调用。
// 参数说明：
// - config：调用与发现目录的有限预算。
// - transport：自有连接池配置。
// - discovery：共享发现来源，只借用，不接管其注册和关闭责任。
// 返回：双模式自有客户端；空发现或无效预算拒绝，不发生HTTP或发现请求。
func NewOwnedDiscoveryClient(config Config, transport TransportConfig, discovery Discovery) (*Client, error) {
	if nilDependency(discovery) {
		return nil, ErrConfig
	}
	return newOwnedClient(config, transport, discovery, nil, nil, false)
}

// newOwnedClient 业务作用：先验证池配置再构造私有传输，发布前明确其唯一关闭责任。
// 参数说明：
// - config：客户端运行预算。
// - options：连接池完整正预算。
// - discovery：可选的借用发现来源。
// - observed：使用共享观察与提交复验时绑定的原来源，与 discovery 互斥。
// - tlsConfig：本次已冻结的专属 TLS 信任与可选身份，空值使用默认系统信任。
// - httpsOnly：是否限制传输为 HTTPS 并允许对应的独立正文预算。
// 返回：独占传输的客户端；任意装配失败关闭尚未使用的池，不泄漏或修改借用资源。
func newOwnedClient(config Config, options TransportConfig, discovery Discovery, observed *observedSource, tlsConfig *tls.Config, httpsOnly bool) (*Client, error) {
	if options.ConnectTimeout <= 0 || options.ConnectTimeout > MaxTimeout || options.TLSHandshakeTimeout <= 0 || options.TLSHandshakeTimeout > MaxTimeout || options.IdleTimeout <= 0 || options.IdleTimeout > MaxTimeout || options.MaxIdleConnections <= 0 || options.MaxIdleConnections > MaxInFlight || options.MaxIdlePerHost <= 0 || options.MaxIdlePerHost > options.MaxIdleConnections || options.MaxConnectionsHost <= 0 || options.MaxConnectionsHost > MaxInFlight || options.MaxIdlePerHost > options.MaxConnectionsHost {
		return nil, ErrConfig
	}
	dialer := &net.Dialer{
		Timeout:   options.ConnectTimeout,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		DialContext:            dialer.DialContext,
		ForceAttemptHTTP2:      true,
		MaxIdleConns:           options.MaxIdleConnections,
		MaxIdleConnsPerHost:    options.MaxIdlePerHost,
		MaxConnsPerHost:        options.MaxConnectionsHost,
		IdleConnTimeout:        options.IdleTimeout,
		TLSHandshakeTimeout:    options.TLSHandshakeTimeout,
		TLSClientConfig:        tlsConfig,
		MaxResponseHeaderBytes: MaxHeaderBytes,
		DisableCompression:     true,
	}
	client, err := newClient(config, transport, discovery, observed, httpsOnly)
	if err != nil {
		transport.CloseIdleConnections()
		return nil, err
	}
	client.state.owned = transport
	if tlsConfig != nil {
		// 传输的私有根在发布前已经复制，后续匹配只读取这份原材料。
		client.state.tlsRoots = tlsConfig.RootCAs
	}
	return client, nil
}
