package nasecret

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// NewVaultKV2Provider 业务作用：冻结KV v2目标、独立TLS信任与bootstrap token副本，在发流前完成全部权限和容量校验。
// 参数说明：
// - ctx：构造期复制与交付的取消和期限，不抢占同步日志。
// - endpoint：最多4096字节的固定HTTP(S)地址，可带规范ASCII路径前缀；非localhost/127.0.0.1/::1只允许HTTPS。
// - mount：1至128字节的安全ASCII路径段，不允许空、点或双点。
// - token：来自独立信任根的SecretBytes，复制最多8192个非空可见ASCII字节，原容器仍归宿主。
// - options：固定读取期限、响应和并发上限、host名单与可选独立CA池，调用期间保持列表稳定。
// 返回：拥有私有token副本与HTTP/1.1 transport的adapter，不建立连接；任何失败或异常清除未交付副本，不接管原token。
func NewVaultKV2Provider(ctx context.Context, endpoint, mount string, token *SecretBytes, options VaultOptions) (result *VaultKV2Provider, err error) {
	var owned []byte
	normal, delivered := false, false
	defer func() {
		if !normal || err != nil {
			erase(owned)
		}
		defer func() {
			if !delivered {
				erase(owned)
			}
		}()
		observeVault(0, normal && err == nil, err)
		delivered = normal && err == nil
	}()
	if ctx == nil {
		normal = true
		return nil, ErrVaultConfiguration
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	base, err := vaultEndpoint(endpoint, options.AllowedHosts)
	if err != nil || !vaultSegment(mount) {
		normal = true
		return nil, ErrVaultConfiguration
	}
	if options.Timeout == 0 {
		options.Timeout = 3 * time.Second
	}
	if options.MaxResponseBytes == 0 {
		options.MaxResponseBytes = 256 << 10
	}
	if options.MaxInFlight == 0 {
		options.MaxInFlight = 16
	}
	if options.Timeout < 0 || options.Timeout > MaxVaultTimeout || options.MaxResponseBytes < 1 || options.MaxResponseBytes > MaxVaultResponseBytes || options.MaxInFlight < 1 || options.MaxInFlight > MaxVaultInFlight {
		normal = true
		return nil, ErrVaultConfiguration
	}
	owned, err = token.copyMaterial(MaxVaultTokenBytes)
	if err != nil || len(owned) == 0 {
		normal = true
		return nil, ErrVaultConfiguration
	}
	for _, value := range owned {
		if value < 0x21 || value > 0x7e {
			normal = true
			return nil, ErrVaultConfiguration
		}
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if options.RootCAs != nil {
		tlsConfig.RootCAs = options.RootCAs.Clone()
	}
	dialer := &net.Dialer{Timeout: options.Timeout}
	// 独立新连接和HTTP/1.1关闭复用连接上的隐式重发入口；不读取代理环境，不自动解压扩张响应。
	transport := &http.Transport{
		Proxy:                  nil,
		DialContext:            dialer.DialContext,
		TLSClientConfig:        tlsConfig,
		TLSHandshakeTimeout:    options.Timeout,
		ResponseHeaderTimeout:  options.Timeout,
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxConnsPerHost:        options.MaxInFlight,
		MaxResponseHeaderBytes: 16 << 10,
		Protocols:              protocols,
	}
	if base.Scheme == "http" && base.Hostname() == "localhost" {
		// 明文localhost固定到回环地址，避免DNS或hosts改写把bootstrap token送到远端。
		transport.DialContext = func(callContext context.Context, network, address string) (net.Conn, error) {
			_, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, ErrVaultConfiguration
			}
			connection, err := dialer.DialContext(callContext, network, net.JoinHostPort("127.0.0.1", port))
			if err == nil {
				return connection, nil
			}
			return dialer.DialContext(callContext, network, net.JoinHostPort("::1", port))
		}
	}
	state := &vaultProviderState{
		base:      base,
		mount:     strings.Clone(mount),
		token:     owned,
		timeout:   options.Timeout,
		maximum:   options.MaxResponseBytes,
		capacity:  options.MaxInFlight,
		done:      make(chan struct{}),
		transport: transport,
		client: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	normal = true
	return &VaultKV2Provider{state: state}, nil
}

// vaultEndpoint 业务作用：冻结不含凭据和查询的单一目标与规范前缀，避免引用拼接改变发流权限。
// 参数说明：
// - raw：宿主明确授权的endpoint原文，最大4096字节。
// - allowed：最多256个有效ASCII host，非空时须包含目标host，不提供重定向权限。
// 返回：规范化scheme/host并移除一个末尾斜杠的固定地址；非法或不被授权时返回固定错误，不解析DNS。
func vaultEndpoint(raw string, allowed []string) (url.URL, error) {
	if len(raw) == 0 || len(raw) > 4096 || len(allowed) > 256 || strings.ContainsAny(raw, "%\\?#") {
		return url.URL{}, ErrVaultConfiguration
	}
	for _, value := range []byte(raw) {
		if value <= 0x20 || value >= 0x7f {
			return url.URL{}, ErrVaultConfiguration
		}
	}
	base, err := url.Parse(raw)
	if err != nil || base == nil || base.User != nil || base.Opaque != "" || base.Host == "" || strings.HasSuffix(base.Host, ":") {
		return url.URL{}, ErrVaultConfiguration
	}
	base.Scheme = strings.ToLower(base.Scheme)
	base.Host = strings.ToLower(base.Host)
	host := base.Hostname()
	if !vaultHost(host) || base.Scheme != "http" && base.Scheme != "https" {
		return url.URL{}, ErrVaultConfiguration
	}
	if base.Scheme == "http" && host != "localhost" && host != "127.0.0.1" && host != "::1" {
		return url.URL{}, ErrVaultConfiguration
	}
	if port := base.Port(); port != "" {
		value, err := strconv.ParseUint(port, 10, 16)
		if err != nil || value == 0 {
			return url.URL{}, ErrVaultConfiguration
		}
	}
	matched := len(allowed) == 0
	for _, name := range allowed {
		if !vaultHost(name) {
			return url.URL{}, ErrVaultConfiguration
		}
		matched = matched || strings.EqualFold(name, host)
	}
	if !matched {
		return url.URL{}, ErrVaultConfiguration
	}
	base.Path = strings.TrimSuffix(base.Path, "/")
	if base.Path != "" {
		if !strings.HasPrefix(base.Path, "/") {
			return url.URL{}, ErrVaultConfiguration
		}
		segments := strings.Split(base.Path[1:], "/")
		if len(segments) > 32 {
			return url.URL{}, ErrVaultConfiguration
		}
		for _, segment := range segments {
			if !vaultSegment(segment) {
				return url.URL{}, ErrVaultConfiguration
			}
		}
	}
	return *base, nil
}

// vaultHost 业务作用：限定明确host名单的文本身份，不将路径、userinfo、通配符或zone当作授权名称。
// 参数说明：
// - host：不含端口或IPv6方括号的host原文。
// 返回：最多253字节ASCII DNS名称或IP地址时成立，不查询名称解析服务。
func vaultHost(host string) bool {
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	if net.ParseIP(host) != nil {
		return true
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, value := range []byte(label) {
			if value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '-' {
				continue
			}
			return false
		}
	}
	return true
}

// vaultSegment 业务作用：把mount、KV路径和字段限制为无路径控制含义的单个稳定ASCII段。
// 参数说明：
// - value：原始段名，不做trim或转义解码。
// 返回：1至128字节ASCII字母数字-_.且非点或双点时成立。
func vaultSegment(value string) bool {
	if len(value) == 0 || len(value) > 128 || value == "." || value == ".." {
		return false
	}
	for _, b := range []byte(value) {
		if b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '-' || b == '_' || b == '.' {
			continue
		}
		return false
	}
	return true
}

// vaultReference 业务作用：在借用token或发流前拆分唯一path#field，防止key替换目标或构造路径回退。
// 参数说明：
// - key：最多512字节、路径最多32段的原样引用。
// 返回：有效路径、字段及true；任何语法或容量失败均在网络操作之前返回false。
func vaultReference(key string) (string, string, bool) {
	if len(key) > 512 {
		return "", "", false
	}
	path, field, found := strings.Cut(key, "#")
	if !found || !vaultSegment(field) {
		return "", "", false
	}
	segments := strings.Split(path, "/")
	if len(segments) > 32 {
		return "", "", false
	}
	for _, segment := range segments {
		if !vaultSegment(segment) {
			return "", "", false
		}
	}
	return path, field, true
}
