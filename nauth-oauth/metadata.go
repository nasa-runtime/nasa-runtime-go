package oauth

import (
	"context"
	"crypto/x509"
	"errors"
	"log/slog"
	"strings"
	"time"

	"nasa/nalog"
)

const MaxMetadataResponseBytes = 8 << 20

var (
	ErrMetadataClientInvalid   = errors.New("oauth: invalid metadata client")
	ErrMetadataDocumentInvalid = errors.New("oauth: invalid metadata document")
	ErrMetadataIssuerMismatch  = errors.New("oauth: metadata issuer mismatch")
	ErrMetadataJWKSURIInvalid  = errors.New("oauth: metadata JWKS URI rejected")
	ErrFetchedMetadataInvalid  = errors.New("oauth: fetched metadata unavailable")
	metadataPlanFault          nalog.EventGate
)

type MetadataOptions struct {
	Timeout          time.Duration
	MaxResponseBytes int
	AllowedHosts     []string
	MaxInFlight      int
	RootCAs          *x509.CertPool
}

// AuthorizationServerMetadata 是显式读取的原文投影，TokenEndpoint仅是有界文本，不取得调用资格。
type AuthorizationServerMetadata struct {
	Issuer        string
	JWKSURI       string
	TokenEndpoint *string
}

// MetadataClient 拥有固定元数据URL的网络责任，不按token或远端文本替换信任发行方。
type MetadataClient struct {
	state *metadataClientState
}

type metadataClientState struct {
	source       *remoteKeySourceState
	issuer       string
	allowedHosts []string
}

// FetchedMetadata 只保留完整受检投影及原正文取得时刻，默认诊断不展开地址或发行方。
type FetchedMetadata struct {
	state *fetchedMetadataState
}

type fetchedMetadataState struct {
	document   AuthorizationServerMetadata
	observedAt time.Time
}

// DefaultMetadataOptions 业务作用：提供显式元数据发现的有限正文、时间和实际并发缺省。
// 参数说明: 无。
// 返回：3秒、256KiB、单实际调用、空host白名单；空名单要求返回JWKS与原元数据URL同host。
func DefaultMetadataOptions() MetadataOptions {
	return MetadataOptions{
		Timeout:          3 * time.Second,
		MaxResponseBytes: 256 << 10,
		MaxInFlight:      1,
	}
}

// NewMetadataClient 业务作用：固定可信issuer原文、发现URL与完整host合同，在任何网络前冻结来源权威。
// 参数说明：
// - expectedIssuer：文档必须精确匹配的非空白UTF8发行方，最多MaxIssuerBytes字节，不推导发现地址。
// - metadataURI：宿主明确交付的绝对元数据URL，使用与远程JWKS相同的协议、host和实际拨号门禁。
// - options：正超时、最多8MiB正文、精确host列表、实际并发及可选显式CA池。
// 返回：拥有私有原生传输的客户端；构造不拉取、不安装认证或注册表，失败不交付部分配置。
func NewMetadataClient(expectedIssuer, metadataURI string, options MetadataOptions) (client *MetadataClient, err error) {
	defer func() {
		observeMetadataPlan(client != nil && err == nil)
	}()
	if !policyText(expectedIssuer, MaxIssuerBytes) || options.MaxResponseBytes <= 0 || options.MaxResponseBytes > MaxMetadataResponseBytes {
		return nil, ErrMetadataClientInvalid
	}
	if _, err := remoteURL(metadataURI, options.AllowedHosts); err != nil {
		return nil, ErrMetadataClientInvalid
	}
	state := &metadataClientState{
		issuer:       strings.Clone(expectedIssuer),
		allowedHosts: make([]string, len(options.AllowedHosts)),
	}
	for index, host := range options.AllowedHosts {
		state.allowedHosts[index] = strings.Clone(host)
	}
	source, err := newRemoteSource(RemoteKeySourceOptions{
		URI:              metadataURI,
		AllowedHosts:     state.allowedHosts,
		Timeout:          options.Timeout,
		MaxResponseBytes: options.MaxResponseBytes,
		MaxKeys:          MaxKeys,
		MaxInFlight:      options.MaxInFlight,
		RootCAs:          options.RootCAs,
	}, MaxMetadataResponseBytes, true)
	if err != nil {
		return nil, ErrMetadataClientInvalid
	}
	state.source = source.state
	return &MetadataClient{state: state}, nil
}

// Fetch 业务作用：以原固定来源获取完整元数据，精确发行方与受限JWKS地址全部通过后才交付。
// 参数说明：
// - ctx：请求预算及显式日志任务context，值不进入HTTP；nil拒绝。
// 返回：完整投影与原单调取得时刻；任何失败无部分结果，不调用返回的JWKS或token endpoint。
func (c *MetadataClient) Fetch(ctx context.Context) (*FetchedMetadata, error) {
	if c == nil || c.state == nil || ctx == nil {
		return nil, ErrMetadataClientInvalid
	}
	state := c.state
	var result *FetchedMetadata
	err := state.source.fetch(ctx, func(body []byte, received time.Time) (int, error) {
		document, err := state.decode(body)
		if err != nil {
			return 0, err
		}
		result = &FetchedMetadata{state: &fetchedMetadataState{
			document:   document,
			observedAt: received,
		}}
		return 1, nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// decode 业务作用：对整个发现文档实施严格结构预算，再按原可信issuer和host合同核对远端地址。
// 参数说明：
// - body：已在原网络预算内取得且实际关闭正文的完整JSON。
// 返回：独立最小投影；空白名单只允许同规范host，端口不必相同，未知字段仍参与严格解析预算。
func (s *metadataClientState) decode(body []byte) (AuthorizationServerMetadata, error) {
	root, err := decodeObject(body, s.source.maxBytes)
	if err != nil {
		return AuthorizationServerMetadata{}, err
	}
	issuer, issuerOK := root["issuer"].(string)
	uri, uriOK := root["jwks_uri"].(string)
	if !issuerOK || !uriOK {
		return AuthorizationServerMetadata{}, ErrMetadataDocumentInvalid
	}
	// 不使用文档自述发行方改变原信任策略；不匹配时拒绝后续地址采信。
	if issuer != s.issuer {
		return AuthorizationServerMetadata{}, ErrMetadataIssuerMismatch
	}
	jwks, err := remoteURL(uri, s.allowedHosts)
	if err != nil {
		return AuthorizationServerMetadata{}, ErrMetadataJWKSURIInvalid
	}
	// 空名单只允许固定发现来源的同host，不把一次合法发现扩大为任意跨host取钥权限。
	if len(s.allowedHosts) == 0 && jwks.Hostname() != s.source.uri.Hostname() {
		return AuthorizationServerMetadata{}, ErrMetadataJWKSURIInvalid
	}
	var endpoint *string
	if raw := root["token_endpoint"]; raw != nil {
		value, ok := raw.(string)
		if !ok || len(value) > MaxRemoteURLBytes {
			return AuthorizationServerMetadata{}, ErrMetadataDocumentInvalid
		}
		copied := strings.Clone(value)
		endpoint = &copied
	}
	return AuthorizationServerMetadata{
		Issuer:        strings.Clone(issuer),
		JWKSURI:       strings.Clone(uri),
		TokenEndpoint: endpoint,
	}, nil
}

// Metadata 业务作用：显式交付原受检文档的独立原文投影，不赋予远端端点的执行或更新权。
// 参数说明: 无。
// 返回：成功时可独立修改的值与可选endpoint副本；零值拒绝，不影响原来源或后续读取。
func (f *FetchedMetadata) Metadata() (AuthorizationServerMetadata, error) {
	if f == nil || f.state == nil {
		return AuthorizationServerMetadata{}, ErrFetchedMetadataInvalid
	}
	document := f.state.document
	if document.TokenEndpoint != nil {
		copied := *document.TokenEndpoint
		document.TokenEndpoint = &copied
	}
	return document, nil
}

// ObservedAt 业务作用：保留完整发现正文的实际单调取得时刻，防止解析或观测延迟延长来源证据。
// 参数说明: 无。
// 返回：原time.Now副本；零值拒绝，不代表JWKS已取得、远端签发或持续新鲜度资格。
func (f *FetchedMetadata) ObservedAt() (time.Time, error) {
	if f == nil || f.state == nil {
		return time.Time{}, ErrFetchedMetadataInvalid
	}
	return f.state.observedAt, nil
}

// observeMetadataPlan 业务作用：在固定类别记录发现配置拒绝与后续完整声明，不展开原URL或发行方。
// 参数说明：
// - success：本次已完成完整配置交付。
// 返回：失败WARN、恢复INFO且计数有界，不执行发现或取得宿主日志关闭权。
func observeMetadataPlan(success bool) {
	if !success {
		if event := metadataPlanFault.Failure(); event.Emit {
			remoteLogger.Warn("metadata declaration rejected", "operation", "metadata_prepare", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
		return
	}
	if event := metadataPlanFault.Recovery(); event.Emit {
		remoteLogger.Info("metadata declaration accepted", "operation", "metadata_prepare_recovered", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
}

// String 业务作用：默认格式化保持发现来源、host与信任发行方私有。
// 参数说明: 无。
// 返回：固定摘要，不执行网络。
func (c MetadataClient) String() string {
	return "oauth.MetadataClient"
}

// GoString 业务作用：详细格式化同样不展开发现配置或传输责任域。
// 参数说明: 无。
// 返回：固定摘要。
func (c MetadataClient) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构化日志不隐式展开发现客户端配置。
// 参数说明: 无。
// 返回：固定摘要。
func (c MetadataClient) LogValue() slog.Value {
	return slog.StringValue(c.String())
}

// String 业务作用：默认格式化不泄漏受检元数据原文或取得时刻。
// 参数说明: 无。
// 返回：固定摘要，显式投影须通过Metadata读取。
func (f FetchedMetadata) String() string {
	return "oauth.FetchedMetadata"
}

// GoString 业务作用：详细格式化同样保持发现结果私有。
// 参数说明: 无。
// 返回：固定摘要。
func (f FetchedMetadata) GoString() string {
	return f.String()
}

// LogValue 业务作用：结构化日志不遍历元数据内的发行方或地址。
// 参数说明: 无。
// 返回：固定摘要。
func (f FetchedMetadata) LogValue() slog.Value {
	return slog.StringValue(f.String())
}
