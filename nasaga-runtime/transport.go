package nasaga_runtime

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"nasa/nabase/httpclient"
	"nasa/nabudget"
)

var (
	ErrHTTPConfiguration = errors.New("nasaga: invalid HTTP transport configuration or route")
	ErrHTTPUnavailable   = errors.New("nasaga: HTTP exchange did not produce a complete response")
)

// AttemptDisposition 只描述一次传输尝试；确定拒绝不能覆盖更早尝试的未知结果。
type AttemptDisposition string

const (
	AttemptNotSent  AttemptDisposition = "NotSent"
	AttemptRejected AttemptDisposition = "Rejected"
	AttemptUnknown  AttemptDisposition = "Unknown"
)

// HTTPFailureKind 提供脱敏错误分类，不隐含自动重试资格。
type HTTPFailureKind string

const (
	HTTPInvalid      HTTPFailureKind = "Invalid"
	HTTPUnavailable  HTTPFailureKind = "Unavailable"
	HTTPUnauthorized HTTPFailureKind = "Unauthorized"
	HTTPForbidden    HTTPFailureKind = "Forbidden"
	HTTPNotFound     HTTPFailureKind = "NotFound"
	HTTPConflict     HTTPFailureKind = "Conflict"
	HTTPPrecondition HTTPFailureKind = "Precondition"
	HTTPQuota        HTTPFailureKind = "Quota"
	HTTPUnexpected   HTTPFailureKind = "Unexpected"
)

// HTTPError 描述单次尝试的安全分类，不保存请求、认证 header、URL 或响应正文。
type HTTPError struct {
	Kind        HTTPFailureKind
	Disposition AttemptDisposition
	StatusCode  int
	cause       error
}

// Error 业务作用：向调用方提供可记录的传输失败分类，不泄漏凭据和服务端正文。
// 参数说明: 无。
// 返回：固定枚举和 HTTP 状态码组成的脱敏错误文本。
func (e *HTTPError) Error() string {
	return fmt.Sprintf("nasaga: HTTP %s (%s, status=%d)", e.Kind, e.Disposition, e.StatusCode)
}

// Unwrap 业务作用：允许调用方识别取消、期限和容量哨兵而不暴露底层网络错误材料。
// 参数说明: 无。
// 返回：本地哨兵错误；不返回携带 URL、连接信息或响应正文的原始错误。
func (e *HTTPError) Unwrap() error {
	return e.cause
}

// HTTPTransportConfig 固定目标、身份、单次预算和在途容量；不接受外部可变 HTTP client。
type HTTPTransportConfig struct {
	BaseURL          string
	Signer           *HTTPSigner
	AttemptTimeout   time.Duration
	MaxResponseBytes int
	MaxInFlight      int
	RootCAs          *x509.CertPool
}

// HTTPTransport 独占一个固定目标的连接行为，认证和正文读取计入同一实际在途责任。
type HTTPTransport struct {
	base      url.URL
	signer    HTTPSigner
	timeout   time.Duration
	maximum   int
	capacity  *nabudget.Budget
	transport *http.Transport
	client    *http.Client
}

// HTTPResponse 是已完整读取的有界响应；成功状态本身不证明任何 Saga 业务提交。
type HTTPResponse struct {
	status  int
	headers http.Header
	body    []byte
}

// NewHTTPTransport 业务作用：在发流前冻结受信目标和认证权，禁止重定向、代理环境和签名隐式重放。
// 参数说明：
// - config：显式 base URL、有效签名器、正尝试时限、正响应字节上限和正在交换的最大数量。
// 返回：拥有独立 HTTP/1.1 transport 的实例；配置非法时拒绝，不建立连接。
func NewHTTPTransport(config HTTPTransportConfig) (*HTTPTransport, error) {
	base, err := validatedHTTPBase(config.BaseURL)
	if err != nil || config.Signer == nil || config.Signer.maximum <= 0 || !validStructured(config.Signer.producer) ||
		config.AttemptTimeout <= 0 || config.MaxResponseBytes <= 0 || config.MaxResponseBytes == int(^uint(0)>>1) || config.MaxInFlight <= 0 {
		return nil, ErrHTTPConfiguration
	}
	capacity, err := nabudget.New(int64(config.MaxInFlight))
	if err != nil {
		return nil, ErrHTTPConfiguration
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if config.RootCAs != nil {
		tlsConfig.RootCAs = config.RootCAs.Clone()
	}
	// 新连接、HTTP/1.1 和不可重建的请求正文共同保证一次调用只发送一个签名尝试。
	// 不复用闲置连接，避免标准 Transport 在陈旧连接上重发已占用 nonce 的请求。
	transport := &http.Transport{
		Proxy:                  nil,
		DialContext:            (&net.Dialer{Timeout: config.AttemptTimeout}).DialContext,
		TLSClientConfig:        tlsConfig,
		TLSHandshakeTimeout:    config.AttemptTimeout,
		ResponseHeaderTimeout:  config.AttemptTimeout,
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxConnsPerHost:        config.MaxInFlight,
		MaxResponseHeaderBytes: 16 << 10,
		Protocols:              protocols,
	}
	return &HTTPTransport{
		base:      base,
		signer:    *config.Signer,
		timeout:   config.AttemptTimeout,
		maximum:   config.MaxResponseBytes,
		capacity:  capacity,
		transport: transport,
		client: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// Exchange 业务作用：在既有总预算内执行一次新签名交换，直到完整读取或关闭响应后才释放容量。
// 参数说明：
// - budget：跨查询和重试复用的总请求预算，必须有效；本次只能缩短其期限。
// - method：固定业务路由对应的 GET 或 POST。
// - route：以 / 开头的已编码相对路由，不包含 query、fragment、空白或路径回退。
// - body：本次发送原文；调用期间不可并发改写，GET 可以显式携带协议正文。
// - traceparent：可选合法 W3C v00 上下文，不进入 HMAC 正文。
// 返回：完整 2xx 响应；本地拒绝为 NotSent，网络/读取失败为 Unknown，明确 HTTP 拒绝仅描述本次尝试。
func (t *HTTPTransport) Exchange(budget *nabudget.RequestBudget, method, route string, body []byte, traceparent string) (HTTPResponse, error) {
	response, err := t.exchange(budget, method, route, body, traceparent, "")
	if err != nil {
		return HTTPResponse{}, err
	}
	return response, nil
}

// exchange 业务作用：共享 HTTP 认证、容量和读取路径，并为持久投递保留明确的非成功收据原文。
// 参数说明：
// - budget：调用方冻结的总预算。
// - method：固定请求方法。
// - route：已校验的相对路由。
// - body：需要签名及发送的原字节。
// - traceparent：可选合法 W3C 上下文。
// - eventID：已复验的持久事件身份，为空时不设置 Saga 事件头。
// 返回：完整响应与其尝试分类；无法完整读取时保留 Unknown，不提供部分正文。
func (t *HTTPTransport) exchange(budget *nabudget.RequestBudget, method, route string, body []byte, traceparent, eventID string) (HTTPResponse, error) {
	if t == nil || t.capacity == nil || budget == nil || budget.Context() == nil ||
		(method != http.MethodGet && method != http.MethodPost) || traceparent != "" && !validTraceparent(traceparent) ||
		eventID != "" && !validStructured(eventID) {
		return HTTPResponse{}, httpLocalFailure(ErrHTTPConfiguration)
	}
	child, err := budget.Child(t.timeout)
	if err != nil {
		return HTTPResponse{}, httpLocalFailure(err)
	}
	defer child.Cancel()
	permit, err := t.capacity.TryAcquire(1)
	if err != nil {
		return HTTPResponse{}, httpLocalFailure(err)
	}
	defer permit.Release()
	target, err := t.target(route)
	if err != nil {
		return HTTPResponse{}, httpLocalFailure(err)
	}
	message, err := t.signer.Prepare(target.EscapedPath(), body)
	if err != nil {
		return HTTPResponse{}, httpLocalFailure(err)
	}
	request, err := http.NewRequestWithContext(child.Context(), method, target.String(), io.NopCloser(bytes.NewReader(message.body)))
	if err != nil {
		return HTTPResponse{}, httpLocalFailure(ErrHTTPConfiguration)
	}
	request.ContentLength = int64(len(message.body))
	request.Header = message.Headers()
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Accept-Encoding", "identity")
	request.Header.Set("User-Agent", httpclient.DefaultUserAgent)
	if traceparent != "" {
		request.Header.Set("traceparent", traceparent)
	}
	if eventID != "" {
		request.Header.Set("x-saga-event-id", eventID)
	}
	// 签名与拷贝也消耗总预算；耗尽后不能仅因网络阶段尚未开始就重新授予时长。
	if err := child.Check(); err != nil {
		return HTTPResponse{}, httpLocalFailure(err)
	}
	response, err := t.client.Do(request)
	if err != nil {
		return HTTPResponse{}, httpUnknownFailure(0, child.Context().Err())
	}
	defer response.Body.Close()
	if response.ContentLength > int64(t.maximum) {
		return HTTPResponse{}, httpUnknownFailure(response.StatusCode, ErrBodyTooLarge)
	}
	if response.Header.Get("Content-Encoding") != "" && response.Header.Get("Content-Encoding") != "identity" {
		return HTTPResponse{}, httpUnknownFailure(response.StatusCode, nil)
	}
	// 先限制实际读取，再解码；额外一字节只用于证明超限，不信任 Content-Length。
	encoded, err := io.ReadAll(io.LimitReader(response.Body, int64(t.maximum)+1))
	if err != nil {
		return HTTPResponse{}, httpUnknownFailure(response.StatusCode, child.Context().Err())
	}
	if len(encoded) > t.maximum {
		return HTTPResponse{}, httpUnknownFailure(response.StatusCode, ErrBodyTooLarge)
	}
	if err := child.Check(); err != nil {
		return HTTPResponse{}, httpUnknownFailure(response.StatusCode, err)
	}
	complete := HTTPResponse{
		status:  response.StatusCode,
		headers: response.Header.Clone(),
		body:    encoded,
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return complete, httpStatusFailure(response.StatusCode)
	}
	return complete, nil
}

// Close 业务作用：停止新交换并等待真实在途读取退出，不把关闭等待超时当作资源已排干。
// 参数说明：
// - ctx：本次等待的预算；取消后可以再次等待关闭完成。
// 返回：全部交换退出时成功；等待超时返回 context 错误，已有请求仍受原预算控制。
func (t *HTTPTransport) Close(ctx context.Context) error {
	if t == nil || t.capacity == nil || ctx == nil {
		return ErrHTTPConfiguration
	}
	// 先封闭准入再观察在途责任，防止资源归零后有新请求取得连接资格。
	t.capacity.Close()
	t.transport.CloseIdleConnections()
	return t.capacity.Wait(ctx)
}

// InFlight 业务作用：公开容量与真实在途数量，供停机和拥塞观测使用。
// 参数说明: 无。
// 返回：独立预算快照，不授予调用方释放其它请求容量的权限。
func (t *HTTPTransport) InFlight() nabudget.Snapshot {
	return t.capacity.Snapshot()
}

// String 业务作用：禁止默认格式化暴露拥有的签名密钥和目标配置。
// 参数说明: 无。
// 返回：不含凭据、目标地址和内部字段的组件名称。
func (t HTTPTransport) String() string {
	return "nasaga.HTTPTransport"
}

// GoString 业务作用：禁止详细格式化展开 transport 内部的认证材料。
// 参数说明: 无。
// 返回：与 String 相同的脱敏名称。
func (t HTTPTransport) GoString() string {
	return t.String()
}

// StatusCode 业务作用：提供完整响应的 HTTP 状态，交由业务协议校验允许的成功码。
// 参数说明: 无。
// 返回：收到的 2xx 状态；零值响应返回 0。
func (r HTTPResponse) StatusCode() int {
	return r.status
}

// Body 业务作用：隔离接收原文与调用方的后续修改，供严格业务解码使用。
// 参数说明: 无。
// 返回：完整有界正文的独立副本。
func (r HTTPResponse) Body() []byte {
	return bytes.Clone(r.body)
}

// Headers 业务作用：提供独立响应元数据，不允许外部改写已接收的协议事实。
// 参数说明: 无。
// 返回：header 名称及值切片的独立副本。
func (r HTTPResponse) Headers() http.Header {
	return r.headers.Clone()
}

// String 业务作用：记录响应容量而不暴露业务正文或服务端 header。
// 参数说明: 无。
// 返回：仅有状态码和正文大小的脱敏摘要。
func (r HTTPResponse) String() string {
	return fmt.Sprintf("nasaga.HTTPResponse{status:%d,body_bytes:%d}", r.status, len(r.body))
}

// GoString 业务作用：阻止详细格式化输出响应正文。
// 参数说明: 无。
// 返回：与 String 相同的脱敏摘要。
func (r HTTPResponse) GoString() string {
	return r.String()
}

// validatedHTTPBase 业务作用：把出站信任边固定为无凭据的单一 HTTP origin 与明确 base path。
// 参数说明：
// - raw：受信配置提供的完整 URL。
// 返回：可安全追加固定路由的地址；凭据、查询、fragment、编码歧义和非法端口均拒绝。
func validatedHTTPBase(raw string) (url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u == nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" ||
		u.User != nil || u.Opaque != "" || u.ForceQuery || u.RawQuery != "" || strings.ContainsAny(raw, "#%\\") ||
		strings.Contains(u.Path, "//") || strings.HasSuffix(u.Host, ":") {
		return url.URL{}, ErrHTTPConfiguration
	}
	if port := u.Port(); port != "" {
		value, err := strconv.ParseUint(port, 10, 16)
		if err != nil || value == 0 {
			return url.URL{}, ErrHTTPConfiguration
		}
	}
	for _, c := range u.Path {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("/_.-", c)) {
			return url.URL{}, ErrHTTPConfiguration
		}
	}
	for _, segment := range strings.Split(u.Path, "/") {
		if segment == "." || segment == ".." {
			return url.URL{}, ErrHTTPConfiguration
		}
	}
	u.Path = strings.TrimSuffix(u.Path, "/")
	return *u, nil
}

// target 业务作用：拼接并签名实际 wire path，禁止路由替换受信 scheme/authority。
// 参数说明：
// - route：以 / 开头且已按 UTF-8 百分号编码的路径。
// 返回：保留固定 origin 的地址；编码不完整、控制字符和回退段拒绝。
func (t *HTTPTransport) target(route string) (url.URL, error) {
	if !validHTTPPath(route) || strings.HasPrefix(route, "//") || strings.Contains(route, "\\") {
		return url.URL{}, ErrHTTPConfiguration
	}
	decoded, err := url.PathUnescape(route)
	if err != nil || !utf8.ValidString(decoded) || strings.Contains(decoded, "\\") || strings.IndexFunc(decoded, func(c rune) bool {
		return c < 0x20 || c == 0x7f
	}) >= 0 {
		return url.URL{}, ErrHTTPConfiguration
	}
	for _, segment := range strings.Split(decoded, "/") {
		if segment == "." || segment == ".." {
			return url.URL{}, ErrHTTPConfiguration
		}
	}
	target := t.base
	target.Path += decoded
	target.RawPath = t.base.Path + route
	if target.EscapedPath() != target.RawPath || !validHTTPPath(target.RawPath) {
		return url.URL{}, ErrHTTPConfiguration
	}
	return target, nil
}

// httpLocalFailure 业务作用：记录网络交换前的明确拒绝，不推断同一业务意图的其它尝试。
// 参数说明：
// - cause：本地预算、配置或容量哨兵。
// 返回：NotSent 错误，不含原始业务材料。
func httpLocalFailure(cause error) *HTTPError {
	return &HTTPError{
		Kind:        HTTPInvalid,
		Disposition: AttemptNotSent,
		cause:       cause,
	}
}

// httpUnknownFailure 业务作用：保留已交给传输但缺少完整权威响应的未知结果。
// 参数说明：
// - status：已知 HTTP 状态；未收到时为 0。
// - cause：仅允许安全的 context 或容量哨兵，nil 使用统一网络错误。
// 返回：Unknown 错误，调用方必须保持原业务身份等待权威证据。
func httpUnknownFailure(status int, cause error) *HTTPError {
	if cause == nil {
		cause = ErrHTTPUnavailable
	}
	return &HTTPError{
		Kind:        HTTPUnavailable,
		Disposition: AttemptUnknown,
		StatusCode:  status,
		cause:       cause,
	}
}

// httpStatusFailure 业务作用：按单次响应分类权限和合同拒绝，拒绝把服务器失败解释成未提交。
// 参数说明：
// - status：已完整接收的非 2xx 状态。
// 返回：明确 4xx 的本次拒绝；请求超时、服务器失败及重定向保持 Unknown，不决定重试。
func httpStatusFailure(status int) *HTTPError {
	result := &HTTPError{
		Kind:        HTTPUnexpected,
		Disposition: AttemptRejected,
		StatusCode:  status,
	}
	switch status {
	case 400, 413, 415, 422:
		result.Kind = HTTPInvalid
	case 401:
		result.Kind = HTTPUnauthorized
	case 403:
		result.Kind = HTTPForbidden
	case 404:
		result.Kind = HTTPNotFound
	case 409:
		result.Kind = HTTPConflict
	case 412:
		result.Kind = HTTPPrecondition
	case 429:
		result.Kind = HTTPQuota
	default:
		result.Disposition = AttemptUnknown
		if status >= 500 || status == 408 || status == 425 {
			result.Kind = HTTPUnavailable
		}
	}
	return result
}
