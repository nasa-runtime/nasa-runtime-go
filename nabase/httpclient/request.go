package httpclient

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/net/http/httpguts"
)

const (
	DefaultUserAgent    = "nasa-runtime-go"
	MaxURLBytes         = 8192
	MaxRequestBodyBytes = 16 << 20
	MaxHeaderBytes      = 32 << 10
	MaxHeaderFields     = 128
	MaxHeaderValues     = 256
	MaxQueryFields      = 128
	MaxQueryValues      = 256
	MaxServiceBytes     = 128
)

var ErrRequest = errors.New("nabase/httpclient: request rejected")

type TargetKind uint8

const (
	TargetURL TargetKind = iota + 1
	TargetExternal
	TargetService
)

type RequestConfig struct {
	Method   string
	URL      string
	Service  string
	Path     string
	External bool
	Query    url.Values
	Headers  http.Header
	Body     []byte
	// MaxResponseBytes 可为本次请求收紧完整响应预算，零值继承客户端。
	MaxResponseBytes int
}

type RequestDescription struct {
	Kind             TargetKind
	Method           string
	URL              string
	Service          string
	Path             string
	Query            string
	Headers          http.Header
	Body             []byte
	MaxResponseBytes int
}

type Request struct {
	state *requestState
}

type requestState struct {
	kind             TargetKind
	method           string
	customMethod     bool
	target           string
	service          string
	path             string
	query            string
	headers          http.Header
	body             []byte
	maxResponseBytes int
}

// NewRequest 业务作用：冻结一次外部或服务调用的业务意图，在网络前完成目标、查询、请求头和正文的有限校验。
// 参数说明：
// - config：URL或Service+Path二选一；External明确禁止服务发现改写，调用期间不得并发修改Header、Query或Body。
// 返回：只保存独立数据的请求；非法、冲突或超限输入整体拒绝。未显式提供User-Agent时写入nasa-runtime-go，业务显式值包括空值优先；不发现实例、不创建连接或发送请求。
func NewRequest(config RequestConfig) (*Request, error) {
	return newRequest(config, MaxRequestBodyBytes, false)
}

// NewRequest 业务作用：用选定客户端的请求预算冻结业务意图，让专用 HTTPS 调用使用已声明的正文容量。
// 参数说明：
// - config：原目标、请求头、参数和正文，冻结期间不得并发修改。
// 返回：可复用的冻结请求。专用 HTTPS 客户端也接受合法扩展方法，发送仍由实际客户端复验其预算和协议。
func (c *Client) NewRequest(config RequestConfig) (*Request, error) {
	if c == nil || c.state == nil {
		return nil, ErrClient
	}
	return newRequest(config, c.state.config.MaxRequestBytes, c.state.httpsOnly)
}

// newRequest 业务作用：在复制调用数据前检查来源已经声明的正文预算，并保留统一目标和请求头规则。
// 参数说明：
// - config：需冻结的单次业务意图及仅可收紧的响应预算。
// - bodyLimit：此构造入口允许保留的最大正文。
// - httpsOnly：允许专用 HTTPS 入口使用有界的合法扩展方法。
// 返回：独立请求，输入不合规时拒绝，未执行网络操作。
func newRequest(config RequestConfig, bodyLimit int, httpsOnly bool) (*Request, error) {
	if len(config.Body) > bodyLimit || len(config.Method) > MaxURLBytes || config.MaxResponseBytes < 0 {
		return nil, ErrRequest
	}
	method := config.Method
	if method == "" {
		method = http.MethodGet
	}
	var customMethod bool
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
	default:
		if !httpsOnly || !httpguts.ValidHeaderFieldName(method) {
			return nil, ErrRequest
		}
		customMethod = true
	}
	target, err := freezeTarget(config)
	if err != nil {
		return nil, err
	}
	query, err := freezeQuery(config.Query)
	if err != nil {
		return nil, err
	}
	if target.query != "" && query != "" {
		target.query += "&" + query
	} else if query != "" {
		target.query = query
	}
	if len(target.path)+len(target.query) > MaxURLBytes {
		return nil, ErrRequest
	}
	if target.kind == TargetExternal || target.kind == TargetURL {
		parsed, err := url.Parse(target.target)
		if err != nil {
			return nil, ErrRequest
		}
		parsed.RawQuery = target.query
		target.target = parsed.String()
		if len(target.target) > MaxURLBytes {
			return nil, ErrRequest
		}
	}
	headers, err := freezeHeaders(config.Headers)
	if err != nil {
		return nil, err
	}
	target.method = strings.Clone(method)
	target.customMethod = customMethod
	target.headers = headers
	target.body = bytes.Clone(config.Body)
	target.maxResponseBytes = config.MaxResponseBytes
	return &Request{state: target}, nil
}

// freezeTarget 业务作用：保留普通URL、强制外部与显式服务三种意图，显式内部目标不能因缺少发现证据而退回DNS。
// 参数说明：
// - config：带有限目标文本的原始请求声明。
// 返回：独立目标材料；目标冲突、凭据、非法协议、服务名或逻辑路径拒绝，不访问服务目录。
func freezeTarget(config RequestConfig) (*requestState, error) {
	if len(config.URL) > MaxURLBytes || len(config.Path) > MaxURLBytes || len(config.Service) > MaxServiceBytes {
		return nil, ErrRequest
	}
	if config.Service != "" {
		// 两种目标不能互相覆盖，避免业务以为在指定环境内调用却被完整URL改绑。
		if config.URL != "" || config.External || !validService(config.Service) || !strings.HasPrefix(config.Path, "/") || strings.HasPrefix(config.Path, "//") || strings.Contains(config.Path, "#") || strings.Contains(config.Path, "://") {
			return nil, ErrRequest
		}
		parsed, err := url.ParseRequestURI(config.Path)
		if err != nil || parsed.IsAbs() || parsed.Host != "" || parsed.Fragment != "" || !utf8.ValidString(config.Path) {
			return nil, ErrRequest
		}
		if _, err := url.ParseQuery(parsed.RawQuery); err != nil {
			return nil, ErrRequest
		}
		return &requestState{
			kind:    TargetService,
			service: strings.Clone(config.Service),
			path:    parsed.EscapedPath(),
			query:   strings.Clone(parsed.RawQuery),
		}, nil
	}
	if config.URL == "" || config.Path != "" || !utf8.ValidString(config.URL) {
		return nil, ErrRequest
	}
	parsed, err := url.Parse(config.URL)
	if err != nil || parsed.Host == "" || parsed.Opaque != "" || parsed.User != nil || parsed.Hostname() == "" {
		return nil, ErrRequest
	}
	if _, err := url.ParseQuery(parsed.RawQuery); err != nil {
		return nil, ErrRequest
	}
	path := parsed.EscapedPath()
	if path == "" {
		path = "/"
	}
	switch parsed.Scheme {
	case "http", "https":
		kind := TargetURL
		if config.External {
			kind = TargetExternal
		}
		return &requestState{
			kind:   kind,
			target: strings.Clone(parsed.String()),
			path:   path,
			query:  strings.Clone(parsed.RawQuery),
		}, nil
	case "lb":
		// 强制外部入口不能借lb协议进入发现，端口也不能把逻辑服务偷偷改成物理端点。
		if config.External || parsed.Port() != "" || !validService(parsed.Hostname()) || parsed.Fragment != "" {
			return nil, ErrRequest
		}
		return &requestState{
			kind:    TargetService,
			service: strings.Clone(parsed.Hostname()),
			path:    path,
			query:   strings.Clone(parsed.RawQuery),
		}, nil
	default:
		return nil, ErrRequest
	}
}

// validService 业务作用：约束逻辑服务名的有限输入，防止URL分隔符或空白改变发现目标。
// 参数说明：
// - service：原服务身份，大小写和Unicode不自动归一化。
// 返回：非空合法UTF-8且不超过128字节、无空白控制或路径分隔符时为真，不证明服务存在。
func validService(service string) bool {
	if service == "" || len(service) > MaxServiceBytes || !utf8.ValidString(service) {
		return false
	}
	for _, value := range service {
		if unicode.IsSpace(value) || unicode.IsControl(value) || strings.ContainsRune("/?#", value) {
			return false
		}
	}
	return true
}

// freezeQuery 业务作用：把有限多值查询编码为稳定片段，保留重复值顺序且不让保留字符改变路径或fragment。
// 参数说明：
// - query：调用方持有的UTF-8查询键与值集合，调用期间不得并发修改。
// 返回：按标准URL规则编码的独立片段；字段、值数、字节或编码超限时整体拒绝。
func freezeQuery(query url.Values) (string, error) {
	if len(query) > MaxQueryFields {
		return "", ErrRequest
	}
	size, count := 0, 0
	for key, values := range query {
		if len(key) > MaxURLBytes-size || !utf8.ValidString(key) || len(values) > MaxQueryValues-count {
			return "", ErrRequest
		}
		size += len(key)
		count += len(values)
		for _, value := range values {
			if len(value) > MaxURLBytes-size || !utf8.ValidString(value) {
				return "", ErrRequest
			}
			size += len(value)
		}
	}
	encoded := query.Encode()
	if len(encoded) > MaxURLBytes {
		return "", ErrRequest
	}
	return encoded, nil
}

// freezeHeaders 业务作用：冻结大小写规范的有限业务请求头并补齐默认User-Agent，避免重复别名或连接层字段改绑发送语义。
// 参数说明：
// - headers：原业务请求头；显式User-Agent包括空切片或空字符串都视为业务选择。
// 返回：独立副本，缺省User-Agent为nasa-runtime-go；非法字段、控制字符、别名冲突或预算超限整体拒绝。
func freezeHeaders(headers http.Header) (http.Header, error) {
	if len(headers) > MaxHeaderFields {
		return nil, ErrRequest
	}
	result := make(http.Header, len(headers)+1)
	size, count := 0, 0
	hasAgent := false
	for key, values := range headers {
		if key == "" || len(key) > 128 || len(key) > MaxHeaderBytes-size || len(values) > MaxHeaderValues-count {
			return nil, ErrRequest
		}
		for index := 0; index < len(key); index++ {
			value := key[index]
			if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(value))) {
				return nil, ErrRequest
			}
		}
		canonical := textproto.CanonicalMIMEHeaderKey(key)
		// 同一字段的不同大小写键不能依赖map遍历顺序决定哪个值生效。
		if _, exists := result[canonical]; exists {
			return nil, ErrRequest
		}
		switch canonical {
		case "Host", "Connection", "Content-Length", "Transfer-Encoding", "Trailer", "Upgrade", "Proxy-Connection", "Keep-Alive", "Te":
			return nil, ErrRequest
		}
		size += len(key)
		count += len(values)
		for _, value := range values {
			if len(value) > MaxHeaderBytes-size {
				return nil, ErrRequest
			}
			size += len(value)
			for index := 0; index < len(value); index++ {
				if value[index] < 32 && value[index] != '\t' || value[index] == 127 {
					return nil, ErrRequest
				}
			}
		}
		if canonical == "User-Agent" {
			if len(values) > 1 {
				return nil, ErrRequest
			}
			hasAgent = true
		}
		owned := make([]string, len(values))
		for index, value := range values {
			owned[index] = strings.Clone(value)
		}
		// 有限字段也须拥有自己的存储，避免短值或键继续持有宿主的大块字符串。
		result[strings.Clone(canonical)] = owned
	}
	if !hasAgent {
		// 默认字段也占用同一份预算，不能在全部业务字段已满后越界追加。
		if len(result) >= MaxHeaderFields || count >= MaxHeaderValues || len("User-Agent")+len(DefaultUserAgent) > MaxHeaderBytes-size {
			return nil, ErrRequest
		}
		result.Set("User-Agent", DefaultUserAgent)
	}
	return result, nil
}

// Description 业务作用：显式交付冻结请求的独立数据副本，供业务核对意图而不转移路由或发送权限。
// 参数说明: 无。
// 返回：正文和请求头均为独立副本；空请求拒绝。服务请求仍须取得所选场景的发现及提交证据，不能直接使用外部DNS。
func (r *Request) Description() (RequestDescription, error) {
	if r == nil || r.state == nil {
		return RequestDescription{}, ErrRequest
	}
	s := r.state
	return RequestDescription{
		Kind:             s.kind,
		Method:           s.method,
		URL:              s.target,
		Service:          s.service,
		Path:             s.path,
		Query:            s.query,
		Headers:          s.headers.Clone(),
		Body:             bytes.Clone(s.body),
		MaxResponseBytes: s.maxResponseBytes,
	}, nil
}

// String 业务作用：默认格式化不隐式披露URL、凭据、请求头或业务正文。
// 参数说明: 无。
// 返回：固定请求类别摘要，不查目录或发起HTTP。
func (r Request) String() string {
	return "httpclient.Request"
}

// GoString 业务作用：详细格式化同样保持请求内容不透明。
// 参数说明: 无。
// 返回：固定请求类别摘要。
func (r Request) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动展开可关联业务身份的请求材料。
// 参数说明: 无。
// 返回：固定字符串属性，不添加URL或正文。
func (r Request) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
