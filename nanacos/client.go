package nanacos

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"nasa/nabase/httpclient"
)

const (
	namingPath                  = "/v3/client/ns/instance"
	maxNamingEndpoints          = 16
	MaxNamingInstances          = 65536
	MaxNamingResponseBytes      = 64 << 20
	DefaultManagedInstances     = 4096
	DefaultManagedResponseBytes = 4 << 20
	defaultDiscoveryInstances   = 1024
)

var (
	ErrConfig           = errors.New("nanacos: invalid naming client configuration")
	ErrInstance         = errors.New("nanacos: invalid naming instance")
	ErrAuthentication   = errors.New("nanacos: naming authentication rejected")
	ErrTokenUnavailable = errors.New("nanacos: access token source unavailable")
	ErrRequest          = errors.New("nanacos: naming request failed")
	ErrResponse         = errors.New("nanacos: invalid naming response")
	ErrInstanceMissing  = errors.New("nanacos: instance is absent")
	ErrServiceMissing   = errors.New("nanacos: service is absent")
)

// Options 固定命名服务器、分组与实例查询的集群边界。
type Options struct {
	Endpoint         string                                // HTTP(S) 地址，未声明路径时使用 /nacos。
	Endpoints        []string                              // 同一命名权威的多个地址；与 Endpoint 互斥。
	Namespace        string                                // 零值为 public。
	Group            string                                // 零值为 DEFAULT_GROUP。
	Cluster          string                                // 零值为 DEFAULT，查询和写入使用同一集群。
	UserAgent        *string                               // 空指针继承 HTTP 客户端默认值，显式空字符串不发送。
	AccessToken      func(context.Context) (string, error) // 可选的并发安全令牌来源，使用当前请求上下文。
	Login            *NamingLogin                          // 原生命名登录；与 AccessToken 互斥。
	Timeout          time.Duration                         // 令牌获取和命名请求共享的期限，零值为十秒。
	MaxInstances     int                                   // 完整发现及首发管理列表的行上限，零值继承各接口的默认值。
	MaxResponseBytes int                                   // 登录和命名响应的字节上限，零值继承宿主 HTTP 客户端。
}

// Client 借用已有 HTTP 客户端，保留固定的命名来源与作用域。
type Client struct {
	http              *httpclient.Client
	endpoints         []string
	sourceKey         string
	cursor            atomic.Uint64
	namespace         string
	group             string
	cluster           string
	userAgent         *string
	accessToken       func(context.Context) (string, error)
	login             *namingLoginCache
	timeout           time.Duration
	discoveryLimit    int
	registrationLimit int
	responseLimit     int
}

// New 业务作用：冻结单一 Nacos 命名作用域，避免调用时把读写切换到其它命名空间或分组。
// 参数说明：
// - client：宿主拥有的 HTTP 客户端，负责共享传输寿命及请求预算。
// - options：同一命名权威的入口、作用域、凭据来源及完整响应的容量上限。
// 返回：校验后可共享的命名客户端，构造时不联网。无效地址、名称、请求头或容量拒绝。
func New(client *httpclient.Client, options Options) (*Client, error) {
	if client == nil {
		return nil, ErrConfig
	}
	endpoints, key, err := namingEndpoints(options.Endpoint, options.Endpoints)
	if err != nil {
		return nil, ErrConfig
	}
	options.Namespace = scopeDefault(options.Namespace, "public")
	options.Group = scopeDefault(options.Group, "DEFAULT_GROUP")
	options.Cluster = scopeDefault(options.Cluster, "DEFAULT")
	if options.Timeout == 0 {
		options.Timeout = 10 * time.Second
	}
	if !validName(options.Namespace, 128) || !validName(options.Group, 128) || !validName(options.Cluster, 128) ||
		options.Timeout < 0 || options.Timeout > httpclient.MaxTimeout ||
		options.MaxInstances < 0 || options.MaxInstances > MaxNamingInstances ||
		options.MaxResponseBytes < 0 || options.MaxResponseBytes > MaxNamingResponseBytes {
		return nil, ErrConfig
	}
	if options.Login != nil && (options.AccessToken != nil || options.Login.username == "" || options.Login.password == "") {
		// 同一命名客户端只持有一个凭据权威，歧义时禁止借另一身份重试。
		return nil, ErrConfig
	}
	c := &Client{
		http:              client,
		endpoints:         endpoints,
		sourceKey:         key,
		namespace:         options.Namespace,
		group:             options.Group,
		cluster:           options.Cluster,
		accessToken:       options.AccessToken,
		timeout:           options.Timeout,
		discoveryLimit:    defaultDiscoveryInstances,
		registrationLimit: DefaultManagedInstances,
		responseLimit:     options.MaxResponseBytes,
	}
	if options.MaxInstances > 0 {
		c.discoveryLimit = options.MaxInstances
		c.registrationLimit = options.MaxInstances
	}
	if options.Login != nil {
		c.login = &namingLoginCache{
			credentials: *options.Login,
			turn:        make(chan struct{}, 1),
		}
	}
	if options.UserAgent != nil {
		value := *options.UserAgent
		c.userAgent = &value
	}
	for _, endpoint := range c.endpoints {
		if _, err := httpclient.NewRequest(httpclient.RequestConfig{
			URL:      endpoint + namingPath,
			External: true,
			Headers:  nacosHeaders(c.userAgent),
		}); err != nil {
			return nil, ErrConfig
		}
	}
	return c, nil
}

// namingEndpoints 业务作用：冻结同一命名权威的入口集合及可比较的写入作用域身份。
// 参数说明：
// - single：既有单地址声明，空值时使用多个入口。
// - listed：同一 Nacos 集群的多个入口，顺序及重复项不改变权威。
// 返回：已校验、排序并去重的入口以及无歧义身份。缺失、超限和两种声明同时出现时拒绝。
func namingEndpoints(single string, listed []string) ([]string, string, error) {
	if single != "" {
		if listed != nil {
			return nil, "", ErrConfig
		}
		listed = []string{single}
	}
	if len(listed) == 0 || len(listed) > maxNamingEndpoints {
		return nil, "", ErrConfig
	}
	endpoints := make([]string, 0, len(listed))
	for _, raw := range listed {
		if single == "" {
			raw = strings.TrimSpace(raw)
		}
		endpoint, valid := nacosBaseEndpoint(raw)
		if !valid {
			return nil, "", ErrConfig
		}
		endpoints = append(endpoints, endpoint.String())
	}
	slices.Sort(endpoints)
	endpoints = slices.Compact(endpoints)
	return endpoints, strings.Join(endpoints, "\x00"), nil
}

// requestURL 业务作用：在原命名权威的冻结入口间分配本次独立读写，不接续不确定的旧写入。
// 参数说明：
// - path：固定 Nacos API 的资源路径。
// 返回：本次唯一的实际入口及 API 地址，传输失败仍由原调用承担。
func (c *Client) requestURL(path string) string {
	if len(c.endpoints) == 1 {
		return c.endpoints[0] + path
	}
	index := (c.cursor.Add(1) - 1) % uint64(len(c.endpoints))
	return c.endpoints[index] + path
}

// nacosBaseEndpoint 业务作用：在客户端构造时冻结同一 Nacos HTTP 来源和部署路径。
// 参数说明：
// - raw：宿主配置的服务端根地址。
// 返回：有效来源和默认部署路径，歧义地址、非 HTTP(S) 或原请求参数时拒绝。
func nacosBaseEndpoint(raw string) (*url.URL, bool) {
	if len(raw) > 2048 {
		return nil, false
	}
	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery ||
		strings.Contains(raw, "#") || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.RawPath != "" {
		return nil, false
	}
	endpoint.Path = scopeDefault(strings.TrimSuffix(endpoint.Path, "/"), "/nacos")
	return endpoint, true
}

// scopeDefault 业务作用：用 Nacos 的标准作用域填充空置选项，避免用非空配置回退到其它作用域。
// 参数说明：
// - value：宿主声明的作用域名称。
// - fallback：该字段对应的协议默认值。
// 返回：空置传入标准值，其余保留原配置继续校验。
func scopeDefault(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

// validName 业务作用：限定分组和服务标识的字段边界，防止分隔符组成另一个被授权的命名目标。
// 参数说明：
// - value：单个未分组的命名标识。
// - limit：对应字段的最大字节数。
// 返回：长度和字符均合法时返回 true，不重写已声明的名字。
func validName(value string, limit int) bool {
	if len(value) == 0 || len(value) > limit {
		return false
	}
	for index := 0; index < len(value); index++ {
		ch := value[index]
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_' || ch == '.' || ch == ':') {
			return false
		}
	}
	return true
}

// nacosHeaders 业务作用：为单次发送建立独立请求头，保留宿主显式 User-Agent 选择。
// 参数说明：
// - userAgent：原客户端配置的可选 User-Agent。
// 返回：可写的独立请求头。缺省由 HTTP 请求冻结层填充。
func nacosHeaders(userAgent *string) http.Header {
	result := make(http.Header)
	if userAgent != nil {
		result.Set("User-Agent", *userAgent)
	}
	return result
}

// attachBearerToken 业务作用：仅向当前 Nacos 原来源的请求头添加本次访问凭据。
// 参数说明：
// - ctx：原调用的剩余期限，凭据来源共享此预算。
// - headers：本次单独创建的请求头。
// - source：宿主声明的令牌提供者，nil 表示匿名。
// 返回：成功时完成本次请求头绑定。非法令牌或来源失败时拒绝并隐藏凭据。
func attachBearerToken(ctx context.Context, headers http.Header, source func(context.Context) (string, error)) error {
	token, err := nacosAccessToken(ctx, source)
	if err != nil {
		return err
	}
	if token != "" {
		// 凭据确认后只交给原地址的请求头，避免进入 URL、错误文字或其它来源。
		headers.Set("Authorization", "Bearer "+token)
	}
	return nil
}

// nacosAccessToken 业务作用：为 Nacos 发送边界取得并校验本次凭据，不向返回的错误暴露原材料。
// 参数说明：
// - ctx：本次原请求与凭据来源共享的期限。
// - source：宿主已冻结的访问令牌来源，nil 表示匿名。
// 返回：有效访问令牌或匿名空值，来源失效和凭据无效均停止本次请求。
func nacosAccessToken(ctx context.Context, source func(context.Context) (string, error)) (string, error) {
	if source == nil {
		return "", nil
	}
	token, err := source(ctx)
	if err != nil {
		return "", errors.Join(ErrAuthentication, ErrTokenUnavailable, ctx.Err())
	}
	if !validNacosAccessToken(token) {
		return "", errors.Join(ErrAuthentication, ctx.Err())
	}
	return token, nil
}

// scope 业务作用：给一次请求绑定固定 namespace、group 和 cluster，保留未分组的业务服务名。
// 参数说明：
// - service：通过本地校验的单个服务名。
// 返回：本次独立的 URL 或表单参数。
func (c *Client) scope(service string) url.Values {
	return url.Values{
		"namespaceId": {c.namespace},
		"groupName":   {c.group},
		"clusterName": {c.cluster},
		"serviceName": {service},
	}
}

type namingResponse struct {
	Code *int            `json:"code"`
	Data json.RawMessage `json:"data"`
}

// call 业务作用：用相同的权威 HTTP 入口完成一次受限命名操作，明确区分拒绝、缺席和无有效应答。
// 参数说明：
// - ctx：当前调用的共享取消及期限。
// - method：Nacos 固定查询、发布或摘流方法。
// - pathSuffix：固定资源子路径，查询实例集合时使用 /list。
// - values：已冻结作用域和本次业务参数。
// 返回：有效应答中的数据字段，或经过固定分类的错误。不自动切换地址、重发请求或输出凭据和正文。
func (c *Client) call(ctx context.Context, method, pathSuffix string, values url.Values) (json.RawMessage, error) {
	return c.callAdmitted(ctx, method, pathSuffix, values, nil)
}

// callAdmitted 在固定 Nacos 权威上执行一次命名操作。
//
// 业务作用：准备凭据和表单后按原宿主门禁移交发布或心跳，读取及收尾共用同一应答裁决。
// 参数说明:
//   - ctx：本次操作的原取消及期限。
//   - method：当前命名操作的 HTTP 方法。
//   - pathSuffix：由调用者固定的 Nacos API 子路径。
//   - values：冻结的实例或查询参数。
//   - admit：发布或续报使用的可选外部写入门禁。
//
// 返回：完整应答数据或分类错误；提交前拒绝保留可证明未发送的 ErrAdmission。
func (c *Client) callAdmitted(ctx context.Context, method, pathSuffix string, values url.Values, admit httpclient.ExternalAdmission) (json.RawMessage, error) {
	if ctx == nil {
		return nil, ErrRequest
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(ErrRequest, err)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request := httpclient.RequestConfig{
		Method:           method,
		External:         true,
		Headers:          nacosHeaders(c.userAgent),
		MaxResponseBytes: c.responseLimit,
	}
	value, credential, err := c.namingAuthorization(ctx)
	if err != nil {
		return nil, err
	}
	if value != "" {
		request.Headers.Set("Authorization", "Bearer "+value)
	}
	request.URL = c.requestURL(namingPath + pathSuffix)
	var response *httpclient.Response
	if method == http.MethodPost {
		if admit == nil {
			response, err = httpclient.PostForm(ctx, c.http, request, values, httpclient.CallOptions{})
		} else {
			response, err = httpclient.PostFormAdmitted(ctx, c.http, request, values, httpclient.CallOptions{}, admit)
		}
	} else {
		request.Query = values
		prepared, e := httpclient.NewRequest(request)
		if e != nil {
			return nil, ErrRequest
		}
		response, err = c.http.Do(ctx, prepared)
	}
	data, err := readNamingResponse(ctx, response, err)
	if errors.Is(err, ErrAuthentication) {
		c.revokeNamingCredential(credential)
	}
	return data, err
}

// readNamingResponse 业务作用：只有完整传输和结构化协议结果能确定是否取得 Nacos 权威事实。
// 参数说明：
// - ctx：原请求上下文，用于保留取消和期限语义。
// - response：HTTP 客户端交付的有界原应答。
// - callErr：原传输结果，包含未完整读取或关闭失败。
// 返回：确定成功的数据、授权失败、确定缺席或应答不可用。禁止用网关错误或非法应答生成空快照。
func readNamingResponse(ctx context.Context, response *httpclient.Response, callErr error) (json.RawMessage, error) {
	if errors.Is(callErr, httpclient.ErrAdmission) && !errors.Is(callErr, httpclient.ErrTransport) {
		// 只有运输明确确认未移交时才保留不可能产生外部写入的拒绝事实。
		return nil, errors.Join(ErrRequest, httpclient.ErrAdmission)
	}
	if cause := ctx.Err(); cause != nil {
		return nil, errors.Join(ErrRequest, cause)
	}
	if callErr != nil {
		if errors.Is(callErr, context.DeadlineExceeded) {
			return nil, errors.Join(ErrRequest, context.DeadlineExceeded)
		}
		if errors.Is(callErr, httpclient.ErrResponseLimit) {
			return nil, errors.Join(ErrRequest, httpclient.ErrResponseLimit)
		}
		if response == nil || !errors.Is(callErr, httpclient.ErrStatus) || errors.Is(callErr, httpclient.ErrBodyClose) {
			return nil, ErrRequest
		}
		switch response.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden:
			return nil, ErrAuthentication
		case http.StatusNotFound:
		default:
			return nil, ErrRequest
		}
	}
	var result namingResponse
	if response == nil || json.Unmarshal(response.Body, &result) != nil || result.Code == nil {
		return nil, ErrResponse
	}
	switch *result.Code {
	case 0:
		if callErr == nil && len(result.Data) != 0 {
			return result.Data, nil
		}
	case 401, 403, 10001:
		return nil, ErrAuthentication
	case 21003:
		return nil, ErrInstanceMissing
	case 21008:
		return nil, ErrServiceMissing
	}
	return nil, ErrResponse
}
