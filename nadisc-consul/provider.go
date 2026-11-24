package nadisc_consul

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
)

const aclFilteredHeader = "X-Consul-Results-Filtered-By-ACLs"

// Options 固定发现 API、数据中心、服务别名及读取预算。
type Options struct {
	Endpoint         string
	Datacenter       string
	Services         map[string]string
	Token            func(context.Context) (string, error)
	AllowAnonymous   bool          // 只用于明确关闭 ACL 的部署。
	Timeout          time.Duration // 零值为三秒。
	BlockingWait     time.Duration // 零值为十秒。
	WatchClient      *httpclient.Client
	MaxResponseBytes int // 零值为 4 MiB，HTTP 客户端可以进一步限制。
	MaxInstances     int // 零值为 4096。
}

// Provider 查询明确绑定的 Consul 健康目录。
type Provider struct {
	client  *httpclient.Client
	base    url.URL
	options Options
}

// New 业务作用：冻结同一 Consul 查询端点、数据中心和服务授权，避免请求阶段猜测其它范围。
// 参数说明：
// - client：由宿主持有并设置传输信任的 HTTP 客户端。
// - options：端点、数据中心、服务别名及读取上限。构造返回前不得并发修改服务映射。
// 返回：可交给 nadisc.Connection 的 provider，构造时不访问 Consul。非法配置整体拒绝。
func New(client *httpclient.Client, options Options) (*Provider, error) {
	if client == nil || options.Token == nil && !options.AllowAnonymous || !validConsulName(options.Datacenter, 128) ||
		len(options.Services) == 0 || len(options.Services) > 4096 {
		return nil, nadisc.ErrConfig
	}
	endpoint, err := consulEndpoint(options.Endpoint)
	if err != nil {
		return nil, err
	}
	for alias, name := range options.Services {
		if !validConsulName(alias, 128) || !validConsulName(name, 512) {
			return nil, nadisc.ErrConfig
		}
	}
	if options.Timeout == 0 {
		options.Timeout = 3 * time.Second
	}
	if options.MaxResponseBytes == 0 {
		options.MaxResponseBytes = 4 << 20
	}
	if options.BlockingWait == 0 {
		options.BlockingWait = 10 * time.Second
	}
	if options.WatchClient == nil {
		options.WatchClient = client
	}
	if options.MaxInstances == 0 {
		options.MaxInstances = 4096
	}
	if options.Timeout < 0 || options.Timeout > time.Hour || options.MaxResponseBytes < 0 || options.MaxResponseBytes > httpclient.MaxResponseBytes ||
		options.MaxInstances < 0 || options.MaxInstances > 4096 || options.BlockingWait < time.Millisecond ||
		options.BlockingWait > 5*time.Minute || options.BlockingWait%time.Millisecond != 0 {
		return nil, nadisc.ErrConfig
	}
	options.Services = maps.Clone(options.Services)
	return &Provider{
		client:  client,
		base:    endpoint,
		options: options,
	}, nil
}

// Observe 业务作用：为唯一数据中心的授权别名读取完整一致健康结果。
// 参数说明：
// - ctx：原观察及其调用预算。
// - service：本地授权别名。
// 返回：带 Consul 后端健康的实例集合。权限拒绝、范围冲突、不完整和暂不可用分别返回错误，空集只由完整成功产生。
func (p *Provider) Observe(ctx context.Context, service string) (nadisc.ProviderSnapshot, error) {
	result, _, err := p.ObserveIndexed(ctx, service)
	return result, err
}

// ObserveIndexed 业务作用：为授权别名取得来自同一次一致读的实例健康与后续等待起点。
// 参数说明：
// - ctx：覆盖凭据、读取和实例投影的原预算。
// - service：原发现作用域内授权的本地别名。
// 返回：完整健康快照及同一响应的 Consul 索引。错误时没有可用于等待或业务路由的索引。
func (p *Provider) ObserveIndexed(ctx context.Context, service string) (nadisc.ProviderSnapshot, uint64, error) {
	if p == nil || p.client == nil || ctx == nil {
		return nadisc.ProviderSnapshot{}, 0, nadisc.ErrConfig
	}
	name, exists := p.options.Services[service]
	if !exists {
		// 查询必须来自冻结别名，未知名称没有读取其它数据中心或服务的权利。
		return nadisc.ProviderSnapshot{}, 0, nadisc.ErrAuthority
	}
	ctx, cancel := context.WithTimeout(ctx, p.options.Timeout)
	defer cancel()
	rows, index, err := p.entries(ctx, name)
	if err != nil {
		return nadisc.ProviderSnapshot{}, 0, err
	}
	result, err := p.project(ctx, name, rows)
	if err != nil {
		return nadisc.ProviderSnapshot{}, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nadisc.ProviderSnapshot{}, 0, err
	}
	result.ChangeCursor = strconv.FormatUint(index, 10)
	return result, index, nil
}

// entries 业务作用：向固定 API 请求一致健康目录，取得完整索引和完整响应后才准备实例证据。
// 参数说明：
// - ctx：包含凭据和完整读入的实际期限。
// - service：在冻结映射中找到的唯一 Consul 服务名。
// 返回：经权限、索引和体量校验的完整记录和同一响应的索引。错误或 ACL 过滤不会产生空集合。
func (p *Provider) entries(ctx context.Context, service string) ([]healthEntry, uint64, error) {
	body, index, err := p.healthRequest(ctx, p.client, service, make(url.Values))
	if err != nil {
		return nil, 0, err
	}
	var rows []healthEntry
	if json.Unmarshal(body, &rows) != nil || rows == nil || len(rows) > p.options.MaxInstances {
		return nil, 0, nadisc.ErrEvidence
	}
	return rows, index, nil
}

// healthRequest 业务作用：使普通一致读和等待通知在同一来源、权限和边界内使用健康 API。
// 参数说明：
// - ctx：本次普通读取或等待的实际预算。
// - client：宿主用于当前读取类别的 HTTP 客户端。
// - service：冻结绑定的实际 Consul 服务名。
// - query：当前调用自己持有的可写查询参数。
// 返回：通过权限、索引和正文预算门禁的响应；完整记录验证由快照读取完成。
func (p *Provider) healthRequest(ctx context.Context, client *httpclient.Client, service string, query url.Values) ([]byte, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	target := p.base
	target.Path += "/v1/health/service/" + service
	headers, err := consulHeaders(ctx, p.options.Token)
	if err != nil {
		return nil, 0, err
	}
	query.Set("dc", p.options.Datacenter)
	query.Set("consistent", "")
	request, err := httpclient.NewRequest(httpclient.RequestConfig{
		URL:      target.String(),
		External: true,
		Headers:  headers,
		Query:    query,
	})
	if err != nil {
		return nil, 0, nadisc.ErrConfig
	}
	response, err := client.Do(ctx, request)
	if cause := ctx.Err(); cause != nil {
		return nil, 0, cause
	}
	if err != nil {
		if response != nil && (response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden) {
			return nil, 0, nadisc.ErrAuthority
		}
		if errors.Is(err, httpclient.ErrResponseLimit) || errors.Is(err, httpclient.ErrResponse) {
			return nil, 0, nadisc.ErrEvidence
		}
		return nil, 0, nadisc.ErrUnavailable
	}
	index, err := verifyHealthHeaders(response.Headers, p.options.Token != nil)
	if err != nil {
		return nil, 0, err
	}
	if len(response.Body) > p.options.MaxResponseBytes {
		return nil, 0, nadisc.ErrEvidence
	}
	return response.Body, index, nil
}

// consulEndpoint 业务作用：为查询 API 和独立 agent 固定可信 HTTP 路径，凭据不得编码在目标中。
// 参数说明：
// - address：宿主明确选择的端点。
// 返回：经过 HTTP 请求校验的固定基础 URL，不发起网络操作。
func consulEndpoint(address string) (url.URL, error) {
	if len(address) > 2048 {
		return url.URL{}, nadisc.ErrConfig
	}
	endpoint, err := url.Parse(address)
	if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery ||
		strings.Contains(address, "#") || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.RawPath != "" {
		return url.URL{}, nadisc.ErrConfig
	}
	endpoint.Path = strings.TrimRight(endpoint.Path, "/")
	if _, err := httpclient.NewRequest(httpclient.RequestConfig{
		URL:      endpoint.String(),
		External: true,
	}); err != nil {
		return url.URL{}, nadisc.ErrConfig
	}
	return *endpoint, nil
}

// consulHeaders 业务作用：为同一已授权目标构建独立凭据头，避免凭据进入 URL 和失败诊断。
// 参数说明：
// - ctx：包含令牌获取的原操作期限。
// - source：独立授权的当前令牌来源，空值只用于显式匿名模式。
// 返回：独立请求头。令牌暂不可得或非法时拒绝发送。
func consulHeaders(ctx context.Context, source func(context.Context) (string, error)) (http.Header, error) {
	headers := make(http.Header)
	if source == nil {
		return headers, nil
	}
	token, err := source(ctx)
	if err != nil {
		return nil, errors.Join(nadisc.ErrUnavailable, ctx.Err())
	}
	if token == "" || len(token) > 8192 || strings.ContainsFunc(token, unicode.IsSpace) || strings.ContainsFunc(token, unicode.IsControl) {
		return nil, nadisc.ErrAuthority
	}
	// 凭据只交付本次固定目标的请求头。
	headers.Set("X-Consul-Token", token)
	return headers, nil
}

// verifyHealthHeaders 业务作用：拒绝权限过滤和缺少一致性索引的健康应答，防止误撤全部可用成员。
// 参数说明：
// - headers：当前实际 Consul 响应头。
// - authenticated：请求明确提供了独立 ACL 凭据。
// 返回：无过滤且存在唯一有效索引时返回原索引。显式过滤视为权威丧失。
func verifyHealthHeaders(headers http.Header, authenticated bool) (uint64, error) {
	if err := verifyACLHeaders(headers, authenticated); err != nil {
		return 0, err
	}
	indexes := headers.Values("X-Consul-Index")
	if len(indexes) != 1 {
		return 0, nadisc.ErrEvidence
	}
	index, err := strconv.ParseUint(indexes[0], 10, 64)
	if err != nil {
		return 0, nadisc.ErrEvidence
	}
	return index, nil
}

// verifyACLHeaders 业务作用：保证读者有权看见完整记录，避免将过滤结果用于路由或写入授权。
// 参数说明：
// - headers：当前实际 Consul 响应头。
// - authenticated：请求明确提供了独立 ACL 凭据。
// 返回：允许使用当前响应时成功，权限不足和过滤标记不明确时拒绝。
func verifyACLHeaders(headers http.Header, authenticated bool) error {
	if !authenticated && strings.EqualFold(headers.Get("X-Consul-Default-ACL-Policy"), "deny") {
		// Consul 可以隐藏匿名结果的过滤标志，拒绝策略下的匿名空集不能证明真的没有成员。
		return nadisc.ErrAuthority
	}
	filtered := headers.Values(aclFilteredHeader)
	for _, value := range filtered {
		if strings.EqualFold(value, "true") {
			// ACL 过滤意味着当前读者无法确认完整服务集合，必须撤销旧资格。
			return nadisc.ErrAuthority
		}
	}
	if len(filtered) > 1 || len(filtered) == 1 && !strings.EqualFold(filtered[0], "false") {
		return nadisc.ErrEvidence
	}
	return nil
}

// Services 业务作用：列出授权的 Consul 服务别名，供宿主接线。
// 参数说明: 无。
// 返回：独立的字典序列表，不调用后端全局目录。
func (p *Provider) Services() []string {
	if p == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(p.options.Services))
}

// validConsulName 业务作用：限制要嵌入 Consul API 路径的稳定逻辑标识。
// 参数说明：
// - value：原服务名、别名或数据中心名称。
// - limit：该字段的最大 UTF-8 字节数。
// 返回：不带路径、查询或控制字符的有效名称时返回 true。
func validConsulName(value string, limit int) bool {
	return len(value) > 0 && len(value) <= limit && value != "." && value != ".." && utf8.ValidString(value) &&
		!strings.ContainsAny(value, "/\\?#%") && !strings.ContainsFunc(value, unicode.IsSpace) && !strings.ContainsFunc(value, unicode.IsControl)
}
