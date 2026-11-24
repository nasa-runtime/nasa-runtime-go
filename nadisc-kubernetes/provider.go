package nadisc_kubernetes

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

const serviceLabel = "kubernetes.io/service-name"

var errNotFound = errors.New("nadisc-kubernetes: resource absent")

// AddressFamily 固定接收的 Kubernetes 地址族，零值允许 IPv4 与 IPv6。
type AddressFamily uint8

const (
	Both AddressFamily = iota
	IPv4
	IPv6
)

// ServiceBinding 将逻辑别名映射到具体 namespace、Service 及命名 TCP 端口。
type ServiceBinding struct {
	Namespace string
	Name      string
	PortName  string
	Family    AddressFamily
}

// Options 固定一个 Kubernetes API、读取范围和有限请求预算。
type Options struct {
	Endpoint          string
	Namespaces        []string
	Services          map[string]ServiceBinding
	Token             func(context.Context) (string, error)
	ClientCertificate bool          // 由宿主持有的 HTTPS 客户端提供客户端证书。
	Timeout           time.Duration // 零值三秒，覆盖一次完整观察。
	WatchTimeout      time.Duration // 零值三十秒。
	WatchClient       *httpclient.Client
	MaxResponseBytes  int // 零值 4 MiB，累计限制一次分页正文。
	MaxInstances      int // 零值 4096，同时限制切片与展开的地址数。
	PageSize          int // 零值 200。
	MaxPages          int // 零值 64。
}

// Provider 只读取固定集群中已配置的 Service 及该 Service 的 EndpointSlice。
type Provider struct {
	client  *httpclient.Client
	base    url.URL
	options Options
	owned   bool
}

// New 业务作用：在网络和凭据读取之前验证显式集群、名称范围与读取限额。
// 参数说明：
// - client：宿主拥有的 HTTP 客户端，配置 API server 的 TLS 信任和可选客户端证书。
// - options：唯一认证来源、固定 namespace/Service 映射及读取预算，构造返回前不得并发修改集合。
// 返回：可交给 nadisc.Connection 的固定来源。配置不完整或目标不安全时拒绝。
func New(client *httpclient.Client, options Options) (*Provider, error) {
	if client == nil || (options.Token != nil) == options.ClientCertificate ||
		len(options.Namespaces) == 0 || len(options.Namespaces) > 1024 || len(options.Services) == 0 || len(options.Services) > 1024 {
		return nil, nadisc.ErrConfig
	}
	base, err := apiOrigin(options.Endpoint)
	if err != nil {
		return nil, err
	}
	namespaces := make(map[string]struct{}, len(options.Namespaces))
	for _, name := range options.Namespaces {
		if _, exists := namespaces[name]; exists || !dnsLabel(name) {
			return nil, nadisc.ErrConfig
		}
		namespaces[name] = struct{}{}
	}
	for alias, binding := range options.Services {
		if _, exists := namespaces[binding.Namespace]; !exists || !opaque(alias, 512) || !dnsLabel(binding.Name) ||
			!dnsLabel(binding.PortName) || binding.Family > IPv6 {
			return nil, nadisc.ErrConfig
		}
	}
	if options.Timeout == 0 {
		options.Timeout = 3 * time.Second
	}
	if options.WatchTimeout == 0 {
		options.WatchTimeout = 30 * time.Second
	}
	if options.WatchClient == nil {
		options.WatchClient = client
	}
	if options.MaxResponseBytes == 0 {
		options.MaxResponseBytes = 4 << 20
	}
	if options.MaxInstances == 0 {
		options.MaxInstances = 4096
	}
	if options.PageSize == 0 {
		options.PageSize = 200
	}
	if options.MaxPages == 0 {
		options.MaxPages = 64
	}
	if options.Timeout < time.Millisecond || options.Timeout > time.Hour || options.WatchTimeout < time.Second ||
		options.WatchTimeout > 5*time.Minute || options.MaxResponseBytes < 1 ||
		options.MaxResponseBytes > httpclient.MaxResponseBytes || options.MaxInstances < 1 || options.MaxInstances > 65536 ||
		options.PageSize < 1 || options.PageSize > 1000 || options.MaxPages < 1 || options.MaxPages > 512 {
		return nil, nadisc.ErrConfig
	}
	options.Services = maps.Clone(options.Services)
	options.Namespaces = nil
	return &Provider{
		client:  client,
		base:    base,
		options: options,
	}, nil
}

// Observe 业务作用：按同一 Service 代次读齐 EndpointSlice 并复验 Service，防止跨代混用旧端点。
// 参数说明：
// - ctx：覆盖凭据、Service 前后读取、全部分页及实例投影的预算。
// - service：固定声明的授权别名。
// 返回：完整候选或权威空集。身份、端口和 ACL 失效立即拒绝，暂时变化及未读齐分页保持临时失败。
func (p *Provider) Observe(ctx context.Context, service string) (nadisc.ProviderSnapshot, error) {
	if p == nil || p.client == nil || ctx == nil {
		return nadisc.ProviderSnapshot{}, nadisc.ErrConfig
	}
	binding, exists := p.options.Services[service]
	if !exists {
		// 只允许访问显式绑定，未知别名不产生集群请求。
		return nadisc.ProviderSnapshot{}, nadisc.ErrAuthority
	}
	budget, cancel := context.WithTimeout(ctx, p.options.Timeout)
	defer cancel()
	before, err := p.readService(budget, binding)
	if errors.Is(err, errNotFound) {
		return nadisc.ProviderSnapshot{
			Instances: []nadisc.Instance{},
			Evidence:  nadisc.EvidenceBackendHealth,
		}, nil
	}
	if err != nil {
		return nadisc.ProviderSnapshot{}, err
	}
	items, sliceVersion, err := p.readSlices(budget, binding)
	if err != nil {
		return nadisc.ProviderSnapshot{}, err
	}
	after, err := p.readService(budget, binding)
	if errors.Is(err, errNotFound) || err == nil && before.Metadata.UID != after.Metadata.UID {
		// 消失或 UID 变化是明确身份撤销，旧 Service 的候选不得继续处于故障宽限。
		return nadisc.ProviderSnapshot{}, nadisc.ErrEvidence
	}
	if err != nil {
		return nadisc.ProviderSnapshot{}, err
	}
	if before.Metadata.Version != after.Metadata.Version {
		// 同一对象在分页期间发生变化，无法确认半完成的组合证据。
		return nadisc.ProviderSnapshot{}, nadisc.ErrUnavailable
	}
	instances, err := p.project(budget, binding, after, items)
	if err != nil {
		return nadisc.ProviderSnapshot{}, err
	}
	if err := budget.Err(); err != nil {
		return nadisc.ProviderSnapshot{}, err
	}
	return nadisc.ProviderSnapshot{
		Instances:    instances,
		Evidence:     nadisc.EvidenceBackendHealth,
		ChangeCursor: after.Metadata.Version + "\n" + sliceVersion,
	}, nil
}

// readService 业务作用：读取固定命名空间的准确 Service，取得身份与生效的端口策略。
// 参数说明：
// - ctx：该轮读取的剩余原预算。
// - binding：读取范围内的唯一 Service 绑定。
// 返回：经身份和字段完整性校验的 Service，明确 404 与网络或权限失败分别保留。
func (p *Provider) readService(ctx context.Context, binding ServiceBinding) (serviceObject, error) {
	body, err := p.get(ctx, "/api/v1/namespaces/"+binding.Namespace+"/services/"+binding.Name, nil)
	if err != nil {
		return serviceObject{}, err
	}
	var value serviceObject
	if json.Unmarshal(body, &value) != nil || value.Spec == nil || value.Spec.Ports == nil {
		return serviceObject{}, nadisc.ErrUnavailable
	}
	if value.Metadata.Name != binding.Name || value.Metadata.Namespace != binding.Namespace ||
		!opaque(value.Metadata.UID, 512) || !opaque(value.Metadata.Version, 512) {
		// 旧 Service 证据不能用于身份缺失或服务作用域不同的对象。
		return serviceObject{}, nadisc.ErrEvidence
	}
	return value, nil
}

// readSlices 业务作用：在原预算内完整读取符合 Service 标签的 EndpointSlice 页，保证游标和列表代次一致。
// 参数说明：
// - ctx：全部页读取共用的原期限。
// - binding：固定 namespace 和 Service 名。
// 返回：读齐后交付完整切片和 opaque resourceVersion。失败不交付部分结果。
func (p *Provider) readSlices(ctx context.Context, binding ServiceBinding) ([]endpointSlice, string, error) {
	path := "/apis/discovery.k8s.io/v1/namespaces/" + binding.Namespace + "/endpointslices"
	query := url.Values{
		"labelSelector": {serviceLabel + "=" + binding.Name},
		"limit":         {strconv.Itoa(p.options.PageSize)},
	}
	var result []endpointSlice
	var version string
	seen := make(map[string]struct{})
	remaining := p.options.MaxResponseBytes
	for range p.options.MaxPages {
		body, err := p.get(ctx, path, query)
		if errors.Is(err, errNotFound) {
			return nil, "", nadisc.ErrUnavailable
		}
		if err != nil {
			return nil, "", err
		}
		remaining -= len(body)
		var page slicePage
		if remaining < 0 || json.Unmarshal(body, &page) != nil || page.Items == nil ||
			!opaque(page.Metadata.Version, 512) || version != "" && version != page.Metadata.Version ||
			len(page.Items) > p.options.MaxInstances-len(result) {
			return nil, "", nadisc.ErrUnavailable
		}
		version = page.Metadata.Version
		result = append(result, page.Items...)
		next := page.Metadata.Continue
		if next == "" {
			return result, version, nil
		}
		if _, repeated := seen[next]; repeated || !opaque(next, 4096) {
			// 过期、循环或不合法的游标不能授权回退到新列表拼接旧页。
			return nil, "", nadisc.ErrUnavailable
		}
		seen[next] = struct{}{}
		query.Set("continue", next)
	}
	return nil, "", nadisc.ErrUnavailable
}

// get 业务作用：仅向冻结 HTTPS API 读取固定资源，明确区分权限撤销、确知缺席和暂时读取失败。
// 参数说明：
// - ctx：整个观察或单次等待所剩的原期限。
// - path：由本组件从冻结资源绑定生成的路径。
// - query：本次实现生成的查询参数。
// 返回：有界完整读取。凭据、响应正文及外部详细异常不会进入本组件错误。
func (p *Provider) get(ctx context.Context, path string, query url.Values) ([]byte, error) {
	request, err := p.prepareRequest(ctx, path, query)
	if err != nil {
		return nil, err
	}
	response, err := p.client.Do(ctx, request)
	if cause := ctx.Err(); cause != nil {
		return nil, cause
	}
	if err != nil {
		if errors.Is(err, httpclient.ErrClosed) {
			return nil, nadisc.ErrClosed
		}
		if response != nil && errors.Is(err, httpclient.ErrStatus) {
			switch response.StatusCode {
			case http.StatusUnauthorized, http.StatusForbidden:
				return nil, nadisc.ErrAuthority
			case http.StatusNotFound:
				return nil, errNotFound
			}
		}
		return nil, nadisc.ErrUnavailable
	}
	if len(response.Body) > p.options.MaxResponseBytes {
		return nil, nadisc.ErrUnavailable
	}
	return response.Body, nil
}

// prepareRequest 业务作用：为完整查询与长等待复用固定 TLS origin、绑定路径和显式认证来源。
// 参数说明：
// - ctx：当前调用包含认证准备的原期限。
// - path：本组件选定的资源路径。
// - query：当前操作自己的查询范围和游标。
// 返回：送往原 TLS 集群的冻结请求；认证或请求准备失败时不访问网络。
func (p *Provider) prepareRequest(ctx context.Context, path string, query url.Values) (*httpclient.Request, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	headers := http.Header{
		"Accept": {"application/json"},
	}
	if p.options.Token != nil {
		token, err := p.options.Token(ctx)
		if err != nil {
			if errors.Is(err, nadisc.ErrAuthority) {
				// 固定凭据文件失效时撤回原读取权限，不能借旧 token 的快照维持路由。
				return nil, nadisc.ErrAuthority
			}
			return nil, errors.Join(nadisc.ErrUnavailable, ctx.Err())
		}
		if !validBearer(token) {
			return nil, nadisc.ErrAuthority
		}
		// Bearer 只发送给本次冻结的 Kubernetes origin，读取失败不得切换目标或凭据来源。
		headers.Set("Authorization", "Bearer "+token)
	}
	target := p.base
	target.Path = path
	request, err := httpclient.NewRequest(httpclient.RequestConfig{
		URL:      target.String(),
		External: true,
		Headers:  headers,
		Query:    query,
	})
	if err != nil {
		return nil, nadisc.ErrUnavailable
	}
	return request, nil
}

// Services 业务作用：列出明确授权的 Kubernetes 服务别名，供宿主接线。
// 参数说明: 无。
// 返回：按字典序排列的独立列表，不访问 Kubernetes 全局目录。
func (p *Provider) Services() []string {
	if p == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(p.options.Services))
}

// apiOrigin 业务作用：冻结单一 HTTPS 集群地址，避免在 URL 混入认证材料和隐式作用域。
// 参数说明：
// - value：宿主声明的 API server 地址。
// 返回：经过 HTTP 目标校验的 origin，不读取网络或认证文件。
func apiOrigin(value string) (url.URL, error) {
	if len(value) > 2048 || strings.Contains(value, "#") {
		return url.URL{}, nadisc.ErrConfig
	}
	target, err := url.Parse(value)
	if err != nil || target.Scheme != "https" || target.Hostname() == "" || target.User != nil || target.RawQuery != "" ||
		target.ForceQuery || target.RawPath != "" || target.Path != "" && target.Path != "/" {
		return url.URL{}, nadisc.ErrConfig
	}
	target.Path = ""
	target.Host = strings.ToLower(target.Host)
	if target.Port() == "443" {
		target.Host = strings.TrimSuffix(target.Host, ":443")
	}
	if _, err := httpclient.NewRequest(httpclient.RequestConfig{
		URL:      target.String(),
		External: true,
	}); err != nil {
		return url.URL{}, nadisc.ErrConfig
	}
	return *target, nil
}

// dnsLabel 业务作用：限制嵌入 Kubernetes 路径和选择器的固定名称。
// 参数说明：
// - value：原 namespace、Service 或命名端口。
// 返回：合法小写 DNS 标签时为 true。
func dnsLabel(value string) bool {
	if len(value) == 0 || len(value) > 63 || value[0] == '-' || value[len(value)-1] == '-' {
		return false
	}
	for _, ch := range value {
		if (ch < 'a' || ch > 'z') && (ch < '0' || ch > '9') && ch != '-' {
			return false
		}
	}
	return true
}

// opaque 业务作用：限制外部标识和游标的字节数及控制字符，保留其原有含义。
// 参数说明：
// - value：待验证的原始标识或游标。
// - limit：该字段的最大 UTF-8 字节数。
// 返回：非空且可在查询或诊断边界安全承载时为 true。
func opaque(value string, limit int) bool {
	return value != "" && len(value) <= limit && utf8.ValidString(value) && strings.TrimSpace(value) == value &&
		!strings.ContainsFunc(value, unicode.IsControl)
}
