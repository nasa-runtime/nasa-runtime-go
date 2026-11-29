package nametrics_platform

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"unicode"

	"nasa/nabase/httpclient"
)

var (
	// ErrGrafanaRequest 表示固定控制面请求未取得有效响应。
	ErrGrafanaRequest = errors.New("nametrics-platform: Grafana request was not confirmed")
	// ErrGrafanaCredential 表示原 Grafana 凭据当前无法作为 Bearer 使用。
	ErrGrafanaCredential = errors.New("nametrics-platform: Grafana credential is unavailable")
	// ErrGrafanaResponse 表示无法确认平台返回的资源形状。
	ErrGrafanaResponse = errors.New("nametrics-platform: invalid Grafana resource response")
)

// GrafanaOptions 固定独立凭据入口、管理端点和同一部署的看板与规则计划。
type GrafanaOptions struct {
	Authority      Authority
	Client         *httpclient.Client
	Endpoint       string
	OrganizationID uint32
	Folder         string
	DatasourceURL  string
	Dashboards     *DashboardPlan
	Alerts         *RulePlan
	Token          func(context.Context) ([]byte, error)
}

// GrafanaReconciler 持有一个部署的真实归属与受限 Grafana 客户端。
type GrafanaReconciler struct {
	endpoint   string
	org        string
	folder     string
	queries    string
	authority  Authority
	client     *httpclient.Client
	dashboards DashboardPlan
	alerts     *RulePlan
	token      func(context.Context) ([]byte, error)
	slot       chan struct{}
}

// NewGrafanaReconciler 业务作用：把管理凭据读取入口隔离在控制面并固定同域数据源、看板和告警。
// 参数说明：
// - options：原受管权威、同范围资源计划、固定地址、有界客户端及按次提供独立字节的凭据回调。
// 返回：无网络或材料读取的调和器。控制面地址或所有权范围不符时拒绝。
func NewGrafanaReconciler(options GrafanaOptions) (*GrafanaReconciler, error) {
	if options.Authority == nil || options.Authority.scope() == nil || options.Dashboards == nil || options.Dashboards.scope == nil ||
		*options.Authority.scope() != *options.Dashboards.scope || options.Alerts != nil && (options.Alerts.scope == nil || *options.Alerts.scope != *options.Dashboards.scope) ||
		options.Client == nil || options.Token == nil || options.OrganizationID > math.MaxInt32 || len(options.Folder) > 128 ||
		strings.ContainsFunc(options.Folder, unicode.IsControl) || !validControlEndpoint(options.Endpoint, options.Dashboards.scope.environment == "local") {
		return nil, ErrInvalid
	}
	if options.Dashboards.options.DatasourceMode == DatasourceManaged && !validQueryEndpoint(options.DatasourceURL) {
		return nil, ErrInvalid
	}
	organization := max(options.OrganizationID, 1)
	var alerts *RulePlan
	if options.Alerts != nil {
		frozen := *options.Alerts
		alerts = &frozen
	}
	return &GrafanaReconciler{
		endpoint:   strings.TrimRight(options.Endpoint, "/"),
		org:        strconv.FormatUint(uint64(organization), 10),
		folder:     options.Folder,
		queries:    options.DatasourceURL,
		authority:  options.Authority.freeze(),
		client:     options.Client,
		dashboards: *options.Dashboards,
		alerts:     alerts,
		token:      options.Token,
		slot:       make(chan struct{}, 1),
	}, nil
}

// validControlEndpoint 业务作用：固定持有平台凭据的接收范围，限制明文只出现在明确本地部署的回环地址。
// 参数说明：
// - raw：管理员声明的固定控制面绝对 URL。
// - local：部署环境是否明确为 local。
// 返回：HTTPS 或合法的本地回环 HTTP 可使用，内联认证、查询和片段拒绝。
func validControlEndpoint(raw string, local bool) bool {
	parsed, err := url.Parse(raw)
	if err != nil || !validQueryEndpoint(raw) {
		return false
	}
	address, _ := netip.ParseAddr(parsed.Hostname())
	loopback := address.Is4() && address.IsLoopback() || strings.EqualFold(parsed.Hostname(), "localhost")
	return parsed.Scheme == "https" || local && loopback
}

// validQueryEndpoint 业务作用：验证不携带凭据的 Prometheus 查询绑定和平台基地址。
// 参数说明：
// - raw：明确的 HTTP 或 HTTPS URL。
// 返回：有具体主机且不含内联认证、查询或片段时成功，不查询真实网络。
func validQueryEndpoint(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.ForceQuery || parsed.RawQuery != "" || strings.Contains(raw, "#") {
		return false
	}
	return parsed.Scheme == "http" || parsed.Scheme == "https"
}

// request 业务作用：向原 Grafana 组织和固定 API 发送真实请求，写操作在占有仍有效时才取得凭据并提交。
// 参数说明：
// - ctx：本次原读取或写入预算。
// - method：固定内部 HTTP 方法。
// - path：资源计划派生的固定 API 相对路径。
// - payload：只在写请求中交付原资源 JSON。
// 返回：当前 GET 资源的有限 JSON，404 以空表示缺席，写响应仅确认原状态，错误保持私密。
func (g *GrafanaReconciler) request(ctx context.Context, method, path string, payload any) (json.RawMessage, error) {
	var result json.RawMessage
	read := method == http.MethodGet
	do := func(ctx context.Context) error {
		headers, err := platformBearer(ctx, g.token)
		if err != nil {
			return err
		}
		headers.Set("X-Grafana-Org-Id", g.org)
		var body []byte
		if payload != nil {
			body, err = json.Marshal(payload)
			if err != nil {
				return ErrInvalid
			}
			headers.Set("Content-Type", "application/json")
		}
		request, err := g.client.NewRequest(httpclient.RequestConfig{
			URL:      g.endpoint + path,
			Method:   method,
			External: true,
			Headers:  headers,
			Body:     body,
		})
		if err != nil {
			return ErrInvalid
		}
		var response *httpclient.Response
		if read {
			response, err = g.client.Do(ctx, request)
		} else {
			response, err = g.client.DoHeaders(ctx, request)
		}
		if read && response != nil && response.StatusCode == http.StatusNotFound && errors.Is(err, httpclient.ErrStatus) {
			return nil
		}
		if response == nil || response.StatusCode < 200 || response.StatusCode >= 300 || read && err != nil {
			return errors.Join(ErrGrafanaRequest, ctx.Err())
		}
		if read {
			if !json.Valid(response.Body) || len(response.Body) == 0 {
				return ErrGrafanaResponse
			}
			result = response.Body
		}
		return nil
	}
	if read {
		err := do(ctx)
		return result, err
	}
	// 每次副作用独立复验部署写权，发送仍持有原责任，重定向或重放不会迁移该权限。
	return nil, g.authority.guard(ctx, do)
}

// platformBearer 业务作用：只用当前控制器明确提供的独立凭据构造有界头，并清除本次交付的源字节。
// 参数说明：
// - ctx：本次读取及网络尝试共享的原预算。
// - token：交付独立可清理字节的控制面凭据来源。
// 返回：固定 Bearer 字段，非法或取消时拒绝，错误不透露材料和来源原错误。
func platformBearer(ctx context.Context, token func(context.Context) ([]byte, error)) (http.Header, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	value, err := token(ctx)
	defer clear(value)
	if err != nil || ctx.Err() != nil || len(value) == 0 || len(value) > 4096 {
		return nil, errors.Join(ErrGrafanaCredential, ctx.Err())
	}
	for _, char := range value {
		if char < 0x21 || char > 0x7e {
			return nil, ErrGrafanaCredential
		}
	}
	headers := make(http.Header, 3)
	headers.Set("Authorization", "Bearer "+string(value))
	return headers, nil
}

// String 业务作用：安全格式化时隐藏 Grafana 地址、原部署和凭据读取能力。
// 参数说明: 无。
// 返回：稳定类型名称。
func (g GrafanaReconciler) String() string {
	return "nametrics_platform.GrafanaReconciler"
}

// GoString 业务作用：详细诊断也沿用控制面凭据隐私边界。
// 参数说明: 无。
// 返回：固定类型名称。
func (g GrafanaReconciler) GoString() string {
	return g.String()
}

// LogValue 业务作用：仅给出受限控制面类型诊断。
// 参数说明: 无。
// 返回：安全类型字符串。
func (g GrafanaReconciler) LogValue() slog.Value {
	return slog.StringValue(g.String())
}
