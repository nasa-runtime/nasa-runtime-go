package napp

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"sync/atomic"

	"nasa/naweb"
)

// ErrHTTPMetricsRoute 表示原 Web 路由与可用指标出口无法形成唯一绑定。
var ErrHTTPMetricsRoute = errors.New("napp: invalid managed web metrics route")

type authorizationHTTPMetrics struct {
	plan    *metricsScrapeState
	path    string
	binding atomic.Pointer[MetricsHTTPBinding]
}

type metricsWebRoute struct {
	path    string
	binding *MetricsHTTPBinding
}

type applicationHTTPMetrics struct {
	metrics  *authorizationHTTPMetrics
	business http.Handler
}

// start 业务作用：在原应用准备完成且尚未开放时，完成指标入口绑定并启动授权运行期监督。
// 参数说明：
// - ctx：当前应用等待启动的原期限。
// 返回：原 Web 指标入口及授权监督可用时成功，缺失或歧义出口会阻止接流。
func (o *authorizationComponent) start(ctx context.Context) error {
	if o.metrics != nil {
		// 必须在应用开放准入前绑定原出口，避免监听先交付但认证尚未就绪。
		if err := o.metrics.bind(ctx, o.app.Load()); err != nil {
			return err
		}
	}
	return o.startMappingMonitor(ctx)
}

// freezeHTTPMetricsRoute 业务作用：只在当前抓取配置确实选择 Web 监听时保留指标端点。
// 参数说明：
// - plan：由同一应用启动快照解析的抓取计划。
// - routes：已经冻结的原授权业务路由。
// - health：实际启用的应用健康探针。
// - discovery：实际启用的同一注册资格探针。
// 返回：原绝对路径的私有绑定状态。禁用或独立监听时不占用 Web 路径，重复或歧义时拒绝。
func freezeHTTPMetricsRoute(plan *MetricsScrapePlan, routes []naweb.AuthorizedRoute, health, discovery bool) (*authorizationHTTPMetrics, error) {
	if plan == nil {
		return nil, nil
	}
	state := plan.state
	if state == nil {
		return nil, ErrHTTPMetricsRoute
	}
	if !state.enabled || state.endpoint.Listener != MetricsListenerWeb {
		return nil, nil
	}
	path := state.endpoint.Path
	if health && reservedHealthPath(path) {
		return nil, ErrHTTPMetricsRoute
	}
	if _, eligible := discoveryEligibilityParameter(path); discovery && eligible {
		return nil, ErrHTTPMetricsRoute
	}
	for _, route := range routes {
		if route.Route.Path == path {
			// 同一路径不能同时授予业务执行和独立指标认证，必须在监听绑定前拒绝。
			return nil, ErrHTTPMetricsRoute
		}
	}
	return &authorizationHTTPMetrics{
		plan: state,
		path: (&url.URL{Path: path}).EscapedPath(),
	}, nil
}

// bind 业务作用：在真实接流前只绑定同应用同代配置已经登记的唯一 Web 指标路由。
// 参数说明：
// - ctx：原应用启动期限。
// - app：已准备全套组件、尚未开启原准入的同一应用。
// 返回：实际出口的只读 HTTP 借用能力已经交付时成功；缺席、歧义或期限失效时拒绝开放。
func (route *authorizationHTTPMetrics) bind(ctx context.Context, app *Application) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	directory := app.directory
	directory.mu.Lock()
	defer directory.mu.Unlock()
	var selected *MetricsHTTPBinding
	for _, exporter := range directory.metricExports {
		if *exporter.options.Config != route.plan.source || exporter.webRoute == nil ||
			exporter.webRoute.path != route.plan.endpoint.Path {
			continue
		}
		if selected != nil {
			// 同代多出口不能按准备先后夺取某一 URL，避免同一请求命中不同的认证或采集目录。
			return ErrHTTPMetricsRoute
		}
		selected = exporter.webRoute.binding
	}
	if selected == nil {
		return ErrHTTPMetricsRoute
	}
	// 唯一性确认后才发布借用能力，后续请求通过原资源门禁和排干责任。
	route.binding.Store(selected)
	return nil
}

// ServeHTTP 业务作用：只有明确的指标 GET 和 HEAD 使用该出口的独立认证，其它请求沿原业务目录。
// 参数说明：
// - output：经同一应用治理处理的真实 HTTP 响应。
// - request：保留原线上身份的实际请求，相对地址由已绑定的监听投影。
// 返回：原抓取或业务处理结果。原出口未交付或退役时不会绕回业务认证取得指标。
func (route applicationHTTPMetrics) ServeHTTP(output http.ResponseWriter, request *http.Request) {
	if request.URL.EscapedPath() != route.metrics.path || request.Method != http.MethodGet && request.Method != http.MethodHead {
		route.business.ServeHTTP(output, request)
		return
	}
	binding := route.metrics.binding.Load()
	if binding == nil {
		writeMetricsHTTPUnavailable(output, request, ResourceIdentity{})
		return
	}
	binding.ServeHTTP(output, request)
}
