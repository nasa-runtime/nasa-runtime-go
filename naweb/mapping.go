// Package naweb 提供基于 net/http 与 chi 的路由注册、媒体类型及显式认证授权边界。
// 路由与安全层显式装配；Produces与Consumes约束不代替身份验证、scope、对象或业务参数校验。
package naweb

import (
	"net/http"
	"strings"
)

// Route 描述显式 HTTP 路由及媒体类型要求，不包含认证、授权或加密策略。
type Route struct {
	Method   string           // 固定 HTTP 方法。
	Path     string           // 路由路径,必须以 '/' 开头
	Handler  http.HandlerFunc // 业务处理函数
	Produces string           // 非空 → 包一层 ProducesMiddleware,强制响应头 Content-Type
	Consumes string           // 非空时校验请求媒体类型及声明参数，不符合时返回 415。
}

// Option 在快捷构造期间调整路由描述，不能在发布之后修改已使用的策略。
type Option func(*Route)

// WithProduces 业务作用：声明最终响应提交前需要应用的 Content-Type。
// 参数说明：
// - contentType：固定响应媒体类型，不决定业务正文编码。
// 返回：更新 Route 的构造选项，不立即写入 HTTP 响应。
func WithProduces(contentType string) Option {
	return func(r *Route) {
		r.Produces = contentType
	}
}

// WithConsumes 业务作用：声明路由允许的请求媒体类型及必需参数，在装配时完成语法校验。
// 参数说明：
// - contentType：具体媒体类型及可选参数，不支持通配类型。
// 返回：修改路由声明的选项；请求不满足声明时在业务 handler 前返回 415。
func WithConsumes(contentType string) Option {
	return func(r *Route) {
		r.Consumes = contentType
	}
}

// Get 业务作用：构造不附加默认请求媒体类型限制的 GET 路由。
// 参数说明：
// - path：以斜杠开头的固定路径模板。
// - h：业务处理函数，不得为 nil。
// - opts：构造期间应用的路由选项。
// 返回：未安装的描述；选项最终值无效或处理函数缺失时 panic。
func Get(path string, h http.HandlerFunc, opts ...Option) Route {
	return newRoute(http.MethodGet, path, h, opts)
}

// Post 业务作用：构造默认要求 application/json 的 POST 路由。
// 参数说明：
// - path：以斜杠开头的固定路径模板。
// - h：业务处理函数，不得为 nil。
// - opts：路由选项，非空 Consumes 覆盖默认值。
// 返回：未安装的描述；Consumes 最终为空时采用 JSON 默认值，非法构造参数 panic。
func Post(path string, h http.HandlerFunc, opts ...Option) Route {
	r := newRoute(http.MethodPost, path, h, opts)
	// 空声明不能使 POST 的默认媒体门禁消失；需要其它媒体类型时应明确声明。
	if r.Consumes == "" {
		r.Consumes = "application/json"
	}
	return r
}

// newRoute 业务作用：应用显式选项并校验最终路由描述，阻止选项绕过装配输入约束。
// 参数说明：
// - method：快捷入口的 HTTP 方法。
// - path：传入的路径模板。
// - h：传入的业务处理函数。
// - opts：按顺序应用的构造选项。
// 返回：方法大写化的 Route 值；按选项最终值校验，缺失选项函数或非法描述均记录固定事件并 panic。
func newRoute(method, path string, h http.HandlerFunc, opts []Option) Route {
	r := Route{
		Method:  method,
		Path:    path,
		Handler: h,
	}
	for _, opt := range opts {
		if opt == nil {
			rejectRouteConstruction()
		}
		opt(&r)
	}
	candidate, err := validateRoutes([]Route{r})
	if err != nil {
		rejectRouteConstruction()
	}
	if decision := routeConstructorFault.Recovery(); decision.Emit {
		webLogger.Info("route constructor observed valid", "operation", "route_construct", "result", "valid_configuration", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	return candidate[0]
}

// rejectRouteConstruction 业务作用：拒绝不能形成有效描述的快捷构造输入，不泄漏路径或媒体参数。
// 参数说明: 无。
// 返回：固定限频 ERROR 后 panic ErrInvalidRoute，不发布无效描述。
func rejectRouteConstruction() {
	if decision := routeConstructorFault.Failure(); decision.Emit {
		webLogger.Error("route constructor rejected", "operation", "route_construct", "reason", "route_invalid", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	panic(ErrInvalidRoute)
}

// validatePath 业务作用：在快捷构造时拒绝相对路径，保持相对于挂载点的路由语义。
// 参数说明：
// - path：传入的固定路径模板。
// 返回：以斜杠开头为 nil；不替代路由器对完整模式语法的检查。
func validatePath(path string) error {
	if !strings.HasPrefix(path, "/") {
		return ErrInvalidRoute
	}
	return nil
}
