// Package naweb 提供基于 net/http 与 chi 的路由注册和媒体类型中间件。
// 路由显式装配；Produces 与 Consumes 约束不代替身份认证、授权或业务参数校验。
package naweb

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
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

// WithProduces 业务作用：声明响应写入时需要覆盖的 Content-Type。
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
// 返回：未安装的描述；输入路径非法或处理函数缺失时 panic。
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

// newRoute 业务作用：应用显式选项并检查快捷构造入口的路径与处理函数参数。
// 参数说明：
// - method：快捷入口的 HTTP 方法。
// - path：传入的路径模板。
// - h：传入的业务处理函数。
// - opts：按顺序应用的构造选项。
// 返回：Route 值；传入路径或处理函数无效时 panic，自定义选项修改后的描述仍由宿主负责装配。
func newRoute(method, path string, h http.HandlerFunc, opts []Option) Route {
	r := Route{
		Method:  method,
		Path:    path,
		Handler: h,
	}
	for _, opt := range opts {
		opt(&r)
	}
	if err := validatePath(path); err != nil {
		panic(fmt.Sprintf("mapping.%s: %v", method, err))
	}
	if h == nil {
		panic(fmt.Sprintf("mapping.%s(%q): handler 不能为 nil", method, path))
	}
	return r
}

// validatePath 业务作用：在快捷构造时拒绝相对路径，保持相对于挂载点的路由语义。
// 参数说明：
// - path：传入的固定路径模板。
// 返回：以斜杠开头为 nil；不替代路由器对完整模式语法的检查。
func validatePath(path string) error {
	if !strings.HasPrefix(path, "/") {
		return fmt.Errorf("path 必须以 '/' 开头(当前: %q),如 \"/%s\"", path, strings.TrimPrefix(path, "/"))
	}
	return nil
}

// Register 业务作用：按顺序把显式路由及媒体策略安装到宿主路由器。
// 参数说明：
// - r：尚未开放请求的 chi 路由器，不得并发修改。
// - routes：本次安装的路由；Consumes 在 Produces 和业务正文之前检查请求。
// 返回：无返回值；路由器或策略拒绝时 panic，已经安装的前项不会自动回滚。
func Register(r chi.Router, routes ...Route) {
	for _, rt := range routes {
		// 收集本路由要套的中间件。chi 用 r.With(mw...) 派生一个带中间件的子 Router 再绑路由,
		// 等价 Rust 的 .route(path, get(handler).layer(from_fn(mw)))——中间件只作用于这一条路由。
		var mws []func(http.Handler) http.Handler
		if rt.Consumes != "" {
			mws = append(mws, ConsumesMiddleware(rt.Consumes))
		}
		if rt.Produces != "" {
			mws = append(mws, ProducesMiddleware(rt.Produces))
		}

		router := r
		if len(mws) > 0 {
			router = r.With(mws...)
		}

		// 按 Method 调 chi 对应方法。chi.Router 暴露了 Get/Post/... 便捷方法,
		// 这里走通用的 router.Method(method, path, handler) 以统一处理。
		router.Method(rt.Method, rt.Path, rt.Handler)
	}
}
