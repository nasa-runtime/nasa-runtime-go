package naweb

import (
	"errors"
	"mime"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
)

// MaxRouteCount 限制一个 Registry 中的路由声明数量。
const MaxRouteCount = 4096

// MaxRouteBytes 限制一个 Registry 的方法、路径和媒体声明总字节数。
const MaxRouteBytes = 4 << 20

var (
	ErrInvalidRoute  = errors.New("naweb: invalid route declaration")
	ErrRouteConflict = errors.New("naweb: duplicate route endpoint")
	ErrRouteCapacity = errors.New("naweb: route capacity exceeded")
)

// validateRoutes 业务作用：在任何宿主修改前冻结描述并借助实际 chi 解析器验证整批路由。
// 参数说明：
// - routes：候选集合，调用期间保持不变；不调用其中的业务 handler。
// 返回：方法大写化的独立切片；非法描述、同方法同树节点覆盖或容量超界时整体拒绝。
func validateRoutes(routes []Route) (candidate []Route, err error) {
	if len(routes) > MaxRouteCount {
		return nil, ErrRouteCapacity
	}
	defer func() {
		if recover() != nil {
			candidate, err = nil, ErrInvalidRoute
		}
	}()
	tree := chi.NewRouter()
	candidate = make([]Route, len(routes))
	bytes := 0
	for index, route := range routes {
		if len(route.Method) == 0 || len(route.Method) > 32 || len(route.Path) > 4096 || route.Handler == nil || validatePath(route.Path) != nil || !utf8.ValidString(route.Path) {
			return nil, ErrInvalidRoute
		}
		for _, value := range route.Path {
			if value <= ' ' || value == 127 {
				return nil, ErrInvalidRoute
			}
		}
		for _, value := range []string{route.Consumes, route.Produces} {
			if value != "" {
				if _, _, parseErr := parseMediaDeclaration(value); parseErr != nil {
					return nil, ErrInvalidRoute
				}
			}
		}
		route.Method = strings.ToUpper(route.Method)
		length := len(route.Method) + len(route.Path) + len(route.Consumes) + len(route.Produces)
		if length > MaxRouteBytes-bytes {
			return nil, ErrRouteCapacity
		}
		bytes += length
		// 独立树只用于语法和覆盖预检，不把业务入口暴露给网络，也不改变宿主原有路由。
		tree.Method(route.Method, route.Path, route.Handler)
		candidate[index] = route
	}
	endpoints := 0
	for _, route := range tree.Routes() {
		endpoints += len(route.Handlers)
	}
	if endpoints != len(candidate) {
		// chi 会让同方法、同树节点的后项覆盖前项，包括仅参数名不同的路径，不能静默接受。
		return nil, ErrRouteConflict
	}
	return candidate, nil
}

// parseMediaDeclaration 业务作用：共享请求与响应媒体声明的纯校验，避免装配预检与实际包装使用不同语法。
// 参数说明：
// - value：最多 4096 字节的具体 MIME 声明。
// 返回：解析后的类型和参数；空值、控制分隔符、通配或非法语法返回固定 ErrInvalidRoute，不产生 I/O。
func parseMediaDeclaration(value string) (string, map[string]string, error) {
	if len(value) == 0 || len(value) > 4096 || strings.ContainsAny(value, "\r\n\x00") {
		return "", nil, ErrInvalidRoute
	}
	media, parameters, err := mime.ParseMediaType(value)
	if err != nil || strings.Count(media, "/") != 1 || strings.Contains(media, "*") {
		return "", nil, ErrInvalidRoute
	}
	return media, parameters, nil
}

// prepareRouteHandlers 业务作用：在宿主安装开始前准备入站追踪与全部媒体包装，保证请求校验先于响应与正文。
// 参数说明：
// - routes：已经冻结且完整验证的路由。
// 返回：按原顺序的 handler；任何策略准备失败不修改宿主 router。
func prepareRouteHandlers(routes []Route) ([]http.Handler, error) {
	handlers := make([]http.Handler, len(routes))
	for index, route := range routes {
		handler, err := prepareRouteHandler(route)
		if err != nil {
			return nil, err
		}
		handlers[index] = handler
	}
	return handlers, nil
}

// prepareRouteHandler 为单个路由冻结业务前后的媒体门禁。
//
// 业务作用：共享普通路由和授权路由的媒体及入站追踪装配。
// 参数说明:
//   - route：已验证的业务路由，外层已承担的媒体检查可省略。
//
// 返回：成功交付完整业务链，准备失败时不安装任何入口。
func prepareRouteHandler(route Route) (http.Handler, error) {
	var handler http.Handler = route.Handler
	if route.Produces != "" {
		middleware, err := TryProducesMiddleware(route.Produces)
		if err != nil {
			return nil, err
		}
		handler = middleware(handler)
	}
	if route.Consumes != "" {
		middleware, err := TryConsumesMiddleware(route.Consumes)
		if err != nil {
			return nil, err
		}
		handler = middleware(handler)
	}
	return traceContextMiddleware(handler, func(*http.Request) string {
		return route.Path
	}), nil
}

// Register 业务作用：完整预检本批路由后安装到宿主 router，保持直接注册入口。
// 参数说明：
// - router：尚未开放请求的 chi 路由器，不得并发修改。
// - routes：同一批路由，Consumes 在 Produces 和业务正文之前检查请求。
// 返回：安装与日志完成后返回；任何错误 panic，外部安装错误不保证目标回滚。
func Register(router chi.Router, routes ...Route) {
	if err := TryRegister(router, routes...); err != nil {
		panic(err)
	}
}

// TryRegister 业务作用：以独立收集器完成整批校验与一次安装，提供明确失败返回值。
// 参数说明：
// - router：宿主提供的未开放路由器。
// - routes：待安装描述，受每集合的记录与字节容量限制。
// 返回：配置错误时宿主未变化；外部安装失败时返回 ErrRouteInstall，宿主必须处置可能的部分副作用。
func TryRegister(router chi.Router, routes ...Route) error {
	registry := NewRegistry()
	if err := registry.TryAdd(routes...); err != nil {
		return err
	}
	return registry.TryMount(router)
}
