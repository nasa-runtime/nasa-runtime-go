package naweb

import (
	"context"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"nasa/natelemetry"
)

type serverTraceKey struct{}

// TraceContextMiddleware 业务作用：在 Web 入口派生服务端追踪身份，使业务和出站客户端共用本次链路。
// 参数说明：
// - next：本请求后续的治理或业务 handler。
// 返回：写入请求 context 与响应关联头。当前 context 提供记录器时记录服务端跨度，新根由原记录器采样。
func TraceContextMiddleware(next http.Handler) http.Handler {
	return traceContextMiddleware(next, nil)
}

// traceContextMiddleware 业务作用：统一建立传播身份和可选服务端记录，使一个入口请求只派生一次。
// 参数说明：
// - next：原路由或治理组件。
// - routeTemplate：可选的固定路由模板查找，只在绑定记录器时使用。
// 返回：按上游决定或本地采样建立链路，真实 HTTP 处理退出时完成本跨度。
func traceContextMiddleware(next http.Handler, routeTemplate func(*http.Request) string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, attached := r.Context().Value(serverTraceKey{}).(struct{}); attached {
			// 外层已建立本次服务端身份，内层注册路由沿用该身份，避免一个请求被重复派生。
			next.ServeHTTP(w, r)
			return
		}
		values, _, err := metadataHeader(r.Header, natelemetry.TraceparentHeader, 1, natelemetry.TraceparentBytes)
		var parent natelemetry.TraceContext
		if err == nil && len(values) == 1 {
			parent, _ = natelemetry.ParseTraceparent(values[0])
		}
		var current natelemetry.TraceContext
		var span *natelemetry.Span
		if recorder, ok := natelemetry.SpanRecorderFromContext(r.Context()); ok {
			template := ""
			if routeTemplate != nil {
				template = routeTemplate(r)
			}
			options := natelemetry.SpanOptions{
				Name: traceSpanName(r.Method, template),
				Kind: natelemetry.SpanServer,
			}
			if parent.Valid() {
				span, _ = recorder.Start(parent, options)
			} else {
				span, _ = recorder.StartRoot(options)
			}
			current = span.Context()
		}
		if !current.Valid() && parent.Valid() {
			current, _ = parent.Child(natelemetry.RandomSpanID())
		}
		if !current.Valid() {
			// 纯传播入口没有采样权威，由本地新建未采样链路并继续业务。
			current = natelemetry.NewRoot(false)
		}
		ctx := natelemetry.WithTraceContext(r.Context(), current)
		ctx = context.WithValue(ctx, serverTraceKey{}, struct{}{})
		replaceResponseHeader(w.Header(), natelemetry.TraceIDHeader, current.TraceIDHex())
		if span != nil && current.Sampled() {
			response := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			defer func() {
				span.Finish(uint16(response.Status()))
			}()
			w = response
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// traceSpanName 业务作用：只将受检模板写入跨度名，未知路径与扩展方法使用有限缺省。
// 参数说明：
// - method：当前已解析的 HTTP 方法。
// - template：来自已装配路由的静态模板，未匹配时为空。
// 返回：标准方法和模板组成的有界操作名，永远不使用业务 URL 原始路径。
func traceSpanName(method, template string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
	default:
		method = "HTTP"
	}
	if template == "" || len(template) > natelemetry.MaxSpanNameBytes-len(method)-1 {
		template = "?"
	}
	return method + " " + template
}

// traceRouteTemplate 业务作用：仅从已经审计的路由树确定可公开的低基数模板。
// 参数说明：
// - tree：当前 handler 的不可变原路由树。
// - request：原 HTTP 请求，实际地址只供匹配使用。
// 返回：匹配到的静态模板。未匹配时为空，不把地址参数带入跨度名。
func traceRouteTemplate(tree chi.Routes, request *http.Request) string {
	route := chi.NewRouteContext()
	path := request.URL.Path
	if request.URL.RawPath != "" {
		path = request.URL.RawPath
	}
	if !tree.Match(route, request.Method, path) {
		return ""
	}
	return route.RoutePattern()
}
