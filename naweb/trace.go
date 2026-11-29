package naweb

import (
	"context"
	"net/http"

	"nasa/natelemetry"
)

type serverTraceKey struct{}

// TraceContextMiddleware 业务作用：在 Web 入口派生服务端追踪身份，使业务和出站客户端共用本次链路。
// 参数说明：
// - next：本请求后续的治理或业务 handler。
// 返回：给请求 context 和响应关联头写入同一 trace-id 的 handler；缺失或非唯一合法入站头时开启未采样新根。
func TraceContextMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, attached := r.Context().Value(serverTraceKey{}).(struct{}); attached {
			// 外层已建立本次服务端身份，内层注册路由沿用该身份，避免一个请求被重复派生。
			next.ServeHTTP(w, r)
			return
		}
		values, _, err := metadataHeader(r.Header, natelemetry.TraceparentHeader, 1, natelemetry.TraceparentBytes)
		var current natelemetry.TraceContext
		if err == nil && len(values) == 1 {
			if parent, valid := natelemetry.ParseTraceparent(values[0]); valid {
				current, _ = parent.Child(natelemetry.RandomSpanID())
			}
		}
		if !current.Valid() {
			// 纯传播入口没有采样权威，由本地新建未采样链路并继续业务。
			current = natelemetry.NewRoot(false)
		}
		ctx := natelemetry.WithTraceContext(r.Context(), current)
		ctx = context.WithValue(ctx, serverTraceKey{}, struct{}{})
		replaceResponseHeader(w.Header(), natelemetry.TraceIDHeader, current.TraceIDHex())
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
