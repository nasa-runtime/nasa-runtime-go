package naweb

import (
	"log/slog"
	"net/http"
	"time"

	"nasa/internal/nawebscope"
	"nasa/natelemetry"
)

// TraceTraffic 观察已经通过外层请求治理的 HTTP 处理。
//
// 业务作用：日志使用实际注册的模板和经过验证的追踪身份，保留响应、连接接管及原请求退出语义。
// 参数说明:
//   - next：在当前目录中处理业务路由、框架端点和未匹配请求的下游。
//
// 返回：真实入口的日志包装；缺少有效目录或下游时返回 ErrAuthorizationInvalid。
func (h *AuthorizedHandler) TraceTraffic(next http.Handler) (http.Handler, error) {
	if h == nil || h.state == nil || h.state.routes == nil || isNilHandler(next) {
		return nil, ErrAuthorizationInvalid
	}
	return http.HandlerFunc(func(output http.ResponseWriter, request *http.Request) {
		ctx := request.Context()
		debug, failures := webLogger.Enabled(ctx, slog.LevelDebug), webLogger.Enabled(ctx, slog.LevelError)
		if !debug && !failures {
			next.ServeHTTP(output, request)
			return
		}
		template := traceRouteTemplate(h.state.routes, request)
		if template != "" {
			template = nawebscope.MountedPath(h.state.policyContextPath, template)
		}
		route := traceSpanName(request.Method, template)
		trace, _ := natelemetry.FromContext(ctx)
		traceID := trace.TraceIDHex()
		started := time.Now()
		if debug {
			webLogger.DebugContext(ctx, "HTTP request processing started",
				"operation", "http_trace_request", "route", route, "trace_id", traceID)
		}
		response, writer := nawebscope.CaptureResponse(output)
		returned := false
		defer func() {
			observeHTTPTraceFinish(request, route, traceID, started, returned, response.TakenOver(), response.Status())
		}()
		next.ServeHTTP(writer, request)
		returned = true
	}), nil
}

// observeHTTPTraceFinish 记录已经实际结束的一个 HTTP 处理。
//
// 业务作用：只把可证实的响应状态计入日志；取消或异常不发布迟到的成功状态，原处理具有连接接管权。
// 参数说明:
//   - request：当前正在退出的原 HTTP 请求。
//   - route：已经收窄的原方法和模板。
//   - traceID：本请求的公开追踪标识。
//   - started：实际处理开始的单调时间。
//   - returned：原处理函数是否正常返回。
//   - hijacked：当前处理是否已取得真实连接。
//   - status：实际响应已写出的最终状态，零表示尚未作出显式响应。
//
// 返回：完成结构化日志处理，取消和异常沿原请求或传输继续传播。
func observeHTTPTraceFinish(request *http.Request, route, traceID string, started time.Time, returned, hijacked bool, status int) {
	ctx := request.Context()
	duration := time.Since(started)
	if hijacked {
		webLogger.DebugContext(ctx, "HTTP connection taken over", "operation", "http_trace_hijacked",
			"route", route, "trace_id", traceID, "elapsed", duration)
		return
	}
	if !returned || ctx.Err() != nil {
		// 请求失去传输资格后只记录结束原因，迟到写入不能被观察为成功响应。
		webLogger.DebugContext(ctx, "HTTP request processing interrupted", "operation", "http_trace_interrupted",
			"route", route, "trace_id", traceID, "elapsed", duration)
		return
	}
	if status == 0 {
		status = http.StatusOK
	}
	webLogger.DebugContext(ctx, "HTTP request processing completed", "operation", "http_trace_response",
		"route", route, "trace_id", traceID, "status", status, "elapsed", duration)
	if status >= 500 && status <= 599 {
		webLogger.ErrorContext(ctx, "HTTP server response failed", "operation", "http_trace_failure",
			"route", route, "trace_id", traceID, "status", status, "elapsed", duration)
	}
}
