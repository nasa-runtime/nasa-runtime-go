package naweb

import (
	"bufio"
	"log/slog"
	"net"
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
		response := &httpTrafficWriter{ResponseWriter: output}
		writer := http.ResponseWriter(response)
		if transport, ok := output.(http.Hijacker); ok {
			writer = &httpTrafficHijacker{
				httpTrafficWriter: response,
				transport:         transport,
			}
		} else if pusher, ok := output.(http.Pusher); ok {
			writer = struct {
				*httpTrafficWriter
				http.Pusher
			}{
				httpTrafficWriter: response,
				Pusher:            pusher,
			}
		}
		returned := false
		defer func() {
			observeHTTPTraceFinish(request, route, traceID, started, returned, response.taken, response.status)
		}()
		next.ServeHTTP(writer, request)
		returned = true
	}), nil
}

type httpTrafficWriter struct {
	http.ResponseWriter
	status int
	taken  bool
}

// Unwrap 让标准 HTTP 控制器找到当前监听真正支持的能力。
//
// 业务作用：记录响应期间仍保留原传输的截止时间、全双工及刷新边界。
// 参数说明: 无。
// 返回：底层实际 HTTP 响应出口。
func (writer *httpTrafficWriter) Unwrap() http.ResponseWriter {
	return writer.ResponseWriter
}

// WriteHeader 原样交付状态并登记第一条最终响应。
//
// 业务作用：临时响应仍可继续送达，最终状态按原 HTTP 承诺保留一次。
// 参数说明:
//   - status：原业务选择的 HTTP 状态。
//
// 返回：响应交由原传输处理，在首次最终状态后保留日志依据。
func (writer *httpTrafficWriter) WriteHeader(status int) {
	writer.ResponseWriter.WriteHeader(status)
	if writer.status == 0 && (status >= http.StatusOK || status == http.StatusSwitchingProtocols) {
		writer.status = status
	}
}

// Write 观察原标准写入发布的隐式响应。
//
// 业务作用：只写正文的成功请求仍记录协议实际生成的 200，不额外发出状态帧。
// 参数说明:
//   - data：原业务已经选择发送的响应正文。
//
// 返回：原实际写入量和错误；开始成功写入时才登记默认状态。
func (writer *httpTrafficWriter) Write(data []byte) (int, error) {
	written, err := writer.ResponseWriter.Write(data)
	if writer.status == 0 && (err == nil || written != 0) {
		writer.status = http.StatusOK
	}
	return written, err
}

// Flush 兼容标准流式 HTTP 回调。
//
// 业务作用：继续流式输出，并沿用当前传输确认的隐式响应。
// 参数说明: 无。
// 返回：同步请求原传输刷新，需要观察失败时由 FlushError 提供真实结果。
func (writer *httpTrafficWriter) Flush() {
	_ = writer.FlushError()
}

// FlushError 保留真实的 HTTP 刷新结果。
//
// 业务作用：只有成功刷新才允许记录隐式状态，避免在网络失败后输出假成功。
// 参数说明: 无。
// 返回：原传输刷新错误，或确认状态后的 nil。
func (writer *httpTrafficWriter) FlushError() error {
	err := http.NewResponseController(writer.ResponseWriter).Flush()
	if err == nil && writer.status == 0 {
		writer.status = http.StatusOK
	}
	return err
}

type httpTrafficHijacker struct {
	*httpTrafficWriter
	transport http.Hijacker
}

// Hijack 将原连接及缓冲移交给先前的 HTTP 处理者。
//
// 业务作用：发生接管时原响应由对端协议控制，日志不能把缺少 HTTP 状态当成自动 200。
// 参数说明: 无。
// 返回：原套接字、读写缓冲及错误；取得实际所有权时登记接管。
func (writer *httpTrafficHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buffer, err := writer.transport.Hijack()
	if err == nil {
		writer.taken = true
	}
	return conn, buffer, err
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
