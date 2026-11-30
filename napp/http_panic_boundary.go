package napp

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"nasa/nalog"
)

var ErrHTTPPanicBoundary = errors.New("napp: missing handler for HTTP panic boundary")

// HTTPPanicBoundary 在普通 HTTP 处理链外建立异常收口。
//
// 业务作用：最终状态未提交时交付固定 500，已提交响应只终止实际传输；诊断仅保留有限类型。
// 参数说明:
//   - next：由本边界执行的原 HTTP 业务链。
//
// 返回：原 HTTP 处理链及其异常边界；缺失业务入口时返回配置错误。
func HTTPPanicBoundary(next http.Handler) (http.Handler, error) {
	if nilResourceValue(next) {
		return nil, ErrHTTPPanicBoundary
	}
	var interrupted [2]nalog.EventGate
	return http.HandlerFunc(func(output http.ResponseWriter, request *http.Request) {
		initial := output.Header().Clone()
		writer := &httpHeaderPolicyWriter{ResponseWriter: output}
		completed := false
		defer func() {
			payload := recover()
			if completed {
				for index := range interrupted {
					if decision := interrupted[index].Recovery(); decision.Emit {
						applicationLogger.Info("HTTP handler subsequent completion observed",
							"operation", "http_handler", "reason", httpInterruptionReason(index),
							"suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
					}
				}
				return
			}
			if payload == http.ErrAbortHandler {
				// 传输或请求期限已取得终止权，保持原中止信号，不发布第二份响应。
				panic(http.ErrAbortHandler)
			}
			transport := http.NewResponseController(output)
			if !writer.prepared {
				// 放弃尚未提交的业务头与正文，先交付固定安全响应再进行可能阻塞的诊断。
				copyHTTPResponseHeader(output.Header(), initial)
				writeHTTPPanicResponse(output, transport, request.ProtoMajor == 1)
			} else if !writer.transferred {
				// 最终状态已经选定，终止其剩余写入，避免用另一份状态和正文污染同一传输。
				_ = transport.SetWriteDeadline(time.Now())
			}
			index := 0
			if payload == nil {
				index = 1
			}
			if decision := interrupted[index].Failure(); decision.Emit {
				_, stringPayload := payload.(string)
				applicationLogger.Error("HTTP handler interrupted",
					"operation", "http_handler", "reason", httpInterruptionReason(index),
					"payload_is_string", stringPayload, "response_committed", writer.prepared,
					"suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
			if writer.prepared && payload != nil {
				panic(http.ErrAbortHandler)
			}
		}()
		next.ServeHTTP(writer.responseWriter(), request)
		completed = true
	}), nil
}

// httpInterruptionReason 将异常收敛为固定诊断类别。
//
// 业务作用：事件限频与恢复只绑定原挂载的已知类别，与业务输入和异常载荷无关。
// 参数说明:
//   - index：原处理期间观察到的固定故障槽。
//
// 返回：字符串 panic 与其它 panic 共用一个类别，运行时退出使用独立类别。
func httpInterruptionReason(index int) string {
	if index == 0 {
		return "handler_panic"
	}
	return "handler_exit"
}

// writeHTTPPanicResponse 在仍拥有最终响应权时发布固定业务错误。
//
// 业务作用：外部获得可解析的 problem 响应，原头、异常正文及堆栈不进入公开结果。
// 参数说明:
//   - output：尚未提交最终状态的原 HTTP 输出。
//   - transport：同一实际连接或流的响应控制器。
//   - closeConn：HTTP/1 拒绝在异常处理退出前复用原连接。
//
// 返回：发布并刷新固定 500；已无法写入网络时结束发送。
func writeHTTPPanicResponse(output http.ResponseWriter, transport *http.ResponseController, closeConn bool) {
	const body = `{"type":"about:blank","title":"Internal Server Error","status":500,"code":"internal"}`
	header := output.Header()
	header.Del("Content-Encoding")
	header.Set("Content-Type", "application/problem+json; charset=utf-8")
	header.Set("Content-Length", strconv.Itoa(len(body)))
	header.Set("Cache-Control", "no-store")
	if closeConn {
		// 避免新请求复用仍在结束异常及日志责任的单请求连接。
		header.Set("Connection", "close")
	}
	output.WriteHeader(http.StatusInternalServerError)
	_, _ = output.Write([]byte(body))
	_ = transport.Flush()
}
