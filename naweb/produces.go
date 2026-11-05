package naweb

import (
	"bufio"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"strings"

	"nasa/nalog"
)

// ErrInvalidResponseMediaType 表示响应媒体声明无效，不能形成可发布的响应策略。
var ErrInvalidResponseMediaType = errors.New("naweb: invalid produced media type")

var producesConfigFault nalog.EventGate
var producesHandlerFault nalog.EventGate

type producesPolicy struct {
	contentType string
	logger      *slog.Logger
	faults      [3]nalog.EventGate
}

// ProducesMiddleware 业务作用：编译响应媒体策略，在最终响应开始前应用声明，不缓冲业务正文。
// 参数说明：
// - contentType：最多 4096 字节的具体媒体类型，不能含 CR/LF/NUL 或通配类型。
// 返回：中间件；无效配置记录 ERROR 并 panic，需接收错误时使用 TryProducesMiddleware。
func ProducesMiddleware(contentType string) func(http.Handler) http.Handler {
	middleware, err := TryProducesMiddleware(contentType)
	if err != nil {
		panic(err)
	}
	return middleware
}

// TryProducesMiddleware 业务作用：建立固定响应策略和有界 I/O 观察，同时保留底层真实控制能力。
// 参数说明：
// - contentType：已知响应媒体类型；只约束头部，不验证或编码正文。
// 返回：冻结的中间件或 ErrInvalidResponseMediaType；返回的中间件拒绝空 handler，响应按单 goroutine 使用。
func TryProducesMiddleware(contentType string) (func(http.Handler) http.Handler, error) {
	var mediaType string
	var err error
	if len(contentType) == 0 || len(contentType) > 4096 || strings.ContainsAny(contentType, "\r\n\x00") {
		err = ErrInvalidResponseMediaType
	} else {
		mediaType, _, err = mime.ParseMediaType(contentType)
	}
	if err != nil || strings.Count(mediaType, "/") != 1 || strings.Contains(mediaType, "*") {
		if decision := producesConfigFault.Failure(); decision.Emit {
			webLogger.Error("response media policy rejected", "operation", "produces_config", "reason", "invalid_media_type", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, ErrInvalidResponseMediaType
	}
	policy := &producesPolicy{
		contentType: contentType,
		logger:      webLogger.With("runtime", "produces", "owner_id", webSequence.Add(1)),
	}
	if decision := producesConfigFault.Recovery(); decision.Emit {
		policy.logger.Info("response media configuration recovered", "operation", "produces_config", "result", "valid_configuration", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	policy.logger.Info("response media policy prepared", "operation", "produces_prepare")
	return func(next http.Handler) http.Handler {
		if isNilHandler(next) {
			// 未形成处理链时拒绝装配，不能在请求到达后才暴露缺失的业务入口。
			if decision := producesHandlerFault.Failure(); decision.Emit {
				policy.logger.Error("response media handler absent", "operation", "produces_config", "reason", "handler_missing", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
			panic("naweb: produced media policy requires a handler")
		}
		if decision := producesHandlerFault.Recovery(); decision.Emit {
			policy.logger.Info("response media handler configured", "operation", "produces_config", "result", "handler_available", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writer := &producesWriter{
				ResponseWriter: w,
				policy:         policy,
				flush:          responseFlush(w),
				hijacker:       responseHijacker(w),
			}
			var wrapped http.ResponseWriter = writer
			switch {
			case writer.flush != nil && writer.hijacker != nil:
				wrapped = &producesWriterFlusherHijacker{writer}
			case writer.flush != nil:
				wrapped = &producesWriterFlusher{writer}
			case writer.hijacker != nil:
				wrapped = &producesWriterHijacker{writer}
			}
			next.ServeHTTP(wrapped, r)
			// 空响应也由 HTTP 宿主在返回后提交默认状态；正常返回才设置头，异常不伪造成功响应。
			writer.forceCT()
		})
	}, nil
}

// responseFlush 业务作用：有界查询底层刷新能力，避免中间件向普通 writer 虚报流式支持。
// 参数说明：
// - writer：原响应目标或允许 Unwrap 的包装层。
// 返回：优先保留错误的刷新函数；不支持或超过 64 层时为 nil，不提前刷新响应。
func responseFlush(writer http.ResponseWriter) func() error {
	for range 64 {
		switch target := writer.(type) {
		case interface{ FlushError() error }:
			return target.FlushError
		case http.Flusher:
			return func() error {
				target.Flush()
				return nil
			}
		case interface{ Unwrap() http.ResponseWriter }:
			writer = target.Unwrap()
		default:
			return nil
		}
	}
	return nil
}

// responseHijacker 业务作用：仅在底层具备真实接管能力时向业务暴露 Hijacker。
// 参数说明：
// - writer：原响应目标或允许 Unwrap 的包装层。
// 返回：底层 Hijacker；不支持或超过 64 层时为 nil，不执行连接接管。
func responseHijacker(writer http.ResponseWriter) http.Hijacker {
	for range 64 {
		if target, ok := writer.(http.Hijacker); ok {
			return target
		}
		if target, ok := writer.(interface{ Unwrap() http.ResponseWriter }); ok {
			writer = target.Unwrap()
		} else {
			return nil
		}
	}
	return nil
}

// observeIO 业务作用：记录固定 I/O 类别的失败及后续成功观察，不保存请求或原始错误。
// 参数说明：
// - index：写入、刷新或接管的固定类别索引。
// - err：底层实际操作结果，不作为日志正文。
// 返回：失败 WARN、后续成功 INFO；成功只表示该底层调用返回，不代表客户端已完整接收。
func (policy *producesPolicy) observeIO(index int, err error) {
	operation := [...]string{"response_write", "response_flush", "response_hijack"}[index]
	if err != nil {
		if decision := policy.faults[index].Failure(); decision.Emit {
			policy.logger.Warn("response operation failed", "operation", operation, "reason", "io_failed", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := policy.faults[index].Recovery(); decision.Emit {
		policy.logger.Info("response operation observed success", "operation", operation, "result", "healthy_operation", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

type producesWriter struct {
	http.ResponseWriter
	policy   *producesPolicy
	wrote    bool
	hijacked bool
	flush    func() error
	hijacker http.Hijacker
}

// Unwrap 业务作用：允许 ResponseController 继续访问底层期限与全双工能力，不取得额外资源所有权。
// 参数说明: 无。
// 返回：原 writer；直接使用返回值写正文会绕过本包装的媒体策略。
func (w *producesWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// forceCT 业务作用：在最终响应开始前设置媒体类型，连接已移交时不再修改 HTTP 响应。
// 参数说明: 无。
// 返回：仅首次设置头及本地最终响应标记，不写入正文。
func (w *producesWriter) forceCT() {
	if !w.wrote && !w.hijacked {
		w.Header().Set("Content-Type", w.policy.contentType)
		w.wrote = true
	}
}

// WriteHeader 业务作用：为最终状态或协议切换应用媒体类型，允许普通信息响应之后继续确定最终响应。
// 参数说明：
// - code：业务生成的 HTTP 状态码。
// 返回：透传底层状态行为；100..199 中除 101 外不冻结最终响应头。
func (w *producesWriter) WriteHeader(code int) {
	if code >= 200 || code == http.StatusSwitchingProtocols {
		w.forceCT()
	}
	w.ResponseWriter.WriteHeader(code)
}

// Write 业务作用：应用隐式最终响应媒体类型，保留实际写入及失败观察责任。
// 参数说明：
// - body：业务生成的响应字节，不保存副本。
// 返回：底层实际写入数及错误；无错误的短写转换为 io.ErrShortWrite，日志返回后才归还调用。
func (w *producesWriter) Write(body []byte) (int, error) {
	w.forceCT()
	n, err := w.ResponseWriter.Write(body)
	if err == nil && n != len(body) {
		err = io.ErrShortWrite
	}
	w.policy.observeIO(0, err)
	return n, err
}

// flushResponse 业务作用：在刷新可能隐式提交 200 之前应用声明，并保留刷新失败。
// 参数说明: 无。
// 返回：底层刷新及日志真实返回后的错误，不宣称客户端已经收到内容。
func (w *producesWriter) flushResponse() error {
	w.forceCT()
	err := w.flush()
	w.policy.observeIO(1, err)
	return err
}

// hijackResponse 业务作用：在成功接管后撤销本包装的 HTTP 头修改资格，并观察接管结果。
// 参数说明: 无。
// 返回：底层连接、缓冲区和错误；成功后的连接关闭由业务调用方负责。
func (w *producesWriter) hijackResponse() (net.Conn, *bufio.ReadWriter, error) {
	connection, buffered, err := w.hijacker.Hijack()
	if err == nil {
		// 先确认连接责任已经移交，再记录恢复；中间件返回时不能再向已接管连接补响应头。
		w.hijacked = true
	}
	w.policy.observeIO(2, err)
	return connection, buffered, err
}

type producesWriterFlusher struct{ *producesWriter }
type producesWriterHijacker struct{ *producesWriter }
type producesWriterFlusherHijacker struct{ *producesWriter }

// Flush 业务作用：通过兼容 Flusher 入口提交响应，刷新错误由统一事件观察。
// 参数说明: 无。
// 返回：刷新与日志真实返回后结束；需要错误值时使用 ResponseController 或 FlushError。
func (w *producesWriterFlusher) Flush() {
	_ = w.flushResponse()
}

// FlushError 业务作用：保留 ResponseController 的可观察刷新结果。
// 参数说明: 无。
// 返回：底层刷新错误，不因兼容 Flusher 的无返回值形式丢失错误。
func (w *producesWriterFlusher) FlushError() error {
	return w.flushResponse()
}

// Hijack 业务作用：在支持接管的响应中移交连接责任。
// 参数说明: 无。
// 返回：底层连接、缓冲区和错误，不额外关闭连接。
func (w *producesWriterHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.hijackResponse()
}

// Flush 业务作用：在支持接管的响应中通过兼容入口执行真实刷新。
// 参数说明: 无。
// 返回：刷新和日志结束后返回，错误由事件或 FlushError 观察。
func (w *producesWriterFlusherHijacker) Flush() {
	_ = w.flushResponse()
}

// FlushError 业务作用：在支持接管的响应中保留可返回错误的刷新能力。
// 参数说明: 无。
// 返回：底层刷新及日志结束后的错误。
func (w *producesWriterFlusherHijacker) FlushError() error {
	return w.flushResponse()
}

// Hijack 业务作用：在支持刷新的响应中移交连接责任。
// 参数说明: 无。
// 返回：底层连接、缓冲区和错误，成功后本包装不再补 HTTP 头。
func (w *producesWriterFlusherHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.hijackResponse()
}
