package http2server

import (
	"io"
	"net/http"
)

type http2SendBuffer struct {
	next  http.Handler
	limit int
}

type http2SendBufferWriter struct {
	http.ResponseWriter
	limit   int
	pending int
}

// LimitSendBuffer 业务作用：对当前 HTTP/2 处理链的每条响应流应用独立发送额度。
// 参数说明：
// - next：原 HTTP/2 处理链。
// - limit：已经校验为正数的待发送正文上限。
// 返回：保留原响应能力且负责同步发送背压的处理器。
func LimitSendBuffer(next http.Handler, limit int) http.Handler {
	return http2SendBuffer{next: next, limit: limit}
}

// ServeHTTP 限制单条 HTTP/2 响应流交给传输层的待发送正文。
//
// 业务作用：每条流有独立额度，流控停顿由标准引擎继续负责。HEAD 不会生成 DATA，保留原响应头行为。
// 参数说明:
//   - out：当前流的标准响应出口。
//   - request：当前 HTTP/2 请求。
//
// 返回：同步执行原处理链并保留当前流的传输错误。
func (buffer http2SendBuffer) ServeHTTP(out http.ResponseWriter, request *http.Request) {
	if request.Method == http.MethodHead {
		buffer.next.ServeHTTP(out, request)
		return
	}
	buffer.next.ServeHTTP(&http2SendBufferWriter{
		ResponseWriter: out,
		limit:          buffer.limit,
	}, request)
}

// Write 将待发送正文按当前流的剩余额度同步交给传输层。
//
// 业务作用：跨多次写入共用额度，发送窗口耗尽时等待当前流恢复或关闭，避免继续向引擎交付正文。
// 参数说明:
//   - data：当前响应准备发送的正文。
//
// 返回：已交付给引擎的字节数。写入或刷新失败时保留原错误并停止提交剩余字节。
func (writer *http2SendBufferWriter) Write(data []byte) (int, error) {
	if len(data) == 0 {
		return writer.ResponseWriter.Write(data)
	}
	total := 0
	for len(data) > 0 {
		if writer.pending == writer.limit {
			// 先等待标准引擎刷新原流，才可以提交下一段。流取消或发送窗口耗尽时，不能扩大待发送额度。
			if err := writer.FlushError(); err != nil {
				return total, err
			}
		}
		size := min(len(data), writer.limit-writer.pending)
		written, err := writer.ResponseWriter.Write(data[:size])
		total += written
		writer.pending += written
		if err != nil {
			return total, err
		}
		if written != size {
			return total, io.ErrShortWrite
		}
		data = data[written:]
	}
	return total, nil
}

// Flush 让业务流式响应立即交给原 HTTP/2 引擎。
//
// 业务作用：显式刷新与达到额度时使用同一进度，保持流式协议的交付边界。
// 参数说明: 无。
// 返回：同步等待标准刷新，需要返回错误时使用 FlushError。
func (writer *http2SendBufferWriter) Flush() {
	_ = writer.FlushError()
}

// FlushError 等待底层确认当前流的正文进度。
//
// 业务作用：只有刷新成功才归还待发送额度，网络错误或流撤销不放行下一批正文。
// 参数说明: 无。
// 返回：成功时为 nil，否则返回原 HTTP/2 刷新错误。
func (writer *http2SendBufferWriter) FlushError() error {
	if err := http.NewResponseController(writer.ResponseWriter).Flush(); err != nil {
		return err
	}
	writer.pending = 0
	return nil
}

// Unwrap 让标准响应控制器定位当前真实 HTTP/2 流。
//
// 业务作用：保留流式请求的读写截止时间和全双工能力。
// 参数说明: 无。
// 返回：实际标准 HTTP/2 响应出口。
func (writer *http2SendBufferWriter) Unwrap() http.ResponseWriter {
	return writer.ResponseWriter
}

// Push 交给原 HTTP/2 引擎裁决当前客户端是否允许推送。
//
// 业务作用：保留客户端的推送协商，推送产生的响应仍经过同一监听的发送额度。
// 参数说明:
//   - target：请求推送的资源目标。
//   - options：原标准推送方法与请求头，可为空。
//
// 返回：原引擎的推送结果，底层不提供推送能力时返回 http.ErrNotSupported。
func (writer *http2SendBufferWriter) Push(target string, options *http.PushOptions) error {
	if push, ok := writer.ResponseWriter.(http.Pusher); ok {
		return push.Push(target, options)
	}
	return http.ErrNotSupported
}
