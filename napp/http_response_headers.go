package napp

import (
	"bufio"
	"net"
	"net/http"
)

type httpHeaderPolicyWriter struct {
	http.ResponseWriter
	apply    func(http.Header)
	prepared bool
}

type httpHeaderPolicyHijacker struct {
	*httpHeaderPolicyWriter
	transport http.Hijacker
}

type httpHeaderPolicyPusher struct {
	*httpHeaderPolicyWriter
	http.Pusher
}

// serveWithHTTPHeaderPolicy 执行原链并按实际响应发布方式应用响应头策略。
//
// 业务作用：显式状态、隐式正文、刷新及空成功共用同一发布边界。
// 参数说明:
//   - output：原请求的实际 HTTP 出口。
//   - request：原 HTTP 请求。
//   - next：需要应用响应头策略的原处理链。
//   - apply：最终响应头提交前的原地策略。
//
// 返回：在原业务返回后结束。原异常继续交由外层宿主处理。
func serveWithHTTPHeaderPolicy(output http.ResponseWriter, request *http.Request, next http.Handler, apply func(http.Header)) {
	writer := &httpHeaderPolicyWriter{
		ResponseWriter: output,
		apply:          apply,
	}
	next.ServeHTTP(writer.responseWriter(), request)
	writer.prepare()
}

// Unwrap 让标准 HTTP 控制器访问实际传输能力。
//
// 业务作用：保留更内层的读取、写入截止点及全双工控制权。
// 参数说明: 无。
// 返回：原 HTTP writer，由控制器按其已支持的能力继续裁决。
func (writer *httpHeaderPolicyWriter) Unwrap() http.ResponseWriter {
	return writer.ResponseWriter
}

// WriteHeader 在实际最终状态发送前应用本层响应头。
//
// 业务作用：普通临时响应保持原语义，最终状态只能通过一次头部策略。
// 参数说明:
//   - status：原处理链声明的状态。
//
// 返回：传递原 HTTP 状态；最终提交前已应用响应头策略。
func (writer *httpHeaderPolicyWriter) WriteHeader(status int) {
	if status >= 200 || status == http.StatusSwitchingProtocols {
		writer.prepare()
	}
	writer.ResponseWriter.WriteHeader(status)
}

// Write 在隐式最终响应前应用本层响应头。
//
// 业务作用：业务只写正文时仍经同一出口策略，保留原正文和写入结果。
// 参数说明:
//   - data：业务要交付的原始字节。
//
// 返回：实际底层的写入量和错误。
func (writer *httpHeaderPolicyWriter) Write(data []byte) (int, error) {
	writer.prepare()
	return writer.ResponseWriter.Write(data)
}

// Flush 为流式响应应用头部策略并传递兼容刷新。
//
// 业务作用：确保初次刷新产生的隐式状态也走同一响应头出口。
// 参数说明: 无。
// 返回：实际刷新结束后返回；需要传输错误时使用 FlushError。
func (writer *httpHeaderPolicyWriter) Flush() {
	_ = writer.FlushError()
}

// FlushError 交付真实响应刷新结果。
//
// 业务作用：在实际流式响应开始前完成当前头部策略。
// 参数说明: 无。
// 返回：宿主的刷新结果，未实现刷新时返回宿主不支持错误。
func (writer *httpHeaderPolicyWriter) FlushError() error {
	writer.prepare()
	return http.NewResponseController(writer.ResponseWriter).Flush()
}

// Hijack 移交底层连接及其后续生命周期。
//
// 业务作用：宿主确认移交后停止本层 HTTP 响应头处理，后续网络字节交由连接所有者负责。
// 参数说明: 无。
// 返回：底层连接、缓冲区及错误；失败时仍允许正式 HTTP 响应。
func (writer *httpHeaderPolicyHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	connection, buffered, err := writer.transport.Hijack()
	if err == nil {
		// 连接所有权已经转交，原中间件返回时不再修改其 HTTP 状态。
		writer.prepared = true
	}
	return connection, buffered, err
}

// responseWriter 保留 HTTP 版本对应的原可选出口能力。
//
// 业务作用：连接升级和服务器推送依原宿主支持开放，仍由当前边界处理通常响应头。
// 参数说明: 无。
// 返回：仍经过头部策略、且暴露原传输能力的 HTTP writer。
func (writer *httpHeaderPolicyWriter) responseWriter() http.ResponseWriter {
	if hijacker, ok := writer.ResponseWriter.(http.Hijacker); ok {
		return &httpHeaderPolicyHijacker{
			httpHeaderPolicyWriter: writer,
			transport:              hijacker,
		}
	}
	if pusher, ok := writer.ResponseWriter.(http.Pusher); ok {
		return &httpHeaderPolicyPusher{
			httpHeaderPolicyWriter: writer,
			Pusher:                 pusher,
		}
	}
	return writer
}

// prepare 在真实提交边界固定本层响应头。
//
// 业务作用：每个响应只改写一次，使缓冲正文和流式正文共用头部决策。
// 参数说明: 无。
// 返回：尚持有响应时原地应用策略；已提交或移交时结束。
func (writer *httpHeaderPolicyWriter) prepare() {
	if writer.prepared {
		return
	}
	writer.prepared = true
	writer.apply(writer.Header())
}
