package nawebscope

import (
	"bufio"
	"net"
	"net/http"
)

// ResponseObservation 保存已观察到的 HTTP 状态与原连接接管事实。
type ResponseObservation struct {
	http.ResponseWriter
	status int
	taken  bool
}

// CaptureResponse 观察下游的原始 HTTP 响应。
//
// 业务作用：日志和监听计数使用同一最终状态规则，保留标准连接接管、推送和刷新。
// 参数说明:
//   - output：当前请求的实际响应出口。
//
// 返回：当前请求的独立观察值及保留原 HTTP 能力的写入器。
func CaptureResponse(output http.ResponseWriter) (*ResponseObservation, http.ResponseWriter) {
	response := &ResponseObservation{ResponseWriter: output}
	if transport, ok := output.(http.Hijacker); ok {
		return response, &observedHijacker{
			ResponseObservation: response,
			transport:           transport,
		}
	}
	if pusher, ok := output.(http.Pusher); ok {
		return response, struct {
			*ResponseObservation
			http.Pusher
		}{
			ResponseObservation: response,
			Pusher:              pusher,
		}
	}
	return response, response
}

// Status 返回实际声明的首个最终 HTTP 状态。
//
// 业务作用：临时状态和从未提交的状态不能被计入 HTTP 响应。
// 参数说明: 无。
// 返回：已确认的状态码，缺席时为零。
func (response *ResponseObservation) Status() int {
	return response.status
}

// TakenOver 返回实际连接是否已移交给当前处理者。
//
// 业务作用：原 HTTP 层不把接管后的字节误报为自己的输出。
// 参数说明: 无。
// 返回：实际接管成功时为 true。
func (response *ResponseObservation) TakenOver() bool {
	return response.taken
}

// Unwrap 让标准 HTTP 控制器找到当前监听真正支持的能力。
//
// 业务作用：记录响应期间仍保留原传输的截止时间、全双工及刷新边界。
// 参数说明: 无。
// 返回：底层实际 HTTP 响应出口。
func (writer *ResponseObservation) Unwrap() http.ResponseWriter {
	return writer.ResponseWriter
}

// WriteHeader 原样交付状态并登记第一条最终响应。
//
// 业务作用：临时响应仍可继续送达，最终状态按原 HTTP 承诺保留一次。
// 参数说明:
//   - status：原业务选择的 HTTP 状态。
//
// 返回：响应交由原传输处理，在首次最终状态后保留日志依据。
func (writer *ResponseObservation) WriteHeader(status int) {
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
func (writer *ResponseObservation) Write(data []byte) (int, error) {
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
func (writer *ResponseObservation) Flush() {
	_ = writer.FlushError()
}

// FlushError 保留真实的 HTTP 刷新结果。
//
// 业务作用：只有成功刷新才允许记录隐式状态，避免在网络失败后输出假成功。
// 参数说明: 无。
// 返回：原传输刷新错误，或确认状态后的 nil。
func (writer *ResponseObservation) FlushError() error {
	err := http.NewResponseController(writer.ResponseWriter).Flush()
	if err == nil && writer.status == 0 {
		writer.status = http.StatusOK
	}
	return err
}

type observedHijacker struct {
	*ResponseObservation
	transport http.Hijacker
}

// Hijack 将原连接及缓冲移交给先前的 HTTP 处理者。
//
// 业务作用：发生接管时原响应由对端协议控制，日志不能把缺少 HTTP 状态当成自动 200。
// 参数说明: 无。
// 返回：原套接字、读写缓冲及错误；取得实际所有权时登记接管。
func (writer *observedHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buffer, err := writer.transport.Hijack()
	if err == nil {
		writer.taken = true
	}
	return conn, buffer, err
}
