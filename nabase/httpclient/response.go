package httpclient

import (
	"log/slog"
	"net/http"
)

type Response struct {
	StatusCode int
	Proto      string
	Headers    http.Header
	Trailers   http.Header
	Body       []byte
}

type callError struct {
	kind  error
	cause error
}

type StatusError struct {
	StatusCode int
}

// newCallError 业务作用：保留真实错误的显式检查能力，同时保持默认错误文字不含URL、凭据或远端正文。
// 参数说明：
// - kind：由组件选择的固定失败类别。
// - cause：真实执行原因，仅通过显式错误链访问。
// 返回：可用errors.Is检查的错误；默认格式化只交付固定类别，不隐藏失败或把它变成未发送。
func newCallError(kind, cause error) error {
	return &callError{
		kind:  kind,
		cause: cause,
	}
}

// Error 业务作用：默认错误消息只呈现固定失败域，避免底层传输错误自动泄露请求URL。
// 参数说明: 无。
// 返回：固定类别文本，不展开原始原因。
func (e *callError) Error() string {
	return e.kind.Error()
}

// Unwrap 业务作用：允许调用方显式识别固定失败与原始原因，保留取消和期限等真实语义。
// 参数说明: 无。
// 返回：独立错误引用切片；原始原因可能带业务材料，组件日志不遍历或展开它。
func (e *callError) Unwrap() []error {
	if e.cause == nil {
		return []error{e.kind}
	}
	return []error{e.kind, e.cause}
}

// Error 业务作用：把已知HTTP状态拒绝与传输结局不明区分，默认文字不带响应正文。
// 参数说明: 无。
// 返回：固定状态拒绝类别，具体状态由StatusCode显式交付。
func (e *StatusError) Error() string {
	return ErrStatus.Error()
}

// Unwrap 业务作用：为已知HTTP状态拒绝提供固定的errors.Is判断。
// 参数说明: 无。
// 返回：ErrStatus，不附加URL、响应头或正文。
func (e *StatusError) Unwrap() error {
	return ErrStatus
}

// String 业务作用：默认格式化不隐式输出响应正文或可能包含凭据的响应头。
// 参数说明: 无。
// 返回：固定响应类别摘要；数据仍由显式字段交付。
func (r Response) String() string {
	return "httpclient.Response"
}

// GoString 业务作用：详细格式化仍保持响应内容不透明。
// 参数说明: 无。
// 返回：固定响应类别摘要。
func (r Response) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录远端业务数据和Set-Cookie等敏感字段。
// 参数说明: 无。
// 返回：固定字符串属性，不展开响应。
func (r Response) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
