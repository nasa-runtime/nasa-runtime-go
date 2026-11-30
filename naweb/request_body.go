package naweb

import (
	"context"
	"errors"
	"io"
	"net/http"
)

// DefaultBufferedRequestBodyLimit 是缓冲提取器的缺省请求字节上限。
const DefaultBufferedRequestBodyLimit int64 = 2 << 20

var ErrRequestBodyLimit = errors.New("naweb: invalid buffered request body declaration")

type requestBodyLimitKey struct{}

// WithRequestBodyLimit 为原业务入口冻结同一批请求使用的缓冲提取上限。
//
// 业务作用：只向缓冲提取器传递上限；外层认证、协议封装和按需读取的原始请求体仍各持有自己的处理权。
// 参数说明:
//   - limit：缓冲提取器可接收的最多字节数，必须为正。
//   - next：继续执行原路由序列的 HTTP 入口。
//
// 返回：写入本次请求配置的入口，声明非法时返回 ErrRequestBodyLimit。
func WithRequestBodyLimit(limit int64, next http.Handler) (http.Handler, error) {
	if limit <= 0 || isNilHandler(next) {
		return nil, ErrRequestBodyLimit
	}
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		ctx := context.WithValue(request.Context(), requestBodyLimitKey{}, limit)
		next.ServeHTTP(writer, request.WithContext(ctx))
	}), nil
}

// BufferedRequestBody 在业务回调前提取当前请求的完整正文。
//
// 业务作用：在已获准进入处理的路由内限制正文缓冲，并覆盖明确长度与真正流式进入的报文。
// 参数说明:
//   - action：只在完整读取成功后取得正文的同步业务回调，正文字节由该回调使用。
//
// 返回：可直接作为路由函数；超限返回 413，正文传输失败返回固定 400，取消时不进入业务或构造迟到响应。
func BufferedRequestBody(action func(http.ResponseWriter, *http.Request, []byte)) http.HandlerFunc {
	if action == nil {
		panic(ErrRequestBodyLimit)
	}
	return func(writer http.ResponseWriter, request *http.Request) {
		ctx := request.Context()
		if ctx.Err() != nil {
			return
		}
		limit, configured := ctx.Value(requestBodyLimitKey{}).(int64)
		if !configured {
			limit = DefaultBufferedRequestBodyLimit
		}
		if request.ContentLength > limit {
			// 明确超额时直接拒绝，避免读取客户端尚未发送的正文。
			rejectBufferedRequestBody(writer)
			return
		}
		if request.Body == nil || request.Body == http.NoBody {
			action(writer, request, nil)
			return
		}
		data, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, limit))
		if ctx.Err() != nil {
			// 原请求取消后不向业务交付已经缓冲的内容，也不替外层期限发布新状态。
			clear(data)
			return
		}
		if err != nil {
			clear(data)
			if _, exceeded := err.(*http.MaxBytesError); exceeded {
				rejectBufferedRequestBody(writer)
				return
			}
			http.Error(writer, "invalid request body", http.StatusBadRequest)
			return
		}
		action(writer, request, data)
	}
}

// rejectBufferedRequestBody 发布缓冲提取超限的固定 HTTP 结果。
//
// 业务作用：响应只说明失败类型，不包含声明长度、已读字节、正文或底层错误内容。
// 参数说明:
//   - writer：本次请求尚未提交的 HTTP 响应出口。
//
// 返回：以纯文本交付固定 413，原 HTTP 中间件仍持有响应交付权。
func rejectBufferedRequestBody(writer http.ResponseWriter) {
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	writer.WriteHeader(http.StatusRequestEntityTooLarge)
	_, _ = io.WriteString(writer, "Failed to buffer the request body: length limit exceeded")
}
