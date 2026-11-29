package napp

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"nasa/natelemetry"
)

const RequestIDHeader = "X-Request-Id"

var ErrHTTPRequestID = errors.New("napp: missing handler for HTTP request ID")

type httpRequestIDKey struct{}

// HTTPRequestID 让本次业务和最终响应共享一个经过检查的关联标识。
//
// 业务作用：限制可以进入公开响应和诊断的请求标识，替换歧义输入并保持追踪身份独立。
// 参数说明:
//   - next：使用当前请求关联标识的原处理链。
//
// 返回：原处理链与关联标识边界；缺少实际入口时返回配置错误。
func HTTPRequestID(next http.Handler) (http.Handler, error) {
	if nilResourceValue(next) {
		return nil, ErrHTTPRequestID
	}
	return http.HandlerFunc(func(output http.ResponseWriter, request *http.Request) {
		if _, attached := RequestIDFromContext(request.Context()); attached {
			next.ServeHTTP(output, request)
			return
		}
		requestID := selectHTTPRequestID(request.Header.Values(RequestIDHeader))
		ctx := context.WithValue(request.Context(), httpRequestIDKey{}, requestID)
		serveWithHTTPHeaderPolicy(output, request.WithContext(ctx), next, func(header http.Header) {
			// 最终响应只发布本次入口确定的标识，内层写入的同名字段不能冒充关联结果。
			for name := range header {
				if strings.EqualFold(name, RequestIDHeader) {
					delete(header, name)
				}
			}
			header.Set(RequestIDHeader, requestID)
		})
	}), nil
}

// RequestIDFromContext 读取实际 HTTP 入口确认的原关联标识。
//
// 业务作用：让业务诊断使用已经检查的值，避免从未校验头部取材料。
// 参数说明:
//   - ctx：当前 HTTP 请求上下文或其派生值。
//
// 返回：本次标识及 true；没有经过关联入口时返回空和 false。
func RequestIDFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	requestID, found := ctx.Value(httpRequestIDKey{}).(string)
	return requestID, found
}

// selectHTTPRequestID 收敛本次请求的原始标识。
//
// 业务作用：只有单值、限定长度和安全 ASCII 字符的候选可向业务及公开响应传播。
// 参数说明:
//   - values：实际入站 X-Request-Id 的全部字段值。
//
// 返回：原合法文本或新生成的 128 位小写十六进制标识。
func selectHTTPRequestID(values []string) string {
	if len(values) == 1 && validHTTPRequestID(values[0]) {
		return values[0]
	}
	return natelemetry.NewRoot(false).TraceIDHex()
}

// validHTTPRequestID 验证原候选是否符合关联头协议。
//
// 业务作用：拦住过大值和无法安全进入关联日志与响应头的字符。
// 参数说明:
//   - value：原始标识文本。
//
// 返回：长度为 1 至 128 字节且全部字符符合协议时为 true。
func validHTTPRequestID(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for index := range len(value) {
		b := value[index]
		if !(b >= '0' && b <= '9' || b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b == '-' || b == '_' || b == '.') {
			return false
		}
	}
	return true
}
