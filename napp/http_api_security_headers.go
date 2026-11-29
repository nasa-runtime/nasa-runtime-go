package napp

import (
	"errors"
	"net/http"
	"strings"
)

var ErrAPISecurityHeaders = errors.New("napp: missing handler for HTTP API security headers")

// APISecurityHeaders 为普通 HTTP API 的实际响应补齐三个安全缺省头。
//
// 业务作用：在 API 业务响应、错误响应和流式响应开始前固定 MIME、嵌入与来源披露的缺省策略。
// 参数说明:
//   - next：需要安全缺省头的原 HTTP 处理链。
//
// 返回：原处理链及响应头边界；缺少实际入口时返回配置错误。
func APISecurityHeaders(next http.Handler) (http.Handler, error) {
	if nilResourceValue(next) {
		return nil, ErrAPISecurityHeaders
	}
	return http.HandlerFunc(func(output http.ResponseWriter, request *http.Request) {
		serveWithHTTPHeaderPolicy(output, request, next, applyAPISecurityHeaders)
	}), nil
}

// applyAPISecurityHeaders 在原响应取得最终发布权前补足 API 缺省策略。
//
// 业务作用：补齐 MIME、嵌入与来源披露的缺省，同时尊重业务已声明的具体约束。
// 参数说明:
//   - headers：原处理链交付的 HTTP 响应头。
//
// 返回：原地补齐 X-Content-Type-Options、X-Frame-Options 和 Referrer-Policy 中缺失的字段。
func applyAPISecurityHeaders(headers http.Header) {
	setAPISecurityHeaderDefault(headers, "X-Content-Type-Options", "nosniff")
	setAPISecurityHeaderDefault(headers, "X-Frame-Options", "DENY")
	setAPISecurityHeaderDefault(headers, "Referrer-Policy", "no-referrer")
}

// setAPISecurityHeaderDefault 只对业务未声明的头提供 API 缺省值。
//
// 业务作用：HTTP 头名大小写等义，避免为业务已提供的安全头附加第二个裁决值。
// 参数说明:
//   - headers：原 HTTP 响应头。
//   - name：本层提供缺省值的协议头名。
//   - value：可在普通 API 中公开的固定缺省值。
//
// 返回：缺席时写入指定值，已存在时保留原状态和值。
func setAPISecurityHeaderDefault(headers http.Header, name, value string) {
	for header := range headers {
		if strings.EqualFold(header, name) {
			return
		}
	}
	headers.Set(name, value)
}
