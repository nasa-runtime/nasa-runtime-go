package napp

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"golang.org/x/net/http/httpguts"
)

var ErrHTTPCORS = errors.New("napp: invalid HTTP CORS policy")

// HTTPCORSOptions 声明显式启用的来源、预检范围和浏览器凭据。
type HTTPCORSOptions struct {
	AllowedOrigins   []string
	AllowCredentials bool
	AllowedMethods   string
	AllowedHeaders   string
	MaxAgeSeconds    uint64
}

// HTTPCORS 为所有使用同一冻结策略的 HTTP 路由裁决浏览器访问。
type HTTPCORS struct {
	origins      map[string]struct{}
	wildcard     bool
	credentials  bool
	methods      map[string]struct{}
	headers      map[string]struct{}
	methodsValue string
	headersValue string
	maxAge       string
}

// NewHTTPCORS 冻结可安全写入 HTTP 响应的跨域策略。
//
// 业务作用：在开放路由前确认精确来源和预检权限，避免通配来源获得浏览器凭据。
// 参数说明:
//   - options：原样匹配的来源、逗号分隔的方法和头名、凭据开关及预检缓存秒数。
//
// 返回：有效时交付不可变策略；空白、非法头值、重复方法或头名及通配凭据组合均返回配置错误。
func NewHTTPCORS(options HTTPCORSOptions) (*HTTPCORS, error) {
	if len(options.AllowedOrigins) == 0 {
		return nil, ErrHTTPCORS
	}
	policy := &HTTPCORS{
		origins:      make(map[string]struct{}, len(options.AllowedOrigins)),
		credentials:  options.AllowCredentials,
		methodsValue: options.AllowedMethods,
		headersValue: options.AllowedHeaders,
		maxAge:       strconv.FormatUint(options.MaxAgeSeconds, 10),
	}
	for _, origin := range options.AllowedOrigins {
		if origin == "" || strings.TrimSpace(origin) != origin || !httpguts.ValidHeaderFieldValue(origin) {
			return nil, ErrHTTPCORS
		}
		if origin == "*" {
			// 浏览器凭据只授权给确切原始来源，通配回显会把权限交给任意站点。
			if policy.credentials {
				return nil, ErrHTTPCORS
			}
			policy.wildcard = true
		}
		policy.origins[origin] = struct{}{}
	}
	var valid bool
	policy.methods, valid = corsTokenSet(options.AllowedMethods, false)
	if !valid {
		return nil, ErrHTTPCORS
	}
	policy.headers, valid = corsTokenSet(options.AllowedHeaders, true)
	if !valid {
		return nil, ErrHTTPCORS
	}
	return policy, nil
}

// corsTokenSet 解析可写回的标识列表并检测等义重复。
//
// 业务作用：在配置期固定合法 HTTP 方法或头名，使线上裁决只检查明确授予的名称。
// 参数说明:
//   - value：原始逗号分隔头值，成功时由策略原样回传。
//   - ignoreCase：请求头名启用大小写折叠，方法始终区分大小写。
//
// 返回：合规名称集合和 true；存在非法或重复项时拒绝整个列表。
func corsTokenSet(value string, ignoreCase bool) (map[string]struct{}, bool) {
	if !httpguts.ValidHeaderFieldValue(value) {
		return nil, false
	}
	allowed := make(map[string]struct{})
	for part := range strings.SplitSeq(value, ",") {
		name := strings.TrimSpace(part)
		if !httpguts.ValidHeaderFieldName(name) {
			return nil, false
		}
		if ignoreCase {
			name = strings.ToLower(name)
		}
		if _, duplicate := allowed[name]; duplicate {
			return nil, false
		}
		allowed[name] = struct{}{}
	}
	return allowed, true
}

// Middleware 让浏览器预检独立于后续认证与业务处理。
//
// 业务作用：符合预检形态的请求在读取业务前得到空 204，只为完整获准的组合发布跨域许可。
// 参数说明:
//   - next：应自行认证及授权的原业务链。
//
// 返回：有效时交付可挂载的 HTTP 边界；未构造策略或缺少原入口时返回配置错误。
func (policy *HTTPCORS) Middleware(next http.Handler) (http.Handler, error) {
	if policy == nil || len(policy.origins) == 0 || nilResourceValue(next) {
		return nil, ErrHTTPCORS
	}
	return http.HandlerFunc(func(output http.ResponseWriter, request *http.Request) {
		origins := request.Header.Values("Origin")
		origin, allowedOrigin := policy.allowedOrigin(origins)
		requestedMethods := request.Header.Values("Access-Control-Request-Method")
		if request.Method == http.MethodOptions && len(requestedMethods) != 0 {
			// 预检只交付浏览器许可。准入裁决在认证之前完成，拒绝时无许可头且不触发业务。
			policy.preflight(output, requestedMethods, request.Header.Values("Access-Control-Request-Headers"), origin, allowedOrigin)
			return
		}
		if len(origins) == 0 {
			next.ServeHTTP(output, request)
			return
		}
		_, allowedMethod := policy.methods[request.Method]
		writer := &httpHeaderPolicyWriter{
			ResponseWriter: output,
			apply: func(header http.Header) {
				header.Add("Vary", "Origin")
				if allowedOrigin && allowedMethod {
					policy.setOrigin(header, origin)
				}
			},
		}
		next.ServeHTTP(writer.responseWriter(), request)
		writer.prepare()
	}), nil
}

// allowedOrigin 裁决唯一且可公开的原始请求来源。
//
// 业务作用：让浏览器许可绑定单值来源，拒绝歧义或不能安全回显的值。
// 参数说明:
//   - values：入站 Origin 头的原始值集合。
//
// 返回：允许回显的原文本及 true，来源缺席、重复或未授权时返回 false。
func (policy *HTTPCORS) allowedOrigin(values []string) (string, bool) {
	if len(values) != 1 {
		return "", false
	}
	origin := values[0]
	for _, ch := range []byte(origin) {
		if (ch < ' ' && ch != '\t') || ch >= 0x7f {
			return "", false
		}
	}
	_, allowed := policy.origins[origin]
	return origin, allowed || policy.wildcard
}

// preflight 只为达到完整预检约束的组合发布浏览器许可。
//
// 业务作用：缓存保留来源、方法和头名单的边界，未经许可的浏览器请求得到缺少许可头的空响应。
// 参数说明:
//   - output：本次预检的真实 HTTP 出口。
//   - methods：原请求的预检方法头，必须为单值。
//   - headers：原请求声明的可选头名单，不允许多行值。
//   - origin：经过来源裁决的原文本。
//   - allowedOrigin：来源是否已获准。
//
// 返回：发送空 204。只有获准的请求追加允许头和缓存秒数。
func (policy *HTTPCORS) preflight(output http.ResponseWriter, methods, headers []string, origin string, allowedOrigin bool) {
	header := output.Header()
	header.Add("Vary", "Origin")
	header.Add("Vary", "Access-Control-Request-Method")
	header.Add("Vary", "Access-Control-Request-Headers")
	if allowedOrigin && len(methods) == 1 && policy.preflightAllowed(methods[0], headers) {
		policy.setOrigin(header, origin)
		header.Set("Access-Control-Allow-Methods", policy.methodsValue)
		header.Set("Access-Control-Allow-Headers", policy.headersValue)
		header.Set("Access-Control-Max-Age", policy.maxAge)
	}
	output.WriteHeader(http.StatusNoContent)
}

// preflightAllowed 验证同一来源所请求的方法与全部头名。
//
// 业务作用：部分获准也不足以授予整次预检权限，方法大小写与头名大小写分别按 HTTP 语义裁决。
// 参数说明:
//   - method：浏览器请求的原方法单值。
//   - headers：浏览器可选的一行逗号分隔头名。
//
// 返回：原方法及每一个请求头均在白名单时为 true。
func (policy *HTTPCORS) preflightAllowed(method string, headers []string) bool {
	if _, allowed := policy.methods[method]; !allowed || len(headers) > 1 {
		return false
	}
	if len(headers) == 0 {
		return true
	}
	for value := range strings.SplitSeq(headers[0], ",") {
		name := strings.TrimSpace(value)
		// 必须先验证原头名，再做大小写折叠；Unicode 不允许归一成受信 HTTP 标识。
		if !httpguts.ValidHeaderFieldName(name) {
			return false
		}
		if _, allowed := policy.headers[strings.ToLower(name)]; !allowed {
			return false
		}
	}
	return true
}

// setOrigin 写入已获准的来源和可选浏览器凭据。
//
// 业务作用：允许策略在最终状态前回显原来源，通配规则也使用同一个路径。
// 参数说明:
//   - header：原 HTTP 响应头。
//   - origin：已经通过当前来源门禁的原文本。
//
// 返回：写入许可头，保留下游未被策略覆盖的字段。
func (policy *HTTPCORS) setOrigin(header http.Header, origin string) {
	header.Set("Access-Control-Allow-Origin", origin)
	if policy.credentials {
		header.Set("Access-Control-Allow-Credentials", "true")
	}
}
