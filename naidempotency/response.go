package naidempotency

import "strings"

const (
	MaxIdentityBytes = 1024
	MaxBodyBytes     = 1 << 20
	MaxHeaders       = 32
	MaxHeaderBytes   = 16 << 10
)

// validHeaderName 业务作用：只接受原样小写HTTP token，避免白名单经大小写或控制字符绕过。
// 参数说明：
// - name：已由宿主选择的header名称。
// 返回：非空合法token为true，不执行规范化。
func validHeaderName(name string) bool {
	if name == "" || len(name) > 128 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c)) {
			continue
		}
		return false
	}
	return true
}

// forbiddenHeader 业务作用：拒绝连接控制、认证凭据与独立于响应正文的传输长度，防止不安全重放。
// 参数说明：
// - name：已验证的小写名称。
// 返回：禁止进入白名单时true；其它header仍须宿主明确授权。
func forbiddenHeader(name string) bool {
	switch name {
	case "authorization", "proxy-authorization", "cookie", "set-cookie", "connection", "keep-alive", "proxy-connection", "transfer-encoding", "trailer", "te", "upgrade", "content-length":
		return true
	default:
		return false
	}
}

// responseSize 业务作用：在复制或改变记录前验证响应白名单、文本边界和有限保留大小。
// 参数说明：
// - response：尚未取得所有权的调用者响应。
// - limit：单个响应正文的固定字节上限。
// - headers：冻结的小写header白名单。
// 返回：受限逻辑字节数，非法响应返回ErrInvalidResponse，不改变原占位。
func responseSize(response StoredResponse, limit int, headers map[string]struct{}) (int64, error) {
	if response.Status < 200 || response.Status > 599 || len(response.Body) > limit || len(response.Headers) > MaxHeaders {
		return 0, ErrInvalidResponse
	}
	headerBytes := 0
	for _, header := range response.Headers {
		if _, ok := headers[header.Name]; !ok {
			return 0, ErrInvalidResponse
		}
		if len(header.Value) > MaxHeaderBytes-headerBytes-len(header.Name) {
			return 0, ErrInvalidResponse
		}
		headerBytes += len(header.Name) + len(header.Value)
		for i := range len(header.Value) {
			c := header.Value[i]
			if c != '\t' && (c < 32 || c >= 127) {
				return 0, ErrInvalidResponse
			}
		}
	}
	return int64(len(response.Body) + headerBytes), nil
}

// freezeHeaders 业务作用：冻结显式白名单并拒绝敏感或连接控制header，供不同存储共享同一重放策略。
// 参数说明：
// - allowed：最多32项、不同的小写token。
// 返回：独立私有map；非法名称、重复或禁止项返回ErrInvalid，不保留调用者slice。
func freezeHeaders(allowed []string) (map[string]struct{}, error) {
	if len(allowed) > MaxHeaders {
		return nil, ErrInvalid
	}
	headers := make(map[string]struct{}, len(allowed))
	for _, name := range allowed {
		if !validHeaderName(name) || forbiddenHeader(name) {
			return nil, ErrInvalid
		}
		if _, duplicate := headers[name]; duplicate {
			return nil, ErrInvalid
		}
		headers[strings.Clone(name)] = struct{}{}
	}
	return headers, nil
}

// cloneResponse 业务作用：隔离调用者输入和每次重放的可变字节，防止篡改已完成记录。
// 参数说明：
// - response：已经过容量与白名单验证的响应。
// 返回：正文和header字符串独立持有，保留重复header及原有顺序。
func cloneResponse(response StoredResponse) StoredResponse {
	result := StoredResponse{
		Status: response.Status,
		Body:   append([]byte(nil), response.Body...),
	}
	if response.Headers != nil {
		result.Headers = make([]StoredHeader, len(response.Headers))
		for i, header := range response.Headers {
			result.Headers[i] = StoredHeader{
				Name:  strings.Clone(header.Name),
				Value: strings.Clone(header.Value),
			}
		}
	}
	return result
}
