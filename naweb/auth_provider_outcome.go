package naweb

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/net/http/httpguts"
	"nasa/naauthz"
)

var ErrAuthProviderPolicy = errors.New("naweb: invalid endpoint authentication policy")

// AuthRequirement 固定路由在实际验证之前的最大身份要求。
type AuthRequirement uint8

const (
	AuthPublic AuthRequirement = iota + 1
	AuthOptional
	AuthRequired
)

// AuthErrorKind 把 provider 的失败收敛到有限协议分类。
type AuthErrorKind uint8

const (
	AuthMissing AuthErrorKind = iota + 1
	AuthInvalid
	AuthDisabled
	AuthBackend
	AuthPolicy
)

// AuthError 只交付失败类型，不持有凭据或阶段细节。
type AuthError struct {
	Kind AuthErrorKind
}

// Error 交付固定的身份失败描述。
//
// 业务作用：由应用适配器返回可归类的失败，同时保持协议响应和日志脱敏。
// 参数说明: 无。
// 返回：无请求内容的稳定内部描述。
func (AuthError) Error() string {
	return "naweb: endpoint authentication failed"
}

// AuthErrorProfile 为静态路由选择身份失败的响应语义。
type AuthErrorProfile uint8

const (
	AuthStandardErrors AuthErrorProfile = iota
	AuthForeLegacyErrors
)

type authProviderDecision uint8

const (
	authProviderAuthenticated authProviderDecision = iota + 1
	authProviderAnonymous
	authProviderShortCircuit
)

const maxAuthShortResponseBytes = 64 << 10

// AuthOutcome 持有已验证身份、明确匿名或已经完成的结构化短路。
type AuthOutcome struct {
	decision        authProviderDecision
	principal       naauthz.Principal
	kind            string
	status          int
	headers         http.Header
	body            []byte
	encryptResponse bool
}

// Format 为身份结果提供不含主体和短路正文的格式化输出。
//
// 业务作用：防止常规记录展开本次身份材料和响应原文。
// 参数说明:
//   - output：宿主格式化输出端。
//   - verb：原格式动词，固定使用脱敏输出。
//
// 返回：写出固定类型。
func (outcome AuthOutcome) Format(output fmt.State, verb rune) {
	_, _ = io.WriteString(output, "naweb.AuthOutcome")
}

// NewAuthenticatedOutcome 固定当前 provider 已核实的业务主体。
//
// 业务作用：只有满足身份、租户和认证方式边界的结果才能进入授权与密码处理。
// 参数说明:
//   - principal：适配器独立核实并冻结的主体及其权限。
//   - kind：声明的有限认证方式标识。
//
// 返回：已认证决定；缺失、非法或超限身份返回固定策略错误。
func NewAuthenticatedOutcome(principal *naauthz.Principal, kind string) (AuthOutcome, error) {
	identity, hasIdentity := principal.AuthenticatedIdentity()
	tenant, hasTenant := principal.Tenant()
	if !hasIdentity || len(identity) > 256 || !hasTenant || strings.TrimSpace(tenant) == "" || len(tenant) > 128 || !validAuthProviderID(kind) {
		return AuthOutcome{}, AuthError{Kind: AuthPolicy}
	}
	return AuthOutcome{
		decision:  authProviderAuthenticated,
		principal: *principal,
		kind:      kind,
	}, nil
}

// AnonymousOutcome 明确证明本次请求没有身份。
//
// 业务作用：仅让允许匿名的静态路由继续；零值不会被解释为已经完成的验证。
// 参数说明: 无。
// 返回：明确的匿名结果。
func AnonymousOutcome() AuthOutcome {
	return AuthOutcome{decision: authProviderAnonymous}
}

// NewAuthShortCircuit 固定 provider 拟直接交付的明文身份响应。
//
// 业务作用：保留已经完整生成的账户或挑战结果，在进入授权、解密或业务前一次性结束请求。
// 参数说明:
//   - status：要公开的最终 HTTP 状态。
//   - header：有限的端到端响应字段，不接受传输控制或原内容编码。
//   - body：适配器已经完成的公开正文，最大 64 KiB。
//
// 返回：独立短路结果；非法状态、头或大小返回策略错误。
func NewAuthShortCircuit(status int, header http.Header, body []byte) (AuthOutcome, error) {
	return freezeAuthShortCircuit(status, header, body)
}

// NewEncryptedAuthShortCircuit 固定由同一原密码路由加密的身份短路响应。
//
// 业务作用：结构化正文只在原请求通过认证解密、重放检查和响应密钥验证后发布。
// 参数说明:
//   - status：原协议支持加密的最终 HTTP 状态。
//   - header：已确定的有限响应字段。
//   - body：最大 64 KiB 的结构化业务明文。
//
// 返回：独立短路结果；拒绝不支持的状态、空体、非法头或超限。原协议在封装前校验正文结构。
func NewEncryptedAuthShortCircuit(status int, header http.Header, body []byte) (AuthOutcome, error) {
	if !modernCryptoResponseStatusAllowed(status) || len(body) == 0 {
		return AuthOutcome{}, AuthError{Kind: AuthPolicy}
	}
	outcome, err := freezeAuthShortCircuit(status, header, body)
	if err != nil {
		return AuthOutcome{}, err
	}
	outcome.encryptResponse = true
	return outcome, nil
}

// freezeAuthShortCircuit 复制短路输出并限制外部通过头部改变传输。
//
// 业务作用：明文和加密短路共用报文大小与协议头限制。
// 参数说明:
//   - status：适配器决定的最终 HTTP 状态。
//   - header：准备的端到端报文字段。
//   - body：已经完整构造的正文。
//
// 返回：成功时持有独立头部与正文；超限、非法头或状态返回策略错误。
func freezeAuthShortCircuit(status int, header http.Header, body []byte) (AuthOutcome, error) {
	if status < 200 || status > 599 || len(body) > maxAuthShortResponseBytes ||
		len(header) > 32 || len(body) != 0 && (status == http.StatusNoContent || status == http.StatusResetContent || status == http.StatusNotModified) {
		return AuthOutcome{}, AuthError{Kind: AuthPolicy}
	}
	headerBytes := 8192
	headerValues := 64
	for name, values := range header {
		if !httpguts.ValidHeaderFieldName(name) || len(name) > headerBytes || len(values) > headerValues {
			return AuthOutcome{}, AuthError{Kind: AuthPolicy}
		}
		headerBytes -= len(name)
		headerValues -= len(values)
		switch strings.ToLower(name) {
		case "connection", "content-length", "content-encoding", "content-range", "keep-alive",
			"proxy-authenticate", "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade":
			return AuthOutcome{}, AuthError{Kind: AuthPolicy}
		}
		for _, value := range values {
			if len(value) > headerBytes || !httpguts.ValidHeaderFieldValue(value) {
				return AuthOutcome{}, AuthError{Kind: AuthPolicy}
			}
			headerBytes -= len(value)
		}
	}
	return AuthOutcome{
		decision: authProviderShortCircuit,
		status:   status,
		headers:  header.Clone(),
		body:     slices.Clone(body),
	}, nil
}

// writeShortCircuit 将当前适配器生成的完整结果交给同请求响应边界。
//
// 业务作用：仅向宿主已选定的明文或受控密码缓冲写入，避免身份结果被缓存和变换。
// 参数说明:
//   - output：原明文出口或用于完整封装的私有响应捕获器。
//
// 返回：写入固定状态与正文；不取得业务执行或额外响应的资格。
func (outcome AuthOutcome) writeShortCircuit(output http.ResponseWriter, _ *http.Request) {
	for name, values := range outcome.headers {
		for _, value := range values {
			output.Header().Add(name, value)
		}
	}
	writeAuthProviderResponse(output, outcome.status, outcome.body)
}

// writeAuthProviderProblem 交付本路由选择的固定身份失败响应。
//
// 业务作用：维持默认 HTTP 状态与 Fore 显式兼容状态，使凭据和未知原因都不进入公开正文。
// 参数说明:
//   - writer：本次实际 HTTP 出口。
//   - kind：已经被本边界归类的失败。
//   - profile：原启动时绑定的错误协议。
//
// 返回：发送固定 JSON 结构和禁缓存头。
func writeAuthProviderProblem(writer http.ResponseWriter, kind AuthErrorKind, profile AuthErrorProfile) {
	status, code, message := authFailureResponse(kind, profile)
	body := []byte(`{"code":` + code + `,"msg":"` + message + `"}`)
	header := writer.Header()
	header.Set("Content-Type", "application/json")
	writeAuthProviderResponse(writer, status, body)
}

// authFailureResponse 固定身份失败在线路上的状态和业务码。
//
// 业务作用：实际 HTTP 响应与已审核的 OpenAPI 使用同一 Fore 或默认失败合同。
// 参数说明:
//   - kind：认证链计算的有限失败类型。
//   - profile：本路由已审核的错误协议。
//
// 返回：固定状态、JSON 整数的文本和公开消息。
func authFailureResponse(kind AuthErrorKind, profile AuthErrorProfile) (int, string, string) {
	status, code, message := http.StatusServiceUnavailable, "1503", "身份认证失败"
	switch kind {
	case AuthMissing, AuthInvalid:
		status, code = http.StatusUnauthorized, "1401"
	case AuthDisabled:
		status, code = http.StatusForbidden, "1403"
	}
	if profile == AuthForeLegacyErrors {
		switch kind {
		case AuthMissing, AuthInvalid:
			status, code, message = http.StatusOK, "1000", "请先登录"
		case AuthDisabled:
			status, code, message = http.StatusOK, "400", "账户不可用"
		default:
			message = "身份服务暂不可用"
		}
	}
	return status, code, message
}

// writeAuthProviderResponse 提交固定身份响应的最终状态与公开正文。
//
// 业务作用：禁止代理和浏览器缓存依赖当前身份的短路或失败。
// 参数说明:
//   - writer：本次实际 HTTP 出口。
//   - status：由 provider 结果和静态错误 profile 裁决的最终状态。
//   - body：已经完成的公开正文。
//
// 返回：只发布当前响应；实际写入失败仍停止原路由。
func writeAuthProviderResponse(writer http.ResponseWriter, status int, body []byte) {
	header := writer.Header()
	replaceResponseHeader(header, "Cache-Control", "no-store, no-transform")
	header.Del("Content-Encoding")
	header.Del("Content-Length")
	if len(body) != 0 {
		header.Set("Content-Length", strconv.Itoa(len(body)))
	}
	writer.WriteHeader(status)
	if len(body) != 0 {
		_, _ = writer.Write(body)
	}
}
