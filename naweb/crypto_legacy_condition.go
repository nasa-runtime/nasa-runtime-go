package naweb

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"

	"golang.org/x/net/http/httpguts"
)

// LegacyDisableHeaderCondition 保存可信入口使用的固定头部名和匹配摘要。
type LegacyDisableHeaderCondition struct {
	state *legacyDisableHeaderState
}

type legacyDisableHeaderState struct {
	header string
	digest [sha256.Size]byte
}

type trustedCryptoIngressKey struct{}

// ContextWithTrustedCryptoIngress 记录宿主已验证的入口身份。
//
// 业务作用：将可信服务器代码的决定传给历史协议，网络请求头不能创建该证明。
// 参数说明:
//   - ctx：已在公网边界剥离伪造材料并通过宿主入口验证的请求上下文。
//
// 返回：返回附有进程内入口证明的新上下文；空上下文返回配置错误。
func ContextWithTrustedCryptoIngress(ctx context.Context) (context.Context, error) {
	if ctx == nil {
		return nil, ErrLegacyCryptoConfig
	}
	return context.WithValue(ctx, trustedCryptoIngressKey{}, true), nil
}

// NewLegacyDisableHeaderCondition 配置旧协议的可信入口明文条件。
//
// 业务作用：核对固定头名并保存摘要，避免原匹配值进入路由对象。
// 参数说明:
//   - header：公网入口必须剥离的头名，仅由已验证入口按需注入。
//   - secret：按精确字节核对的原值，长度为 1 至 256 字节。
//
// 返回：成功返回可安装到历史路由的条件，非法头名或长度返回配置错误。
func NewLegacyDisableHeaderCondition(header string, secret []byte) (*LegacyDisableHeaderCondition, error) {
	if len(header) == 0 || len(header) > 128 || !httpguts.ValidHeaderFieldName(header) ||
		len(secret) == 0 || len(secret) > 256 {
		return nil, ErrLegacyCryptoConfig
	}
	return &LegacyDisableHeaderCondition{
		state: &legacyDisableHeaderState{
			header: http.CanonicalHeaderKey(header),
			digest: sha256.Sum256(secret),
		},
	}, nil
}

// evaluate 判断可信条件是否为本次请求关闭已声明的两个加密方向。
//
// 业务作用：只有请求自身携带入口证明且匹配摘要时才允许兼容明文。
// 参数说明:
//   - request：已经通过原授权链的 HTTP 请求。
//
// 返回：缺头时保留原协议；匹配时返回剥离凭据的业务请求；有歧义、无可信入口或不匹配时拒绝。
func (condition *legacyDisableHeaderState) evaluate(request *http.Request) (*http.Request, error) {
	values, exists, err := metadataHeader(request.Header, condition.header, 1, 256)
	if err != nil || (exists && len(values) != 1) {
		return nil, ErrLegacyCryptoConfig
	}
	if !exists {
		return nil, nil
	}
	digest := sha256.Sum256([]byte(values[0]))
	trusted, _ := request.Context().Value(trustedCryptoIngressKey{}).(bool)
	// 网络字段的值与可信入口证明缺一不可，且拒绝时不会进入原业务或试解历史密钥。
	if matched := subtle.ConstantTimeCompare(digest[:], condition.digest[:]); !trusted || matched != 1 {
		return nil, ErrLegacyCryptoConfig
	}
	business := request.Clone(request.Context())
	for name := range business.Header {
		if strings.EqualFold(name, condition.header) {
			delete(business.Header, name)
		}
	}
	return business, nil
}
