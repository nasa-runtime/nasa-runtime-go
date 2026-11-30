package naweb

import (
	"context"
	"net/http"
)

type authCryptoShortCircuitKey struct{}

// checkEncryptedResponsePolicy 复验加密身份短路所使用的原路由声明。
//
// 业务作用：短路沿静态密码策略；现代协议明确固定租户，历史协议沿同路由受检的密钥运行时。
// 参数说明:
//   - route：原端点声明的密码协议与方向。
//
// 返回：普通身份路由或具有完整加密资格时为 nil，否则拒绝准备。
func (binding *AuthBinding) checkEncryptedResponsePolicy(route AuthorizedRoute) error {
	if !binding.route.AllowEncryptedShortCircuit {
		return nil
	}
	if modern := route.Crypto; modern != nil && modern.EncryptResponse && modern.FixedTenant != "" {
		return nil
	}
	if legacy := route.LegacyAES; legacy != nil && (legacy.EncryptResponse || legacy.ResponseOnly) {
		return nil
	}
	if legacy := route.LegacyRSA; legacy != nil && (legacy.EncryptResponse || legacy.ResponseOnly) {
		return nil
	}
	return ErrAuthProviderPolicy
}

// deliverEncryptedAuthShortCircuit 将受控结果派发给同一路由的实际密码处理。
//
// 业务作用：短路不能作为认证成功进入授权和业务；独立密码链仍须完成原请求证明和重放占位。
// 参数说明:
//   - secure：同一端点启动时审核的密码入口。
//   - output：本次实际 HTTP 出口。
//   - request：当前未读取原正文的请求。
//   - outcome：适配器已经冻结的原结构化报文。
//
// 返回：密码链交付安全封装或固定错误，不消费后续业务准入。
func deliverEncryptedAuthShortCircuit(secure http.Handler, output http.ResponseWriter, request *http.Request, outcome AuthOutcome) {
	request = withAnonymousAuthOutcome(request)
	ctx := context.WithValue(request.Context(), authCryptoShortCircuitKey{}, outcome)
	secure.ServeHTTP(output, request.WithContext(ctx))
}

// authCryptoResponse 取得同一匹配端点在认证阶段冻结的短路输出。
//
// 业务作用：只有本包已审核的密码入口能替换原业务，网络输入不创建该处理者。
// 参数说明:
//   - request：在原密码阶段中持续持有的实际请求。
//
// 返回：有已冻结短路时返回输出处理者，否则返回 nil 以保留业务路径。
func authCryptoResponse(request *http.Request) http.Handler {
	outcome, found := request.Context().Value(authCryptoShortCircuitKey{}).(AuthOutcome)
	if !found {
		return nil
	}
	return http.HandlerFunc(outcome.writeShortCircuit)
}
