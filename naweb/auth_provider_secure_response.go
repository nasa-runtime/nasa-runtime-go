package naweb

import (
	"context"
	"net/http"
)

type authCryptoShortCircuitKey struct{}

// checkEncryptedResponsePolicy 复验加密身份短路所使用的原路由声明。
//
// 业务作用：只有明确固定租户的响应加密端点才能处理独立身份短路，防止借旧主体挑选其它租户的密钥。
// 参数说明:
//   - route：原端点声明的现代密码方向与固定租户。
//
// 返回：普通身份路由或具有完整加密资格时为 nil，否则拒绝准备。
func (binding *AuthBinding) checkEncryptedResponsePolicy(route *ModernCryptoRoute) error {
	if binding.route.AllowEncryptedShortCircuit && (route == nil || !route.EncryptResponse || route.FixedTenant == "") {
		return ErrAuthProviderPolicy
	}
	return nil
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
