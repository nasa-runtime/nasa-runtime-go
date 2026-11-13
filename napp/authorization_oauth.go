package napp

import (
	"context"
	"time"

	oauth "nasa/nauth-oauth"
	"nasa/naweb"
)

type applicationAccessTokenProvider struct {
	handle Handle[OAuthTokens]
}

// VerifyAccessToken 业务作用：在原应用OAuth资源的真实借用中验证当前输入，不把资源调用完成等同于认证成功。
// 参数说明：
// - ctx：本次原HTTP预算，取消不能提前归还仍在执行的资源。
// - token：认证器取得的完整原JWT。
// - now：认证器本次原单调验证时刻，不另取业务时钟。
// 返回：原候选及固定失败；资源正文、defer和终态日志全部退出后才返回，后续仍须复验输入与交付资格。
func (p applicationAccessTokenProvider) VerifyAccessToken(ctx context.Context, token string, now time.Time) (*oauth.VerifiedToken, error) {
	var result *oauth.VerifiedToken
	var verificationErr error
	err := p.handle.Use(ctx, func(provider OAuthTokens) error {
		candidate, err := provider.VerifyAccessToken(token, now)
		if err != nil || candidate == nil {
			// 凭据拒绝属于认证结局，借用本身已正常完成；不让资源层检查任意外部错误链或升级普通401。
			verificationErr = naweb.ErrBearerProviderUnavailable
			return nil
		}
		result = candidate
		return nil
	})
	if err != nil || verificationErr != nil {
		return nil, naweb.ErrBearerProviderUnavailable
	}
	return result, nil
}
