package napp

import (
	"context"

	oauth "nasa/nauth-oauth"
)

// discoverKeys 业务作用：只在原应用准备时发现一次固定公钥地址，真实发现责任关闭后才允许取钥。
// 参数说明：
// - ctx：发现、实际关闭与首次取钥共享的原启动额度。
// 返回：原issuer与host权限完整验证的JWKS地址；失败无部分资源，已取得客户端始终留给组件排干。
func (o *oauthComponent) discoverKeys(ctx context.Context) (string, error) {
	source := o.options.Refresh.Source
	client, err := oauth.NewMetadataClient(o.options.Policy.ExpectedIssuer, o.options.MetadataURI, oauth.MetadataOptions{
		Timeout:          source.Timeout,
		MaxResponseBytes: source.MaxResponseBytes,
		AllowedHosts:     source.AllowedHosts,
		MaxInFlight:      1,
		RootCAs:          source.RootCAs,
	})
	if err != nil {
		return "", ErrOAuthComponent
	}
	// 原生TLS与日志都可能异常或停顿；先保存真实owner，停止与交接共用控制锁。
	o.mu.Lock()
	o.metadata.Store(client)
	stopped := o.stopped
	o.mu.Unlock()
	if stopped {
		client.StopAdmission()
		return "", ErrOAuthComponent
	}
	fetched, err := client.Fetch(ctx)
	if err != nil {
		return "", ErrOAuthComponent
	}
	document, err := fetched.Metadata()
	if err != nil {
		return "", ErrOAuthComponent
	}
	// 发现的实际Read、Close及终态日志先退出，再构造固定取钥owner；不能以拿到文本代替网络责任结束。
	if err := client.Wait(ctx); err != nil {
		return "", ErrOAuthComponent
	}
	if ctx.Err() != nil {
		return "", ErrOAuthComponent
	}
	applicationLogger.InfoContext(ctx, "OAuth metadata source resolved", "operation", "oauth_metadata_resolved", "owner_id", o.application.Load().id)
	return document.JWKSURI, nil
}
