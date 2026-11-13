package napp

import (
	"context"

	oauth "nasa/nauth-oauth"
)

// installVerifier 业务作用：把原验证停止域交给组件，与停止同锁复验，防止准备交接越过已发布保护。
// 参数说明：
// - verifier：本组件新取得的独立校验器，不交付给外部取得停止权。
// 返回：绑定原应用停止通知并保存的校验器；已经停止则先撤销该域并拒绝后续发布，不执行IO。
func (o *oauthComponent) installVerifier(verifier *oauth.Verifier) (*oauth.Verifier, error) {
	bound, err := verifier.WithStopSignal(o.application.Load().Stopping())
	if err != nil {
		verifier.StopAdmission()
		return nil, ErrOAuthComponent
	}
	o.mu.Lock()
	o.verifier.Store(bound)
	stopped := o.stopped
	o.mu.Unlock()
	if stopped {
		bound.StopAdmission()
		return nil, ErrOAuthComponent
	}
	return bound, nil
}

// prepareStatic 业务作用：在原应用内准备固定公钥验证域，不伪造网络取得证据或创建刷新任务。
// 参数说明：
// - ctx：当前原准备预算。
// - scope：原准备对象，发布前须保持同一绑定。
// - directory：回调前固定的原目录。
// - resource：原资源登记权威。
// - gate：原应用共享门禁。
// 返回：完整策略、可选就绪及发布均成功才nil；部分准备的停止域始终由本组件撤销和排干。
func (o *oauthComponent) prepareStatic(ctx context.Context, scope *Scope, directory *directory, resource *resourceOwner, gate *Gate) error {
	verifier, err := oauth.NewVerifier(o.options.Keys, o.options.Policy)
	if err != nil {
		return ErrOAuthComponent
	}
	verifier, err = o.installVerifier(verifier)
	if err != nil {
		return err
	}
	if o.options.Readiness.registry != nil {
		// 静态材料只有完整准备事实，没有远程租约；不得给它生成假的公钥取得期限。
		if err := o.options.Readiness.Observe(DependencyReady, ReadinessHealthy); err != nil {
			return err
		}
	}
	applicationLogger.InfoContext(ctx, "OAuth static verification prepared", "operation", "oauth_static_prepared", "owner_id", o.application.Load().id)
	if ctx.Err() != nil || scope.directory != directory || scope.owner != resource || scope.gate != gate || verifier.Validate() != nil {
		return ErrOAuthComponent
	}
	return Provide[OAuthTokens](scope, OAuthTokensResource, applicationOAuthTokens{owner: o})
}
