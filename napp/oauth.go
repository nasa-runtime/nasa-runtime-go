package napp

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
	oauth "nasa/nauth-oauth"
)

const OAuthTokensResource = "oauth_tokens"

var (
	ErrOAuthComponent       = errors.New("napp: OAuth component preparation failed")
	ErrOAuthComponentTask   = errors.New("napp: OAuth component task failed")
	oauthComponentPlanFault nalog.EventGate
)

// OAuthTokens 仅授予原有期域的token验证，不交付来源、轮换、停止或关闭权。
type OAuthTokens interface {
	// Validate 业务作用：让准备阶段确认原策略及当前有期材料完整，不用业务请求试探配置。
	// 参数说明: 无。
	// 返回：未停止且证据仍新鲜时nil；不开放应用业务，也不执行网络或验证token。
	Validate() error
	// VerifyAccessToken 业务作用：通过原应用共享准入并使用原有期公钥完成真实token验证。
	// 参数说明：
	// - token：完整原JWT，不从头部提示选择新来源。
	// - now：宿主可信token业务时钟，不能延长公钥真实单调期限。
	// 返回：原不可变验证事实；应用未就绪、停止或证据失效拒绝，实际验证退出前保留组件责任。
	VerifyAccessToken(token string, now time.Time) (*oauth.VerifiedToken, error)
}

type OAuthOptions struct {
	Name         string
	Dependencies []string
	Refresh      oauth.KeyRefresherOptions
	MetadataURI  string
	Keys         *oauth.KeySet
	Policy       oauth.TokenPolicy
	Readiness    ReadinessContributor
}

type oauthComponent struct {
	options        OAuthOptions
	prepared       atomic.Bool
	application    atomic.Pointer[Application]
	refresher      atomic.Pointer[oauth.KeyRefresher]
	metadata       atomic.Pointer[oauth.MetadataClient]
	verifier       atomic.Pointer[oauth.Verifier]
	monitorStarted atomic.Bool
	closeReported  atomic.Bool
	monitorDone    chan struct{}
	mu             sync.Mutex
	active         int
	stopped        bool
	metadataCancel context.CancelFunc
	idle           chan struct{}
}

type applicationOAuthTokens struct {
	owner *oauthComponent
}

// DefaultOAuthOptions 业务作用：提供显式远程OAuth组件名称、串行刷新预算与唯一算法声明。
// 参数说明: 无。
// 返回：auth组件及默认刷新，issuer、audience与三种来源之一仍须填写；不创建来源或就绪目录。
func DefaultOAuthOptions() OAuthOptions {
	return OAuthOptions{
		Name:    "auth",
		Refresh: oauth.DefaultKeyRefresherOptions(),
		Policy:  oauth.TokenPolicy{AllowedAlgorithms: []string{"RS256"}},
	}
}

// NewOAuthComponent 业务作用：冻结远程取钥与访问策略，形成只绑定一个原应用的验证、监督与排干责任。
// 参数说明：
// - options：组件名、有限依赖、唯一来源及策略；Keys、MetadataURI与Source.URI三选一，可选Readiness须属于同一原应用。
// 返回：Prepare完整准备后发布OAuthTokens最小资源；静态来源不联网，构造无任务、不隐式启用HTTP或YAML。
func NewOAuthComponent(options OAuthOptions) (component Component, err error) {
	defer func() {
		if err != nil {
			if event := oauthComponentPlanFault.Failure(); event.Emit {
				applicationLogger.Warn("OAuth component declaration rejected", "operation", "oauth_component_plan", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
			}
		} else if event := oauthComponentPlanFault.Recovery(); event.Emit {
			applicationLogger.Info("OAuth component declaration accepted", "operation", "oauth_component_plan_recovered", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
	}()
	refresh := options.Refresh
	sources := 0
	if options.Keys != nil {
		sources++
	}
	if refresh.Source.URI != "" {
		sources++
	}
	if options.MetadataURI != "" {
		sources++
		// 发现与取钥共用同一网络权限及限额，当前预检的真实地址是固定发现入口。
		refresh.Source.URI = options.MetadataURI
	}
	// 来源必须唯一；不能用另一合法来源掩盖并存材料或无法确认的实际验签权威。
	if sources != 1 || !validResourceName(options.Name) || len(options.Dependencies) > 1024 || oauth.ValidateTokenPolicy(options.Policy) != nil {
		return Component{}, ErrOAuthComponent
	}
	if options.Keys != nil {
		keys := *options.Keys
		if _, err := oauth.NewVerifier(&keys, options.Policy); err != nil {
			return Component{}, ErrOAuthComponent
		}
		options.Keys = &keys
	} else if oauth.ValidateKeyRefresherOptions(refresh) != nil {
		return Component{}, ErrOAuthComponent
	}
	dependencies := make([]string, len(options.Dependencies))
	seen := make(map[string]struct{}, len(dependencies))
	for index, dependency := range options.Dependencies {
		if !validResourceName(dependency) || dependency == options.Name {
			return Component{}, ErrResourceDependency
		}
		if _, exists := seen[dependency]; exists {
			return Component{}, ErrResourceDependency
		}
		seen[dependency] = struct{}{}
		dependencies[index] = strings.Clone(dependency)
	}
	options.Name = strings.Clone(options.Name)
	options.Dependencies = dependencies
	options.Policy.ExpectedIssuer = strings.Clone(options.Policy.ExpectedIssuer)
	options.Policy.ExpectedAudience = strings.Clone(options.Policy.ExpectedAudience)
	options.Policy.AllowedAlgorithms = append([]string{}, options.Policy.AllowedAlgorithms...)
	options.Refresh.Source.URI = strings.Clone(options.Refresh.Source.URI)
	options.MetadataURI = strings.Clone(options.MetadataURI)
	hosts := make([]string, len(options.Refresh.Source.AllowedHosts))
	for index, host := range options.Refresh.Source.AllowedHosts {
		hosts[index] = strings.Clone(host)
	}
	options.Refresh.Source.AllowedHosts = hosts
	if options.Refresh.Source.RootCAs != nil {
		options.Refresh.Source.RootCAs = options.Refresh.Source.RootCAs.Clone()
	}
	if err := validOAuthReadiness(options.Readiness, options.Name, 0); err != nil {
		return Component{}, err
	}
	owner := &oauthComponent{
		options:     options,
		monitorDone: make(chan struct{}),
		idle:        make(chan struct{}),
	}
	return Component{
		Name:          options.Name,
		Dependencies:  append([]string{}, dependencies...),
		Prepare:       owner.prepare,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
	}, nil
}

// prepare 业务作用：取得原应用停止权威并先接管实际取钥责任，完整首拉、策略和就绪证据通过后再发布资源。
// 参数说明：
// - ctx：原应用启动预算，不保留为运行期请求context。
// - scope：原组件准备作用域，拒绝复制或跨应用替代。
// 返回：完整受检资源发布才成功；部分准备、目录或日志失败仍由原组件停止并排干已经取得的owner。
func (o *oauthComponent) prepare(ctx context.Context, scope *Scope) error {
	if scope == nil || scope.directory == nil || scope.owner == nil || scope.gate == nil || ctx == nil {
		return ErrResourceInvalid
	}
	directory, resource, gate := scope.directory, scope.owner, scope.gate
	application := directory.application
	if application == nil || application.gate != gate || application.id != directory.applicationID || resource.prepareScope != scope || scope.name != o.options.Name {
		return ErrResourceInvalid
	}
	if !o.prepared.CompareAndSwap(false, true) {
		// 描述只能取得一个应用代际，后来应用准备失败不能停止仍运行的原来源和校验器。
		return ErrResourceRegistrationClosed
	}
	o.application.Store(application)
	done := make(chan struct{})
	var result error
	// 单个受理准备责任等待真实辅助栈退出，外部日志Goexit不能终止应用启动栈或遗失startupDone。
	go func() {
		defer close(done)
		normal := false
		defer func() {
			_ = recover()
			if !normal {
				if verifier := o.verifier.Load(); verifier != nil {
					verifier.StopAdmission()
				}
				if refresher := o.refresher.Load(); refresher != nil {
					refresher.StopAdmission()
				}
				if metadata := o.metadata.Load(); metadata != nil {
					metadata.StopAdmission()
				}
				result = ErrOAuthComponent
			}
		}()
		result = o.prepareResources(ctx, scope, directory, resource, gate)
		normal = true
	}()
	<-done
	return result
}

// prepareResources 业务作用：在唯一原准备责任内取得来源、初始资格及就绪证据，再登记监督并发布最小资源。
// 参数说明：
// - ctx：原应用启动预算。
// - scope：原准备对象，发布前复验其原绑定未被改写。
// - directory：进入任何回调前固定的原目录。
// - resource：原准备资源owner。
// - gate：原应用共享门禁。
// 返回：原输入绑定及完整取钥准备均通过才成功；异常由外层收敛，真实辅助栈退出前不解除准备责任。
func (o *oauthComponent) prepareResources(ctx context.Context, scope *Scope, directory *directory, resource *resourceOwner, gate *Gate) error {
	application := o.application.Load()
	if !validResourceScope(scope) {
		return ErrResourceInvalid
	}
	if err := validOAuthReadiness(o.options.Readiness, o.options.Name, application.id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.options.Keys != nil {
		return o.prepareStatic(ctx, scope, directory, resource, gate)
	}
	refresh := o.options.Refresh
	if o.options.MetadataURI != "" {
		// 单次发现、实际关闭与首份公钥共用一个启动额度，不能逐阶段重新取得完整超时。
		budget, cancel := context.WithTimeout(ctx, refresh.Source.Timeout)
		defer cancel()
		o.mu.Lock()
		if o.stopped {
			o.mu.Unlock()
			return ErrOAuthComponent
		}
		o.metadataCancel = cancel
		o.mu.Unlock()
		defer func() {
			o.mu.Lock()
			o.metadataCancel = nil
			o.mu.Unlock()
		}()
		ctx = budget
		uri, err := o.discoverKeys(ctx)
		if err != nil {
			return err
		}
		refresh.Source.URI = uri
	}
	refresher, err := oauth.NewKeyRefresher(refresh)
	if err != nil {
		return ErrOAuthComponent
	}
	// 首拉、外部TLS约束和同步观测可能失败；先保存实际owner，后续任何拒绝仍有唯一回收责任。
	o.mu.Lock()
	o.refresher.Store(refresher)
	stopped := o.stopped
	o.mu.Unlock()
	if stopped {
		// owner交接与停止同锁复验，先停止原信任再尝试首拉，避免停止窗口留下未登记来源。
		refresher.StopAdmission()
		return ErrOAuthComponent
	}
	if err := refresher.Start(ctx); err != nil {
		return ErrOAuthComponent
	}
	verifier, err := refresher.Verifier(o.options.Policy)
	if err != nil {
		return ErrOAuthComponent
	}
	verifier, err = o.installVerifier(verifier)
	if err != nil {
		return err
	}
	view, _ := refresher.Snapshot()
	// 首拉后仍须复验原owner资格，关键任务已撤权时不能再发布就绪证据或半份验证资源。
	if !view.Running || !view.Freshness.Fresh {
		return ErrOAuthComponent
	}
	if err := o.observeReadiness(view); err != nil {
		return err
	}
	// 监督责任先登记再启动，目录发布或其日志异常也不能丢失关键任务实际退出的跟踪。
	o.monitorStarted.Store(true)
	go o.monitor(view.Freshness.Generation)
	if ctx.Err() != nil || scope.directory != directory || scope.owner != resource || scope.gate != gate {
		return ErrOAuthComponent
	}
	return Provide[OAuthTokens](scope, OAuthTokensResource, applicationOAuthTokens{owner: o})
}

// validOAuthReadiness 业务作用：核对贡献项的固定组件身份与原应用归属，拒绝借用别项或跨代健康权威。
// 参数说明：
// - contributor：可选原贡献者，零值表示不装配动态就绪。
// - component：当前固定组件名称。
// - applicationID：Prepare时必须匹配的原应用编号，构造时为零仅检查声明。
// 返回：固定项与归属完整时nil；不发布新项、不触发观测或扩展目录。
func validOAuthReadiness(contributor ReadinessContributor, component string, applicationID uint64) error {
	registry := contributor.registry
	if registry == nil {
		if contributor.index != 0 {
			return ErrReadinessPlan
		}
		return nil
	}
	if registry.mu == nil || contributor.index < 0 {
		return ErrReadinessPlan
	}
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	if contributor.index >= len(registry.entries) || registry.entries[contributor.index].definition.Component != component {
		return ErrReadinessPlan
	}
	// 预声明不等于已绑定本代应用；未Attach或其它应用的贡献者不能授权当前来源。
	if applicationID != 0 && registry.applicationID != applicationID {
		return ErrReadinessBound
	}
	return nil
}

// Validate 业务作用：在准备阶段核对原访问策略和当前有期材料，不把元数据完整性当作业务开放。
// 参数说明: 无。
// 返回：原应用未停止且材料仍新鲜时nil；不执行网络、请求准入或token验证。
func (v applicationOAuthTokens) Validate() error {
	o := v.owner
	o.mu.Lock()
	stopped := o.stopped
	o.mu.Unlock()
	if stopped || o.stopping() {
		return ErrClosed
	}
	verifier := o.verifier.Load()
	if verifier == nil {
		return ErrNotReady
	}
	return verifier.Validate()
}

// VerifyAccessToken 业务作用：在原应用共享Gate登记真实验证责任，离开短锁后执行有期密码学校验。
// 参数说明：
// - token：原始完整JWT，错误与默认诊断不展开其正文。
// - now：调用方可信token时钟，公钥期限仍由原组件真实单调时钟核对。
// 返回：只有原应用已开放且全部验证通过才交付事实；原请求完整退出前不解除组件依赖责任。
func (v applicationOAuthTokens) VerifyAccessToken(token string, now time.Time) (*oauth.VerifiedToken, error) {
	o := v.owner
	application := o.application.Load()
	if application == nil {
		return nil, ErrNotReady
	}
	if err := application.gate.Admit(func() error {
		o.mu.Lock()
		defer o.mu.Unlock()
		if o.stopped {
			return ErrClosed
		}
		o.active++
		return nil
	}); err != nil {
		return nil, err
	}
	defer o.finishVerify()
	verifier := o.verifier.Load()
	if verifier == nil {
		return nil, ErrNotReady
	}
	return verifier.VerifyAccessToken(token, now)
}

// String 业务作用：默认格式化不展开原组件来源、token策略或就绪权威。
// 参数说明: 无。
// 返回：固定最小资源摘要。
func (v applicationOAuthTokens) String() string {
	return "napp.OAuthTokens"
}

// GoString 业务作用：详细格式化同样保留原应用与来源配置私有。
// 参数说明: 无。
// 返回：固定最小资源摘要。
func (v applicationOAuthTokens) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不隐式遍历验证资源的原owner。
// 参数说明: 无。
// 返回：固定摘要，不执行验证或网络。
func (v applicationOAuthTokens) LogValue() slog.Value {
	return slog.StringValue(v.String())
}
