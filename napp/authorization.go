package napp

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nasa/naauthz"
	"nasa/nalog"
	"nasa/naweb"
)

const AuthorizationHTTPResource = "authorization_http"

var authorizationPlanFault nalog.EventGate
var ErrAuthorizationComponent = errors.New("napp: authorization component preparation failed")

// AuthorizationOptions 固定静态路由及策略域，OAuth与对象provider仅从明确声明的直接依赖资源借用。
type AuthorizationOptions struct {
	Name                   string
	Dependencies           []string
	Routes                 []naweb.AuthorizedRoute
	Policies               *naauthz.PolicyRegistry
	Unmatched              naauthz.UnmatchedRoutePolicy
	Bearer                 *naweb.BearerAuthenticator
	OAuthProviderOwner     string
	OAuthProviderResource  string
	OAuthMaxInFlight       int
	ObjectProviderOwner    string
	ObjectProviderResource string
	ObjectTimeout          time.Duration
	ObjectMaxInFlight      int
}

type authorizationComponent struct {
	options  AuthorizationOptions
	prepared atomic.Bool
	gate     atomic.Pointer[Gate]
	handler  atomic.Pointer[naweb.AuthorizedHandler]
	objects  atomic.Pointer[naauthz.ObjectAuthorizationOwner]
	mu       sync.Mutex
	active   int
	stopped  bool
	idle     chan struct{}
}

type managedAuthorizationRoute struct {
	owner *authorizationComponent
}

type applicationObjectAuthorizer struct {
	handle Handle[naauthz.ObjectAuthorizer]
}

// NewAuthorizationComponent 业务作用：冻结授权声明并接入应用准备、共享准入、真实请求及对象调用排干。
// 参数说明：
// - options：独立组件名、完整静态路由及原策略；OAuth验证与对象授权分别指定原provider资源和有界预算。
// 返回：Prepare发布最小http.Handler资源的单应用组件；构造不执行provider或安装覆盖合同，不拥有provider关闭权。
func NewAuthorizationComponent(options AuthorizationOptions) (component Component, err error) {
	defer func() {
		if err != nil {
			if event := authorizationPlanFault.Failure(); event.Emit {
				applicationLogger.Warn("authorization component declaration rejected", "operation", "authorization_component_plan", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
			}
		} else if event := authorizationPlanFault.Recovery(); event.Emit {
			applicationLogger.Info("authorization component declaration accepted", "operation", "authorization_component_plan_recovered", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
	}()
	if !validResourceName(options.Name) || options.Policies == nil || len(options.Routes) > naauthz.MaxRoutes || options.Unmatched < naauthz.UnmatchedPermit || options.Unmatched > naauthz.UnmatchedDeny {
		return Component{}, ErrResourceInvalid
	}
	registry := *options.Policies
	if _, err := registry.Snapshot(); err != nil {
		return Component{}, err
	}
	options.Policies = &registry
	if options.Bearer != nil {
		bearer := *options.Bearer
		if _, err := bearer.Snapshot(); err != nil {
			return Component{}, err
		}
		options.Bearer = &bearer
	}
	options.Name = strings.Clone(options.Name)
	options.Routes = append([]naweb.AuthorizedRoute{}, options.Routes...)
	if len(options.Dependencies) > 1024 {
		return Component{}, ErrResourceCapacity
	}
	dependencies := make([]string, 0, len(options.Dependencies)+2)
	seen := make(map[string]struct{}, len(options.Dependencies))
	for _, dependency := range options.Dependencies {
		if !validResourceName(dependency) || dependency == options.Name {
			return Component{}, ErrResourceDependency
		}
		if _, exists := seen[dependency]; exists {
			return Component{}, ErrResourceDependency
		}
		seen[dependency] = struct{}{}
		dependencies = append(dependencies, strings.Clone(dependency))
	}
	if options.ObjectProviderOwner != "" {
		if !validResourceName(options.ObjectProviderOwner) || !validResourceName(options.ObjectProviderResource) || options.ObjectProviderOwner == options.Name || options.ObjectTimeout <= 0 || options.ObjectMaxInFlight <= 0 || options.ObjectMaxInFlight > naauthz.MaxObjectExecutions {
			return Component{}, ErrResourceInvalid
		}
		options.ObjectProviderOwner = strings.Clone(options.ObjectProviderOwner)
		options.ObjectProviderResource = strings.Clone(options.ObjectProviderResource)
		if _, exists := seen[options.ObjectProviderOwner]; !exists {
			if len(dependencies) == 1024 {
				return Component{}, ErrResourceCapacity
			}
			dependencies = append(dependencies, options.ObjectProviderOwner)
			seen[options.ObjectProviderOwner] = struct{}{}
		}
	} else if options.ObjectProviderResource != "" || options.ObjectTimeout != 0 || options.ObjectMaxInFlight != 0 {
		return Component{}, ErrResourceInvalid
	}
	if options.OAuthProviderOwner != "" {
		// 两个认证来源不能同时取得同一路由的信任权威，必须在声明期明确选择唯一接线。
		if options.Bearer != nil || !validResourceName(options.OAuthProviderOwner) || !validResourceName(options.OAuthProviderResource) || options.OAuthProviderOwner == options.Name || options.OAuthMaxInFlight <= 0 || options.OAuthMaxInFlight > naweb.MaxBearerProviderCalls {
			return Component{}, ErrResourceInvalid
		}
		options.OAuthProviderOwner = strings.Clone(options.OAuthProviderOwner)
		options.OAuthProviderResource = strings.Clone(options.OAuthProviderResource)
		if _, exists := seen[options.OAuthProviderOwner]; !exists {
			if len(dependencies) == 1024 {
				return Component{}, ErrResourceCapacity
			}
			dependencies = append(dependencies, options.OAuthProviderOwner)
		}
	} else if options.OAuthProviderResource != "" || options.OAuthMaxInFlight != 0 {
		return Component{}, ErrResourceInvalid
	}
	owner := &authorizationComponent{
		options: options,
		idle:    make(chan struct{}),
	}
	return Component{
		Name:          options.Name,
		Dependencies:  dependencies,
		Prepare:       owner.prepare,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
	}, nil
}

// prepare 业务作用：固定原应用，按原直接依赖绑定OAuth与对象验证并完成HTTP覆盖后才发布最小路由资源。
// 参数说明：
// - ctx：原启动预算，不能保存为运行期请求context。
// - scope：原应用准备作用域，资源来源必须是显式直接依赖。
// 返回：完整准备和发布才成功；取得的对象域在任何后续失败时仍由本组件停止和排干。
func (o *authorizationComponent) prepare(ctx context.Context, scope *Scope) error {
	if !validResourceScope(scope) || ctx == nil {
		return ErrResourceInvalid
	}
	if !o.prepared.CompareAndSwap(false, true) {
		// 已绑定描述不能取得第二应用身份，否则后来失败回收可能撤销仍运行的原应用。
		return ErrResourceRegistrationClosed
	}
	o.gate.Store(scope.gate)
	if err := ctx.Err(); err != nil {
		return err
	}
	bearer := o.options.Bearer
	if o.options.OAuthProviderOwner != "" {
		handle, err := Lookup[OAuthTokens](scope, o.options.OAuthProviderOwner, o.options.OAuthProviderResource)
		if err != nil {
			return err
		}
		// 只绑定原目录和最小接口；构造认证器不调用资源，真正请求必须保留同一Handle.Use直到日志退出。
		bearer, err = naweb.NewProviderBearerAuthenticator(naweb.BearerProviderOptions{
			Provider:    applicationAccessTokenProvider{handle: handle},
			MaxInFlight: o.options.OAuthMaxInFlight,
		})
		if err != nil {
			return ErrAuthorizationComponent
		}
	}
	if o.options.ObjectProviderOwner != "" {
		handle, err := Lookup[naauthz.ObjectAuthorizer](scope, o.options.ObjectProviderOwner, o.options.ObjectProviderResource)
		if err != nil {
			return err
		}
		objects, err := naauthz.NewObjectAuthorizationOwner(naauthz.ObjectAuthorizationConfig{
			Provider:    applicationObjectAuthorizer{handle: handle},
			Timeout:     o.options.ObjectTimeout,
			MaxInFlight: o.options.ObjectMaxInFlight,
		})
		if err != nil {
			return err
		}
		// 先接管实际执行责任，再准备路由及发布；覆盖、目录或日志失败不能遗失已取得owner。
		o.objects.Store(objects)
	}
	handler, err := naweb.NewAuthorizedHandler(naweb.AuthorizationConfig{
		Routes:           o.options.Routes,
		Policies:         o.options.Policies,
		Unmatched:        o.options.Unmatched,
		ObjectAuthorizer: o.objects.Load(),
		Bearer:           bearer,
	})
	if err != nil {
		return ErrAuthorizationComponent
	}
	o.handler.Store(handler)
	if err := ctx.Err(); err != nil {
		return err
	}
	return Provide[http.Handler](scope, AuthorizationHTTPResource, managedAuthorizationRoute{owner: o})
}

// stopping 业务作用：确认原应用已不可逆撤权，阻止同一描述在其它应用失败时跨域停止原资源。
// 参数说明: 无。
// 返回：仅原Gate存在且已经关闭时true，不按名称查找替代应用。
func (o *authorizationComponent) stopping() bool {
	gate := o.gate.Load()
	if gate == nil {
		return false
	}
	gate.mu.RLock()
	stopping := gate.closed
	gate.mu.RUnlock()
	return stopping
}

// stop 业务作用：在共享Gate撤权后无IO地停止HTTP与对象调用准入，保留全部原实际执行责任。
// 参数说明: 无。
// 返回：短内存操作完成；未绑定或仍开放的原应用不受其它清理调用影响。
func (o *authorizationComponent) stop() {
	if !o.stopping() {
		return
	}
	o.mu.Lock()
	if !o.stopped {
		o.stopped = true
		if o.active == 0 {
			close(o.idle)
		}
	}
	o.mu.Unlock()
	if objects := o.objects.Load(); objects != nil {
		objects.StopAdmission()
	}
}

// drain 业务作用：先等待HTTP真实正文与日志，再等待迟到对象provider及其日志，保护其依赖关闭顺序。
// 参数说明：
// - ctx：首次停止确定的应用共享预算，失败重试不延长原调用。
// 返回：两类责任都真实退出才nil；观察超时保留组件及provider依赖，不关闭借用provider。
func (o *authorizationComponent) drain(ctx context.Context) error {
	if !o.stopping() {
		return nil
	}
	o.stop()
	select {
	case <-o.idle:
	default:
		select {
		case <-o.idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if objects := o.objects.Load(); objects != nil {
		return objects.Wait(ctx)
	}
	return nil
}

// ServeHTTP 业务作用：通过原应用共享准入登记短本地责任，离开锁后才执行HTTP授权、媒体及业务。
// 参数说明：
// - writer：宿主响应出口，连接期限由HTTP server管理。
// - request：原请求及已经验证的主体context。
// 返回：未就绪、停止或失效时固定503；已受理请求连同全部defer和同步日志退出前保留组件依赖。
func (r managedAuthorizationRoute) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	o := r.owner
	gate := o.gate.Load()
	if gate == nil {
		http.Error(writer, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	err := gate.Admit(func() error {
		o.mu.Lock()
		defer o.mu.Unlock()
		if o.stopped {
			return ErrClosed
		}
		o.active++
		return nil
	})
	if err != nil {
		http.Error(writer, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	defer o.finishRequest()
	handler := o.handler.Load()
	if handler == nil {
		http.Error(writer, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	handler.ServeHTTP(writer, request)
}

// finishRequest 业务作用：在真实HTTP栈与全部defer退出后归还原责任，停止后最后请求发布idle。
// 参数说明: 无。
// 返回：受理计数减一；不以客户端取消或调用者等待超时提前归还。
func (o *authorizationComponent) finishRequest() {
	o.mu.Lock()
	o.active--
	if o.stopped && o.active == 0 {
		close(o.idle)
	}
	o.mu.Unlock()
}

// AuthorizeObject 业务作用：在原应用资源借用中调用原provider，实际正文和资源日志未结束前不归还依赖。
// 参数说明：
// - ctx：本次有界对象调用预算。
// - request：HTTP边界冻结的原主体、对象和路由代次。
// 返回：原明确裁决；任意provider错误先收敛到固定失败，资源层不会自动检查或格式化外部错误。
func (p applicationObjectAuthorizer) AuthorizeObject(ctx context.Context, request naauthz.ObjectAuthorizationRequest) (naauthz.ObjectDecision, error) {
	var decision naauthz.ObjectDecision
	err := p.handle.Use(ctx, func(provider naauthz.ObjectAuthorizer) error {
		result, err := provider.AuthorizeObject(ctx, request)
		if err != nil {
			return naauthz.ErrObjectProviderFailed
		}
		decision = result
		return nil
	})
	return decision, err
}
