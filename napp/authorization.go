package napp

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nasa/internal/nawebscope"
	"nasa/naauthz"
	"nasa/naidempotency"
	"nasa/nalog"
	"nasa/natelemetry"
	"nasa/naweb"
)

const AuthorizationHTTPResource = "authorization_http"

var authorizationPlanFault nalog.EventGate
var ErrAuthorizationComponent = errors.New("napp: authorization component preparation failed")
var ErrHTTPUnmatchedPolicy = errors.New("napp: inconsistent HTTP unmatched route policy")

// AuthorizationOptions 固定静态路由、策略及端点密码运行时，OAuth 与对象 provider 从声明的直接依赖借用。
type AuthorizationOptions struct {
	Name              string
	Dependencies      []string
	Routes            []naweb.AuthorizedRoute
	Policies          *naauthz.PolicyRegistry
	Unmatched         naauthz.UnmatchedRoutePolicy
	PolicyContextPath string
	Bearer            *naweb.BearerAuthenticator
	OpenAPI           *naweb.OpenAPIPlan
	ModernCrypto      *naweb.ModernCryptoRuntime
	CryptoMetrics     *AuthorizationCryptoMetricsOptions
	HTTPGovernance    *HTTPGovernanceOptions
	// MetricsScrape 绑定同一启动快照中的 Web 抓取路由。
	MetricsScrape             *MetricsScrapePlan
	DiscoveryEligibilityOwner string
	Interceptors              *naweb.InterceptorPlan
	OAuthProviderOwner        string
	OAuthProviderResource     string
	OAuthMaxInFlight          int
	ObjectProviderOwner       string
	ObjectProviderResource    string
	ObjectTimeout             time.Duration
	ObjectMaxInFlight         int
	IdempotencyStore          naidempotency.IdempotencyStore
}

type authorizationComponent struct {
	options            AuthorizationOptions
	governance         *authorizationHTTPGovernance
	metrics            *authorizationHTTPMetrics
	bearerConditions   bool
	boundPolicyContext bool
	cryptoRoutes       []naweb.ModernCryptoRoute
	mapping            atomic.Pointer[authorizationMappingMonitor]
	prepared           atomic.Bool
	app                atomic.Pointer[Application]
	gate               atomic.Pointer[Gate]
	endpoint           atomic.Pointer[authorizationHTTPEndpoint]
	objects            atomic.Pointer[naauthz.ObjectAuthorizationOwner]
	mu                 sync.Mutex
	active             int
	stopped            bool
	idle               chan struct{}
}

type authorizationHTTPEndpoint struct {
	entry   http.Handler
	catalog *naweb.AuthorizedHandler
}

type managedAuthorizationRoute struct {
	owner *authorizationComponent
}

type authorizationRequestScope struct {
	owner *authorizationComponent
	open  bool
}

type applicationObjectAuthorizer struct {
	handle Handle[naauthz.ObjectAuthorizer]
}

// NewAuthorizationComponent 业务作用：冻结授权声明并接入应用准备、共享准入、真实请求及对象调用排干。
// 参数说明：
// - options：原路由、策略与 OpenAPI，以及按需声明的端点密码、指标范围、OAuth、对象授权、幂等及注册资格依赖。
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
	if !validResourceName(options.Name) || options.Policies == nil || len(options.Routes) > naauthz.MaxRoutes {
		return Component{}, ErrResourceInvalid
	}
	// 同一未命中裁决先于路由覆盖和资源发布收敛，冲突不能被另一声明静默覆盖。
	options.Unmatched, err = resolveHTTPUnmatchedPolicy(options.Unmatched, options.HTTPGovernance)
	if err != nil {
		return Component{}, err
	}
	boundPolicyContext := options.PolicyContextPath != ""
	if options.HTTPGovernance != nil && options.HTTPGovernance.policyContextPath != nil {
		path := *options.HTTPGovernance.policyContextPath
		// 同代文件与显式宿主的路径只能共用一个策略身份，避免用旧模板审计新监听。
		if boundPolicyContext && options.PolicyContextPath != path {
			return Component{}, ErrHTTPServerMount
		}
		options.PolicyContextPath = path
		boundPolicyContext = true
	}
	if !nawebscope.ValidMountPath(options.PolicyContextPath) {
		return Component{}, ErrHTTPServerMount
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
	options.Routes = append([]naweb.AuthorizedRoute{}, options.Routes...)
	if options.Interceptors != nil {
		plan := *options.Interceptors
		options.Interceptors = &plan
	}
	usesModernCrypto := false
	var cryptoRoutes []naweb.ModernCryptoRoute
	usesLegacyCrypto := false
	bearerConditions := false
	for index := range options.Routes {
		interceptors := options.Routes[index].Interceptors
		if len(interceptors) > naweb.MaxRouteInterceptors {
			return Component{}, naweb.ErrInterceptorPlan
		}
		options.Routes[index].Interceptors = append([]naweb.InterceptorBinding(nil), interceptors...)
		if declared := options.Routes[index].Auth; declared != nil {
			route := options.Routes[index].Route
			// 准备和实际调用沿用原路由已审核的身份来源，宿主重赋句柄不能替换它。
			if options.Routes[index].Bearer != nil || declared.CheckRoute(route.Method, route.Path) != nil {
				return Component{}, naweb.ErrAuthProviderPolicy
			}
			binding := *declared
			options.Routes[index].Auth = &binding
		}
		if declared := options.Routes[index].Bearer; declared != nil {
			// 先固定路由专用认证器和条件，实际业务不能沿用宿主随后替换的身份来源。
			bearer := *declared
			if bearer.Authenticator != nil {
				provider := *bearer.Authenticator
				bearer.Authenticator = &provider
			}
			if bearer.Condition != nil {
				bearerConditions = true
				condition := *bearer.Condition
				bearer.Condition = &condition
			}
			options.Routes[index].Bearer = &bearer
		}
		if declared := options.Routes[index].LegacyAES; declared != nil {
			usesLegacyCrypto = true
			if declared.Runtime == nil {
				return Component{}, naweb.ErrLegacyCryptoConfig
			}
			// 固定构造时的历史协议和容量所有者，启动后的路由不会使用重新赋值的调用方句柄。
			legacy := *declared
			runtime := *legacy.Runtime
			legacy.Runtime = &runtime
			if legacy.DisableHeader != nil {
				condition := *legacy.DisableHeader
				legacy.DisableHeader = &condition
			}
			options.Routes[index].LegacyAES = &legacy
		}
		if declared := options.Routes[index].LegacyRSA; declared != nil {
			usesLegacyCrypto = true
			if declared.Runtime == nil {
				return Component{}, naweb.ErrLegacyCryptoConfig
			}
			// 在宿主可重新赋值原声明前保留已审核的具体 RSA 能力和容量所有者。
			legacy := *declared
			runtime := *legacy.Runtime
			legacy.Runtime = &runtime
			if legacy.DisableHeader != nil {
				condition := *legacy.DisableHeader
				legacy.DisableHeader = &condition
			}
			options.Routes[index].LegacyRSA = &legacy
		}
		if declared := options.Routes[index].Crypto; declared != nil {
			usesModernCrypto = true
			crypto := *declared
			options.Routes[index].Crypto = &crypto
			cryptoRoutes = append(cryptoRoutes, crypto)
		}
	}
	if usesModernCrypto {
		if options.ModernCrypto == nil {
			return Component{}, ErrAuthorizationComponent
		}
		// 保留原运行时的密码额度与占位域，启动日志或宿主重赋变量不能迁移本组件。
		runtime := *options.ModernCrypto
		options.ModernCrypto = &runtime
	} else {
		options.ModernCrypto = nil
	}
	if options.CryptoMetrics != nil {
		if (!usesModernCrypto && !usesLegacyCrypto) || len(options.CryptoMetrics.RouteIDs) > len(options.Routes) {
			return Component{}, ErrAuthorizationComponent
		}
		options.CryptoMetrics = &AuthorizationCryptoMetricsOptions{
			RouteIDs: append([]string(nil), options.CryptoMetrics.RouteIDs...),
		}
	}
	if options.OpenAPI != nil {
		plan := *options.OpenAPI
		// 声明阶段只复验原计划身份与静态事实，不能提前安装原策略覆盖或把准备当作应用Ready。
		if err := plan.CheckRoutes(options.Routes); err != nil {
			return Component{}, err
		}
		options.OpenAPI = &plan
	}
	options.Name = strings.Clone(options.Name)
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
			seen[options.OAuthProviderOwner] = struct{}{}
		}
	} else if options.OAuthProviderResource != "" || options.OAuthMaxInFlight != 0 {
		return Component{}, ErrResourceInvalid
	}
	governance, err := newAuthorizationHTTPGovernance(options.HTTPGovernance)
	if err != nil {
		return Component{}, err
	}
	if governance != nil && governance.health {
		for _, route := range options.Routes {
			if reservedHealthPath(route.Route.Path) {
				// 探针在业务治理之外占有精确模板，启动时拒绝业务声明争抢同一地址。
				return Component{}, ErrHTTPHealthRoute
			}
		}
	}
	if options.DiscoveryEligibilityOwner != "" {
		if !validResourceName(options.DiscoveryEligibilityOwner) || options.DiscoveryEligibilityOwner == options.Name {
			return Component{}, ErrDiscoveryEligibility
		}
		for _, route := range options.Routes {
			if intersectsDiscoveryEligibility(route.Route.Path) {
				// 独立资格探针保留整个路径前缀，业务模板也不能替注册中心决定本地资格。
				return Component{}, ErrHTTPDiscoveryRoute
			}
		}
		if _, exists := seen[options.DiscoveryEligibilityOwner]; !exists {
			if len(dependencies) == 1024 {
				return Component{}, ErrResourceCapacity
			}
			dependencies = append(dependencies, options.DiscoveryEligibilityOwner)
		}
	}
	metricsRoute, err := freezeHTTPMetricsRoute(options.MetricsScrape, options.Routes,
		governance != nil && governance.health, options.DiscoveryEligibilityOwner != "")
	if err != nil {
		return Component{}, err
	}
	options.HTTPGovernance = nil
	options.MetricsScrape = nil
	owner := &authorizationComponent{
		options:            options,
		governance:         governance,
		metrics:            metricsRoute,
		bearerConditions:   bearerConditions,
		boundPolicyContext: boundPolicyContext,
		cryptoRoutes:       cryptoRoutes,
		idle:               make(chan struct{}),
	}
	return Component{
		Name:              options.Name,
		Dependencies:      dependencies,
		Prepare:           owner.prepare,
		Start:             owner.start,
		StopAdmission:     owner.stop,
		Drain:             owner.drain,
		httpAuthorization: owner,
	}, nil
}

// resolveHTTPUnmatchedPolicy 冻结受管授权入口的未命中裁决。
//
// 业务作用：对账宿主注入与同代文件授权；双源分歧会阻断组装，防止放行未被实际策略覆盖的受保护路由。
// 参数说明:
//   - injected：宿主明确提供的策略，零表示未注入。
//   - governance：原治理选项；仅同代文件计划携带第二来源的事实。
//
// 返回：唯一或一致的策略。文件装配且两处均无声明时为 permit，纯宿主装配缺少明确策略时拒绝。
func resolveHTTPUnmatchedPolicy(injected naauthz.UnmatchedRoutePolicy, governance *HTTPGovernanceOptions) (naauthz.UnmatchedRoutePolicy, error) {
	if injected > naauthz.UnmatchedDeny {
		return 0, ErrResourceInvalid
	}
	if governance == nil || governance.configuredUnmatched == nil {
		if injected == 0 {
			return 0, ErrResourceInvalid
		}
		return injected, nil
	}
	configured := *governance.configuredUnmatched
	if configured != 0 {
		if injected != 0 && injected != configured {
			return 0, ErrHTTPUnmatchedPolicy
		}
		return configured, nil
	}
	if injected != 0 {
		return injected, nil
	}
	return naauthz.UnmatchedPermit, nil
}

// prepare 业务作用：固定原应用，实际检查密码占位来源并完成原 HTTP、授权及文档合同后才发布最小资源。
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
	o.app.Store(scope.directory.application)
	if err := ctx.Err(); err != nil {
		return err
	}
	if runtime := o.options.ModernCrypto; runtime != nil {
		// 在授权覆盖和入口发布前确认密钥与重放权威，避免启动时已经无法服务的密码路由获得接流资格。
		if o.governance != nil {
			if err := runtime.CheckActiveRouteKeys(o.cryptoRoutes); err != nil {
				return ErrAuthorizationComponent
			}
		}
		if err := runtime.Readiness(ctx); err != nil {
			applicationLogger.Error("HTTP crypto replay store unavailable", "operation", "authorization_crypto_prepare")
			return ErrAuthorizationComponent
		}
		if err := ctx.Err(); err != nil {
			return err
		}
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
	idempotency := scope.directory.authorizationIdempotency()
	if o.options.IdempotencyStore != nil {
		// 在接流和命名初始化器之前安装显式存储，后续 default 请求若冲突则整组准备失败。
		if err := idempotency.Install(o.options.IdempotencyStore); err != nil {
			return err
		}
	}
	handler, err := naweb.NewAuthorizedHandler(naweb.AuthorizationConfig{
		Routes:            o.options.Routes,
		Policies:          o.options.Policies,
		Unmatched:         o.options.Unmatched,
		PolicyContextPath: o.options.PolicyContextPath,
		ObjectAuthorizer:  o.objects.Load(),
		Bearer:            bearer,
		OpenAPI:           o.options.OpenAPI,
		Idempotency:       idempotency,
		ModernCrypto:      o.options.ModernCrypto,
		Interceptors:      o.options.Interceptors,
	})
	if err != nil {
		return ErrAuthorizationComponent
	}
	var scoped http.Handler = handler
	if o.metrics != nil {
		// 指标只接受原抓取认证，仍通过同一入口的期限、并发、关联和安全头。
		scoped = applicationHTTPMetrics{
			metrics:  o.metrics,
			business: scoped,
		}
	}
	if owner := o.options.DiscoveryEligibilityOwner; owner != "" {
		source, err := o.discoveryEligibility(ctx, scope, owner)
		if err != nil {
			return err
		}
		// 探针沿同一治理入口，取得的只是原应用本地资格，独立于业务认证和远端登记结果。
		scoped = applicationHTTPDiscovery{source: source, business: scoped}
	}
	if o.governance != nil && o.governance.health {
		// 框架探针避开路由认证与业务准入，沿同一入口的关联和全局并发保护。
		scoped = applicationHTTPHealth{app: o.app.Load(), business: scoped}
	}
	entry, err := o.governance.bind(handler, scoped)
	if err != nil {
		return err
	}
	if observation := o.options.CryptoMetrics; observation != nil {
		if err := publishAuthorizationCryptoMetrics(ctx, scope, handler, observation.RouteIDs); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.governance != nil {
		if err := o.prepareMappingMonitor(scope); err != nil {
			return err
		}
	}
	// 同批交付已审核的文档目录和最终治理入口，应用开启共享准入之前不对外接流。
	o.endpoint.Store(&authorizationHTTPEndpoint{
		entry:   entry,
		catalog: handler,
	})
	if err := Provide[http.Handler](scope, AuthorizationHTTPResource, managedAuthorizationRoute{owner: o}); err != nil {
		return err
	}
	if o.options.OpenAPI != nil {
		return Provide[OpenAPIDocuments](scope, OpenAPIDocumentResource, managedOpenAPIDocuments{owner: o})
	}
	return nil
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

// stop 业务作用：在共享Gate撤权后撤销HTTP、文档、对象调用和新映射探测，保留全部原实际执行责任。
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
	if monitor := o.mapping.Load(); monitor != nil {
		// 停机先撤销新探测，旧探测及同步日志继续由同一组件排干。
		monitor.cancel()
	}
	if objects := o.objects.Load(); objects != nil {
		objects.StopAdmission()
	}
}

// drain 业务作用：等待映射复验、HTTP、文档与身份回调实际退出，再等待对象 provider 及其日志，保护依赖关闭顺序。
// 参数说明：
// - ctx：首次停止确定的应用共享预算，失败重试不延长原调用。
// 返回：所有责任真实退出才nil；观察超时保留组件及provider依赖，不关闭借用provider。
func (o *authorizationComponent) drain(ctx context.Context) error {
	if !o.stopping() {
		return nil
	}
	o.stop()
	if monitor := o.mapping.Load(); monitor != nil && monitor.started.Load() {
		if err := waitHTTPCompletion(ctx, monitor.done); err != nil {
			return err
		}
	}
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
	if o.isFrameworkProbe(request.URL.EscapedPath()) {
		if endpoint := o.endpoint.Load(); endpoint != nil {
			// 摘流后仍允许观察就绪；不向该请求授予业务依赖或目录访问权。
			if request.Method != http.MethodGet && request.Method != http.MethodHead {
				// 保留探针的原方法目录，浏览器预检在处理器外短路时也沿用 Allow。
				writer.Header().Set("Allow", "GET,HEAD")
			}
			endpoint.entry.ServeHTTP(writer, request)
			return
		}
	}
	if err := o.beginCall(); err != nil {
		http.Error(writer, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	finish := o.finishRequest
	if o.bearerConditions {
		// 从本次已受理 HTTP 派生回调责任，禁止已退出的请求继续登记工作。
		scope := &authorizationRequestScope{
			owner: o,
			open:  true,
		}
		finish = scope.finish
		request = request.WithContext(nawebscope.WithBearerCondition(request.Context(), scope.retainCondition))
	}
	defer finish()
	endpoint := o.endpoint.Load()
	if endpoint == nil {
		http.Error(writer, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	if app := o.app.Load(); app != nil {
		if telemetry, err := lookupRegisteredInitializerHandle[*Telemetry](app.directory, TelemetryInitializer, telemetryRuntimeResource); err == nil {
			// HTTP 已接纳的责任覆盖处理与跨度完成，应用先排干这些请求再关闭遥测初始化器。
			request = request.WithContext(natelemetry.WithSpanRecorder(request.Context(), telemetry.value.Recorder()))
		}
	}
	endpoint.entry.ServeHTTP(writer, request)
}

// isFrameworkProbe 业务作用：只识别由原授权组件实际保留的框架探针，防止抢占业务门禁。
// 参数说明：
// - path：已移除实际监听挂载前缀的转义路径。
// 返回：本授权组件独占该探针路径时为 true，无托管授权目录时为 false。
func (o *authorizationComponent) isFrameworkProbe(path string) bool {
	if o == nil {
		return false
	}
	if o.governance != nil && o.governance.health && reservedHealthPath(path) {
		return true
	}
	_, discovery := discoveryEligibilityParameter(path)
	return o.options.DiscoveryEligibilityOwner != "" && discovery
}

// beginCall 业务作用：把HTTP与文档实际调用统一登记到原共享准入和组件责任，不在控制锁内执行正文或日志。
// 参数说明: 无。
// 返回：已Ready且未停止时累计一次责任；未绑定、未就绪或已关闭拒绝，成功调用方必须defer归还。
func (o *authorizationComponent) beginCall() error {
	gate := o.gate.Load()
	if gate == nil {
		return ErrNotReady
	}
	return gate.Admit(func() error {
		o.mu.Lock()
		defer o.mu.Unlock()
		if o.stopped {
			return ErrClosed
		}
		o.active++
		return nil
	})
}

// finishRequest 业务作用：在真实HTTP或文档调用栈与全部defer退出后归还原责任，停止后最后调用发布idle。
// 参数说明: 无。
// 返回：受理计数减一；不以客户端取消或调用者等待超时提前归还。
func (o *authorizationComponent) finishRequest() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.finishCallLocked()
}

// retainCondition 为本次已接纳 HTTP 的条件登记一份实际工作责任。
//
// 业务作用：超时响应可以结束原 HTTP 请求，回调须持续占用应用及其依赖直至实际退出。
// 参数说明: 无。
// 返回：本次回调唯一的释放函数；原 HTTP 已退出时返回 nil 并拒绝新工作。
func (scope *authorizationRequestScope) retainCondition() func() {
	owner := scope.owner
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if !scope.open {
		return nil
	}
	// 此时原请求仍在计数中，退役中的应用只继续承担当时已接纳请求派生的回调。
	owner.active++
	return owner.finishRequest
}

// finish 退役原 HTTP 请求的条件登记权并释放父责任。
//
// 业务作用：保证最后一个责任公布排干时，旧请求上下文不能再增加回调计数。
// 参数说明: 无。
// 返回：关闭原请求的登记权；已经登记的每个回调继续自行归还原责任。
func (scope *authorizationRequestScope) finish() {
	owner := scope.owner
	owner.mu.Lock()
	defer owner.mu.Unlock()
	scope.open = false
	owner.finishCallLocked()
}

// finishCallLocked 归还一个已经退出的原应用调用责任。
//
// 业务作用：最后一个责任退出时才确认允许关闭组件依赖。
// 参数说明: 无。
// 返回：在持有 owner.mu 时递减一次计数，停止后的最后一个责任关闭排干通知。
func (o *authorizationComponent) finishCallLocked() {
	o.active--
	if o.stopped && o.active == 0 {
		close(o.idle)
	}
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
