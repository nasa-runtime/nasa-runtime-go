package naweb

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync/atomic"

	"github.com/go-chi/chi/v5"
	"nasa/internal/nawebscope"
	"nasa/naauthz"
	"nasa/nalog"
	"nasa/naopenapi"
)

var ErrAuthorizationInvalid = errors.New("naweb: invalid authorization boundary")
var authorizationWriteFault nalog.EventGate
var authorizationConfigFault nalog.EventGate

// RouteAdmission 在认证和路由授权通过后、读取业务正文前裁决额外准入。
// 返回 false 的提供方须完成本次拒绝响应；返回 true 表示继续原处理，且不得写响应或读取正文。
type RouteAdmission func(http.ResponseWriter, *http.Request) bool

// AuthorizedRoute 将固定HTTP描述与启动期受保护声明共同纳入覆盖目录。
type AuthorizedRoute struct {
	Route        Route
	Protected    bool
	Encrypted    bool
	Crypto       *ModernCryptoRoute
	LegacyAES    *LegacyAESRoute
	LegacyRSA    *LegacyRSARoute
	Bearer       *RouteBearerPolicy
	Auth         *AuthBinding
	Admission    RouteAdmission
	Interceptors []InterceptorBinding
}

type AuthorizationConfig struct {
	Routes            []AuthorizedRoute
	Policies          *naauthz.PolicyRegistry
	Unmatched         naauthz.UnmatchedRoutePolicy
	PolicyContextPath string
	ObjectAuthorizer  *naauthz.ObjectAuthorizationOwner
	Bearer            *BearerAuthenticator
	OpenAPI           *OpenAPIPlan
	Idempotency       *IdempotencyBinding
	ModernCrypto      *ModernCryptoRuntime
	Interceptors      *InterceptorPlan
}

// AuthorizedHandler 持有独立、不可变chi路由树；不会安装到外部router或启动监听器。
type AuthorizedHandler struct {
	state *authorizationState
}

type authorizationState struct {
	router            http.Handler
	routes            chi.Routes
	policies          naauthz.PolicyRegistry
	objects           *naauthz.ObjectAuthorizationOwner
	bearer            *BearerAuthenticator
	allowed           atomic.Uint64
	denied            atomic.Uint64
	observed          atomic.Uint64
	unmatchedDenied   atomic.Uint64
	faults            [3]nalog.EventGate
	documentation     *openAPIState
	cryptoMetrics     map[string]*cryptoRouteMetrics
	policyContextPath string
	routeInfo         []AuthorizedRouteInfo
}

type AuthorizationSnapshot struct {
	Allowed           uint64
	Denied            uint64
	UnmatchedObserved uint64
	UnmatchedDenied   uint64
	Generation        uint64
	Coverage          naauthz.CoverageAudit
}

type verifiedPrincipalKey struct{}
type requestSecurityKey struct{}

// ContextWithVerifiedPrincipal 业务作用：由受信认证层把已经验证的主体固定到请求，不从请求头解析或授予scope。
// 参数说明：
// - ctx：上游请求context，nil拒绝。
// - principal：上游已经核实的主体，nil代表匿名空scope，后续公开句柄重赋不改写该值。
// 返回：保存独立主体句柄的子context；调用方仍须验证token及其claims，不接受未验证数据直接进入该入口。
func ContextWithVerifiedPrincipal(ctx context.Context, principal *naauthz.Principal) (context.Context, error) {
	if ctx == nil {
		return nil, ErrAuthorizationInvalid
	}
	value := naauthz.Principal{}
	if principal != nil {
		value = *principal
	}
	return context.WithValue(ctx, verifiedPrincipalKey{}, value), nil
}

// VerifiedPrincipalFromContext 业务作用：读取认证层固定的原主体，缺席时保留匿名而非伪造认证身份。
// 参数说明：
// - ctx：本请求context，nil视为未交付主体。
// 返回：独立只读句柄及存在标志，重赋返回句柄不会改变后续读取。
func VerifiedPrincipalFromContext(ctx context.Context) (*naauthz.Principal, bool) {
	if ctx == nil {
		return &naauthz.Principal{}, false
	}
	value, exists := ctx.Value(verifiedPrincipalKey{}).(naauthz.Principal)
	return &value, exists
}

// SecurityFromContext 业务作用：把HTTP边界冻结的同请求路由与对象授权材料交付下游业务。
// 参数说明：
// - ctx：已经通过授权边界的请求context。
// 返回：独立安全句柄及存在标志；缺席不创建隐式放行快照，返回句柄重赋不改写原请求。
func SecurityFromContext(ctx context.Context) (*naauthz.RequestSecurityContext, bool) {
	if ctx == nil {
		return &naauthz.RequestSecurityContext{}, false
	}
	value, exists := ctx.Value(requestSecurityKey{}).(naauthz.RequestSecurityContext)
	return &value, exists
}

// NewAuthorizedHandler 业务作用：完整冻结静态路由、准备独立树并安装覆盖合同，通过后才交付可服务入口。
// 参数说明：
// - config：完整路由、原策略域、显式未命中政策及按需装配的认证、密码和文档资源；策略身份来自固定目录。
// 返回：独立handler；原目录、初始文档、覆盖或配置失败不交付半批入口，不修改外部router，不关闭借用资源。
func NewAuthorizedHandler(config AuthorizationConfig) (handler *AuthorizedHandler, err error) {
	defer func() {
		if err != nil || handler == nil {
			if decision := authorizationConfigFault.Failure(); decision.Emit {
				webLogger.Error("HTTP authorization boundary rejected", "operation", "authorization_prepare", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
			return
		}
		if decision := authorizationConfigFault.Recovery(); decision.Emit {
			webLogger.Info("HTTP authorization subsequent configuration accepted", "operation", "authorization_prepare_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		webLogger.Info("HTTP authorization boundary ready", "operation", "authorization_ready", "routes", len(config.Routes))
	}()
	if config.Policies == nil || len(config.Routes) > naauthz.MaxRoutes || !nawebscope.ValidMountPath(config.PolicyContextPath) {
		return nil, ErrAuthorizationInvalid
	}
	// 原登记域与对象owner先于媒体准备日志固定，宿主日志回调不能把本次装配改绑到新公开句柄。
	state := &authorizationState{
		policies:          *config.Policies,
		policyContextPath: config.PolicyContextPath,
	}
	if config.Bearer != nil {
		bearer := *config.Bearer
		if bearer.state == nil {
			return nil, ErrAuthenticationInvalid
		}
		state.bearer = &bearer
	}
	if config.ObjectAuthorizer != nil {
		objects := *config.ObjectAuthorizer
		state.objects = &objects
	}
	initial, err := state.policies.Snapshot()
	if err != nil {
		return nil, err
	}
	if _, err := naauthz.NewRequestSecurityContext(naauthz.SecurityContextConfig{
		Snapshot:         initial,
		ObjectAuthorizer: state.objects,
	}); err != nil {
		return nil, err
	}
	routes := make([]Route, len(config.Routes))
	protectedFlags := make([]bool, len(config.Routes))
	encryptedFlags := make([]bool, len(config.Routes))
	cryptoRoutes := make([]*ModernCryptoRoute, len(config.Routes))
	legacyRoutes := make([]*legacyCryptoRoute, len(config.Routes))
	bearerRoutes := make([]routeBearerBinding, len(config.Routes))
	authRoutes := make([]*AuthBinding, len(config.Routes))
	admissions := make([]RouteAdmission, len(config.Routes))
	endpointInterceptors := make([][]InterceptorBinding, len(config.Routes))
	var interceptorPlan *InterceptorPlan
	if config.Interceptors != nil {
		plan := *config.Interceptors
		interceptorPlan = &plan
	}
	var cryptoRuntime ModernCryptoRuntime
	if config.ModernCrypto != nil {
		cryptoRuntime = *config.ModernCrypto
	}
	for index, route := range config.Routes {
		routes[index], protectedFlags[index] = route.Route, route.Protected
		encryptedFlags[index] = route.Encrypted
		admissions[index] = route.Admission
		if len(route.Interceptors) > MaxRouteInterceptors {
			return nil, ErrInterceptorPlan
		}
		endpointInterceptors[index] = slices.Clone(route.Interceptors)
		if route.Auth != nil {
			// 受检的路由只使用一个身份来源，不能落回另一个可选 Bearer 认证器。
			if route.Bearer != nil || route.Auth.CheckRoute(route.Route.Method, route.Route.Path) != nil {
				return nil, ErrAuthProviderPolicy
			}
			if err := route.Auth.checkEncryptedResponsePolicy(route); err != nil {
				return nil, err
			}
			binding := *route.Auth
			authRoutes[index] = &binding
		}
		bearer, err := freezeRouteBearer(route.Bearer)
		if err != nil {
			return nil, err
		}
		bearerRoutes[index] = bearer
		legacy, err := freezeLegacyCryptoRoute(route)
		if err != nil {
			return nil, err
		}
		if legacy != nil {
			legacyRoutes[index] = legacy
			encryptedFlags[index] = true
		}
		if route.Crypto != nil {
			if cryptoRuntime.state == nil {
				return nil, ErrModernCryptoConfig
			}
			declaration := *route.Crypto
			cryptoRoutes[index] = &declaration
			encryptedFlags[index] = true
		}
	}
	routes, err = validateRoutes(routes)
	if err != nil {
		return nil, err
	}
	interceptorRoutes := make([]InterceptorRoute, len(routes))
	interceptors := make([]routeInterceptors, len(routes))
	for index, route := range routes {
		facts := interceptorRouteFacts(route, protectedFlags[index], bearerRoutes[index], authRoutes[index], cryptoRoutes[index], legacyRoutes[index])
		plan, err := interceptorPlan.effective(facts, endpointInterceptors[index])
		if err != nil {
			// 只要一条原静态路由失去合法拦截顺序，就不能交付部分授权树。
			return nil, err
		}
		if len(plan[InterceptorPlaintext]) != 0 && encryptedFlags[index] && cryptoRoutes[index] == nil && legacyRoutes[index] == nil {
			// 仅标记外部加密无法证明已经解密，不能向明文阶段移交原正文。
			return nil, ErrInterceptorPlan
		}
		interceptorRoutes[index], interceptors[index] = facts, plan
	}
	if config.OpenAPI != nil {
		plan := *config.OpenAPI
		// 文档只能绑定同一受检目录，不能用另一份方法、媒体或保护声明描述即将发布的业务树。
		if !plan.matches(routes, protectedFlags, cryptoRoutes, legacyRoutes, bearerRoutes, authRoutes) {
			return nil, ErrOpenAPIInvalid
		}
		state.documentation = plan.state
		// 在媒体准备日志和覆盖合同发布前完成文档生成，宿主日志不能再替换本次原schema或路由材料。
		if _, err := state.documentation.generate(initial, state.policyContextPath); err != nil {
			return nil, err
		}
	}
	coverage := naauthz.CoverageConfig{Unmatched: config.Unmatched}
	state.routeInfo = make([]AuthorizedRouteInfo, len(routes))
	for index, route := range routes {
		id := route.Method + " " + nawebscope.MountedPath(state.policyContextPath, route.Path)
		if len(id) > naauthz.MaxRouteIDBytes {
			return nil, ErrAuthorizationInvalid
		}
		coverage.Routes = append(coverage.Routes, id)
		if protectedFlags[index] {
			coverage.ProtectedRoutes = append(coverage.ProtectedRoutes, id)
		}
		metadata := AuthorizedRouteInfo{
			Method:       route.Method,
			Path:         route.Path,
			Consumes:     route.Consumes,
			Produces:     route.Produces,
			AuthRequired: protectedFlags[index] || bearerRoutes[index].declared == BearerRequired,
		}
		if auth := authRoutes[index]; auth != nil && auth.route.Requirement == AuthRequired {
			metadata.AuthRequired = true
		}
		if state.documentation != nil {
			documented := state.documentation.contracts[index]
			metadata.OperationID = documented.OperationID
			metadata.SuccessStatus = documented.SuccessStatus
			metadata.Streaming = documented.Streaming
		}
		state.routeInfo[index] = metadata
	}
	tree := chi.NewRouter()
	for index, route := range routes {
		policyID := coverage.Routes[index]
		relativeID := route.Method + " " + route.Path
		businessRoute := route
		legacy := legacyRoutes[index]
		if legacy != nil && !legacy.decryptRequest {
			// 明文媒体门禁由独立响应的外层承担，媒体拒绝不进入加密缓冲。
			businessRoute.Consumes = ""
		}
		handler, err := prepareRouteHandler(businessRoute)
		if err != nil {
			return nil, err
		}
		facts, routePlan := interceptorRoutes[index], interceptors[index]
		handler = routePlan.wrap(InterceptorPlaintext, facts, handler)
		auth := authRoutes[index]
		var bearer routeBearerBinding
		if auth == nil {
			bearer, err = bearerRoutes[index].resolve(state.bearer)
			if err != nil {
				return nil, err
			}
		}
		var cryptoMetric *cryptoRouteMetrics
		var secureAuthResponse http.Handler
		if declaration := cryptoRoutes[index]; declaration != nil {
			cryptoMetric = &cryptoRouteMetrics{
				protocol: modernCryptoProtocol,
				request:  true,
				response: declaration.EncryptResponse,
			}
			// 只在已授权链内打开密文，并将认证明文交给原媒体检查和业务。
			handler, err = cryptoRuntime.prepare(*declaration, route, cryptoMetric, handler)
			if err != nil {
				return nil, err
			}
		}
		if legacy != nil {
			cryptoMetric = &cryptoRouteMetrics{
				protocol: legacyCryptoProtocol,
				request:  legacy.decryptRequest,
				response: legacy.encryptResponse,
			}
			// 原授权通过后只执行静态声明的密码方向，业务不能探测或切换协议。
			handler, err = legacy.prepare(route, cryptoMetric, handler)
			if err != nil {
				return nil, err
			}
		}
		if cryptoMetric != nil {
			if auth != nil && auth.route.AllowEncryptedShortCircuit {
				// 保留本路由的实际密码入口，受控响应按原保护策略发布，不进入业务幂等。
				secureAuthResponse = handler
			}
			if state.cryptoMetrics == nil {
				state.cryptoMetrics = make(map[string]*cryptoRouteMetrics)
			}
			state.cryptoMetrics[relativeID] = cryptoMetric
		}
		if config.Idempotency != nil {
			handler = config.Idempotency.wrap(IdempotencyRoute{
				Method:    route.Method,
				Pattern:   route.Path,
				Encrypted: encryptedFlags[index],
			}, relativeID, handler)
		}
		if admission := admissions[index]; admission != nil {
			// 已认证的额外拒绝先于正文和幂等写入，避免被拒绝请求占用其它协议的状态。
			handler = admission.wrap(handler)
		}
		// 外层认证和授权先裁决，未放行请求不能占用同一身份的持久幂等记录。
		// 每个包装只持有受检的固定模板，扫描器路径及用户参数不能扩展策略身份或Observe状态。
		handler = state.wrap(policyID, bearer, handler)
		if auth != nil {
			handler, err = auth.middleware(handler, secureAuthResponse)
			if err != nil {
				return nil, err
			}
		}
		handler = routePlan.wrap(InterceptorAuth, facts, handler)
		if cryptoMetric != nil {
			handler = cryptoMetric.wrap(handler)
		}
		handler = routePlan.wrap(InterceptorEdge, facts, handler)
		tree.Method(route.Method, route.Path, handler)
	}
	// 独立路由树已经准备完成后复验并安装原登记域合同；未取得覆盖证据不得交付业务入口。
	if _, err := state.policies.InstallCoverage(coverage); err != nil {
		return nil, err
	}
	// 追踪先于认证、授权和幂等重放建立，拒绝或重放响应也使用本次请求自己的关联身份。
	state.routes = tree
	state.router = state.traceIngress(tree)
	return &AuthorizedHandler{state: state}, nil
}

// wrap 以原授权请求执行已冻结的附加准入。
//
// 业务作用：保持已有认证、幂等和密码执行的前后顺序，撤销迟到结果的业务资格。
// 参数说明:
//   - next：已经装配的幂等、密码和业务处理链。
//
// 返回：只在附加准入允许且原请求仍有效时调用后续链。
func (admission RouteAdmission) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if !admission(writer, request) {
			return
		}
		// 附加准入可能等待实际存储或日志，原请求到期后的允许不能开启后续操作。
		if authenticationContextEnded(request.Context()) {
			writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(writer, request)
	})
}

// OpenAPIDocument 业务作用：从本handler冻结的静态目录及一次原策略快照生成同代文档，不重新读取宿主路由输入。
// 参数说明: 无。
// 返回：完整独立文档及原策略代次；未启用、失效或预算拒绝时无部分结果，不将文档当作请求放行证据。
func (h *AuthorizedHandler) OpenAPIDocument() (document *naopenapi.Document, generation uint64, err error) {
	defer func() {
		if err != nil {
			if decision := openAPIGenerationFault.Failure(); decision.Emit {
				webLogger.Warn("HTTP OpenAPI generation rejected", "operation", "openapi_generate", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
			return
		}
		if decision := openAPIGenerationFault.Recovery(); decision.Emit {
			webLogger.Info("HTTP OpenAPI generation recovered", "operation", "openapi_generate_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		webLogger.Info("HTTP OpenAPI document generated", "operation", "openapi_generated", "policy_generation", generation)
	}()
	if h == nil || h.state == nil || h.state.documentation == nil {
		return nil, 0, ErrOpenAPIUnavailable
	}
	state := h.state
	view, err := state.policies.Snapshot()
	if err != nil {
		return nil, 0, ErrOpenAPIUnavailable
	}
	document, err = state.documentation.generate(view, state.policyContextPath)
	if err != nil {
		return nil, 0, err
	}
	return document, view.Generation(), nil
}

// ServeHTTP 业务作用：让独立chi树先匹配真实路由，再在该路由业务及媒体处理前执行固定身份授权。
// 参数说明：
// - writer：宿主响应出口，遵循net/http的单请求使用约定。
// - request：上游可已附带验证主体的HTTP请求。
// 返回：未匹配的404/405仍由chi处理；失效边界503，不启动监听器或绕过宿主准入。
func (h *AuthorizedHandler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if h == nil || h.state == nil || h.state.router == nil {
		writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
		return
	}
	state := h.state
	state.router.ServeHTTP(writer, request)
}

// TraceIngress 使用原授权目录关联宿主外层的请求治理链。
//
// 业务作用：让早期拒绝、预检与实际业务共用受检路由模板和一次服务端追踪。
// 参数说明:
//   - next：宿主挂载的 HTTP 入口，应继续交给当前授权目录处理业务。
//
// 返回：同一目录的追踪入口；没有实际目录或下游时返回配置错误。
func (h *AuthorizedHandler) TraceIngress(next http.Handler) (http.Handler, error) {
	if h == nil || h.state == nil || h.state.routes == nil || isNilHandler(next) {
		return nil, ErrAuthorizationInvalid
	}
	return h.state.traceIngress(next), nil
}

// traceIngress 为同一授权目录选取可公开的原路由模板。
//
// 业务作用：独立治理链和业务链共享追踪身份，原始请求路径不进入跨度名称。
// 参数说明:
//   - next：当前目录内或目录外的 HTTP 处理链。
//
// 返回：已经绑定同一目录模板的实际传播入口。
func (state *authorizationState) traceIngress(next http.Handler) http.Handler {
	return traceContextMiddleware(next, func(request *http.Request) string {
		return traceRouteTemplate(state.routes, request)
	})
}

// wrap 业务作用：为一个已审计路由固定身份并在同一请求帧上完成scope与未命中裁决。
// 参数说明：
// - routeID：本目录产生的固定METHOD模板。
// - bearer：与实际路由同代冻结的认证要求、条件及固定校验器。
// - next：已经准备的媒体及业务处理链。
// 返回：可选Bearer认证先完成，再固定策略、主体与对象owner并裁决；拒绝不调用媒体或业务。
func (s *authorizationState) wrap(routeID string, bearer routeBearerBinding, next http.Handler) http.Handler {
	var observed atomic.Bool
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		authenticated, ok := bearer.authenticate(writer, request, routeID)
		if !ok {
			return
		}
		request = authenticated
		view, err := s.policies.Snapshot()
		if err != nil {
			// 没有完整原帧时不能以空策略或Permit继续；先拒绝响应，再执行锁外诊断。
			writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
			s.observeFailure(0, "snapshot_unavailable")
			return
		}
		principal, _ := VerifiedPrincipalFromContext(request.Context())
		if request.Context().Err() != nil {
			writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
			s.observeFailure(2, "request_canceled")
			return
		}
		security, err := naauthz.NewRequestSecurityContext(naauthz.SecurityContextConfig{
			Principal:        principal,
			Snapshot:         view,
			ObjectAuthorizer: s.objects,
		})
		if err != nil {
			writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
			s.observeFailure(0, "security_unavailable")
			return
		}
		decision := security.DecideRoute(routeID)
		if !decision.Allowed {
			incrementAuthorization(&s.denied)
			if decision.Reason == naauthz.DenyUnmatchedRoute {
				incrementAuthorization(&s.unmatchedDenied)
			}
			// 先停止业务并提交固定拒绝，再记录漏配证据，日志不得改变访问门禁或展开scope。
			writeAuthorizationProblem(writer, http.StatusForbidden)
			if decision.Reason == naauthz.DenyUnmatchedRoute {
				s.observeFailure(1, "unmatched_denied")
			}
			return
		}
		incrementAuthorization(&s.allowed)
		if decision.Observed {
			incrementAuthorization(&s.observed)
			if observed.CompareAndSwap(false, true) {
				webLogger.Warn("HTTP authorization unmatched route observed", "operation", "authorization_observed")
			}
		}
		// 只有同请求裁决允许后才交付安全上下文，后续对象调用不再读取当前登记表。
		ctx := context.WithValue(request.Context(), requestSecurityKey{}, *security)
		// 同步Observe日志可能延后业务进入，原请求已经取消时不得在日志退出后启动新正文。
		if ctx.Err() != nil {
			writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
			s.observeFailure(2, "request_canceled")
			return
		}
		next.ServeHTTP(writer, request.WithContext(ctx))
	})
}

// Snapshot 业务作用：观察本边界累计裁决和当前完整覆盖帧，供固定域指标读取。
// 参数说明: 无。
// 返回：饱和累计计数及一次当前策略的同代覆盖；计数与当前帧独立读取，不声称是一个业务事务。
func (h *AuthorizedHandler) Snapshot() (AuthorizationSnapshot, error) {
	if h == nil || h.state == nil {
		return AuthorizationSnapshot{}, ErrAuthorizationInvalid
	}
	s := h.state
	view, err := s.policies.Snapshot()
	if err != nil {
		return AuthorizationSnapshot{}, err
	}
	coverage, installed := view.Coverage()
	if !installed {
		return AuthorizationSnapshot{}, ErrAuthorizationInvalid
	}
	return AuthorizationSnapshot{
		Allowed:           s.allowed.Load(),
		Denied:            s.denied.Load(),
		UnmatchedObserved: s.observed.Load(),
		UnmatchedDenied:   s.unmatchedDenied.Load(),
		Generation:        view.Generation(),
		Coverage:          coverage,
	}, nil
}

// incrementAuthorization 业务作用：使长期运行的授权计数保持单调，不在uint64耗尽后回绕。
// 参数说明：
// - counter：固定边界内的有限累计计数，不按任意请求名称创建。
// 返回：计数递增或在最大值饱和，不获得访问资格。
func incrementAuthorization(counter *atomic.Uint64) {
	for {
		current := counter.Load()
		if current == ^uint64(0) || counter.CompareAndSwap(current, current+1) {
			return
		}
	}
}

// observeFailure 业务作用：以固定三类来源记录授权帧失效、未命中拒绝与取消，不保存URL或主体历史。
// 参数说明：
// - index：零为帧失效，一为未命中拒绝，二为请求取消。
// - reason：组件固定原因词表，不接受外部错误正文。
// 返回：有限ERROR、WARN或取消INFO及抑制计数，不持授权控制锁，不改变已经完成的拒绝。
func (s *authorizationState) observeFailure(index int, reason string) {
	if decision := s.faults[index].Failure(); decision.Emit {
		if index == 0 {
			webLogger.Error("HTTP authorization state unavailable", "operation", "authorization_rejected", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		} else if index == 1 {
			webLogger.Warn("HTTP authorization unmatched route denied", "operation", "authorization_rejected", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		} else {
			webLogger.Info("HTTP authorization request canceled", "operation", "authorization_rejected", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}

// writeAuthorizationProblem 业务作用：对拒绝和失效状态输出固定HTTP问题响应，避免暴露身份、scope或对象存在性。
// 参数说明：
// - writer：当前响应出口，不缓冲或重试底层写入。
// - status：组件固定403或503状态。
// 返回：提交固定状态及正文，底层I/O期限仍由HTTP宿主管理。
func writeAuthorizationProblem(writer http.ResponseWriter, status int) {
	writer.Header().Set("Content-Type", "application/problem+json")
	writer.WriteHeader(status)
	var body string
	if status == http.StatusForbidden {
		body = `{"type":"about:blank","title":"Forbidden","status":403,"code":"forbidden"}`
	} else {
		body = `{"type":"about:blank","title":"Service Unavailable","status":503,"code":"authorization_unavailable"}`
	}
	n, err := writer.Write([]byte(body))
	if err != nil || n != len(body) {
		if decision := authorizationWriteFault.Failure(); decision.Emit {
			webLogger.Warn("HTTP authorization response write failed", "operation", "authorization_response", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := authorizationWriteFault.Recovery(); decision.Emit {
		webLogger.Info("HTTP authorization subsequent response written", "operation", "authorization_response_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// String 业务作用：默认格式化不展开固定路由、主体或策略材料。
// 参数说明: 无。
// 返回：固定类型摘要，不执行请求或读取当前策略。
func (h AuthorizedHandler) String() string {
	return "naweb.AuthorizedHandler"
}

// GoString 业务作用：详细格式化同样保持边界路由及策略材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (h AuthorizedHandler) GoString() string {
	return h.String()
}
