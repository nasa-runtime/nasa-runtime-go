package naweb

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/net/http/httpguts"
	"nasa/naauthz"
	"nasa/nalog"
)

const maxAuthProviders = 128

// AuthProvider 根据原路由中的有界请求视图验证身份，生命周期由注册它的宿主管理。
type AuthProvider func(context.Context, AuthInput) (AuthOutcome, error)

// AuthRoute 是绑定给一个已经匹配入口的身份合同。
type AuthRoute struct {
	RouteID                    string
	Method                     string
	ProviderID                 string
	ConditionID                string
	Requirement                AuthRequirement
	Errors                     AuthErrorProfile
	AllowEncryptedShortCircuit bool
}

// AuthProviderRegistration 指定固定 provider、其可读字段和实际运行上限。
type AuthProviderRegistration struct {
	ID               string
	Headers          []string
	CredentialHeader string
	MaxConcurrent    int
	Authenticate     AuthProvider
	Audit            func(AuthRoute) error
}

// AuthRuntimeOptions 声明完整身份目录和可选缺省来源。
type AuthRuntimeOptions struct {
	Providers         []AuthProviderRegistration
	Conditions        []AuthConditionRegistration
	DefaultProviderID string
}

// AuthRuntime 冻结非 Bearer 或应用自定义身份 provider 目录。
type AuthRuntime struct {
	providers         map[string]*authProviderState
	conditions        map[string]*authRequirementCondition
	defaultProviderID string
}

type authProviderState struct {
	headers          []string
	credentialHeader string
	slots            chan struct{}
	call             AuthProvider
	audit            func(AuthRoute) error
	failures         [3]nalog.EventGate
}

// AuthBinding 持有一个受检身份路由和同一实际 provider 的执行域。
type AuthBinding struct {
	route     AuthRoute
	provider  *authProviderState
	condition *authRequirementCondition
}

// AuthInput 是本次已匹配路由交给 provider 的只读视图。
type AuthInput struct {
	route   AuthRoute
	path    string
	trusted bool
	headers map[string][]string
}

type authContextKindKey struct{}

type authProviderResult struct {
	outcome  AuthOutcome
	kind     AuthErrorKind
	abnormal bool
}

// Route 交付本次调用匹配的静态身份路由。
//
// 业务作用：provider 只按启动审计过的标识选择业务规则，避免用原地址推断授权。
// 参数说明: 无。
// 返回：当前静态路由的独立值。
func (input AuthInput) Route() AuthRoute {
	return input.route
}

// Path 交付已由应用匹配的 URI 路径。
//
// 业务作用：对确切路径进行身份规则检查，查询与请求正文不参与本视图。
// 参数说明: 无。
// 返回：当前 URI 的原转义路径。
func (input AuthInput) Path() string {
	return input.path
}

// TrustedIngress 读取宿主为本请求确立的可信入口事实。
//
// 业务作用：允许认证条件根据已验证的连接来源收窄身份要求。
// 参数说明: 无。
// 返回：本请求由宿主授予可信入口时为 true，普通请求头不能设置该状态。
func (input AuthInput) TrustedIngress() bool {
	return input.trusted
}

// HeaderValues 读取 provider 被授权观察的一个请求头。
//
// 业务作用：固定头名列表限制凭据访问，适配器写入拷贝不会改变原请求头。
// 参数说明:
//   - name：启动时按 HTTP 头名规则声明的名称。
//
// 返回：本次原值的独立副本及存在性；缺席或未获准时均返回 false。
func (input AuthInput) HeaderValues(name string) ([]string, bool) {
	values, found := input.headers[http.CanonicalHeaderKey(name)]
	return slices.Clone(values), found
}

// Format 为身份请求视图提供不含原始输入的公开类型说明。
//
// 业务作用：避免常规日志和结构格式化展开路径、凭据或主体来源。
// 参数说明:
//   - output：宿主格式化输出端。
//   - verb：原格式动词，所有动词采用同一个脱敏输出。
//
// 返回：写出固定类型。
func (input AuthInput) Format(output fmt.State, verb rune) {
	_, _ = io.WriteString(output, "naweb.AuthInput")
}

// AuthKindFromContext 读取已经验证的应用身份来源。
//
// 业务作用：提供给本次业务选择稳定认证方式，未经 provider 核实的值不会进入此字段。
// 参数说明:
//   - ctx：当前 HTTP 请求的原上下文或派生值。
//
// 返回：使用当前 AuthRuntime 成功验证类型时交付标识及 true。
func AuthKindFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	kind, _ := ctx.Value(authContextKindKey{}).(string)
	return kind, kind != ""
}

// NewAuthRuntime 审核并冻结应用的独立身份目录。
//
// 业务作用：路由选择的名称只解析到原受检 provider，多个路由共用同一实际执行上限。
// 参数说明:
//   - options：有限 provider 集合、各自显式可读头范围与可选缺省选择。
//
// 返回：独立目录。标识、默认来源、回调或限制非法时返回配置错误，不执行 provider。
func NewAuthRuntime(options AuthRuntimeOptions) (*AuthRuntime, error) {
	if len(options.Providers) > maxAuthProviders || len(options.Conditions) > maxAuthProviders {
		return nil, ErrAuthProviderPolicy
	}
	runtime := &AuthRuntime{
		providers:         make(map[string]*authProviderState, len(options.Providers)),
		conditions:        make(map[string]*authRequirementCondition, len(options.Conditions)),
		defaultProviderID: options.DefaultProviderID,
	}
	for _, declaration := range options.Providers {
		if !validAuthProviderID(declaration.ID) || declaration.Authenticate == nil ||
			declaration.MaxConcurrent < 1 || declaration.MaxConcurrent > MaxBearerProviderCalls {
			return nil, ErrAuthProviderPolicy
		}
		if _, found := runtime.providers[declaration.ID]; found {
			return nil, ErrAuthProviderPolicy
		}
		headers, err := freezeAuthInputHeaders(declaration.Headers)
		if err != nil {
			return nil, err
		}
		credential := http.CanonicalHeaderKey(declaration.CredentialHeader)
		// 文档只能公开本来源实际获准读取的凭据头，避免发布未接线的认证合同。
		if credential != "" && !slices.Contains(headers, credential) {
			return nil, ErrAuthProviderPolicy
		}
		runtime.providers[declaration.ID] = &authProviderState{
			headers:          headers,
			credentialHeader: credential,
			slots:            make(chan struct{}, declaration.MaxConcurrent),
			call:             declaration.Authenticate,
			audit:            declaration.Audit,
		}
	}
	if runtime.defaultProviderID != "" && runtime.providers[runtime.defaultProviderID] == nil {
		return nil, ErrAuthProviderPolicy
	}
	for _, declaration := range options.Conditions {
		if !validAuthProviderID(declaration.ID) || declaration.Evaluate == nil ||
			declaration.MaxConcurrent < 1 || declaration.MaxConcurrent > MaxBearerProviderCalls {
			return nil, ErrAuthProviderPolicy
		}
		if _, found := runtime.conditions[declaration.ID]; found {
			return nil, ErrAuthProviderPolicy
		}
		headers, err := freezeAuthInputHeaders(declaration.Headers)
		if err != nil {
			return nil, err
		}
		runtime.conditions[declaration.ID] = &authRequirementCondition{
			headers:  headers,
			slots:    make(chan struct{}, declaration.MaxConcurrent),
			evaluate: declaration.Evaluate,
		}
	}
	return runtime, nil
}

// freezeAuthInputHeaders 冻结一个认证回调能读取的实际头名。
//
// 业务作用：条件与 provider 各自独立授予头部访问，禁止大小写别名扩张可读清单。
// 参数说明:
//   - declared：本回调显式需要的原头名。
//
// 返回：独立规范列表；超限或同名重复返回错误。
func freezeAuthInputHeaders(declared []string) ([]string, error) {
	if len(declared) > 16 {
		return nil, ErrAuthProviderPolicy
	}
	headers := make([]string, 0, len(declared))
	for _, field := range declared {
		if len(field) > 128 || !httpguts.ValidHeaderFieldName(field) {
			return nil, ErrAuthProviderPolicy
		}
		name := http.CanonicalHeaderKey(field)
		if slices.Contains(headers, name) {
			return nil, ErrAuthProviderPolicy
		}
		headers = append(headers, name)
	}
	return headers, nil
}

// validAuthProviderID 核对可出现在原静态目录的 provider 或认证方式名称。
//
// 业务作用：把记录和目录标识限制在原协议允许的有限 ASCII 范围。
// 参数说明:
//   - id：宿主显式授予的原稳定标识。
//
// 返回：原值为一至六十四个协议字符时为 true。
func validAuthProviderID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for i := range len(id) {
		ch := id[i]
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' ||
			ch == '-' || ch == '_' || ch == '.') {
			return false
		}
	}
	return true
}

// Bind 审核当前已匹配路由的 provider 选择，形成一次冻结绑定。
//
// 业务作用：在应用发布路由之前确认显式或缺省身份来源及其原静态依赖。
// 参数说明:
//   - route：宿主提交的静态路由标识、方法、来源、认证要求和错误 profile。
//
// 返回：有实际 provider 的固定绑定或明确公开绑定；目录、引用或审计失败时拒绝。
func (runtime *AuthRuntime) Bind(route AuthRoute) (*AuthBinding, error) {
	if runtime == nil || runtime.providers == nil || len(route.RouteID) == 0 || len(route.RouteID) > naauthz.MaxRouteIDBytes || !utf8.ValidString(route.RouteID) ||
		strings.TrimSpace(route.RouteID) != route.RouteID || strings.ContainsFunc(route.RouteID, unicode.IsControl) ||
		len(route.Method) > naauthz.MaxRouteIDBytes || !httpguts.ValidHeaderFieldName(route.Method) || route.Method != strings.ToUpper(route.Method) ||
		route.Requirement < AuthPublic || route.Requirement > AuthRequired || route.Errors > AuthForeLegacyErrors ||
		route.Requirement == AuthPublic && route.AllowEncryptedShortCircuit {
		return nil, ErrAuthProviderPolicy
	}
	binding := &AuthBinding{route: route}
	if route.ConditionID != "" {
		binding.condition = runtime.conditions[route.ConditionID]
		if binding.condition == nil {
			return nil, ErrAuthProviderPolicy
		}
	}
	if route.Requirement == AuthPublic && route.ProviderID == "" {
		return binding, nil
	}
	if route.ProviderID == "" {
		route.ProviderID = runtime.defaultProviderID
	}
	provider := runtime.providers[route.ProviderID]
	if provider == nil || !provider.auditRoute(route) {
		// 审计故障不能留下可选的匿名路由，整条静态身份声明先停在准备阶段。
		return nil, ErrAuthProviderPolicy
	}
	binding.route, binding.provider = route, provider
	return binding, nil
}

// auditRoute 执行启动审计并收敛 provider 的声明失败。
//
// 业务作用：只有实际审核通过才能向外发布固定路由，异常和外部错误正文不会被带出。
// 参数说明:
//   - route：固定且无请求数据的静态身份合同。
//
// 返回：审计真实通过时为 true；编程异常或普通失败均返回 false。
func (provider *authProviderState) auditRoute(route AuthRoute) (accepted bool) {
	if provider.audit == nil {
		return true
	}
	defer func() {
		_ = recover()
	}()
	return provider.audit(route) == nil
}

// CheckRoute 确认本身份绑定仍指向同一次启动审核的 HTTP 路由。
//
// 业务作用：防止已获一个路由授权的 provider 或条件被移植到另一条端点。
// 参数说明:
//   - method：原目录中的 HTTP 方法，按路由器规则规范成大写。
//   - pattern：原目录中的路由模板。
//
// 返回：身份和方法精确一致时为 nil；不执行审核回调或重新选择来源。
func (binding *AuthBinding) CheckRoute(method, pattern string) error {
	if binding == nil || len(method) == 0 || len(method) > 32 || binding.route.Method != strings.ToUpper(method) {
		return ErrAuthProviderPolicy
	}
	declaredMethod, declaredPattern, found := strings.Cut(binding.route.RouteID, " ")
	if !found || declaredMethod != binding.route.Method || declaredPattern != pattern {
		return ErrAuthProviderPolicy
	}
	return nil
}

// Middleware 在已匹配入口执行固定身份 provider 后才进入原业务。
//
// 业务作用：需要认证的请求必须通过当前声明的来源，匿名或短路的裁决发生在正文与授权操作之前。
// 参数说明:
//   - next：由宿主挂载在同一匹配路由的原授权或业务入口。
//
// 返回：绑定后的 HTTP 层；未准备、声明加密短路或下游缺陷时返回配置错误。
func (binding *AuthBinding) Middleware(next http.Handler) (http.Handler, error) {
	return binding.middleware(next, nil)
}

// middleware 装配已匹配端点的认证出口及可选响应加密链。
//
// 业务作用：短路按本路由的独立静态资格进入密码阶段，实际授权及业务只接收允许结果。
// 参数说明:
//   - next：原路由授权及业务入口。
//   - secure：同一路由已固定的密码入口，空值表示独立认证使用。
//
// 返回：已审核处理链；加密短路缺少实际密码入口时拒绝准备。
func (binding *AuthBinding) middleware(next, secure http.Handler) (http.Handler, error) {
	if binding == nil || binding.route.Requirement == 0 || isNilHandler(next) ||
		binding.route.AllowEncryptedShortCircuit && isNilHandler(secure) {
		return nil, ErrAuthProviderPolicy
	}
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != binding.route.Method {
			writer.Header().Set("Allow", binding.route.Method)
			writer.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		authenticated, allowed := binding.authenticate(writer, request, secure)
		if !allowed {
			return
		}
		// 从条件或 provider 取得身份后到实际业务之间仍沿原绝对期限。
		if authenticationContextEnded(authenticated.Context()) {
			writeAuthProviderProblem(writer, AuthBackend, binding.route.Errors)
			return
		}
		next.ServeHTTP(writer, authenticated)
	}), nil
}

// authenticate 只为具有明确原身份结局的请求取得后续执行资格。
//
// 业务作用：所有 provider 失败、短路、实际过期和缺身份在原响应边界收敛，避免业务继续使用旧认证事实。
// 参数说明:
//   - output：当前原 HTTP 响应。
//   - request：本次实际匹配的原请求，正文始终保留给后续业务。
//   - secure：当前静态路由已审核的独立密码链。
//
// 返回：实际允许时交付当前冻结主体的请求；其它情况发送固定响应并拒绝继续。
func (binding *AuthBinding) authenticate(output http.ResponseWriter, request *http.Request, secure http.Handler) (*http.Request, bool) {
	if binding.route.Requirement == AuthPublic {
		return request, true
	}
	ctx := request.Context()
	if authenticationContextEnded(ctx) {
		writeAuthProviderProblem(output, AuthBackend, binding.route.Errors)
		return nil, false
	}
	requirement := binding.route.Requirement
	if binding.condition != nil {
		effective, failure := binding.condition.requirement(binding, request)
		if failure != 0 {
			// 条件没有取得新的身份裁决权时，立即拒绝，不能读取后续 provider 凭据。
			writeAuthProviderProblem(output, failure, binding.route.Errors)
			return nil, false
		}
		requirement = effective
		if requirement == AuthPublic {
			return withAnonymousAuthOutcome(request), true
		}
	}
	input, ok := binding.authInput(request, binding.provider.headers)
	if !ok {
		writeAuthProviderProblem(output, AuthInvalid, binding.route.Errors)
		return nil, false
	}
	result := binding.provider.verify(ctx, input)
	// 仍在实际回调或日志中的迟到结果已经失去业务资格，不能交付身份或短路内容。
	if authenticationContextEnded(ctx) {
		writeAuthProviderProblem(output, AuthBackend, binding.route.Errors)
		return nil, false
	}
	if result.kind != 0 {
		writeAuthProviderProblem(output, result.kind, binding.route.Errors)
		return nil, false
	}
	switch result.outcome.decision {
	case authProviderAuthenticated:
		ctx, _ = ContextWithVerifiedPrincipal(ctx, &result.outcome.principal)
		ctx = context.WithValue(ctx, authContextKindKey{}, result.outcome.kind)
		return request.WithContext(ctx), true
	case authProviderAnonymous:
		if requirement == AuthOptional {
			// 当前适配器明确裁决匿名，不能携带另一身份来源的原主体进入业务。
			return withAnonymousAuthOutcome(request), true
		}
		writeAuthProviderProblem(output, AuthMissing, binding.route.Errors)
	case authProviderShortCircuit:
		if result.outcome.encryptResponse {
			// 没有本路由的原响应加密权时直接拒绝，不能把受保护短路改成交付明文。
			if !binding.route.AllowEncryptedShortCircuit {
				writeAuthProviderProblem(output, AuthPolicy, binding.route.Errors)
				return nil, false
			}
			deliverEncryptedAuthShortCircuit(secure, output, request, result.outcome)
		} else {
			result.outcome.writeShortCircuit(output, request)
		}
	default:
		writeAuthProviderProblem(output, AuthPolicy, binding.route.Errors)
	}
	return nil, false
}

// withAnonymousAuthOutcome 为已明确裁决匿名的请求撤销此前的主体值。
//
// 业务作用：条件或 provider 选择匿名时，后续授权必须针对本次裁决执行。
// 参数说明:
//   - request：当前实际 HTTP 请求。
//
// 返回：保留原请求的派生值，只包含匿名主体和空认证方式。
func withAnonymousAuthOutcome(request *http.Request) *http.Request {
	ctx, _ := ContextWithVerifiedPrincipal(request.Context(), nil)
	ctx = context.WithValue(ctx, authContextKindKey{}, "")
	return request.WithContext(ctx)
}

// authInput 依据固定授权范围复制实际认证头。
//
// 业务作用：限制 provider 只读当前已匹配的原材料，拒绝歧义与超预算凭据，再开始实际访问。
// 参数说明:
//   - request：当前真实 HTTP 请求。
//   - readableHeaders：当前条件或 provider 独立获准读取的头名。
//
// 返回：经过同一限制的只读视图，字段有冲突或超限时整个视图拒绝。
func (binding *AuthBinding) authInput(request *http.Request, readableHeaders []string) (AuthInput, bool) {
	if request.URL == nil {
		return AuthInput{}, false
	}
	trusted, _ := request.Context().Value(trustedCryptoIngressKey{}).(bool)
	input := AuthInput{
		route:   binding.route,
		path:    request.URL.EscapedPath(),
		trusted: trusted,
	}
	if len(readableHeaders) != 0 {
		input.headers = make(map[string][]string, len(readableHeaders))
	}
	for _, name := range readableHeaders {
		values, found, err := metadataHeader(request.Header, name, 16, MaxForwardedHeaderBytes)
		if err != nil {
			return AuthInput{}, false
		}
		if found {
			input.headers[name] = slices.Clone(values)
		}
	}
	return input, true
}
