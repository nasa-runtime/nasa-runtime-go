package naweb

import (
	"context"
	"net/http"
	"strings"
	"time"

	"golang.org/x/net/http/httpguts"
	"nasa/internal/nawebscope"
)

// BearerRequirement 是同一静态路由上允许的认证要求。
type BearerRequirement uint8

const (
	// BearerPublic 沿用宿主已验证主体，无需解析 Bearer。
	BearerPublic BearerRequirement = iota + 1
	// BearerOptional 允许缺席凭据，已提供的凭据必须通过验证。
	BearerOptional
	// BearerRequired 要求本次请求提供并验证 Bearer 凭据。
	BearerRequired
)

// RouteBearerPolicy 为一个路由显式选择已审核的身份要求和认证器。
type RouteBearerPolicy struct {
	Requirement   BearerRequirement
	Authenticator *BearerAuthenticator
	Condition     *BearerRequirementCondition
}

// BearerConditionInput 只包含 route 已匹配的受限请求元数据。
type BearerConditionInput struct {
	RouteID        string
	Method         string
	Path           string
	TrustedIngress bool
	headers        map[string]string
}

// Header 读取条件显式声明的一项请求头。
//
// 业务作用：让身份条件观察允许的有界元数据，无需取得请求体或可修改的头集合。
// 参数说明:
//   - name：构造条件时显式列出的 HTTP 头名。
//
// 返回：已声明且本次存在时返回原值及 true；未声明或缺席时返回 false。
func (input BearerConditionInput) Header(name string) (string, bool) {
	value, found := input.headers[http.CanonicalHeaderKey(name)]
	return value, found
}

// BearerConditionOptions 配置可信回调可见的元数据和实际并发上限。
type BearerConditionOptions struct {
	Headers       []string
	MaxConcurrent int
	Timeout       time.Duration
	Evaluate      func(context.Context, BearerConditionInput, BearerRequirement) (BearerRequirement, error)
}

// BearerRequirementCondition 仅在当前请求范围内收窄已声明的 Bearer 要求。
type BearerRequirementCondition struct {
	state *bearerConditionState
}

type bearerConditionState struct {
	headers  []string
	timeout  time.Duration
	slots    chan struct{}
	evaluate func(context.Context, BearerConditionInput, BearerRequirement) (BearerRequirement, error)
}

type routeBearerBinding struct {
	declared  BearerRequirement
	provider  *bearerState
	condition *bearerConditionState
}

type bearerConditionResult struct {
	requirement BearerRequirement
	err         error
}

// NewBearerRequirementCondition 构造具备真实并发门限的身份条件。
//
// 业务作用：在对外服务前冻结回调、可读取头名和操作的物理占用上限。
// 参数说明:
//   - options：可信判定函数、可选的有界头列表、并发数量和等待上限。
//
// 返回：构造成功时返回可共享的条件；缺少回调、非法头或非法容量时拒绝。
func NewBearerRequirementCondition(options BearerConditionOptions) (*BearerRequirementCondition, error) {
	if options.Evaluate == nil || options.MaxConcurrent < 1 || options.MaxConcurrent > 1024 ||
		options.Timeout < time.Millisecond || options.Timeout > time.Minute || len(options.Headers) > 16 {
		return nil, ErrAuthenticationInvalid
	}
	names := make([]string, 0, len(options.Headers))
	seen := make(map[string]struct{}, len(options.Headers))
	for _, raw := range options.Headers {
		if len(raw) == 0 || len(raw) > 128 || !httpguts.ValidHeaderFieldName(raw) {
			return nil, ErrAuthenticationInvalid
		}
		name := http.CanonicalHeaderKey(raw)
		if _, duplicate := seen[name]; duplicate {
			return nil, ErrAuthenticationInvalid
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	return &BearerRequirementCondition{
		state: &bearerConditionState{
			headers:  names,
			timeout:  options.Timeout,
			slots:    make(chan struct{}, options.MaxConcurrent),
			evaluate: options.Evaluate,
		},
	}, nil
}

// freezeRouteBearer 取得固定路由身份声明和显式条件。
//
// 业务作用：从唯一的启动期授权目录固定身份要求，拒绝未初始化的能力句柄。
// 参数说明:
//   - policy：可选的路由认证声明，为 nil 时沿用外层默认。
//
// 返回：返回独立的绑定；声明值或句柄无效时返回配置错误。
func freezeRouteBearer(policy *RouteBearerPolicy) (routeBearerBinding, error) {
	if policy == nil {
		return routeBearerBinding{}, nil
	}
	binding := routeBearerBinding{declared: policy.Requirement}
	if binding.declared < BearerPublic || binding.declared > BearerRequired {
		return routeBearerBinding{}, ErrAuthenticationInvalid
	}
	if policy.Authenticator != nil {
		if policy.Authenticator.state == nil {
			return routeBearerBinding{}, ErrAuthenticationInvalid
		}
		binding.provider = policy.Authenticator.state
	}
	if policy.Condition != nil {
		if policy.Condition.state == nil {
			return routeBearerBinding{}, ErrAuthenticationInvalid
		}
		binding.condition = policy.Condition.state
	}
	return binding, nil
}

// resolve 添加已配置的缺省认证器并检查实际路由是否可服务。
//
// 业务作用：在开放请求前保证可选或必需的认证要求都能找到合法验证入口。
// 参数说明:
//   - fallback：当前应用冻结的缺省 Bearer 认证器。
//
// 返回：返回含实际认证器的绑定；声明需要认证而能力缺席时拒绝。
func (binding routeBearerBinding) resolve(fallback *BearerAuthenticator) (routeBearerBinding, error) {
	if binding.provider == nil && fallback != nil {
		binding.provider = fallback.state
	}
	if binding.declared == 0 && binding.provider != nil {
		binding.declared = BearerOptional
	}
	if binding.declared >= BearerOptional && binding.provider == nil {
		return routeBearerBinding{}, ErrAuthenticationInvalid
	}
	return binding, nil
}

// authenticate 执行本路由的条件及固定 Bearer 校验。
//
// 业务作用：让收窄仅作用于本次身份要求，业务和授权仍由原链路决定。
// 参数说明:
//   - writer：本次认证拒绝的固定出口。
//   - request：已匹配固定模板的原请求。
//   - routeID：该模板的稳定身份。
//
// 返回：条件合法并完成所需认证时返回可交给授权的请求，失败时不交付。
func (binding routeBearerBinding) authenticate(writer http.ResponseWriter, request *http.Request, routeID string) (*http.Request, bool) {
	requirement := binding.declared
	if binding.condition != nil {
		effective, err := binding.condition.requirement(request, routeID, requirement)
		// 条件错误或扩大已审计权限时不读取凭据，不调用原授权或业务链。
		if err != nil || effective < BearerPublic || effective > requirement {
			writeAuthorizationProblem(writer, http.StatusServiceUnavailable)
			return nil, false
		}
		requirement = effective
	}
	if requirement <= BearerPublic {
		return request, true
	}
	return binding.provider.authenticate(writer, request, requirement == BearerRequired)
}

// requirement 在不交付请求体的前提下执行一次可信条件。
//
// 业务作用：对实际回调持有条件容量和原应用依赖责任，等待期限结束后也保留未退出的工作。
// 参数说明:
//   - request：提供本次有限路由和头部元数据的原请求。
//   - routeID：静态目录的固定身份。
//   - declared：允许收窄的静态要求上限。
//
// 返回：及时完成时返回回调的判定；取消、容量不足、异常或无效元数据返回固定错误。
func (state *bearerConditionState) requirement(request *http.Request, routeID string, declared BearerRequirement) (BearerRequirement, error) {
	if request.URL == nil || request.Context().Err() != nil {
		return 0, ErrAuthenticationInvalid
	}
	// 保留网络上的转义路径，避免解码后的斜杠或其它字符被条件当成另一条已允许路径。
	path := request.URL.EscapedPath()
	if len(path) > 8<<10 {
		return 0, ErrAuthenticationInvalid
	}
	select {
	case state.slots <- struct{}{}:
	default:
		return 0, ErrAuthenticationInvalid
	}
	trusted, _ := request.Context().Value(trustedCryptoIngressKey{}).(bool)
	input := BearerConditionInput{
		RouteID:        routeID,
		Method:         strings.Clone(request.Method),
		Path:           strings.Clone(path),
		TrustedIngress: trusted,
		headers:        make(map[string]string, len(state.headers)),
	}
	for _, name := range state.headers {
		values, present, err := metadataHeader(request.Header, name, 1, 256)
		if err != nil || (present && len(values) != 1) {
			<-state.slots
			return 0, ErrAuthenticationInvalid
		}
		if present {
			input.headers[name] = strings.Clone(values[0])
		}
	}
	ctx, cancel := context.WithTimeout(request.Context(), state.timeout)
	defer cancel()
	if ctx.Err() != nil {
		<-state.slots
		return 0, ErrAuthenticationInvalid
	}
	// 先登记到原应用，再交给异步回调；已退役的请求不能借用后来应用的依赖。
	release, accepted := nawebscope.RetainBearerCondition(ctx)
	if !accepted {
		<-state.slots
		return 0, ErrAuthenticationInvalid
	}
	replies := make(chan bearerConditionResult, 1)
	go func() {
		if release != nil {
			defer release()
		}
		// 回调退出后才还槽，等待方超时不会释放真实执行占用。
		defer func() {
			<-state.slots
		}()
		var result bearerConditionResult
		completed := false
		defer func() {
			if !completed {
				_ = recover()
				result.err = ErrAuthenticationInvalid
			}
			replies <- result
		}()
		result.requirement, result.err = state.evaluate(ctx, input, declared)
		completed = true
	}()
	select {
	case reply := <-replies:
		if ctx.Err() == nil && reply.err == nil {
			return reply.requirement, nil
		}
	case <-ctx.Done():
	}
	return 0, ErrAuthenticationInvalid
}
