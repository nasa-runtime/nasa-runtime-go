package naweb

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

var ErrInterceptorPlan = errors.New("naweb: invalid route interceptor plan")

const (
	maxApplicationInterceptors = 512
	// MaxRouteInterceptors 限制单条静态路由的完整有效拦截计划。
	MaxRouteInterceptors       = 64
	maxInterceptorDependencies = 32
)

// InterceptorStage 决定拦截器在静态身份和端点加密之间的位置。
type InterceptorStage uint8

const (
	InterceptorEdge InterceptorStage = iota + 1
	InterceptorAuth
	InterceptorPlaintext
)

// InterceptorScope 表示应用、静态前缀或单端点授予的执行范围。
type InterceptorScope uint8

const (
	InterceptorGlobalScope InterceptorScope = iota + 1
	InterceptorPathScope
	InterceptorEndpointScope
)

// InterceptorRoute 包含选择器能读取的静态路由合同。
type InterceptorRoute struct {
	ID              string
	Method          string
	Path            string
	Authentication  AuthRequirement
	Protected       bool
	DecryptRequest  bool
	EncryptResponse bool
}

// InterceptorContext 声明本次调用所使用的固定路由、绑定范围和入站顺序。
type InterceptorContext struct {
	Route          InterceptorRoute
	ID             string
	Stage          InterceptorStage
	Scope          InterceptorScope
	PathPrefix     string
	EffectiveOrder int
}

// InterceptorNext 以同一次原请求继续当前阶段或后续安全门禁一次。
type InterceptorNext func(http.ResponseWriter)

// InterceptorDeclaration 提供依赖关系、可选静态选择器和实际请求处理。
type InterceptorDeclaration struct {
	ID     string
	Stage  InterceptorStage
	Order  int32
	Before []string
	After  []string
	Select func(InterceptorRoute) bool
	Handle func(InterceptorContext, http.ResponseWriter, *http.Request, InterceptorNext)
}

// InterceptorBinding 固定一个已验证描述的执行闭包和顺序声明。
type InterceptorBinding struct {
	declaration *InterceptorDeclaration
}

// ScopedInterceptor 只把某个拦截器授权给原模板具有静态前缀的路由。
type ScopedInterceptor struct {
	PathPrefix string
	Binding    InterceptorBinding
}

// InterceptorPlanOptions 声明全局绑定与静态路径范围绑定。
type InterceptorPlanOptions struct {
	Global []InterceptorBinding
	Scoped []ScopedInterceptor
}

// InterceptorPlan 在单端点声明之外固定同一应用的两级公共拦截器范围。
type InterceptorPlan struct {
	bindings []plannedInterceptor
}

type plannedInterceptor struct {
	binding InterceptorBinding
	scope   InterceptorScope
	prefix  string
	depth   int
	order   int
}

// NewInterceptorBinding 验证可复用的拦截器静态描述。
//
// 业务作用：依赖切片与原回调一次固定，宿主重赋声明不能改变已审核路由。
// 参数说明:
//   - declaration：原稳定 ID、阶段、同阶段依赖、静态选择器和请求处理者。
//
// 返回：独立绑定或固定配置错误，选择器和业务回调此时均不执行。
func NewInterceptorBinding(declaration InterceptorDeclaration) (InterceptorBinding, error) {
	if !validAuthProviderID(declaration.ID) || declaration.Stage < InterceptorEdge ||
		declaration.Stage > InterceptorPlaintext || declaration.Handle == nil ||
		len(declaration.Before) > maxInterceptorDependencies ||
		len(declaration.After) > maxInterceptorDependencies-len(declaration.Before) {
		return InterceptorBinding{}, ErrInterceptorPlan
	}
	for _, dependencies := range [][]string{declaration.Before, declaration.After} {
		for _, id := range dependencies {
			if !validAuthProviderID(id) {
				return InterceptorBinding{}, ErrInterceptorPlan
			}
		}
	}
	declaration.Before = slices.Clone(declaration.Before)
	declaration.After = slices.Clone(declaration.After)
	return InterceptorBinding{declaration: &declaration}, nil
}

// NewInterceptorPlan 固定应用全局和静态路径范围的拦截器集合。
//
// 业务作用：路径按原模板的完整段匹配，禁止用动态参数或相似前缀扩大作用域。
// 参数说明:
//   - options：整个应用提交的已冻结绑定及其静态范围。
//
// 返回：成功时交付独立计划；空绑定、非法前缀或整体超限返回配置错误。
func NewInterceptorPlan(options InterceptorPlanOptions) (*InterceptorPlan, error) {
	if len(options.Global) > maxApplicationInterceptors ||
		len(options.Scoped) > maxApplicationInterceptors-len(options.Global) {
		return nil, ErrInterceptorPlan
	}
	plan := &InterceptorPlan{bindings: make([]plannedInterceptor, 0, len(options.Global)+len(options.Scoped))}
	for _, binding := range options.Global {
		if binding.declaration == nil {
			return nil, ErrInterceptorPlan
		}
		plan.bindings = append(plan.bindings, plannedInterceptor{
			binding: binding,
			scope:   InterceptorGlobalScope,
			order:   len(plan.bindings),
		})
	}
	for _, entry := range options.Scoped {
		if entry.Binding.declaration == nil || !validInterceptorPrefix(entry.PathPrefix) {
			return nil, ErrInterceptorPlan
		}
		depth := 0
		if entry.PathPrefix != "/" {
			depth = strings.Count(entry.PathPrefix, "/")
		}
		plan.bindings = append(plan.bindings, plannedInterceptor{
			binding: entry.Binding,
			scope:   InterceptorPathScope,
			prefix:  entry.PathPrefix,
			depth:   depth,
			order:   len(plan.bindings),
		})
	}
	return plan, nil
}

// validInterceptorPrefix 校验一段公开的静态路由作用域。
//
// 业务作用：限定范围来自原目录的有限绝对路径，而非 URL 编解码或动态表达式。
// 参数说明:
//   - prefix：应用声明的原路径段前缀。
//
// 返回：根路径或有效静态路径为 true。
func validInterceptorPrefix(prefix string) bool {
	return len(prefix) > 0 && len(prefix) <= 4096 && utf8.ValidString(prefix) && prefix[0] == '/' &&
		(prefix == "/" || !strings.HasSuffix(prefix, "/")) && !strings.Contains(prefix, "//") &&
		!strings.ContainsAny(prefix, "{}*?#") && !strings.ContainsFunc(prefix, unicode.IsControl)
}

// applies 以完整模板路径边界匹配冻结的公共作用域。
//
// 业务作用：窄前缀只匹配相同路径或下一字符为斜线的子路径。
// 参数说明:
//   - path：当前已检查路由的静态模板。
//
// 返回：全局、根前缀或路径完整落在指定范围内时为 true。
func (candidate plannedInterceptor) applies(path string) bool {
	if candidate.scope == InterceptorGlobalScope || candidate.prefix == "/" || candidate.prefix == path {
		return true
	}
	suffix, matched := strings.CutPrefix(path, candidate.prefix)
	return matched && strings.HasPrefix(suffix, "/")
}

// selectInterceptorRoute 只在本次候选装配时执行一次静态路线选择器。
//
// 业务作用：筛选结果同时服务审核和组装，异常会阻止整个路由树发布。
// 参数说明:
//   - selector：应用提供的只读静态判断。
//   - route：同一次准备的原模板安全事实。
//
// 返回：无选择器时选中；选择器实际结果或固定错误。
func selectInterceptorRoute(selector func(InterceptorRoute) bool, route InterceptorRoute) (selected bool, err error) {
	if selector == nil {
		return true, nil
	}
	defer func() {
		if recover() != nil {
			selected, err = false, ErrInterceptorPlan
		}
	}()
	return selector(route), nil
}

// interceptorRouteFacts 从已冻结的路由和安全门禁产生选择依据。
//
// 业务作用：选择器沿用原认证和密码方向，避免用原始声明另行推断已实际装配的安全身份。
// 参数说明:
//   - route：同一授权目录的规范方法和模板。
//   - protected：此路由的静态 scope 保护声明。
//   - bearer：本路由显式声明的 Bearer 身份边界。
//   - auth：本路由已审核的通用身份绑定。
//   - modern：当前密码方向的原现代声明。
//   - legacy：已检验的原历史密码及其方向。
//
// 返回：静态选择事实，不触及运行期状态或业务输入。
func interceptorRouteFacts(route Route, protected bool, bearer routeBearerBinding, auth *AuthBinding, modern *ModernCryptoRoute, legacy *legacyCryptoRoute) InterceptorRoute {
	requirement := AuthRequirement(bearer.declared)
	if auth != nil {
		requirement = auth.route.Requirement
	}
	facts := InterceptorRoute{
		ID:             route.Method + " " + route.Path,
		Method:         route.Method,
		Path:           route.Path,
		Authentication: requirement,
		Protected:      protected,
	}
	if modern != nil {
		facts.DecryptRequest = true
		facts.EncryptResponse = modern.EncryptResponse
	}
	if legacy != nil {
		facts.DecryptRequest = legacy.decryptRequest
		facts.EncryptResponse = legacy.encryptResponse
	}
	return facts
}
