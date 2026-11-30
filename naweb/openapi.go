package naweb

import (
	"errors"
	"log/slog"
	"strings"

	"nasa/internal/nawebscope"
	"nasa/naauthz"
	"nasa/nalog"
	"nasa/naopenapi"
)

var ErrOpenAPIInvalid = errors.New("naweb: OpenAPI plan does not match static routes")
var ErrOpenAPIUnavailable = errors.New("naweb: OpenAPI document unavailable")
var openAPIPlanFault nalog.EventGate
var openAPIGenerationFault nalog.EventGate

// OpenAPIOperation 只补充业务显式DTO和响应合同，方法、路径、媒体与保护声明来自原AuthorizedRoute。
type OpenAPIOperation struct {
	ID                         string
	RequestSchema              *naopenapi.SchemaContract
	ResponseSchema             *naopenapi.SchemaContract
	Parameters                 []naopenapi.ParameterContract
	SuccessStatus              uint16
	AdditionalResponses        []naopenapi.ResponseContract
	Streaming                  bool
	PlaintextAuthShortCircuits []naopenapi.ResponseContract
}

type OpenAPIConfig struct {
	Title      string
	Version    string
	Limits     naopenapi.Limits
	Operations map[string]OpenAPIOperation
}

// OpenAPIPlan 保存独立静态目录与完整受检文档材料，不取得handler、策略或HTTP资源关闭权。
type OpenAPIPlan struct {
	state *openAPIState
}

type openAPIState struct {
	title     string
	version   string
	limits    naopenapi.Limits
	contracts []naopenapi.RouteContract
	facts     []openAPIRouteFact
}

type openAPIRouteFact struct {
	method    string
	path      string
	consumes  string
	produces  string
	protected bool
	crypto    *ModernCryptoRoute
	legacy    legacyCryptoOpenAPIFact
	bearer    routeBearerBinding
	auth      *AuthBinding
}

// NewOpenAPIPlan 业务作用：从同一原静态目录派生完整文档声明，并在任何日志前校验和冻结全部业务材料。
// 参数说明：
// - routes：待装配的完整AuthorizedRoute集合，业务handler不会执行，调用期间不得并发改写。
// - config：标题、业务版本、全部正预算，以及按规范大写METHOD空格原模板精确对应的operation全集。
// 返回：独立计划；目录、schema、响应或预算失败无部分计划，不安装授权覆盖、router或监听器。
func NewOpenAPIPlan(routes []AuthorizedRoute, config OpenAPIConfig) (plan *OpenAPIPlan, err error) {
	defer func() {
		if err != nil {
			if decision := openAPIPlanFault.Failure(); decision.Emit {
				webLogger.Error("HTTP OpenAPI plan rejected", "operation", "openapi_plan", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
			return
		}
		if decision := openAPIPlanFault.Recovery(); decision.Emit {
			webLogger.Info("HTTP OpenAPI plan recovered", "operation", "openapi_plan_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		webLogger.Info("HTTP OpenAPI plan prepared", "operation", "openapi_prepared", "routes", len(routes))
	}()
	if len(routes) > MaxRouteCount || len(config.Operations) != len(routes) {
		return nil, ErrOpenAPIInvalid
	}
	descriptions := make([]Route, len(routes))
	for index, route := range routes {
		descriptions[index] = route.Route
	}
	descriptions, err = validateRoutes(descriptions)
	if err != nil {
		return nil, err
	}
	state := &openAPIState{
		title:     config.Title,
		version:   config.Version,
		limits:    config.Limits,
		contracts: make([]naopenapi.RouteContract, len(routes)),
		facts:     make([]openAPIRouteFact, len(routes)),
	}
	for index, route := range descriptions {
		// chi正则与无名通配符没有本计划的显式OpenAPI参数合同，不能把路由器表达式伪装成普通模板。
		if !documentablePath(route.Path) {
			return nil, ErrOpenAPIInvalid
		}
		operation, exists := config.Operations[route.Method+" "+route.Path]
		if !exists {
			return nil, ErrOpenAPIInvalid
		}
		state.facts[index] = openAPIRouteFact{
			method:    route.Method,
			path:      route.Path,
			consumes:  route.Consumes,
			produces:  route.Produces,
			protected: routes[index].Protected,
		}
		bearer, err := freezeRouteBearer(routes[index].Bearer)
		if err != nil {
			return nil, ErrOpenAPIInvalid
		}
		state.facts[index].bearer = bearer
		contract := naopenapi.RouteContract{
			Method:              route.Method,
			Path:                route.Path,
			OperationID:         operation.ID,
			RequestSchema:       operation.RequestSchema,
			ResponseSchema:      operation.ResponseSchema,
			Parameters:          operation.Parameters,
			SuccessStatus:       operation.SuccessStatus,
			AdditionalResponses: operation.AdditionalResponses,
			Streaming:           operation.Streaming,
			AuthRequired:        routes[index].Protected || bearer.declared == BearerRequired,
		}
		if declared := routes[index].Auth; declared != nil {
			if routes[index].Bearer != nil || declared.CheckRoute(route.Method, route.Path) != nil ||
				declared.checkEncryptedResponsePolicy(routes[index]) != nil {
				return nil, ErrOpenAPIInvalid
			}
			binding := *declared
			authentication, err := binding.openAPIAuthentication()
			if err != nil {
				return nil, err
			}
			if len(operation.PlaintextAuthShortCircuits) != 0 {
				if binding.route.Requirement == AuthPublic || len(operation.PlaintextAuthShortCircuits) > 16-len(authentication.Responses) {
					return nil, ErrOpenAPIInvalid
				}
				// 明文身份短路先于密码阶段发布，相同状态按实际媒体及 schema 合并。
				authentication.Responses = append(authentication.Responses, operation.PlaintextAuthShortCircuits...)
			}
			state.facts[index].auth = &binding
			contract.Authentication = authentication
		} else if len(operation.PlaintextAuthShortCircuits) != 0 {
			return nil, ErrOpenAPIInvalid
		}
		if route.Consumes != "" {
			media := route.Consumes
			contract.Consumes = &media
		}
		if route.Produces != "" {
			media := route.Produces
			contract.Produces = &media
		}
		if configured := routes[index].Crypto; configured != nil {
			crypto := *configured
			state.facts[index].crypto = &crypto
			if err := applyModernCryptoOpenAPI(crypto, &contract); err != nil {
				return nil, err
			}
		}
		historical, err := freezeLegacyCryptoRoute(routes[index])
		if err != nil {
			return nil, ErrOpenAPIInvalid
		}
		if historical != nil {
			fact := legacyCryptoFact(historical)
			state.facts[index].legacy = fact
			if err := applyLegacyCryptoOpenAPI(fact, &contract); err != nil {
				return nil, err
			}
		}
		state.contracts[index] = contract
	}
	// 先以完整原文和所有总预算裁决，再复制可变切片及指针，避免为被拒绝的巨型声明先做深拷贝。
	if _, err := naopenapi.GenerateWithLimits(state.title, state.version, state.contracts, state.limits); err != nil {
		return nil, err
	}
	for index, contract := range state.contracts {
		contract.RequestSchema = copyOpenAPISchema(contract.RequestSchema)
		contract.ResponseSchema = copyOpenAPISchema(contract.ResponseSchema)
		contract.PlaintextRequestSchema = copyOpenAPISchema(contract.PlaintextRequestSchema)
		contract.PlaintextResponseSchema = copyOpenAPISchema(contract.PlaintextResponseSchema)
		contract.Parameters = append([]naopenapi.ParameterContract{}, contract.Parameters...)
		contract.AdditionalResponses = copyOpenAPIResponses(contract.AdditionalResponses)
		if contract.Authentication != nil {
			auth := *contract.Authentication
			auth.Responses = copyOpenAPIResponses(auth.Responses)
			contract.Authentication = &auth
		}
		state.contracts[index] = contract
	}
	return &OpenAPIPlan{state: state}, nil
}

// copyOpenAPIResponses 保留通过验证的原始业务或身份响应合同。
//
// 业务作用：隔离宿主可改写的媒体、DTO 和状态声明，避免应用以后公布的文档与原路由混代。
// 参数说明:
//   - declared：已通过完整预算检查的一组响应。
//
// 返回：独立的状态与媒体头合同，各内层 schema 指针均从原声明解除别名。
func copyOpenAPIResponses(declared []naopenapi.ResponseContract) []naopenapi.ResponseContract {
	responses := append([]naopenapi.ResponseContract(nil), declared...)
	for index := range responses {
		response := &responses[index]
		response.Schema = copyOpenAPISchema(response.Schema)
		if response.MediaType != nil {
			media := *response.MediaType
			response.MediaType = &media
		}
		response.AdditionalMedia = append([]naopenapi.MediaContract(nil), response.AdditionalMedia...)
		for index := range response.AdditionalMedia {
			alternate := &response.AdditionalMedia[index]
			alternate.Schema = copyOpenAPISchema(alternate.Schema)
		}
	}
	return responses
}

// documentablePath 业务作用：只接纳已能精确对应OpenAPI整段参数的chi模板，拒绝猜测正则或无名通配参数。
// 参数说明：
// - path：原受检chi模板，完整花括号语法继续由生成器判断。
// 返回：无通配符且参数段不含正则分隔符时true；静态路径中的冒号保持普通字符含义。
func documentablePath(path string) bool {
	if strings.Contains(path, "*") {
		return false
	}
	for _, segment := range strings.Split(path, "/") {
		if strings.HasPrefix(segment, "{") && strings.Contains(segment, ":") {
			return false
		}
	}
	return true
}

// copyOpenAPISchema 业务作用：解除宿主可重赋schema指针与固定原文的别名，不复制不可变字符串底层内容。
// 参数说明：
// - schema：已经通过完整结构和预算检查的原声明或nil。
// 返回：独立schema值指针或nil，不运行Marshaler、反射回调或IO。
func copyOpenAPISchema(schema *naopenapi.SchemaContract) *naopenapi.SchemaContract {
	if schema == nil {
		return nil
	}
	copy := *schema
	return &copy
}

// CheckRoutes 业务作用：在应用声明期纯预检原计划与完整待装配目录，避免到资源准备时才发现静态事实漂移。
// 参数说明：
// - routes：原AuthorizedRoute全集，调用期间保持稳定；不执行handler或读取策略登记表。
// 返回：规范化目录及保护标志与原计划逐项相同才nil；不安装router、覆盖合同、日志或任何资源。
func (p OpenAPIPlan) CheckRoutes(routes []AuthorizedRoute) error {
	if p.state == nil || len(routes) != len(p.state.facts) {
		return ErrOpenAPIInvalid
	}
	descriptions := make([]Route, len(routes))
	protected := make([]bool, len(routes))
	crypto := make([]*ModernCryptoRoute, len(routes))
	legacy := make([]*legacyCryptoRoute, len(routes))
	bearer := make([]routeBearerBinding, len(routes))
	auth := make([]*AuthBinding, len(routes))
	for index, route := range routes {
		descriptions[index], protected[index] = route.Route, route.Protected
		crypto[index] = route.Crypto
		configured, err := freezeLegacyCryptoRoute(route)
		if err != nil {
			return ErrOpenAPIInvalid
		}
		legacy[index] = configured
		frozen, err := freezeRouteBearer(route.Bearer)
		if err != nil {
			return ErrOpenAPIInvalid
		}
		bearer[index] = frozen
		auth[index] = route.Auth
	}
	descriptions, err := validateRoutes(descriptions)
	if err != nil {
		return err
	}
	if !p.matches(descriptions, protected, crypto, legacy, bearer, auth) {
		return ErrOpenAPIInvalid
	}
	return nil
}

// matches 业务作用：在授权发布前复验同一静态目录，阻止方法、媒体、保护或密码方向漂移。
// 参数说明：
// - routes：本次完整受检且规范化的原路由。
// - protected：与原目录同序的静态保护声明。
// - crypto：与原目录同序的端点密码声明。
// - legacy：与原目录同序的历史协议、算法和响应方向。
// - bearer：各路由静态认证要求和条件。
// - auth：各路由已经过原 provider 和条件审核的身份绑定。
// 返回：所有固定事实逐项相同才true，不比较handler实现或推断DTO执行语义。
func (p OpenAPIPlan) matches(routes []Route, protected []bool, crypto []*ModernCryptoRoute, legacy []*legacyCryptoRoute, bearer []routeBearerBinding, auth []*AuthBinding) bool {
	if p.state == nil || len(routes) != len(p.state.facts) || len(protected) != len(routes) ||
		len(crypto) != len(routes) || len(legacy) != len(routes) || len(bearer) != len(routes) || len(auth) != len(routes) {
		return false
	}
	for index, route := range routes {
		fact := p.state.facts[index]
		if route.Method != fact.method || route.Path != fact.path || route.Consumes != fact.consumes || route.Produces != fact.produces || protected[index] != fact.protected {
			return false
		}
		if (fact.crypto == nil) != (crypto[index] == nil) || (fact.crypto != nil && *fact.crypto != *crypto[index]) {
			return false
		}
		if legacyCryptoFact(legacy[index]) != fact.legacy {
			return false
		}
		if bearer[index] != fact.bearer || !sameOpenAPIAuth(auth[index], fact.auth) {
			return false
		}
	}
	return true
}

// generate 业务作用：以同一策略快照合并静态保护与当前scope要求，生成关联原代次的完整候选。
// 参数说明：
// - snapshot：原handler策略域的一次不可变视图，不在循环中重读当前登记表。
// - mount：原目录已经确认的对外路径前缀。
// 返回：完整独立文档或固定错误；不改变原静态材料、策略覆盖或请求准入，不执行日志IO。
func (s *openAPIState) generate(snapshot *naauthz.DecisionSnapshot, mount string) (*naopenapi.Document, error) {
	contracts := append([]naopenapi.RouteContract{}, s.contracts...)
	for index := range contracts {
		fact := s.facts[index]
		path := nawebscope.MountedPath(mount, fact.path)
		decision := snapshot.Decide(fact.method+" "+path, nil)
		contracts[index].Path = path
		contracts[index].AuthRequired = fact.protected || fact.bearer.declared == BearerRequired || decision.Matched
	}
	return naopenapi.GenerateWithLimits(s.title, s.version, contracts, s.limits)
}

// String 业务作用：默认格式化不展开固定业务schema、路径或响应材料。
// 参数说明: 无。
// 返回：固定类型摘要，不生成文档或读取策略。
func (p OpenAPIPlan) String() string {
	return "naweb.OpenAPIPlan"
}

// GoString 业务作用：详细格式化同样保护计划内部静态合同。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p OpenAPIPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构化日志不自动遍历计划中的业务默认值或schema。
// 参数说明: 无。
// 返回：固定类型摘要，不调用宿主代码。
func (p OpenAPIPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
