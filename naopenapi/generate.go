package naopenapi

import (
	"encoding/json"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

type generator struct {
	limits        Limits
	schemas       map[string]any
	values        int
	parameters    int
	responseCount int
}

// Generate 业务作用：从已审核的显式静态合同生成确定OpenAPI 3.1，不扫描源码或修改实际HTTP路由。
// 参数说明：
// - title：非空白公开API标题，输出保留原文。
// - version：非空白公开API业务版本，输出保留原文。
// - routes：宿主已完成安全审计的固定目录，schema、参数、响应及身份声明必须显式准确。
// 返回：完整有界文档；任一合同或容量失败无部分结果，不证明handler实际符合schema或已安装认证授权。
func Generate(title, version string, routes []RouteContract) (*Document, error) {
	return GenerateWithLimits(title, version, routes, DefaultLimits())
}

// GenerateWithLimits 业务作用：在完整原始输入预算内生成一次不可变文档，并在编码分配前限定最终JSON大小。
// 参数说明：
// - title：非空白标题，最多4096字节UTF-8。
// - version：非空白公开业务版本，最多4096字节UTF-8。
// - routes：已审核且调用期间不并发改写的显式路由及DTO合同，不执行其中任何宿主回调。
// - limits：全部正数的总预算，受本包硬上限约束。
// 返回：所有校验和编码实际完成后的独立文档；失败无交付、IO、后台工作或部分路由发布。
func GenerateWithLimits(title, version string, routes []RouteContract, limits Limits) (*Document, error) {
	if err := preflight(title, version, routes, limits); err != nil {
		return nil, err
	}
	g := generator{
		limits: limits,
		schemas: map[string]any{
			"Problem": problemSchema(),
		},
	}
	paths := make(map[string]any)
	seen := make(map[string]bool)
	ids := make(map[string]bool)
	schemes := make(map[string]any)
	for _, route := range routes {
		method := strings.ToLower(route.Method)
		switch method {
		case "get", "put", "post", "delete", "patch", "head", "options", "trace":
		default:
			return nil, ErrContract
		}
		parameters, err := pathParameters(route.Path)
		if err != nil {
			return nil, err
		}
		g.parameters += len(parameters) + len(route.Parameters)
		if g.parameters > limits.MaxParameters {
			return nil, ErrCapacity
		}
		parameterKeys := make(map[string]bool)
		for _, parameter := range route.Parameters {
			if !validParameter(parameter) {
				return nil, ErrContract
			}
			name := parameter.Name
			if parameter.Location == Header {
				name = strings.ToLower(name)
			}
			key := string(parameter.Location) + " " + name
			if parameterKeys[key] {
				return nil, ErrConflict
			}
			parameterKeys[key] = true
			schema, err := g.register(parameter.Schema)
			if err != nil {
				return nil, err
			}
			parameters = append(parameters, map[string]any{
				"name":     parameter.Name,
				"in":       string(parameter.Location),
				"required": parameter.Required,
				"schema":   schema,
			})
		}
		sort.Slice(parameters, func(i, j int) bool {
			left, right := parameters[i], parameters[j]
			if left["in"] != right["in"] {
				return left["in"].(string) < right["in"].(string)
			}
			return left["name"].(string) < right["name"].(string)
		})
		key := method + " " + route.Path
		id := stableID(route.OperationID)
		if seen[key] || id == "" || ids[id] {
			return nil, ErrConflict
		}
		seen[key], ids[id] = true, true
		responses, err := g.responses(route)
		if err != nil {
			return nil, err
		}
		operation := map[string]any{
			"operationId": id,
			"responses":   responses,
		}
		if route.Streaming {
			operation["x-streaming"] = true
		}
		if len(parameters) != 0 {
			operation["parameters"] = parameters
		}
		if route.RequestSchema != nil && route.Consumes == nil {
			return nil, ErrContract
		}
		if route.Consumes != nil {
			media, err := mediaType(*route.Consumes, route.PreserveMediaParameters)
			if err != nil {
				return nil, err
			}
			schema, err := g.optionalSchema(route.RequestSchema)
			if err != nil {
				return nil, err
			}
			operation["requestBody"] = map[string]any{
				"required": true,
				"content":  content(media, schema),
			}
		}
		for _, detail := range []struct {
			name   string
			schema *SchemaContract
		}{
			{
				name:   "x-nasa-plaintext-request-schema",
				schema: route.PlaintextRequestSchema,
			},
			{
				name:   "x-nasa-plaintext-response-schema",
				schema: route.PlaintextResponseSchema,
			},
		} {
			if detail.schema != nil {
				ref, err := g.register(*detail.schema)
				if err != nil {
					return nil, err
				}
				operation[detail.name] = ref
			}
		}
		if route.Authentication != nil {
			if err := g.applyAuthentication(route, schemes, operation, responses); err != nil {
				return nil, err
			}
		} else if route.AuthRequired {
			schemes["bearerAuth"] = map[string]any{
				"type":         "http",
				"scheme":       "bearer",
				"bearerFormat": "JWT",
			}
			operation["security"] = []any{map[string]any{"bearerAuth": []any{}}}
			// 受保护合同的401和403固定指向标准问题响应，不让显式额外响应掩盖身份与授权拒绝语义。
			responses["401"] = reference("responses", "Unauthorized")
			responses["403"] = reference("responses", "Forbidden")
		}
		for status, name := range map[string]string{
			"400": "BadRequest",
			"500": "InternalError",
		} {
			if _, exists := responses[status]; !exists {
				responses[status] = reference("responses", name)
			}
		}
		g.responseCount += len(responses)
		if g.responseCount > limits.MaxResponses {
			return nil, ErrCapacity
		}
		operations, exists := paths[route.Path]
		if !exists {
			operations = make(map[string]any)
			paths[route.Path] = operations
		}
		operations.(map[string]any)[method] = operation
	}
	components := map[string]any{
		"schemas": g.schemas,
		"responses": map[string]any{
			"BadRequest":    problemResponse("Bad request"),
			"Unauthorized":  problemResponse("Unauthorized"),
			"Forbidden":     problemResponse("Forbidden"),
			"InternalError": problemResponse("Internal server error"),
		},
	}
	if len(schemes) != 0 {
		components["securitySchemes"] = schemes
	}
	value := map[string]any{
		"openapi": "3.1.0",
		"info": map[string]any{
			"title":   title,
			"version": version,
		},
		"paths":      paths,
		"components": components,
	}
	// 先计算包括转义、标点和所有重复引用的完整编码成本，不能先构造过大JSON再检查长度。
	remaining := limits.MaxDocumentBytes
	if !measureJSON(value, &remaining) {
		return nil, ErrCapacity
	}
	body, err := json.Marshal(value)
	if err != nil {
		return nil, ErrSchema
	}
	return &Document{state: &documentState{
		body:    body,
		routes:  len(routes),
		schemas: len(g.schemas),
	}}, nil
}

// register 业务作用：登记显式schema并要求同名结构相同，避免路由顺序覆盖DTO合同。
// 参数说明：
// - contract：稳定组件名与完整JSONSchema文本，每次出现都计入解析总工作预算。
// 返回：受检组件引用；新名写入本次私有候选，同名异构或容量失败不交付文档，不校验关键字或引用目标语义。
func (g *generator) register(contract SchemaContract) (map[string]any, error) {
	if len(contract.Name) == 0 || len(contract.Name) > 128 {
		return nil, ErrSchema
	}
	for _, char := range contract.Name {
		if !asciiAlnum(char) && char != '.' && char != '-' && char != '_' {
			return nil, ErrSchema
		}
	}
	schema, err := g.parseSchema(contract.JSONSchema)
	if err != nil {
		return nil, err
	}
	if existing, ok := g.schemas[contract.Name]; ok {
		if !reflect.DeepEqual(existing, schema) {
			return nil, ErrConflict
		}
	} else {
		if len(g.schemas) >= g.limits.MaxSchemas {
			return nil, ErrCapacity
		}
		g.schemas[contract.Name] = schema
	}
	return reference("schemas", contract.Name), nil
}

// optionalSchema 业务作用：保留未声明schema的空对象，不猜测handler的请求或响应类型。
// 参数说明：
// - contract：显式schema或缺席值。
// 返回：受检引用或独立空对象；不因缺席推导DTO能力。
func (g *generator) optionalSchema(contract *SchemaContract) (map[string]any, error) {
	if contract == nil {
		return map[string]any{}, nil
	}
	return g.register(*contract)
}

// responses 业务作用：构造显式成功和额外响应，拒绝业务声明中的重复状态与无体状态正文。
// 参数说明：
// - route：本次固定路由响应、媒体和流式合同。
// 返回：独立候选响应表；200..399成功状态、100..599额外状态及媒体/schema约束不成立时拒绝。
func (g *generator) responses(route RouteContract) (map[string]any, error) {
	if route.SuccessStatus < 200 || route.SuccessStatus > 399 || route.Streaming && route.Produces == nil {
		return nil, ErrContract
	}
	media := "application/json"
	if route.Produces != nil {
		media = *route.Produces
	}
	media, err := mediaType(media, route.PreserveMediaParameters)
	if err != nil {
		return nil, err
	}
	schema, err := g.optionalSchema(route.ResponseSchema)
	if err != nil {
		return nil, err
	}
	success := map[string]any{"description": "Successful response"}
	if noBody(route.SuccessStatus) {
		if route.ResponseSchema != nil {
			return nil, ErrContract
		}
	} else {
		success["content"] = content(media, schema)
	}
	responses := map[string]any{strconv.Itoa(int(route.SuccessStatus)): success}
	for _, response := range route.AdditionalResponses {
		if !validResponseDeclaration(response) {
			return nil, ErrContract
		}
		key := strconv.Itoa(int(response.Status))
		if _, exists := responses[key]; exists {
			return nil, ErrConflict
		}
		value, err := g.response(response, route.PreserveMediaParameters)
		if err != nil {
			return nil, err
		}
		responses[key] = value
	}
	return responses, nil
}

// validResponseDeclaration 预检显式响应声明的状态及正文组合。
//
// 业务作用：业务与身份使用同一响应语法，无正文状态不得声明媒体或 schema。
// 参数说明:
//   - response：静态状态、描述及本来源的媒体与 schema。
//
// 返回：状态、描述与正文规则均合法时为 true。
func validResponseDeclaration(response ResponseContract) bool {
	return response.Status >= 100 && response.Status <= 599 && strings.TrimSpace(response.Description) != "" &&
		(!noBody(response.Status) || response.MediaType == nil && response.Schema == nil && len(response.AdditionalMedia) == 0) &&
		(response.Schema == nil || response.MediaType != nil)
}

// response 生成一项已经过状态预检的业务或身份响应。
//
// 业务作用：同一来源内禁止媒体产生歧义，独立媒体必须各自匹配 schema。
// 参数说明:
//   - response：已通过状态和正文声明预检的响应。
//   - preserveParameters：线上合同要求原样保留合法媒体参数时为 true。
//
// 返回：本次文档专用响应对象；媒体或 schema 非法时拒绝。
func (g *generator) response(response ResponseContract, preserveParameters bool) (map[string]any, error) {
	value := map[string]any{"description": response.Description}
	mediaEntries := make(map[string]any)
	if response.MediaType != nil {
		media, err := mediaType(*response.MediaType, preserveParameters)
		if err != nil {
			return nil, err
		}
		schema, err := g.optionalSchema(response.Schema)
		if err != nil {
			return nil, err
		}
		mediaEntries[media] = map[string]any{"schema": schema}
	}
	for _, alternate := range response.AdditionalMedia {
		media, err := mediaType(alternate.MediaType, preserveParameters)
		if err != nil {
			return nil, err
		}
		if _, exists := mediaEntries[media]; exists {
			return nil, ErrConflict
		}
		schema, err := g.optionalSchema(alternate.Schema)
		if err != nil {
			return nil, err
		}
		mediaEntries[media] = map[string]any{"schema": schema}
	}
	if len(mediaEntries) != 0 {
		value["content"] = mediaEntries
	}
	return value, nil
}

// content 业务作用：把显式媒体类型与受检schema组装为标准OpenAPI content对象。
// 参数说明：
// - media：受检媒体类型。
// - schema：本次候选内的组件引用或空schema。
// 返回：独立结构，不探测正文或调用业务序列化器。
func content(media string, schema any) map[string]any {
	return map[string]any{media: map[string]any{"schema": schema}}
}

// reference 业务作用：引用本次文档固定组件域，不从外部加载schema或响应。
// 参数说明：
// - domain：本包固定schemas或responses域。
// - name：已限定的组件名。
// 返回：本地组件引用，不验证引用目标的JSONSchema语义。
func reference(domain, name string) map[string]any {
	return map[string]any{"$ref": "#/components/" + domain + "/" + name}
}

// problemSchema 业务作用：为标准认证、授权和服务错误提供一致的ProblemDetails结构合同。
// 参数说明: 无。
// 返回：独立对象schema，要求type/title/status/code，不安装HTTP错误处理器。
func problemSchema() map[string]any {
	return map[string]any{
		"type":     "object",
		"required": []any{"type", "title", "status", "code"},
		"properties": map[string]any{
			"type": map[string]any{
				"type":   "string",
				"format": "uri-reference",
			},
			"title": map[string]any{"type": "string"},
			"status": map[string]any{
				"type":    "integer",
				"minimum": json.Number("100"),
				"maximum": json.Number("599"),
			},
			"code":       map[string]any{"type": "string"},
			"detail":     map[string]any{"type": "string"},
			"request_id": map[string]any{"type": "string"},
		},
	}
}

// problemResponse 业务作用：把标准问题响应关联到同一Problem schema，避免每条路由重复定义。
// 参数说明：
// - description：本包固定公开错误描述。
// 返回：独立application/problem+json响应合同，不写实际HTTP响应。
func problemResponse(description string) map[string]any {
	return map[string]any{
		"description": description,
		"content":     content("application/problem+json", reference("schemas", "Problem")),
	}
}
