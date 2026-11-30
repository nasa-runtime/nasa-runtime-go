package naopenapi

import (
	"encoding/json"
	"mime"
	"strings"
	"unicode/utf8"
)

// preflight 业务作用：在schema解析或大规模候选分配前限定整个原始目录及文本，重复schema同样计费。
// 参数说明：
// - title：原公开标题。
// - version：原业务版本。
// - routes：完整原始静态路由目录。
// - limits：本次总额度。
// 返回：完整合法预算为nil；任意单项或累计超限不进入生成，不调用宿主代码。
func preflight(title, version string, routes []RouteContract, limits Limits) error {
	if limits.MaxRoutes <= 0 || limits.MaxRoutes > 4096 || limits.MaxInputBytes <= 0 || limits.MaxInputBytes > 64<<20 || limits.MaxDocumentBytes <= 0 || limits.MaxDocumentBytes > 64<<20 || limits.MaxSchemas <= 0 || limits.MaxSchemas > 16384 || limits.MaxParameters <= 0 || limits.MaxParameters > 65536 || limits.MaxResponses <= 0 || limits.MaxResponses > 65536 || limits.MaxSchemaValues <= 0 || limits.MaxSchemaValues > 1<<20 || limits.MaxSchemaDepth <= 0 || limits.MaxSchemaDepth > 128 {
		return ErrCapacity
	}
	if len(routes) > limits.MaxRoutes {
		return ErrCapacity
	}
	remaining := limits.MaxInputBytes
	if !chargeText(title, 4096, &remaining) || !chargeText(version, 4096, &remaining) {
		return ErrCapacity
	}
	if strings.TrimSpace(title) == "" || strings.TrimSpace(version) == "" {
		return ErrContract
	}
	parameters, responses := 0, 0
	for _, route := range routes {
		var authenticationResponses []ResponseContract
		if auth := route.Authentication; auth != nil {
			if !chargeText(auth.SchemeID, 128, &remaining) || !chargeText(auth.Header, 128, &remaining) {
				return ErrCapacity
			}
			authenticationResponses = auth.Responses
		}
		if len(route.Parameters) > 256 || len(route.AdditionalResponses) > 500 || len(authenticationResponses) > 16 {
			return ErrCapacity
		}
		parameters += len(route.Parameters)
		responses += len(route.AdditionalResponses) + len(authenticationResponses) + 1
		if parameters > limits.MaxParameters || responses > limits.MaxResponses {
			return ErrCapacity
		}
		if !chargeText(route.Method, 16, &remaining) || !chargeText(route.Path, 8192, &remaining) || !chargeText(route.OperationID, 4096, &remaining) {
			return ErrCapacity
		}
		for _, media := range []*string{route.Consumes, route.Produces} {
			if media != nil && !chargeText(*media, 255, &remaining) {
				return ErrCapacity
			}
		}
		for _, schema := range []*SchemaContract{route.RequestSchema, route.ResponseSchema, route.PlaintextRequestSchema, route.PlaintextResponseSchema} {
			if schema != nil && !chargeSchema(*schema, &remaining) {
				return ErrCapacity
			}
		}
		for _, parameter := range route.Parameters {
			if !chargeText(parameter.Name, 128, &remaining) || !chargeText(string(parameter.Location), 16, &remaining) || !chargeSchema(parameter.Schema, &remaining) {
				return ErrCapacity
			}
		}
		if !chargeResponses(route.AdditionalResponses, &remaining) || !chargeResponses(authenticationResponses, &remaining) {
			return ErrCapacity
		}
	}
	return nil
}

// chargeResponses 保留响应描述及原 schema 的输入预算。
//
// 业务作用：身份和业务响应共用相同的字节边界，重复媒体也消耗原文额度。
// 参数说明:
//   - responses：原声明的一组响应状态及媒体。
//   - remaining：当前文档尚可接收的原文额度。
//
// 返回：此组全部在原限额内为 true 并扣除所用额度。
func chargeResponses(responses []ResponseContract, remaining *int) bool {
	for _, response := range responses {
		if !chargeText(response.Description, 4096, remaining) ||
			response.MediaType != nil && !chargeText(*response.MediaType, 255, remaining) ||
			response.Schema != nil && !chargeSchema(*response.Schema, remaining) ||
			len(response.AdditionalMedia) > 16 {
			return false
		}
		for _, alternate := range response.AdditionalMedia {
			if !chargeText(alternate.MediaType, 255, remaining) ||
				alternate.Schema != nil && !chargeSchema(*alternate.Schema, remaining) {
				return false
			}
		}
	}
	return true
}

// chargeText 业务作用：按原UTF-8字节为单项及整批预约容量，不让转义或重复引用逃过后续输出预算。
// 参数说明：
// - text：原合同文本。
// - maximum：当前字段字节上限。
// - remaining：本次整批剩余原文额度。
// 返回：编码与两级容量满足时扣减并true，否则false；无部分文档交付。
func chargeText(text string, maximum int, remaining *int) bool {
	if len(text) > maximum || len(text) > *remaining || !utf8.ValidString(text) {
		return false
	}
	*remaining -= len(text)
	return true
}

// chargeSchema 业务作用：对每次schema声明计入完整名字及原JSON成本，而非只计去重后大小。
// 参数说明：
// - contract：显式schema合同。
// - remaining：整批原文剩余额度。
// 返回：单schema最多1MiB且整批预算满足时true，不解析或展开schema。
func chargeSchema(contract SchemaContract, remaining *int) bool {
	return chargeText(contract.Name, 128, remaining) && chargeText(contract.JSONSchema, MaxSchemaBytes, remaining)
}

// stableID 业务作用：按Unicode码点稳定归一handler标识，唯一性由完整文档生成门禁保证。
// 参数说明：
// - text：固定operation标识，不作为可执行函数名使用。
// 返回：ASCII字母数字保持，其他码点各为一个下划线，不以不同原文逃过归一后重名检查。
func stableID(text string) string {
	return strings.Map(func(char rune) rune {
		if asciiAlnum(char) {
			return char
		}
		return '_'
	}, text)
}

// asciiAlnum 业务作用：为协议名称和标识提供明确ASCII集合，避免Unicode相似字被当成HTTP token。
// 参数说明：
// - char：待检查码点。
// 返回：仅ASCII字母或数字为true。
func asciiAlnum(char rune) bool {
	return char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9'
}

// validParameter 业务作用：限定query/header参数位置和名称，并为header去重保留大小写无关语义。
// 参数说明：
// - parameter：原显式参数，schema另行登记。
// 返回：1..128字节HTTP token，query额外允许方括号；不接受任意位置、空白或控制字符。
func validParameter(parameter ParameterContract) bool {
	if parameter.Location != Query && parameter.Location != Header || len(parameter.Name) == 0 || len(parameter.Name) > 128 {
		return false
	}
	for _, char := range parameter.Name {
		if asciiAlnum(char) || strings.ContainsRune("!#$%&'*+-.^_`|~", char) || parameter.Location == Query && (char == '[' || char == ']') {
			continue
		}
		return false
	}
	return true
}

// mediaType 业务作用：按合同生成线上媒体表示，旧媒体沿用主体，精确媒体保留参数。
// 参数说明：
// - text：最多 255 字节原声明。
// - preserveParameters：线上精确匹配参数时保留完整媒体值。
// 返回：受检媒体键；非法主体或无效的精确媒体声明拒绝。
func mediaType(text string, preserveParameters bool) (string, error) {
	if len(text) > 255 {
		return "", ErrContract
	}
	media, _, _ := strings.Cut(text, ";")
	media = strings.TrimSpace(media)
	parts := strings.Split(media, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", ErrContract
	}
	for _, part := range parts {
		for _, char := range part {
			if !asciiAlnum(char) && !strings.ContainsRune("!#$&^_.+-", char) {
				return "", ErrContract
			}
		}
	}
	if preserveParameters {
		if strings.TrimSpace(text) != text || strings.ContainsAny(text, "\r\n\x00") {
			return "", ErrContract
		}
		if _, _, err := mime.ParseMediaType(text); err != nil {
			return "", ErrContract
		}
		return text, nil
	}
	return media, nil
}

// pathParameters 业务作用：从明确模板提取整段唯一占位符，拒绝将不完整模板当作静态路径发布。
// 参数说明：
// - path：以斜杠开头且不含query或fragment的固定模板。
// 返回：必填string路径参数；仅支持完整{name}段，不执行chi正则或动态通配推断。
func pathParameters(path string) ([]map[string]any, error) {
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "?#") {
		return nil, ErrContract
	}
	names := make(map[string]bool)
	parameters := make([]map[string]any, 0)
	for _, segment := range strings.Split(path, "/") {
		if !strings.ContainsAny(segment, "{}") {
			continue
		}
		if len(segment) < 3 || segment[0] != '{' || segment[len(segment)-1] != '}' {
			return nil, ErrContract
		}
		name := segment[1 : len(segment)-1]
		if strings.ContainsAny(name, "{}") || names[name] {
			return nil, ErrContract
		}
		names[name] = true
		parameters = append(parameters, map[string]any{
			"name":     name,
			"in":       "path",
			"required": true,
			"schema":   map[string]any{"type": "string"},
		})
	}
	return parameters, nil
}

// noBody 业务作用：统一限定明确禁止响应正文的状态，避免额外响应绕过主要成功响应的约束。
// 参数说明：
// - status：固定响应状态。
// 返回：204、205或304为true，不推断实际handler输出。
func noBody(status uint16) bool {
	return status == 204 || status == 205 || status == 304
}

// measureJSON 业务作用：在最终编码分配前累计完整JSON的标点、转义、键和值成本，避免输出额度成为事后检查。
// 参数说明：
// - value：仅由本包构造的受检JSON树，不接受宿主Marshaler或任意反射对象。
// - remaining：本次最终文档剩余字节额度。
// 返回：能完整编码且在预算内时true并扣减，超限或非本包类型false，不分配最终JSON。
func measureJSON(value any, remaining *int) bool {
	cost := 0
	switch value := value.(type) {
	case nil:
		cost = 4
	case bool:
		cost = 4
		if !value {
			cost = 5
		}
	case string:
		cost = 2
		for _, char := range value {
			switch {
			case char == '\b' || char == '\f' || char == '\n' || char == '\r' || char == '\t':
				cost += 2
			case char < 0x20 || char == '<' || char == '>' || char == '&' || char == '\u2028' || char == '\u2029':
				cost += 6
			case char == '"' || char == '\\':
				cost += 2
			default:
				cost += utf8.RuneLen(char)
			}
		}
	case json.Number:
		cost = len(value)
	case map[string]any:
		cost = 2
		if len(value) != 0 {
			cost += 2*len(value) - 1
		}
		for key, child := range value {
			if !measureJSON(key, remaining) || !measureJSON(child, remaining) {
				return false
			}
		}
	case []any:
		cost = 2 + max(0, len(value)-1)
		for _, child := range value {
			if !measureJSON(child, remaining) {
				return false
			}
		}
	case []map[string]any:
		cost = 2 + max(0, len(value)-1)
		for _, child := range value {
			if !measureJSON(child, remaining) {
				return false
			}
		}
	default:
		return false
	}
	if cost > *remaining {
		return false
	}
	*remaining -= cost
	return true
}
