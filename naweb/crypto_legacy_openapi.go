package naweb

import (
	"net/http"

	"nasa/naopenapi"
)

const legacyAESRequestSchemaJSON = `{
  "type":"object",
  "additionalProperties":false,
  "required":["data"],
  "properties":{
    "data":{"type":"string","minLength":24,"pattern":"^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/][AQgw]==|[A-Za-z0-9+/]{2}[AEIMQUYcgkosw048]=)?$"}
  }
}`

const legacyAESResponseSchemaJSON = `{
  "type":"object",
  "additionalProperties":false,
  "required":["code"],
  "properties":{
    "code":{"type":"integer","format":"int32","minimum":-2147483648,"maximum":2147483647},
    "msg":{"type":["string","null"]},
    "data":{"oneOf":[{"type":"string","minLength":24,"pattern":"^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/][AQgw]==|[A-Za-z0-9+/]{2}[AEIMQUYcgkosw048]=)?$"},{"type":"null"}]}
  }
}`

const legacyAESBase64JSON = `{"type":"string","minLength":24,"pattern":"^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/][AQgw]==|[A-Za-z0-9+/]{2}[AEIMQUYcgkosw048]=)?$"}`
const legacyRSABase64JSON = `{"type":"string","minLength":172,"pattern":"^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/][AQgw]==|[A-Za-z0-9+/]{2}[AEIMQUYcgkosw048]=)?$"}`

const legacyRSARequestSchemaJSON = `{
  "type":"object","additionalProperties":false,"required":["data"],
  "properties":{"data":` + legacyRSABase64JSON + `}
}`

const legacyRSAResponseSchemaJSON = `{
  "type":"object","additionalProperties":false,"required":["code"],
  "properties":{
    "code":{"type":"integer","format":"int32","minimum":-2147483648,"maximum":2147483647},
    "msg":{"type":["string","null"]},
    "data":{"oneOf":[` + legacyRSABase64JSON + `,{"type":"null"}]}
  }
}`

const legacyRSAAESRequestSchemaJSON = `{
  "type":"object","additionalProperties":false,"required":["data","aes"],
  "properties":{"data":` + legacyAESBase64JSON + `,"aes":` + legacyRSABase64JSON + `}
}`

const legacyRSAAESResponseSchemaJSON = `{
  "type":"object","additionalProperties":false,"required":["code"],
  "properties":{
    "code":{"type":"integer","format":"int32","minimum":-2147483648,"maximum":2147483647},
    "msg":{"type":["string","null"]},
    "data":{"oneOf":[` + legacyAESBase64JSON + `,{"type":"null"}]},
    "aes":` + legacyRSABase64JSON + `
  },
  "if":{"required":["data"],"properties":{"data":{"type":"string"}}},
  "then":{"required":["aes"]},
  "else":{"not":{"required":["aes"]}}
}`

const legacyCryptoFailureSchemaJSON = `{
  "type":"object",
  "additionalProperties":false,
  "required":["code","msg"],
  "properties":{
    "code":{"type":"integer","enum":[400,413,415,503]},
    "msg":{"type":"string"}
  }
}`

type legacyCryptoOpenAPIFact struct {
	enabled   bool
	algorithm legacyCryptoAlgorithm
	request   bool
	response  bool
	trusted   *legacyDisableHeaderState
}

// legacyCryptoFact 从已冻结路由取得历史协议的算法和传输方向。
//
// 业务作用：确保文档与实际 HTTP 装配使用同一有效的协议声明。
// 参数说明:
//   - route：当前路由的可选历史协议声明。
//
// 返回：返回可与文档比较的事实；未声明历史协议时返回零值。
func legacyCryptoFact(route *legacyCryptoRoute) legacyCryptoOpenAPIFact {
	if route == nil {
		return legacyCryptoOpenAPIFact{}
	}
	return legacyCryptoOpenAPIFact{
		enabled:   true,
		algorithm: route.state.snapshot.Load().protocol.active.algorithm,
		request:   route.decryptRequest,
		response:  route.encryptResponse,
		trusted:   route.disable,
	}
}

// applyLegacyCryptoOpenAPI 从冻结的算法及传输方向生成历史协议文档。
//
// 业务作用：准确描述同一 JSON 媒体下的密文信封和公开失败结构，保留明文 DTO 声明。
// 参数说明:
//   - fact：本次实际装配的算法与传输方向。
//   - contract：需要补齐传输定义的单端点文档候选。
//
// 返回：成功时贡献协议 schema 和公开状态，正文不可封装或结果声明冲突时返回文档错误。
func applyLegacyCryptoOpenAPI(fact legacyCryptoOpenAPIFact, contract *naopenapi.RouteContract) error {
	if len(contract.AdditionalResponses) > 500 {
		return ErrOpenAPIInvalid
	}
	// 响应加密依赖完整 BaseResponse，不允许文档声明流式或无正文结果。
	if fact.response && (contract.Streaming || contract.Method == http.MethodHead || !modernCryptoResponseStatusAllowed(int(contract.SuccessStatus))) {
		return ErrOpenAPIInvalid
	}
	media := LegacyCryptoMediaType
	prefix, requestSchema, responseSchema := legacyCryptoEnvelopeSchema(fact.algorithm)
	responseEnvelope := &naopenapi.SchemaContract{
		Name:       prefix + "Response",
		JSONSchema: responseSchema,
	}
	failure := &naopenapi.SchemaContract{
		Name:       prefix + "Failure",
		JSONSchema: legacyCryptoFailureSchemaJSON,
	}
	if fact.request {
		contract.PlaintextRequestSchema = contract.RequestSchema
		contract.Consumes = &media
		contract.RequestSchema = &naopenapi.SchemaContract{
			Name:       prefix + "Request",
			JSONSchema: requestSchema,
		}
	}
	if fact.response {
		contract.PlaintextResponseSchema = contract.ResponseSchema
		contract.Produces, contract.ResponseSchema = &media, responseEnvelope
	}
	responses := make([]naopenapi.ResponseContract, 0, len(contract.AdditionalResponses)+4)
	byStatus := make(map[uint16]int, len(contract.AdditionalResponses))
	for _, response := range contract.AdditionalResponses {
		if _, exists := byStatus[response.Status]; exists {
			return ErrOpenAPIInvalid
		}
		if fact.response {
			if !modernCryptoResponseStatusAllowed(int(response.Status)) || len(response.AdditionalMedia) != 0 {
				return ErrOpenAPIInvalid
			}
			response.MediaType, response.Schema = &media, responseEnvelope
		} else {
			response.AdditionalMedia = append([]naopenapi.MediaContract(nil), response.AdditionalMedia...)
		}
		byStatus[response.Status] = len(responses)
		responses = append(responses, response)
	}
	rejections := [...]naopenapi.ResponseContract{
		{
			Status:      http.StatusBadRequest,
			Description: "Invalid legacy encrypted request",
			MediaType:   &media,
			Schema:      failure,
		},
		{
			Status:      http.StatusRequestEntityTooLarge,
			Description: "Legacy encrypted request too large",
			MediaType:   &media,
			Schema:      failure,
		},
		{
			Status:      http.StatusUnsupportedMediaType,
			Description: "Unsupported legacy encrypted request media",
			MediaType:   &media,
			Schema:      failure,
		},
		{
			Status:      http.StatusServiceUnavailable,
			Description: "Legacy encrypted service unavailable",
			MediaType:   &media,
			Schema:      failure,
		},
	}
	for _, rejected := range rejections {
		if !fact.request {
			switch rejected.Status {
			case http.StatusBadRequest:
				rejected.Description = "Idempotency key on encrypted response route"
			case http.StatusRequestEntityTooLarge:
				continue
			case http.StatusUnsupportedMediaType:
				if contract.Consumes == nil {
					continue
				}
				plain := "text/plain"
				rejected.Description = "Unsupported request media"
				rejected.MediaType = &plain
				rejected.Schema = &naopenapi.SchemaContract{
					Name:       "NasaWebRequestMediaFailure",
					JSONSchema: `{"type":"string"}`,
				}
			}
		}
		if index, exists := byStatus[rejected.Status]; exists {
			addCryptoFailureMedia(&responses[index], *rejected.MediaType, rejected.Schema, prefix+"FailureWith_")
			continue
		}
		responses = append(responses, rejected)
	}
	contract.AdditionalResponses = responses
	return nil
}

// legacyCryptoEnvelopeSchema 取得固定算法的传输结构。
//
// 业务作用：区分 data 使用的算法及 RSA_AES 会话密钥包装字段。
// 参数说明:
//   - algorithm：已由兼容运行时冻结的具体算法。
//
// 返回：返回本算法的组件名称前缀、请求信封和响应信封。
func legacyCryptoEnvelopeSchema(algorithm legacyCryptoAlgorithm) (string, string, string) {
	switch algorithm {
	case legacyCryptoRSA:
		return "NasaWebLegacyRSA", legacyRSARequestSchemaJSON, legacyRSAResponseSchemaJSON
	case legacyCryptoRSAAES:
		return "NasaWebLegacyRSAAES", legacyRSAAESRequestSchemaJSON, legacyRSAAESResponseSchemaJSON
	default:
		return "NasaWebLegacyAES", legacyAESRequestSchemaJSON, legacyAESResponseSchemaJSON
	}
}
