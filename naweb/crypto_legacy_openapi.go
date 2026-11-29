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

const legacyAESFailureSchemaJSON = `{
  "type":"object",
  "additionalProperties":false,
  "required":["code","msg"],
  "properties":{
    "code":{"type":"integer","enum":[400,413,415,503]},
    "msg":{"type":"string"}
  }
}`

type legacyAESOpenAPIDirection uint8

const (
	noLegacyAES legacyAESOpenAPIDirection = iota
	legacyAESRequestOnly
	legacyAESRequestAndResponse
)

// legacyAESOpenAPIMode 从授权路由冻结旧 AES 的传输方向。
//
// 业务作用：确保文档与实际 HTTP 装配使用同一有效的协议声明。
// 参数说明:
//   - route：当前路由的可选历史协议声明。
//
// 返回：返回无历史协议、仅请求或双向的事实，运行时缺席时返回 false。
func legacyAESOpenAPIMode(route *LegacyAESRoute) (legacyAESOpenAPIDirection, bool) {
	if route == nil {
		return noLegacyAES, true
	}
	if route.Runtime == nil || route.Runtime.state == nil {
		return noLegacyAES, false
	}
	if route.EncryptResponse {
		return legacyAESRequestAndResponse, true
	}
	return legacyAESRequestOnly, true
}

// applyLegacyAESOpenAPI 从已经声明的传输方向生成旧 AES 端点文档。
//
// 业务作用：准确描述同一 JSON 媒体下的密文信封和公开失败结构，保留明文 DTO 声明。
// 参数说明:
//   - direction：本次实际装配的请求和响应方向。
//   - contract：需要补齐传输定义的单端点文档候选。
//
// 返回：成功时贡献协议 schema 和公开状态，正文不可封装或结果声明冲突时返回文档错误。
func applyLegacyAESOpenAPI(direction legacyAESOpenAPIDirection, contract *naopenapi.RouteContract) error {
	if len(contract.AdditionalResponses) > 500 {
		return ErrOpenAPIInvalid
	}
	duplex := direction == legacyAESRequestAndResponse
	// 双向路由只在完整 BaseResponse 存在时发布，不允许文档声明流式或无正文结果。
	if duplex && (contract.Streaming || contract.Method == http.MethodHead || !modernCryptoResponseStatusAllowed(int(contract.SuccessStatus))) {
		return ErrOpenAPIInvalid
	}
	media := LegacyCryptoMediaType
	request := &naopenapi.SchemaContract{
		Name:       "NasaWebLegacyAESRequest",
		JSONSchema: legacyAESRequestSchemaJSON,
	}
	responseEnvelope := &naopenapi.SchemaContract{
		Name:       "NasaWebLegacyAESResponse",
		JSONSchema: legacyAESResponseSchemaJSON,
	}
	failure := &naopenapi.SchemaContract{
		Name:       "NasaWebLegacyAESFailure",
		JSONSchema: legacyAESFailureSchemaJSON,
	}
	contract.PlaintextRequestSchema = contract.RequestSchema
	contract.Consumes, contract.RequestSchema = &media, request
	if duplex {
		contract.PlaintextResponseSchema = contract.ResponseSchema
		contract.Produces, contract.ResponseSchema = &media, responseEnvelope
	}
	responses := make([]naopenapi.ResponseContract, 0, len(contract.AdditionalResponses)+4)
	byStatus := make(map[uint16]int, len(contract.AdditionalResponses))
	for _, response := range contract.AdditionalResponses {
		if _, exists := byStatus[response.Status]; exists {
			return ErrOpenAPIInvalid
		}
		if duplex {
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
	for _, rejected := range [...]struct {
		status      uint16
		description string
	}{
		{
			status:      http.StatusBadRequest,
			description: "Invalid legacy AES request",
		},
		{
			status:      http.StatusRequestEntityTooLarge,
			description: "Legacy AES request too large",
		},
		{
			status:      http.StatusUnsupportedMediaType,
			description: "Unsupported legacy AES request media",
		},
		{
			status:      http.StatusServiceUnavailable,
			description: "Legacy AES service unavailable",
		},
	} {
		if index, exists := byStatus[rejected.status]; exists {
			addCryptoFailureMedia(&responses[index], media, failure, "NasaWebLegacyAESFailureWith_")
			continue
		}
		responses = append(responses, naopenapi.ResponseContract{
			Status:      rejected.status,
			Description: rejected.description,
			MediaType:   &media,
			Schema:      failure,
		})
	}
	contract.AdditionalResponses = responses
	return nil
}
