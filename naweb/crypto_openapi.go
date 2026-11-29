package naweb

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"

	"nasa/naopenapi"
)

const modernCryptoEnvelopeSchemaJSON = `{
  "type":"object",
  "additionalProperties":false,
  "required":["v","alg","kid","rid","nonce","ts","data"],
  "properties":{
    "v":{"type":"integer","const":2},
    "alg":{"type":"string","const":"A256GCM"},
    "kid":{"type":"string","pattern":"^[A-Za-z0-9._-]{1,128}$"},
    "rid":{"type":"string","pattern":"^[A-Za-z0-9_-]{21}[AQgw]$"},
    "nonce":{"type":"string","pattern":"^[A-Za-z0-9_-]{16}$"},
    "ts":{"type":"integer","format":"int64","minimum":-9223372036854775808,"maximum":9223372036854775807},
    "data":{"type":"string","minLength":22,"pattern":"^(?:[A-Za-z0-9_-]{4})*(?:[A-Za-z0-9_-][AQgw]|[A-Za-z0-9_-]{2}[AEIMQUYcgkosw048])?$"}
  }
}`

const modernCryptoFailureSchemaJSON = `{
  "type":"object",
  "additionalProperties":false,
  "required":["code","msg"],
  "properties":{
    "code":{"type":"string","enum":["invalid_secure_request","secure_request_too_large","secure_request_expired","secure_request_replayed","secure_service_unavailable"]},
    "msg":{"type":"string"}
  }
}`

// applyModernCryptoOpenAPI 业务作用：以实际线上密码信封替换传输体，并保留文档中独立的明文业务声明。
// 参数说明：
// - policy：同路由将发布的固定密码方向及受信域。
// - contract：当前一次性生成候选，不修改宿主传入的额外响应集合。
// 返回：成功后贡献同一协议的请求、响应及失败媒体，非法静态合同拒绝生成。
func applyModernCryptoOpenAPI(policy ModernCryptoRoute, contract *naopenapi.RouteContract) error {
	if !validModernCryptoScope(policy.KeyScope) || !validModernCryptoScope(policy.Audience) ||
		(policy.FixedTenant != "" && !validModernCryptoScope(policy.FixedTenant)) || len(contract.AdditionalResponses) > 500 {
		return ErrOpenAPIInvalid
	}
	if policy.EncryptResponse && (contract.Streaming || contract.Method == http.MethodHead || !modernCryptoResponseStatusAllowed(int(contract.SuccessStatus))) {
		return ErrOpenAPIInvalid
	}
	media := ModernCryptoMediaType
	plain := "application/json"
	envelope := &naopenapi.SchemaContract{
		Name:       "NasaWebModernCryptoEnvelope",
		JSONSchema: modernCryptoEnvelopeSchemaJSON,
	}
	failure := &naopenapi.SchemaContract{
		Name:       "NasaWebModernCryptoFailure",
		JSONSchema: modernCryptoFailureSchemaJSON,
	}
	contract.PreserveMediaParameters = true
	contract.PlaintextRequestSchema = contract.RequestSchema
	contract.Consumes, contract.RequestSchema = &media, envelope
	if policy.EncryptResponse {
		contract.PlaintextResponseSchema = contract.ResponseSchema
		contract.Produces, contract.ResponseSchema = &media, envelope
	}
	responses := make([]naopenapi.ResponseContract, 0, len(contract.AdditionalResponses)+6)
	indexByStatus := make(map[uint16]int, len(contract.AdditionalResponses))
	for _, response := range contract.AdditionalResponses {
		if _, duplicate := indexByStatus[response.Status]; duplicate {
			return ErrOpenAPIInvalid
		}
		if policy.EncryptResponse {
			if !modernCryptoResponseStatusAllowed(int(response.Status)) || len(response.AdditionalMedia) != 0 {
				return ErrOpenAPIInvalid
			}
			response.MediaType, response.Schema = &media, envelope
		} else {
			response.AdditionalMedia = append([]naopenapi.MediaContract(nil), response.AdditionalMedia...)
		}
		indexByStatus[response.Status] = len(responses)
		responses = append(responses, response)
	}
	for _, rejected := range [...]struct {
		status      uint16
		description string
	}{
		{status: http.StatusBadRequest, description: "Invalid secure request"},
		{status: http.StatusConflict, description: "Expired or replayed secure request"},
		{status: http.StatusRequestEntityTooLarge, description: "Secure request too large"},
		{status: http.StatusUnsupportedMediaType, description: "Unsupported secure request media"},
		{status: http.StatusServiceUnavailable, description: "Secure service unavailable"},
	} {
		index, exists := indexByStatus[rejected.status]
		if !exists {
			response := naopenapi.ResponseContract{
				Status:      rejected.status,
				Description: rejected.description,
				MediaType:   &plain,
				Schema:      failure,
			}
			if policy.EncryptResponse && rejected.status == http.StatusServiceUnavailable {
				response.AdditionalMedia = []naopenapi.MediaContract{{
					MediaType: media,
					Schema:    envelope,
				}}
			}
			responses = append(responses, response)
			continue
		}
		addCryptoFailureMedia(&responses[index], plain, failure, "NasaWebModernCryptoFailureWith_")
	}
	if _, exists := indexByStatus[http.StatusInternalServerError]; !exists && policy.EncryptResponse {
		responses = append(responses, naopenapi.ResponseContract{
			Status:      http.StatusInternalServerError,
			Description: "Encrypted business error",
			MediaType:   &media,
			Schema:      envelope,
		})
	}
	contract.AdditionalResponses = responses
	return nil
}

// addCryptoFailureMedia 业务作用：在同一状态保留原业务报文并加入密码边界的普通错误表示。
// 参数说明：
// - response：已冻结到本次文档候选的原业务状态。
// - media：密码边界发送固定错误的媒体类型。
// - failure：固定错误的公开 schema。
// - namespace：只用于本协议生成的联合 schema 名称前缀。
// 返回：候选包含同媒体的 schema 联合或独立媒体项，原宿主声明不被改写。
func addCryptoFailureMedia(response *naopenapi.ResponseContract, media string, failure *naopenapi.SchemaContract, namespace string) {
	if response.MediaType != nil && *response.MediaType == media {
		response.Schema = mergeCryptoFailureSchema(response.Schema, failure, namespace)
		return
	}
	for i, entry := range response.AdditionalMedia {
		if entry.MediaType == media {
			response.AdditionalMedia[i].Schema = mergeCryptoFailureSchema(entry.Schema, failure, namespace)
			return
		}
	}
	response.AdditionalMedia = append(response.AdditionalMedia, naopenapi.MediaContract{
		MediaType: media,
		Schema:    failure,
	})
}

// mergeCryptoFailureSchema 业务作用：在同一媒体键上表达两种同时可出现的业务和协议错误结构。
// 参数说明：
// - original：业务原 schema，缺席表示未约束同一媒体中的正文。
// - failure：固定密码边界错误 schema。
// - namespace：联合名称使用的协议前缀，避免不同协议覆盖同一文档定义。
// 返回：已有任意正文声明保持原语义；两个显式结构通过 anyOf 合并并参与相同预算。
func mergeCryptoFailureSchema(original, failure *naopenapi.SchemaContract, namespace string) *naopenapi.SchemaContract {
	if original == nil {
		return nil
	}
	digest := sha256.Sum256([]byte(original.JSONSchema))
	return &naopenapi.SchemaContract{
		Name:       namespace + hex.EncodeToString(digest[:]),
		JSONSchema: `{"anyOf":[` + original.JSONSchema + `,` + failure.JSONSchema + `]}`,
	}
}
