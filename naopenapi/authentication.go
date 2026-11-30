package naopenapi

import (
	"net/textproto"
	"reflect"
	"strconv"
	"strings"
)

// applyAuthentication 写入同一端点审核的凭据方案和实际拒绝报文。
//
// 业务作用：允许安全声明表达公开、可选或必需的实际头凭据，保留重叠状态的不同媒体与结构。
// 参数说明:
//   - route：包含明确身份边界与后续授权事实的原路由合同。
//   - schemes：本次候选的凭据方案组件表。
//   - operation：需要绑定当前凭据方案的端点。
//   - responses：已生成的同端点业务响应。
//
// 返回：成功时合并同一次实际端点的合同；方案冲突或响应无效时拒绝文档。
func (g *generator) applyAuthentication(route RouteContract, schemes, operation, responses map[string]any) error {
	auth := route.Authentication
	if auth.SchemeID == "" && auth.Header == "" {
		if auth.AllowAnonymous || len(auth.Responses) != 0 {
			return ErrContract
		}
	} else {
		if auth.SchemeID == "" || auth.SchemeID == "bearerAuth" ||
			!validParameter(ParameterContract{Name: auth.Header, Location: Header}) {
			return ErrContract
		}
		for _, char := range auth.SchemeID {
			if !asciiAlnum(char) && !strings.ContainsRune("._-", char) {
				return ErrContract
			}
		}
		scheme := map[string]any{
			"type": "apiKey",
			"in":   "header",
			"name": textproto.CanonicalMIMEHeaderKey(auth.Header),
		}
		if prior, exists := schemes[auth.SchemeID]; exists && !reflect.DeepEqual(prior, scheme) {
			return ErrConflict
		}
		schemes[auth.SchemeID] = scheme
		requirements := []any{map[string]any{auth.SchemeID: []any{}}}
		if auth.AllowAnonymous && !route.AuthRequired {
			requirements = append(requirements, map[string]any{})
		}
		operation["security"] = requirements
	}
	seen := make(map[uint16]bool, len(auth.Responses))
	for _, response := range auth.Responses {
		if response.Status < 200 || !validResponseDeclaration(response) {
			return ErrContract
		}
		if seen[response.Status] {
			return ErrConflict
		}
		seen[response.Status] = true
		value, err := g.response(response, route.PreserveMediaParameters)
		if err != nil {
			return err
		}
		mergeResponse(responses, strconv.Itoa(int(response.Status)), value)
	}
	if route.AuthRequired {
		mergeResponse(responses, "403", problemResponse("Forbidden"))
	}
	return nil
}

// mergeResponse 合并同一线上状态在独立阶段产生的有效表示。
//
// 业务作用：认证、授权和业务可能复用状态，保留客户端可收到的每种媒体和同媒体的全部结构。
// 参数说明:
//   - responses：本次候选的响应表，此时所有条目均是已展开对象。
//   - status：两个独立阶段共同使用的 HTTP 状态。
//   - value：待合并的当前阶段响应对象。
//
// 返回：在私有候选合并描述、媒体和结构；相同结构只保留一次。
func mergeResponse(responses map[string]any, status string, value map[string]any) {
	prior, found := responses[status].(map[string]any)
	if !found {
		responses[status] = value
		return
	}
	if prior["description"] != value["description"] {
		prior["description"] = prior["description"].(string) + " / " + value["description"].(string)
	}
	currentMedia, found := prior["content"].(map[string]any)
	newMedia, _ := value["content"].(map[string]any)
	if !found {
		if len(newMedia) != 0 {
			prior["content"] = newMedia
		}
		return
	}
	for name, newValue := range newMedia {
		current, exists := currentMedia[name].(map[string]any)
		if !exists {
			currentMedia[name] = newValue
			continue
		}
		newSchema := newValue.(map[string]any)["schema"]
		if !reflect.DeepEqual(current["schema"], newSchema) {
			current["schema"] = map[string]any{"anyOf": []any{current["schema"], newSchema}}
		}
	}
}
