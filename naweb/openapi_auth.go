package naweb

import "nasa/naopenapi"

// openAPIAuthentication 从实际身份绑定投影该路由的公开请求和失败合同。
//
// 业务作用：显式公开端点保留公开事实；主动身份来源必须有实际凭据头方可生成可用文档。
// 参数说明: 无。
// 返回：独立认证合同；缺少已授予来源的公开凭据信息时拒绝文档。
func (binding AuthBinding) openAPIAuthentication() (*naopenapi.AuthenticationContract, error) {
	if binding.route.Requirement == AuthPublic {
		return &naopenapi.AuthenticationContract{}, nil
	}
	if binding.provider == nil || binding.provider.credentialHeader == "" {
		return nil, ErrOpenAPIInvalid
	}
	contract := &naopenapi.AuthenticationContract{
		SchemeID:       "authProvider." + binding.route.ProviderID,
		Header:         binding.provider.credentialHeader,
		AllowAnonymous: binding.route.Requirement == AuthOptional || binding.condition != nil,
	}
	media := "application/json"
	schema := &naopenapi.SchemaContract{
		Name:       "AuthenticationFailure",
		JSONSchema: `{"type":"object","required":["code","msg"],"properties":{"code":{"type":"integer"},"msg":{"type":"string"}},"additionalProperties":false}`,
	}
	seen := make(map[int]bool)
	for _, kind := range []AuthErrorKind{AuthMissing, AuthDisabled, AuthBackend} {
		status, _, _ := authFailureResponse(kind, binding.route.Errors)
		if seen[status] {
			continue
		}
		seen[status] = true
		contract.Responses = append(contract.Responses, naopenapi.ResponseContract{
			Status:      uint16(status),
			Description: "Authentication failed",
			MediaType:   &media,
			Schema:      schema,
		})
	}
	return contract, nil
}

// sameOpenAPIAuth 比较文档和实际路由拥有的原审核身份。
//
// 业务作用：同名 provider 仍可能来自另一套运行时，要求原来源与运行条件同时一致。
// 参数说明:
//   - current：当前路由实际装配的身份绑定。
//   - frozen：文档准备时保存的原始身份绑定。
//
// 返回：两者均缺席或都持有同一来源、条件和声明时为 true。
func sameOpenAPIAuth(current, frozen *AuthBinding) bool {
	if current == nil || frozen == nil {
		return current == frozen
	}
	return *current == *frozen
}
