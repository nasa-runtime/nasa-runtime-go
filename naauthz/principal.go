package naauthz

import (
	"sort"
	"strings"
)

type PrincipalConfig struct {
	Subject  *string
	ClientID *string
	Tenant   *string
	Scopes   []string
}

// Principal 固定由认证层已经验证的身份、租户和scope；该句柄本身不证明token已经验签。
type Principal struct {
	state *principalState
}

type principalState struct {
	subject    string
	clientID   string
	tenant     string
	hasSubject bool
	hasClient  bool
	hasTenant  bool
	scopes     map[string]struct{}
	ordered    []string
}

// NewPrincipal 业务作用：在完整预算通过后冻结已验证主体材料，防止后续配置或输入切片改写请求授权事实。
// 参数说明：
// - config：认证层交付的可选原始sub、client_id、tenant及已授予scope；调用期间保持稳定，不接受任务标识替代认证身份。
// 返回：独立不可变主体；非法文本或超限不交付部分材料，不解析token、不认证、不增加scope。
func NewPrincipal(config PrincipalConfig) (*Principal, error) {
	if len(config.Scopes) > MaxPrincipalScopes {
		return nil, ErrCapacity
	}
	total := 0
	for _, value := range []*string{config.Subject, config.ClientID, config.Tenant} {
		if value == nil {
			continue
		}
		if !authzText(*value, MaxIdentityBytes, false) {
			return nil, ErrPrincipalInvalid
		}
		total += len(*value)
	}
	for _, scope := range config.Scopes {
		if !authzText(scope, MaxScopeBytes, true) {
			return nil, ErrPrincipalInvalid
		}
		if len(scope) > MaxPrincipalTextBytes-total {
			return nil, ErrCapacity
		}
		total += len(scope)
	}
	state := &principalState{scopes: make(map[string]struct{}, len(config.Scopes))}
	if config.Subject != nil {
		state.subject, state.hasSubject = strings.Clone(*config.Subject), true
	}
	if config.ClientID != nil {
		state.clientID, state.hasClient = strings.Clone(*config.ClientID), true
	}
	if config.Tenant != nil {
		state.tenant, state.hasTenant = strings.Clone(*config.Tenant), true
	}
	for _, scope := range config.Scopes {
		state.scopes[strings.Clone(scope)] = struct{}{}
	}
	for scope := range state.scopes {
		state.ordered = append(state.ordered, scope)
	}
	sort.Strings(state.ordered)
	return &Principal{state: state}, nil
}

// AuthenticatedIdentity 业务作用：为已验证主体选择稳定安全命名空间身份，优先sub，其次client_id，保留原始文本。
// 参数说明: 无。
// 返回：第一个非空白身份及true；匿名或仅空白身份返回空串及false，不据此重新认证或授予业务权限。
func (p *Principal) AuthenticatedIdentity() (string, bool) {
	if p == nil || p.state == nil {
		return "", false
	}
	state := p.state
	if state.hasSubject && strings.TrimSpace(state.subject) != "" {
		return state.subject, true
	}
	if state.hasClient && strings.TrimSpace(state.clientID) != "" {
		return state.clientID, true
	}
	return "", false
}

// Tenant 业务作用：保留原认证层交付的租户存在事实，避免空租户与未声明租户被合并。
// 参数说明: 无。
// 返回：原租户及存在标志；nil或零值主体没有租户，返回值不授予租户访问权。
func (p *Principal) Tenant() (string, bool) {
	if p == nil || p.state == nil {
		return "", false
	}
	return p.state.tenant, p.state.hasTenant
}

// Scopes 业务作用：向授权宿主交付稳定有序的已授予scope副本，不暴露内部可变集合。
// 参数说明: 无。
// 返回：按UTF8原字节排序的独立列表，重复项已合并；匿名或零值主体返回空列表。
func (p *Principal) Scopes() []string {
	if p == nil || p.state == nil {
		return []string{}
	}
	return append([]string{}, p.state.ordered...)
}
