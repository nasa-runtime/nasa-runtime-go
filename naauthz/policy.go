package naauthz

import (
	"sort"
	"strings"
)

type RequireMode uint8

const (
	RequireAll RequireMode = iota + 1
	RequireAny
)

type RoutePolicy struct {
	RouteID        string
	RequiredScopes []string
	Mode           RequireMode
}

// PolicySet 是完整受检策略集，不以请求路径实例值动态增加策略或scope。
type PolicySet struct {
	state *policyState
}

type policyState struct {
	routes map[string]routePolicyState
	ids    []string
}

type routePolicyState struct {
	scopes []string
	mode   RequireMode
}

// NewPolicySet 业务作用：完整预检路由策略及累计工作预算后冻结全量候选，避免半批策略参与请求授权。
// 参数说明：
// - policies：稳定route ID、非空required scope及显式All/Any模式；输入期间保持稳定，允许空策略全集。
// 返回：独立策略集；重复route、非法字段或超限整体拒绝，失败不修改其它已存在策略集。
func NewPolicySet(policies []RoutePolicy) (*PolicySet, error) {
	if len(policies) > MaxRoutes {
		return nil, ErrCapacity
	}
	seen := make(map[string]struct{}, len(policies))
	text, entries := 0, 0
	for _, policy := range policies {
		if !authzText(policy.RouteID, MaxRouteIDBytes, true) || len(policy.RequiredScopes) == 0 || policy.Mode != RequireAll && policy.Mode != RequireAny {
			return nil, ErrPolicyInvalid
		}
		if len(policy.RequiredScopes) > MaxScopesPerPolicy || len(policy.RequiredScopes) > MaxPolicyScopeEntries-entries {
			return nil, ErrCapacity
		}
		entries += len(policy.RequiredScopes)
		if _, duplicate := seen[policy.RouteID]; duplicate {
			return nil, ErrPolicyInvalid
		}
		seen[policy.RouteID] = struct{}{}
		if len(policy.RouteID) > MaxPolicyTextBytes-text {
			return nil, ErrCapacity
		}
		text += len(policy.RouteID)
		for _, scope := range policy.RequiredScopes {
			if !authzText(scope, MaxScopeBytes, true) {
				return nil, ErrPolicyInvalid
			}
			if len(scope) > MaxPolicyTextBytes-text {
				return nil, ErrCapacity
			}
			text += len(scope)
		}
	}
	// 全量合同先成立再建立发布材料；重复scope按集合语义合并，但输入重复项仍计入整批预算。
	state := &policyState{routes: make(map[string]routePolicyState, len(policies))}
	for _, policy := range policies {
		scopes := make(map[string]struct{}, len(policy.RequiredScopes))
		for _, scope := range policy.RequiredScopes {
			scopes[strings.Clone(scope)] = struct{}{}
		}
		ordered := make([]string, 0, len(scopes))
		for scope := range scopes {
			ordered = append(ordered, scope)
		}
		sort.Strings(ordered)
		id := strings.Clone(policy.RouteID)
		state.ids = append(state.ids, id)
		state.routes[id] = routePolicyState{
			scopes: ordered,
			mode:   policy.Mode,
		}
	}
	sort.Strings(state.ids)
	return &PolicySet{state: state}, nil
}

// RouteIDs 业务作用：交付已冻结路由目录的独立有序副本，供宿主核对静态覆盖范围。
// 参数说明: 无。
// 返回：完整受检route ID列表；零值策略集拒绝，不把缺失声明解释为空策略并放行。
func (p *PolicySet) RouteIDs() ([]string, error) {
	if p == nil || p.state == nil {
		return nil, ErrPolicyInvalid
	}
	return append([]string{}, p.state.ids...), nil
}
