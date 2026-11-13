package naauthz

import "strings"

type UnmatchedRoutePolicy uint8

const (
	UnmatchedPermit UnmatchedRoutePolicy = iota + 1
	UnmatchedObserve
	UnmatchedDeny
)

type DenyReason uint8

const (
	DenyNone DenyReason = iota
	DenyInvalidSnapshot
	DenyInvalidRoute
	DenyMissingRequiredScopes
	DenyNoMatchingScope
	DenyUnmatchedRoute
)

type Decision struct {
	Allowed       bool
	Reason        DenyReason
	Matched       bool
	Exempt        bool
	Observed      bool
	MissingScopes []string
}

type SnapshotConfig struct {
	Generation   uint64
	Unmatched    UnmatchedRoutePolicy
	ExemptRoutes []string
}

// DecisionSnapshot 把原策略、未命中缺省、公开入口豁免及业务策略代次作为同一个不可变裁决视图。
type DecisionSnapshot struct {
	state *decisionState
}

type decisionState struct {
	policies   *policyState
	generation uint64
	unmatched  UnmatchedRoutePolicy
	exempt     map[string]struct{}
	coverage   *coverageState
	audit      CoverageAudit
}

// NewDecisionSnapshot 业务作用：固定完整授权视图，使显式策略、公开入口和未命中缺省不在同次裁决中混用不同材料。
// 参数说明：
// - policies：已经完整受检的原策略集，不保留可重赋的公开句柄。
// - config：正策略代次、显式permit/observe/deny缺省及有界公开route ID全集；豁免不覆盖显式策略。
// 返回：独立只读裁决快照；非法声明或豁免超限拒绝，不安装路由、中间件或全局策略，不认证主体。
func NewDecisionSnapshot(policies *PolicySet, config SnapshotConfig) (*DecisionSnapshot, error) {
	if policies == nil || policies.state == nil || config.Generation == 0 || config.Unmatched < UnmatchedPermit || config.Unmatched > UnmatchedDeny {
		return nil, ErrSnapshotInvalid
	}
	if len(config.ExemptRoutes) > MaxRoutes {
		return nil, ErrCapacity
	}
	original := policies.state
	total := 0
	for _, id := range config.ExemptRoutes {
		if !authzText(id, MaxRouteIDBytes, true) {
			return nil, ErrSnapshotInvalid
		}
		if len(id) > MaxExemptionTextBytes-total {
			return nil, ErrCapacity
		}
		total += len(id)
	}
	exempt := make(map[string]struct{}, len(config.ExemptRoutes))
	for _, id := range config.ExemptRoutes {
		exempt[strings.Clone(id)] = struct{}{}
	}
	return &DecisionSnapshot{state: &decisionState{
		policies:   original,
		generation: config.Generation,
		unmatched:  config.Unmatched,
		exempt:     exempt,
	}}, nil
}

// Decide 业务作用：在原完整快照内执行显式scope优先、公开入口豁免其次、未命中缺省最后的路由授权裁决。
// 参数说明：
// - routeID：上游路由审计确认的稳定标识，不能由URL实例值或任务标识生成。
// - principal：上游认证层交付的已验证主体；nil或零值只具有匿名空scope，不自行验证token。
// 返回：完整允许或拒绝事实；非法快照和route始终拒绝，Observe仅标记未命中观察证据，不执行日志、IO或业务操作。
func (s *DecisionSnapshot) Decide(routeID string, principal *Principal) Decision {
	if s == nil || s.state == nil {
		return Decision{Reason: DenyInvalidSnapshot}
	}
	state := s.state
	// 声明缺失或请求标识非法时不能落入permit缺省，以免输入错误获得路由资格。
	if !authzText(routeID, MaxRouteIDBytes, true) {
		return Decision{Reason: DenyInvalidRoute}
	}
	var granted map[string]struct{}
	if principal != nil && principal.state != nil {
		granted = principal.state.scopes
	}
	if policy, exists := state.policies.routes[routeID]; exists {
		// 显式策略优先，公开入口豁免不能撤销已经声明的scope要求。
		if policy.mode == RequireAll {
			var missing []string
			for _, scope := range policy.scopes {
				if _, ok := granted[scope]; !ok {
					missing = append(missing, scope)
				}
			}
			if len(missing) != 0 {
				return Decision{
					Reason:        DenyMissingRequiredScopes,
					Matched:       true,
					MissingScopes: missing,
				}
			}
			return Decision{
				Allowed: true,
				Matched: true,
			}
		}
		for _, scope := range policy.scopes {
			if _, ok := granted[scope]; ok {
				return Decision{
					Allowed: true,
					Matched: true,
				}
			}
		}
		return Decision{
			Reason:  DenyNoMatchingScope,
			Matched: true,
		}
	}
	if _, exists := state.exempt[routeID]; exists {
		return Decision{
			Allowed: true,
			Exempt:  true,
		}
	}
	switch state.unmatched {
	case UnmatchedPermit:
		return Decision{Allowed: true}
	case UnmatchedObserve:
		return Decision{
			Allowed:  true,
			Observed: true,
		}
	default:
		return Decision{Reason: DenyUnmatchedRoute}
	}
}

// Generation 业务作用：交付原快照固定的业务策略代次，供同请求观测关联，不作为访问令牌。
// 参数说明: 无。
// 返回：原正代次；零值快照返回零，不读取当前全局状态。
func (s *DecisionSnapshot) Generation() uint64 {
	if s == nil || s.state == nil {
		return 0
	}
	return s.state.generation
}

// ParseUnmatchedRoutePolicy 业务作用：用封闭配置词表选择未命中裁决，不把未知文本默认为放行。
// 参数说明：
// - value：精确小写permit、observe或deny，不trim或改变大小写。
// 返回：明确策略；未知文本返回零策略及声明错误。
func ParseUnmatchedRoutePolicy(value string) (UnmatchedRoutePolicy, error) {
	switch value {
	case "permit":
		return UnmatchedPermit, nil
	case "observe":
		return UnmatchedObserve, nil
	case "deny":
		return UnmatchedDeny, nil
	default:
		return 0, ErrSnapshotInvalid
	}
}
