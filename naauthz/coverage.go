package naauthz

import (
	"errors"
	"sort"
	"strings"
)

var (
	ErrCoverageInvalid   = errors.New("naauthz: invalid route coverage declaration")
	ErrCoverageInstalled = errors.New("naauthz: route coverage contract already installed")
	ErrDanglingRoutes    = errors.New("naauthz: candidate policies reference routes outside coverage")
	ErrUncoveredRoutes   = errors.New("naauthz: protected routes lack required policies")
)

type CoverageConfig struct {
	Routes          []string
	ProtectedRoutes []string
	Unmatched       UnmatchedRoutePolicy
}

type CoverageAudit struct {
	Covered   uint64
	Uncovered uint64
}

type coverageState struct {
	routes    map[string]struct{}
	protected map[string]struct{}
	exempt    map[string]struct{}
}

// CoverageFailure 保存明确的覆盖拒绝及有界路由证据，普通错误摘要不展开路由名称。
type CoverageFailure struct {
	kind   error
	routes []string
}

// Error 业务作用：为覆盖拒绝提供固定摘要，不把受信策略名称自动写入普通日志。
// 参数说明: 无。
// 返回：固定悬空或未覆盖类别，零值错误使用覆盖声明拒绝摘要。
func (e *CoverageFailure) Error() string {
	if e == nil || e.kind == nil {
		return ErrCoverageInvalid.Error()
	}
	return e.kind.Error()
}

// Unwrap 业务作用：保留固定覆盖拒绝类别，供宿主判断候选为何不能发布。
// 参数说明: 无。
// 返回：悬空或未覆盖的固定sentinel，零值返回ErrCoverageInvalid，不保留外部错误链。
func (e *CoverageFailure) Unwrap() error {
	if e == nil || e.kind == nil {
		return ErrCoverageInvalid
	}
	return e.kind
}

// Routes 业务作用：向授权宿主交付独立、稳定排序的违规路由列表，避免直接修改内部拒绝证据。
// 参数说明: 无。
// 返回：有界完整违规route ID副本；nil错误返回空列表，不授予更改覆盖合同的权限。
func (e *CoverageFailure) Routes() []string {
	if e == nil {
		return []string{}
	}
	return append([]string{}, e.routes...)
}

// newCoverage 业务作用：在进入发布门之前冻结完整路由及受保护子集，拒绝不属于同目录的保护声明。
// 参数说明：
// - config：宿主路由审计后的完整目录、受保护子集和明确未命中政策，两个输入列表各最多MaxRoutes。
// 返回：独立不可变覆盖材料；结构、文本或子集不成立时拒绝，不改变登记表。
func newCoverage(config CoverageConfig) (*coverageState, error) {
	if config.Unmatched < UnmatchedPermit || config.Unmatched > UnmatchedDeny {
		return nil, ErrCoverageInvalid
	}
	if len(config.Routes) > MaxRoutes || len(config.ProtectedRoutes) > MaxRoutes {
		return nil, ErrCapacity
	}
	for _, list := range [][]string{config.Routes, config.ProtectedRoutes} {
		for _, id := range list {
			if !authzText(id, MaxRouteIDBytes, true) {
				return nil, ErrCoverageInvalid
			}
		}
	}
	state := &coverageState{
		routes:    make(map[string]struct{}, len(config.Routes)),
		protected: make(map[string]struct{}, len(config.ProtectedRoutes)),
		exempt:    make(map[string]struct{}, len(config.Routes)),
	}
	for _, id := range config.Routes {
		state.routes[strings.Clone(id)] = struct{}{}
	}
	for _, id := range config.ProtectedRoutes {
		// 目录外名称不能获得保护或豁免身份，防止安装一个无法对应实际路由的授权合同。
		if _, exists := state.routes[id]; !exists {
			return nil, ErrCoverageInvalid
		}
		state.protected[strings.Clone(id)] = struct{}{}
	}
	for id := range state.routes {
		if _, protected := state.protected[id]; !protected {
			state.exempt[id] = struct{}{}
		}
	}
	return state, nil
}

// auditCoverage 业务作用：在候选发布前核对悬空策略与Deny下的受保护覆盖，保留完整拒绝证据。
// 参数说明：
// - coverage：已经冻结的原路由目录。
// - policies：完整受检的候选策略。
// - unmatched：与候选同次发布的未命中政策。
// 返回：覆盖账目；任何悬空策略先拒绝，Deny下未覆盖受保护入口也拒绝，不发布半批。
func auditCoverage(coverage *coverageState, policies *policyState, unmatched UnmatchedRoutePolicy) (CoverageAudit, error) {
	var dangling []string
	for _, id := range policies.ids {
		if _, exists := coverage.routes[id]; !exists {
			dangling = append(dangling, id)
		}
	}
	if len(dangling) != 0 {
		return CoverageAudit{}, &CoverageFailure{
			kind:   ErrDanglingRoutes,
			routes: dangling,
		}
	}
	var uncovered []string
	for id := range coverage.protected {
		if _, exists := policies.routes[id]; !exists {
			uncovered = append(uncovered, id)
		}
	}
	sort.Strings(uncovered)
	if unmatched == UnmatchedDeny && len(uncovered) != 0 {
		return CoverageAudit{}, &CoverageFailure{
			kind:   ErrUncoveredRoutes,
			routes: uncovered,
		}
	}
	return CoverageAudit{
		Covered:   uint64(len(coverage.protected) - len(uncovered)),
		Uncovered: uint64(len(uncovered)),
	}, nil
}

// equalCoverage 业务作用：只在完整路由及保护子集一致时接纳同合同重试，不能以重复安装替换原目录。
// 参数说明：
// - left：已安装的原目录。
// - right：本次完整受检的候选目录。
// 返回：两个去重后的目录和保护子集均相同时true，不比较输入枚举顺序。
func equalCoverage(left, right *coverageState) bool {
	if len(left.routes) != len(right.routes) || len(left.protected) != len(right.protected) {
		return false
	}
	for id := range left.routes {
		if _, exists := right.routes[id]; !exists {
			return false
		}
	}
	for id := range left.protected {
		if _, exists := right.protected[id]; !exists {
			return false
		}
	}
	return true
}

// Coverage 业务作用：从本次原请求快照读取同代覆盖账目，不混用登记表的随后更新。
// 参数说明: 无。
// 返回：已安装合同时的独立账目及true；独立或零值快照返回零账目及false。
func (s *DecisionSnapshot) Coverage() (CoverageAudit, bool) {
	if s == nil || s.state == nil || s.state.coverage == nil {
		return CoverageAudit{}, false
	}
	return s.state.audit, true
}
