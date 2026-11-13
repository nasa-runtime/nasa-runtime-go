package naauthz

import (
	"errors"
	"sync"
	"sync/atomic"
)

var ErrGenerationExhausted = errors.New("naauthz: policy generation exhausted")

// PolicyRegistry 串行复验候选并原子发布完整策略帧，读者持有的旧请求快照继续保持原授权事实。
type PolicyRegistry struct {
	state *registryState
}

type registryState struct {
	mu      sync.Mutex
	current atomic.Pointer[decisionState]
}

// NewPolicyRegistry 业务作用：以完整受检初始策略和显式未命中缺省建立单个原子授权登记域。
// 参数说明：
// - initial：已受检的原策略，零值拒绝。
// - unmatched：初始permit、observe或deny政策，不采用隐式放行缺省。
// 返回：初始代次为1的登记表；构造不安装Web路由或全局状态，不取得业务执行权限。
func NewPolicyRegistry(initial *PolicySet, unmatched UnmatchedRoutePolicy) (*PolicyRegistry, error) {
	snapshot, err := NewDecisionSnapshot(initial, SnapshotConfig{
		Generation: 1,
		Unmatched:  unmatched,
	})
	if err != nil {
		return nil, err
	}
	state := &registryState{}
	state.current.Store(snapshot.state)
	return &PolicyRegistry{state: state}, nil
}

// Snapshot 业务作用：一次读取原登记域的完整策略、代次、缺省、豁免与覆盖账目，供同请求持续使用。
// 参数说明: 无。
// 返回：独立快照句柄；后续发布不改绑该视图，零值登记表拒绝，不以空策略替代失效状态。
func (r *PolicyRegistry) Snapshot() (*DecisionSnapshot, error) {
	if r == nil || r.state == nil {
		return nil, ErrSnapshotInvalid
	}
	state := r.state.current.Load()
	if state == nil {
		return nil, ErrSnapshotInvalid
	}
	return &DecisionSnapshot{state: state}, nil
}

// Decide 业务作用：对单次裁决读取一个完整当前帧，不把代次或缺省从另一次读取中拼接。
// 参数说明：
// - routeID：已审计的稳定路由标识。
// - principal：上游交付的已验证主体，nil按匿名空scope处理。
// 返回：原完整帧的裁决；登记表失效时拒绝，多次或对象授权流程应先固定Snapshot。
func (r *PolicyRegistry) Decide(routeID string, principal *Principal) Decision {
	snapshot, err := r.Snapshot()
	if err != nil {
		return Decision{Reason: DenyInvalidSnapshot}
	}
	return snapshot.Decide(routeID, principal)
}

// Reload 业务作用：在原覆盖合同下验证完整候选并保留当前未命中政策，成功才推进代次。
// 参数说明：
// - candidate：已经完整构造的候选策略，nil或零值表示候选不可用并拒绝发布。
// 返回：成功后的正代次；失败保持原策略、缺省、豁免、覆盖及代次，旧请求视图不受影响。
func (r *PolicyRegistry) Reload(candidate *PolicySet) (uint64, error) {
	return r.reload(candidate, 0, false)
}

// ReloadWithUnmatched 业务作用：把完整候选和明确未命中政策作为同一授权代次复验并发布。
// 参数说明：
// - candidate：完整受检候选策略，不接受部分声明。
// - unmatched：与候选同时生效的permit、observe或deny政策。
// 返回：完整发布后的新代次；结构、覆盖或代次门禁拒绝时原完整帧保持不变。
func (r *PolicyRegistry) ReloadWithUnmatched(candidate *PolicySet, unmatched UnmatchedRoutePolicy) (uint64, error) {
	return r.reload(candidate, unmatched, true)
}

// reload 业务作用：在唯一发布门内复验当前合同、固定新代次并一次性交付整帧，防止读者看到混合授权材料。
// 参数说明：
// - candidate：入口已经构造的候选策略句柄。
// - unmatched：显式替换政策，replace为false时忽略。
// - replace：是否要求与候选同时替换未命中政策。
// 返回：成功发布代次；拒绝不消耗代次，不调用宿主或执行IO。
func (r *PolicyRegistry) reload(candidate *PolicySet, unmatched UnmatchedRoutePolicy, replace bool) (uint64, error) {
	if r == nil || r.state == nil || candidate == nil || candidate.state == nil {
		return 0, ErrPolicyInvalid
	}
	if replace && (unmatched < UnmatchedPermit || unmatched > UnmatchedDeny) {
		return 0, ErrSnapshotInvalid
	}
	registry, policies := r.state, candidate.state
	registry.mu.Lock()
	defer registry.mu.Unlock()
	current := registry.current.Load()
	if current == nil {
		return 0, ErrSnapshotInvalid
	}
	if !replace {
		unmatched = current.unmatched
	}
	audit := current.audit
	if current.coverage != nil {
		var err error
		audit, err = auditCoverage(current.coverage, policies, unmatched)
		if err != nil {
			// 未取得完整覆盖证据的候选不得替换last-good，即使其局部策略能够放行请求。
			return 0, err
		}
	}
	// 代次耗尽时不能回绕成旧身份，拒绝候选并保留原完整帧。
	if current.generation == ^uint64(0) {
		return 0, ErrGenerationExhausted
	}
	// 策略、缺省、豁免、覆盖和代次先组成不可变帧，再一次发布，读者无需跨字段复验。
	frame := &decisionState{
		policies:   policies,
		generation: current.generation + 1,
		unmatched:  unmatched,
		exempt:     current.exempt,
		coverage:   current.coverage,
		audit:      audit,
	}
	registry.current.Store(frame)
	return frame.generation, nil
}

// InstallCoverage 业务作用：在当前策略满足完整路由审计后安装一次固定合同，并把公开入口与缺省一同发布。
// 参数说明：
// - config：完整稳定route目录、其受保护子集及同时生效的未命中政策，禁止目录外保护名称。
// 返回：完整覆盖账目；首次成功推进代次，相同合同和当前缺省的重试不推进，不同合同或复验失败保留原帧。
func (r *PolicyRegistry) InstallCoverage(config CoverageConfig) (CoverageAudit, error) {
	if r == nil || r.state == nil {
		return CoverageAudit{}, ErrSnapshotInvalid
	}
	registry := r.state
	coverage, err := newCoverage(config)
	if err != nil {
		return CoverageAudit{}, err
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	current := registry.current.Load()
	if current == nil {
		return CoverageAudit{}, ErrSnapshotInvalid
	}
	audit, err := auditCoverage(coverage, current.policies, config.Unmatched)
	if err != nil {
		// 尚未证明当前策略覆盖受保护入口时保持原授权帧，不能先开放豁免再补策略。
		return CoverageAudit{}, err
	}
	if current.coverage != nil {
		if equalCoverage(current.coverage, coverage) && current.unmatched == config.Unmatched {
			return current.audit, nil
		}
		return CoverageAudit{}, ErrCoverageInstalled
	}
	// 安装也改变授权材料，代次耗尽不能绕过同帧身份门禁。
	if current.generation == ^uint64(0) {
		return CoverageAudit{}, ErrGenerationExhausted
	}
	// 安装合同会改变实际裁决材料，必须与缺省、豁免及新代次整体生效，旧请求继续持有旧帧。
	registry.current.Store(&decisionState{
		policies:   current.policies,
		generation: current.generation + 1,
		unmatched:  config.Unmatched,
		exempt:     coverage.exempt,
		coverage:   coverage,
		audit:      audit,
	})
	return audit, nil
}
