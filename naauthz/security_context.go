package naauthz

import (
	"context"
	"strings"
)

const (
	MaxObjectActionBytes = 256
	MaxObjectTypeBytes   = 256
	MaxObjectIDBytes     = 4096
)

// SecurityContextConfig 将已验证主体、完整路由快照和可选对象授权登记域绑定到同一请求。
type SecurityContextConfig struct {
	Principal        *Principal
	Snapshot         *DecisionSnapshot
	ObjectAuthorizer *ObjectAuthorizationOwner
}

// RequestSecurityContext 保存原请求授权事实，不在后续对象调用中重新读取全局策略或主体。
type RequestSecurityContext struct {
	state *securityState
}

type securityState struct {
	principal *principalState
	snapshot  *decisionState
	objects   *objectAuthorizationState
}

// ObjectAuthorizationRequest 为provider保留不可变主体、动作、对象及原请求策略代次。
type ObjectAuthorizationRequest struct {
	state *objectRequestState
}

type objectRequestState struct {
	security   *securityState
	action     string
	objectType string
	objectID   string
}

// NewRequestSecurityContext 业务作用：在进入业务回调前固定同一请求的主体、路由裁决和对象授权域。
// 参数说明：
// - config：原已验证主体、受检快照及可选对象owner；nil主体按匿名空scope处理。
// 返回：独立不可变请求句柄；失效快照或显式提供的零值owner拒绝，不读取随后登记表。
func NewRequestSecurityContext(config SecurityContextConfig) (*RequestSecurityContext, error) {
	if config.Snapshot == nil || config.Snapshot.state == nil {
		return nil, ErrSnapshotInvalid
	}
	state := &securityState{snapshot: config.Snapshot.state}
	if config.Principal != nil {
		state.principal = config.Principal.state
	}
	if config.ObjectAuthorizer != nil {
		if config.ObjectAuthorizer.state == nil {
			return nil, ErrObjectUnavailable
		}
		state.objects = config.ObjectAuthorizer.state
	}
	return &RequestSecurityContext{state: state}, nil
}

// Principal 业务作用：交付原请求主体的独立只读句柄，避免公开句柄重赋改变后续对象调用。
// 参数说明: 无。
// 返回：持有原主体事实的副本；零值请求返回匿名空scope主体。
func (s *RequestSecurityContext) Principal() *Principal {
	if s == nil || s.state == nil {
		return &Principal{}
	}
	return &Principal{state: s.state.principal}
}

// PolicyGeneration 业务作用：标识本请求路由与对象调用共同使用的原策略代次。
// 参数说明: 无。
// 返回：原正代次；零值请求返回0，不授予业务访问资格。
func (s *RequestSecurityContext) PolicyGeneration() uint64 {
	if s == nil || s.state == nil || s.state.snapshot == nil {
		return 0
	}
	return s.state.snapshot.generation
}

// RouteSnapshot 业务作用：交付本请求原路由快照，供宿主持续使用同代覆盖与裁决事实。
// 参数说明: 无。
// 返回：独立只读句柄；失效请求拒绝，不以当前登记表代替原快照。
func (s *RequestSecurityContext) RouteSnapshot() (*DecisionSnapshot, error) {
	if s == nil || s.state == nil || s.state.snapshot == nil {
		return nil, ErrSnapshotInvalid
	}
	return &DecisionSnapshot{state: s.state.snapshot}, nil
}

// DecideRoute 业务作用：按本请求原主体和完整路由帧裁决，避免热更新改变同请求的授权材料。
// 参数说明：
// - routeID：受信路由审计中的稳定标识。
// 返回：原请求裁决；失效请求一律拒绝，允许路由不代替对象授权。
func (s *RequestSecurityContext) DecideRoute(routeID string) Decision {
	view, err := s.RouteSnapshot()
	if err != nil {
		return Decision{Reason: DenyInvalidSnapshot}
	}
	return view.Decide(routeID, s.Principal())
}

// AuthorizeObject 业务作用：以原请求主体和策略代次向固定provider执行有界、失败封闭的对象授权。
// 参数说明：
// - ctx：本次业务取消与期限预算，nil拒绝；不授予provider超时后的后台执行资格。
// - action：稳定业务动作，非空白UTF8且最多MaxObjectActionBytes。
// - objectType：低基数对象类型，非空白UTF8且最多MaxObjectTypeBytes。
// - objectID：目标对象标识，非空白UTF8且最多MaxObjectIDBytes，不自动进入日志。
// 返回：只有预算内provider明确允许才成功；缺失、拒绝、失败、超时、取消或容量不足都不能放行。
func (s *RequestSecurityContext) AuthorizeObject(ctx context.Context, action, objectType, objectID string) error {
	if s == nil || s.state == nil || s.state.snapshot == nil || ctx == nil {
		observeObject(ErrObjectInvalid)
		return ErrObjectInvalid
	}
	security := s.state
	if security.objects == nil {
		observeObject(ErrObjectUnavailable)
		return ErrObjectUnavailable
	}
	if !authzText(action, MaxObjectActionBytes, true) || !authzText(objectType, MaxObjectTypeBytes, true) || !authzText(objectID, MaxObjectIDBytes, true) {
		observeObject(ErrObjectInvalid)
		return ErrObjectInvalid
	}
	// 主体、代次、provider及对象在任何宿主context方法之前固定，回调不能将本次执行改绑到新句柄。
	request := ObjectAuthorizationRequest{state: &objectRequestState{
		security:   security,
		action:     strings.Clone(action),
		objectType: strings.Clone(objectType),
		objectID:   strings.Clone(objectID),
	}}
	return security.objects.authorize(ctx, request)
}

// Principal 业务作用：供provider读取已验证的原主体，不暴露可改写请求内部状态的句柄。
// 参数说明: 无。
// 返回：原主体只读句柄副本；零值请求返回匿名主体。
func (r ObjectAuthorizationRequest) Principal() *Principal {
	if r.state == nil || r.state.security == nil {
		return &Principal{}
	}
	return &Principal{state: r.state.security.principal}
}

// PolicyGeneration 业务作用：向provider交付与路由裁决相同的原策略代次。
// 参数说明: 无。
// 返回：原正代次；零值请求返回0，不能作为外部租约或fencing令牌。
func (r ObjectAuthorizationRequest) PolicyGeneration() uint64 {
	if r.state == nil || r.state.security == nil || r.state.security.snapshot == nil {
		return 0
	}
	return r.state.security.snapshot.generation
}

// Action 业务作用：向provider交付本次冻结的稳定业务动作。
// 参数说明: 无。
// 返回：原受检动作；零值请求返回空字符串。
func (r ObjectAuthorizationRequest) Action() string {
	if r.state == nil {
		return ""
	}
	return r.state.action
}

// ObjectType 业务作用：向provider交付本次冻结的对象类型。
// 参数说明: 无。
// 返回：原受检类型；零值请求返回空字符串。
func (r ObjectAuthorizationRequest) ObjectType() string {
	if r.state == nil {
		return ""
	}
	return r.state.objectType
}

// ObjectID 业务作用：向provider交付本次冻结的对象身份，供实际owner或ACL裁决。
// 参数说明: 无。
// 返回：原受检对象标识；零值请求返回空字符串，调用方应控制后续使用与记录。
func (r ObjectAuthorizationRequest) ObjectID() string {
	if r.state == nil {
		return ""
	}
	return r.state.objectID
}
