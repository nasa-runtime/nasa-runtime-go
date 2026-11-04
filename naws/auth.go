// ============================================================================
// ws/auth.go —— 鉴权 SPI + 路由授权策略。对照 Rust ws/src/auth.rs。
//
// 【地道 Go】Rust 用 Arc<dyn Fn(...) -> Fut>(async trait object)注入 SPI;Go 的 async
// 边界消失——鉴权/授权都是**同步函数类型字段**(type XxxFunc func(...) ...)。若业务需要
// 阻塞 I/O,由调用方(后续 server 轮次)在 goroutine 里调用,核心层只定义同步签名。
// ============================================================================

package naws

import "nasa/naws-proto"

// AuthResultKind 鉴权结果类别。
type AuthResultKind uint8

const (
	// AuthOK 通过,产出业务 uid(不可空/空白)。
	AuthOK AuthResultKind = iota
	// AuthFail 失败,带原因。
	AuthFail
)

// AuthResult 鉴权结果。对照 Rust enum AuthResult { Ok{uid}, Fail{reason} }。
// Go 无带数据的枚举,用 Kind + 两个字段表达(只有对应 Kind 的字段有效)。
type AuthResult struct {
	Kind   AuthResultKind
	UID    string // Kind==AuthOK 时有效
	Reason string // Kind==AuthFail 时有效
}

// AuthOKResult 构造通过结果。对照 Rust AuthResult::ok。
func AuthOKResult(uid string) AuthResult {
	return AuthResult{Kind: AuthOK, UID: uid}
}

// AuthFailResult 构造失败结果。对照 Rust AuthResult::fail。
func AuthFailResult(reason string) AuthResult {
	return AuthResult{Kind: AuthFail, Reason: reason}
}

// AuthContext 鉴权上下文:传给 authorize 的**只读**连接快照。
// 对照 Rust AuthContext——不给整个 Session,业务无法 set_uid/伪造控制帧(审查 R14 P1)。
type AuthContext struct {
	SessionID string
	Transport Transport
	Protocol  Protocol
	// Endpoint 连接的 endpoint(WS 来自 URL path;TCP 来自 AUTH 帧),鉴权时已确定。空串=无。
	Endpoint string
}

// authContextFromSession 框架内部:从 Session 取只读快照。供后续 server 轮次复用。
func authContextFromSession(s *Session) AuthContext {
	return AuthContext{
		SessionID: s.ID(),
		Transport: s.Transport(),
		Protocol:  s.Protocol(),
		Endpoint:  s.Endpoint(),
	}
}

// AuthorizeFunc 业务鉴权:收到 AUTH 帧时调。入参 = 解出的 AuthRequest + 只读 AuthContext。
// 对照 Rust AuthorizeProvider(Arc<dyn Fn(...) -> AuthFut>)。async 在 Go 消失:同步返回;
// 需阻塞时由 server 层在 goroutine + 超时保护下调用。
type AuthorizeFunc func(req *naws_proto.AuthRequest, ctx AuthContext) AuthResult

// RouteDecision relay 授权决定。对照 Rust enum RouteDecision。
type RouteDecision uint8

const (
	// RouteDeny 拒绝:丢弃整条带路由消息,handler 也不调。
	RouteDeny RouteDecision = iota
	// RouteHandleOnly 只调本地 handler,不 relay。
	RouteHandleOnly
	// RouteRelayAndHandle relay + handler。
	RouteRelayAndHandle
)

// PolicyContext relay 授权的**只读连接上下文**(审查 R16 P0:不暴露 *Session,业务无法
// 借策略闭包拿到完整 Session 绕过收口)。私有持 Session 指针,只暴露只读访问器。
type PolicyContext struct {
	sess *Session
}

func newPolicyContext(sess *Session) *PolicyContext {
	return &PolicyContext{sess: sess}
}

func (p *PolicyContext) UID() string      { return p.sess.UID() }
func (p *PolicyContext) Endpoint() string { return p.sess.Endpoint() }
func (p *PolicyContext) Transport() Transport {
	return p.sess.Transport()
}

// IsInGroup 发送者当前是否在群 g(供按成员/群授权)。
func (p *PolicyContext) IsInGroup(g string) bool {
	return p.sess.inGroup(g)
}

// InboundPolicyFunc 客户端入站消息的路由授权。**默认 deny**。只作用于客户端触发的自动 relay;
// 服务端直接 Sender.Send 不经过它。对照 Rust InboundPolicy(Arc<dyn Fn(&PolicyContext,&Message)>)。
type InboundPolicyFunc func(ctx *PolicyContext, m *naws_proto.Message) RouteDecision

// DenyAll 默认全拒绝:客户端带路由字段默认不自动 relay,业务须显式放行。
func DenyAll() InboundPolicyFunc {
	return func(_ *PolicyContext, _ *naws_proto.Message) RouteDecision { return RouteDeny }
}

// AllowAll 全放行;仅在确需开放客户端路由时显式用。
func AllowAll() InboundPolicyFunc {
	return func(_ *PolicyContext, _ *naws_proto.Message) RouteDecision { return RouteRelayAndHandle }
}
