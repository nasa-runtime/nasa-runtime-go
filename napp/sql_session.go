package napp

import (
	"context"

	"nasa/natx"
)

const SQLSessionsResource = "sessions"

// SQLSessions只提供固定来源的独占会话，不授予来源撤权、连接池或物理连接关闭权限。
type SQLSessions interface {
	// WithSession 业务作用：在同一物理连接执行完整会话，结束后等待实际退役，不隐含SQL事务。
	// 参数说明：
	// - ctx：整个会话的原总期限。
	// - action：同步等待全部SQL、发布及派生工作的闭包。
	// 返回：闭包、SQL与物理关闭均确认时nil；错误沿natx证据合同，不重放业务。
	WithSession(ctx context.Context, action func(context.Context, *natx.Session) error) error
	// Identity 业务作用：交付固定来源描述，不授予按名称获取另一代际的权限。
	// 参数说明: 无。
	// 返回：名称、实际驱动描述和进程内代际副本。
	Identity() natx.SourceIdentity
	// InFlightSessions 业务作用：观察本来源真实独占会话责任，不预留后续执行资格。
	// 参数说明: 无。
	// 返回：当前取池、正文、SQL、退役及终态日志尚未全部退出的会话数量。
	InFlightSessions() int
}

type sqlSessions struct {
	source *natx.Source
}

// SQLSessionBinding保存原受管句柄与来源描述，每次会话重新借用，不持有可泄漏的原业务资源。
type SQLSessionBinding struct {
	handle   Handle[SQLSessions]
	identity natx.SourceIdentity
}

// BindSQLSessions 业务作用：为长期适配器冻结独占会话来源，同时保留应用借用与退役门禁。
// 参数说明：
// - ctx：当前准备预算。
// - handle：通过显式组件依赖取得的精确SQLSessions句柄。
// 返回：绑定原代际的会话入口；无效来源或不可借用句柄拒绝，不接管池关闭权。
func BindSQLSessions(ctx context.Context, handle Handle[SQLSessions]) (*SQLSessionBinding, error) {
	var identity natx.SourceIdentity
	if err := handle.Use(ctx, func(source SQLSessions) error {
		identity = source.Identity()
		return nil
	}); err != nil {
		return nil, err
	}
	if identity.Generation == 0 {
		return nil, natx.ErrSourceInvalid
	}
	return &SQLSessionBinding{
		handle:   handle,
		identity: identity,
	}, nil
}

// WithSession 业务作用：在一次完整资源借用内执行原来源会话，真实SQL、关闭和日志退出前保留依赖。
// 参数说明：
// - ctx：整个会话的原预算，不能传入业务事务或另一独占会话的context。
// - action：同步等待全部会话工作与子操作的业务闭包。
// 返回：原会话结果；空绑定、退役或参数无效拒绝，不转向同名新来源或默认连接池。
func (b *SQLSessionBinding) WithSession(ctx context.Context, action func(context.Context, *natx.Session) error) error {
	if b == nil {
		return natx.ErrSourceInvalid
	}
	if action == nil {
		return natx.ErrInvalidCall
	}
	// 借用覆盖物理退役与终态观察，不能在交付Session后就归还组件的真实使用责任。
	return b.handle.Use(ctx, func(source SQLSessions) error {
		return source.WithSession(ctx, action)
	})
}

// Identity 业务作用：读取准备时冻结的来源身份，不重新获取资源或赋予旧绑定新应用权限。
// 参数说明: 无。
// 返回：原来源描述；空绑定返回空描述，实际会话仍须重新借用原句柄。
func (b *SQLSessionBinding) Identity() natx.SourceIdentity {
	if b == nil {
		return natx.SourceIdentity{}
	}
	return b.identity
}

// WithSession 业务作用：只代理本来源独占会话，不交付原Source的控制权限。
// 参数说明：
// - ctx：原总期限。
// - action：同步等待全部SQL和派生工作的闭包。
// 返回：原生会话裁决，首次未确认关闭会永久停止本来源的新SQL。
func (s sqlSessions) WithSession(ctx context.Context, action func(context.Context, *natx.Session) error) error {
	return s.source.WithSession(ctx, action)
}

// Identity 业务作用：交付固定来源的只读描述，不允许按名称替换会话目标。
// 参数说明: 无。
// 返回：来源名称、驱动和原进程内代际副本。
func (s sqlSessions) Identity() natx.SourceIdentity {
	return s.source.Identity()
}

// InFlightSessions 业务作用：观察原来源真实会话数量，不把借用结束或取消等同于连接退役。
// 参数说明: 无。
// 返回：当前真实会话责任数，不包含普通事务。
func (s sqlSessions) InFlightSessions() int {
	return s.source.InFlightSessions()
}
