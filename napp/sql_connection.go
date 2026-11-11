package napp

import (
	"context"

	"nasa/natx"
)

const SQLConnectionsResource = "connections"

// SQLConnections只提供固定来源的普通池连接，不授予来源撤权、原池访问或物理连接关闭权限。
type SQLConnections interface {
	// WithConnection 业务作用：在原池的同一物理连接执行受控查询，健康完成后返池，不隐含SQL事务。
	// 参数说明：
	// - ctx：整个普通借用的原总期限。
	// - action：同步等待全部SQL、发布及派生工作的闭包。
	// 返回：闭包、SQL、返池或必要退役均确认时nil；错误沿natx证据合同，不重放业务。
	WithConnection(ctx context.Context, action func(context.Context, *natx.Connection) error) error
	// Identity 业务作用：交付固定来源描述，不授予按名称获取另一代际的权限。
	// 参数说明: 无。
	// 返回：名称、实际驱动描述和进程内代际副本。
	Identity() natx.SourceIdentity
	// InFlightConnections 业务作用：观察本来源真实普通池连接责任，不预留后续执行资格。
	// 参数说明: 无。
	// 返回：当前取池、正文、SQL、返池或退役及终态日志尚未全部退出的普通借用数量。
	InFlightConnections() int
}

type sqlConnections struct {
	source *natx.Source
}

// SQLConnectionBinding保存原受管句柄与来源描述，每次调用重新进入资源借用，不持有可泄漏的原业务资源。
type SQLConnectionBinding struct {
	handle   Handle[SQLConnections]
	identity natx.SourceIdentity
}

// BindSQLConnections 业务作用：为长期适配器冻结普通池连接来源，同时保留应用借用与退役门禁。
// 参数说明：
// - ctx：当前准备预算。
// - handle：通过显式组件依赖取得的精确SQLConnections句柄。
// 返回：绑定原代际的普通借用入口；无效来源或不可借用句柄拒绝，不接管池关闭权。
func BindSQLConnections(ctx context.Context, handle Handle[SQLConnections]) (*SQLConnectionBinding, error) {
	var identity natx.SourceIdentity
	if err := handle.Use(ctx, func(source SQLConnections) error {
		identity = source.Identity()
		return nil
	}); err != nil {
		return nil, err
	}
	if identity.Generation == 0 {
		return nil, natx.ErrSourceInvalid
	}
	return &SQLConnectionBinding{
		handle:   handle,
		identity: identity,
	}, nil
}

// WithConnection 业务作用：在一次完整资源借用内执行原来源普通借用，真实SQL、关闭和日志退出前保留依赖。
// 参数说明：
// - ctx：整个普通借用的原预算，不能传入业务事务、独占会话或另一普通借用的context。
// - action：同步等待全部普通借用工作与子操作的业务闭包。
// 返回：原普通借用结果；空绑定、退役或参数无效拒绝，不转向同名新来源或默认连接池。
func (b *SQLConnectionBinding) WithConnection(ctx context.Context, action func(context.Context, *natx.Connection) error) error {
	if b == nil {
		return natx.ErrSourceInvalid
	}
	if action == nil {
		return natx.ErrInvalidCall
	}
	// 资源借用必须覆盖真实Rows/Stmt关闭、返池或退役及终态日志，不能只覆盖连接的交付。
	var scopeErr error
	if ctx != nil {
		// 先保留原SQL作用域的拒绝，资源借用的取消预检或日志不能让被忽略的跨域调用恢复提交资格。
		scopeErr = natx.RequireIndependentContext(ctx)
	}
	return b.handle.Use(ctx, func(source SQLConnections) error {
		if scopeErr != nil {
			return scopeErr
		}
		return source.WithConnection(ctx, action)
	})
}

// Identity 业务作用：读取准备时冻结的来源身份，不重新获取资源或赋予旧绑定新应用权限。
// 参数说明: 无。
// 返回：原来源描述；空绑定返回空描述，实际普通借用仍须重新借用原句柄。
func (b *SQLConnectionBinding) Identity() natx.SourceIdentity {
	if b == nil {
		return natx.SourceIdentity{}
	}
	return b.identity
}

// WithConnection 业务作用：只代理本来源普通池连接，不交付原Source的控制权限。
// 参数说明：
// - ctx：原总期限。
// - action：同步等待全部SQL和派生工作的闭包。
// 返回：原生普通借用裁决，首次未确认清理会永久停止本来源的新SQL。
func (s sqlConnections) WithConnection(ctx context.Context, action func(context.Context, *natx.Connection) error) error {
	return s.source.WithConnection(ctx, action)
}

// Identity 业务作用：交付固定来源的只读描述，不允许按名称替换普通借用目标。
// 参数说明: 无。
// 返回：来源名称、驱动和原进程内代际副本。
func (s sqlConnections) Identity() natx.SourceIdentity {
	return s.source.Identity()
}

// InFlightConnections 业务作用：观察原来源真实普通借用数量，不把借用结束或取消等同于连接退役。
// 参数说明: 无。
// 返回：当前真实普通借用责任数，不包含事务与独占会话。
func (s sqlConnections) InFlightConnections() int {
	return s.source.InFlightConnections()
}
