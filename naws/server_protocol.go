package naws

import (
	"context"
	"net"
	"sync"
	"time"
)

// ProtocolHandler 持有原始连接并负责其协议、认证与业务路由。
type ProtocolHandler func(conn net.Conn, protocol *ProtocolContext)

// ProtocolContext 保存应用协议的本连接身份、认证期限及子任务接入权。
type ProtocolContext struct {
	conn          *admittedSocket
	sessionID     string
	peer          net.Addr
	webSocketOnly bool
	ctx           context.Context
	cancel        context.CancelFunc
	mu            sync.Mutex
	admitted      bool
	stopped       bool
}

// ProtocolHandler 业务作用：以独立应用处理器接管新连接的原始字节流。
// 参数说明：
// - handler：应用协议处理过程，nil 恢复内置协议入口。
// 返回：当前构造器。应用协议与内置集群转发同时声明时拒绝构建。
func (b *ServerBuilder) ProtocolHandler(handler ProtocolHandler) *ServerBuilder {
	b.protocol = handler
	return b
}

// SessionID 业务作用：为物理连接提供稳定的日志和业务关联标识。
// 参数说明: 无。
// 返回：当前连接的独立关联标识，不代表应用身份。
func (p *ProtocolContext) SessionID() string {
	return p.sessionID
}

// PeerAddr 业务作用：读取操作系统确认的直接连接对端。
// 参数说明: 无。
// 返回：实际 TCP 对端地址，代理后的业务身份由应用另行验证。
func (p *ProtocolContext) PeerAddr() net.Addr {
	return p.peer
}

// AuthDeadline 业务作用：取得宿主接收连接时冻结的首次认证期限。
// 参数说明: 无。
// 返回：当前连接的绝对认证截止点。
func (p *ProtocolContext) AuthDeadline() time.Time {
	return p.conn.authDeadline
}

// WebSocketOnly 业务作用：报告当前连接是否来自配置的独立 WebSocket 入口。
// 参数说明: 无。
// 返回：从独立入口接入时为 true，相关协议验证仍由应用执行。
func (p *ProtocolContext) WebSocketOnly() bool {
	return p.webSocketOnly
}

// Context 业务作用：向应用协议及其子任务传达本连接的关闭信号。
// 参数说明: 无。
// 返回：在停机、认证超时或协议所有者退出时取消的上下文。
func (p *ProtocolContext) Context() context.Context {
	return p.ctx
}

// Authenticated 业务作用：由应用在原认证期限内确认一次真实身份并归还未认证额度。
// 参数说明: 无。
// 返回：首次确认且仍持有连接权时为 true。重复、超时、停止或连接已关闭时为 false。
func (p *ProtocolContext) Authenticated() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.admitted || p.stopped || p.ctx.Err() != nil || !p.conn.confirmProtocolAuthentication() {
		return false
	}
	p.admitted = true
	return true
}

// Spawn 业务作用：把连接派生的实际业务任务加入统一关停责任。
// 参数说明：
// - task：会观察本连接取消信号的实际任务。
// 返回：已接管任务的完成信号及 true。停止、失权或空任务时拒绝。
func (p *ProtocolContext) Spawn(task func(context.Context)) (<-chan struct{}, bool) {
	if task == nil {
		return nil, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped || p.ctx.Err() != nil || !p.admitted && !time.Now().Before(p.AuthDeadline()) {
		return nil, false
	}
	done := make(chan struct{})
	// 在连接仍持有生命周期权时登记子任务，确保关停等待覆盖真实退出。
	p.conn.server.tasks.Go(func() {
		defer close(done)
		isolate(func() {
			task(p.ctx)
		})
	})
	return done, true
}

// stop 业务作用：撤销当前应用协议的连接和子任务接入。
// 参数说明：
// - waitingForAuth：为 true 时只结束尚未完成真实认证的连接。
// 返回：无返回值。先发布撤权，再关闭底层 I/O，让实际任务自行退出。
func (p *ProtocolContext) stop(waitingForAuth bool) {
	p.mu.Lock()
	if p.stopped || waitingForAuth && p.admitted {
		p.mu.Unlock()
		return
	}
	p.stopped = true
	p.cancel()
	p.mu.Unlock()
	_ = p.conn.Close()
}

// confirmProtocolAuthentication 业务作用：在原物理连接上原子结束当前应用协议的未认证责任。
// 参数说明: 无。
// 返回：仍在期限内且能够确认本次接管时为 true。
func (c *admittedSocket) confirmProtocolAuthentication() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || !c.authRunning || c.server.ctx.Err() != nil || !time.Now().Before(c.authDeadline) {
		return false
	}
	// 先确认物理连接及原期限，才能归还未认证额度。协议 owner 继续受服务任务跟踪。
	c.handshakeDone = true
	c.authRunning = false
	c.returnUnauthenticatedLocked()
	c.server.tasks.Done()
	return true
}

// serveProtocolTCP 业务作用：将主监听上的原始连接移交给应用协议处理器。
// 参数说明：
// - ln：宿主已放行的主监听器。
// 返回：无返回值。控制和物理额度沿原监听责任处理。
func (sh *shared) serveProtocolTCP(ln net.Listener) {
	sh.acceptConnections(ln, func(conn *admittedSocket) {
		sh.handleProtocol(conn, false)
	})
}

// serveProtocolWS 业务作用：将独立 WebSocket 入口的原始连接及入口事实移交给应用协议。
// 参数说明：
// - ln：宿主已放行的独立 WebSocket 监听器。
// 返回：无返回值。应用确认协议并执行需要的 HTTP 升级。
func (sh *shared) serveProtocolWS(ln net.Listener) {
	sh.acceptConnections(ln, func(conn *admittedSocket) {
		sh.handleProtocol(conn, true)
	})
}

// handleProtocol 业务作用：维持应用协议的接入时限、物理连接和实际回调退出责任。
// 参数说明：
// - conn：已经取得接入额度的原物理连接。
// - webSocketOnly：连接是否来自独立 WebSocket 监听器。
// 返回：无返回值。超时关闭连接，未退出的应用回调继续占有对应鉴权责任。
func (sh *shared) handleProtocol(conn *admittedSocket, webSocketOnly bool) {
	if !conn.beginAuthorize() {
		_ = conn.Close()
		return
	}
	ctx, cancel := context.WithCancel(sh.ctx)
	protocol := &ProtocolContext{
		conn:          conn,
		sessionID:     newSessionID(),
		peer:          conn.RemoteAddr(),
		webSocketOnly: webSocketOnly,
		ctx:           ctx,
		cancel:        cancel,
	}
	defer func() {
		protocol.stop(false)
		protocol.mu.Lock()
		admitted := protocol.admitted
		protocol.mu.Unlock()
		if !admitted {
			// 关闭只撤销接入；尚未认证的回调真正退出后才能释放它的额度。
			conn.finishAuthorize()
		}
	}()
	timer := time.AfterFunc(time.Until(conn.authDeadline), func() {
		protocol.stop(true)
	})
	defer timer.Stop()
	stop := context.AfterFunc(sh.ctx, func() {
		protocol.stop(false)
	})
	defer stop()
	isolate(func() {
		sh.protocol(conn, protocol)
	})
}
