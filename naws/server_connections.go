package naws

import (
	"net"
	"sync"
	"time"
)

type socketConnectionKey struct{}

type socketAdmissionListener struct {
	net.Listener
	server *shared
}

type admittedSocket struct {
	net.Conn
	server       *shared
	authDeadline time.Time
	firstByte    byte
	hasFirstByte bool

	mu             sync.Mutex
	closed         bool
	handshakeDone  bool
	authRunning    bool
	unauthSlot     bool
	upgradePending bool
}

// MaxConnections 业务作用：限制两个长连接入口同时持有的物理连接。
// 参数说明：
// - limit：正数为全局上限，零表示不限制。
// 返回：当前构造器。负数由 Build 拒绝。
func (b *ServerBuilder) MaxConnections(limit int) *ServerBuilder {
	b.config.MaxConnections = limit
	return b
}

// MaxUnauthenticated 业务作用：限制协议握手和仍在执行的未完成鉴权。
// 参数说明：
// - limit：正数为全局上限，零表示不限制。
// 返回：当前构造器。负数由 Build 拒绝。
func (b *ServerBuilder) MaxUnauthenticated(limit int) *ServerBuilder {
	b.config.MaxUnauthenticated = limit
	return b
}

// UnauthenticatedConns 业务作用：观察仍在占用鉴权额度的接入。
// 参数说明: 无。
// 返回：占用数，包括连接已关闭但鉴权仍未退出的接入。禁用该额度时返回零。
func (rs *RunningServer) UnauthenticatedConns() int64 {
	rs.shared.connectionMu.Lock()
	defer rs.shared.connectionMu.Unlock()
	return rs.shared.unauthenticatedConns
}

// Accept 业务作用：在 HTTP 服务处理连接前完成全局接入检查。
// 参数说明: 无。
// 返回：本次实际接管的连接或监听错误。超过额度的连接立即关闭。
func (l *socketAdmissionListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if admitted := l.server.admitConnection(conn); admitted != nil {
			return admitted, nil
		}
	}
}

// admitConnection 业务作用：在协议分类或读取之前同时取得物理连接及未认证额度。
// 参数说明：
// - conn：由本服务监听器接收并移交的物理连接。
// 返回：取得所有启用额度后的连接，拒绝时已经关闭原连接。
func (sh *shared) admitConnection(conn net.Conn) *admittedSocket {
	sh.connectionMu.Lock()
	maxConnections := sh.config.MaxConnections
	maxUnauthenticated := sh.config.MaxUnauthenticated
	if sh.ctx.Err() != nil ||
		maxConnections > 0 && sh.activeConns >= int64(maxConnections) ||
		maxUnauthenticated > 0 && sh.unauthenticatedConns >= int64(maxUnauthenticated) {
		// 一个入口达到上限时不占用任何其它额度，也不启动协议或业务鉴权。
		sh.connectionMu.Unlock()
		_ = conn.Close()
		return nil
	}
	// TCP 与 HTTP 在同一锁内检查和取得全部额度，避免多个入口并发越过上限。
	sh.activeConns++
	if maxUnauthenticated > 0 {
		sh.unauthenticatedConns++
	}
	sh.tasks.Add(1)
	sh.connectionMu.Unlock()
	return &admittedSocket{
		Conn:         conn,
		server:       sh,
		authDeadline: time.Now().Add(sh.config.AuthTimeout),
		unauthSlot:   maxUnauthenticated > 0,
	}
}

// trackHandler 业务作用：把已接管 HTTP 连接的升级任务纳入关闭等待。
// 参数说明: 无。
// 返回：连接仍持有接入权时为真，并登记一项由调用方归还的任务。
func (c *admittedSocket) trackHandler() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.server.ctx.Err() != nil {
		return false
	}
	c.server.tasks.Add(1)
	return true
}

// beginAuthorize 业务作用：在连接鉴权期限内登记真实业务回调的独立退出责任。
// 参数说明: 无。
// 返回：连接有效、仍未认证且能够开始唯一回调时为真。
func (c *admittedSocket) beginAuthorize() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.handshakeDone || c.authRunning || c.server.ctx.Err() != nil ||
		!time.Now().Before(c.authDeadline) {
		return false
	}
	// 实际回调可以晚于网络等待结束，必须在启动前把它计入关停责任。
	c.authRunning = true
	c.server.tasks.Add(1)
	return true
}

// finishAuthorize 业务作用：在业务鉴权真正退出后结束其关闭责任。
// 参数说明: 无。
// 返回：无返回值。握手或连接已经结束时同时归还未认证额度。
func (c *admittedSocket) finishAuthorize() {
	c.mu.Lock()
	c.authRunning = false
	c.returnUnauthenticatedLocked()
	c.mu.Unlock()
	c.server.tasks.Done()
}

// authenticated 业务作用：会话身份发布成功后结束未认证阶段。
// 参数说明: 无。
// 返回：无返回值。已经认证的会话仍占用物理连接额度。
func (c *admittedSocket) authenticated() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handshakeDone = true
	c.returnUnauthenticatedLocked()
}

// returnUnauthenticatedLocked 业务作用：在持有连接锁时判断未认证责任是否全部结束。
// 参数说明: 无。
// 返回：无返回值。握手终止且实际回调退出后至多归还一次额度。
func (c *admittedSocket) returnUnauthenticatedLocked() {
	if !c.unauthSlot || c.authRunning || !c.closed && !c.handshakeDone {
		return
	}
	c.unauthSlot = false
	c.server.connectionMu.Lock()
	c.server.unauthenticatedConns--
	c.server.connectionMu.Unlock()
}

// Close 业务作用：结束物理连接并撤销此连接的新鉴权权利。
// 参数说明: 无。
// 返回：底层关闭结果。实际还在执行的鉴权独立持有其未认证额度。
func (c *admittedSocket) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return net.ErrClosed
	}
	c.closed = true
	// 先撤销连接的再接管权，避免关闭进行期间开始新的鉴权回调。
	c.mu.Unlock()
	err := c.Conn.Close()
	c.mu.Lock()
	c.returnUnauthenticatedLocked()
	c.server.connectionMu.Lock()
	c.server.activeConns--
	c.server.connectionMu.Unlock()
	c.mu.Unlock()
	c.server.tasks.Done()
	return err
}
