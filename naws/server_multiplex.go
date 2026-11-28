package naws

import (
	"context"
	"io"
	"net"
	"sync"
	"time"
)

type classifiedHTTPListener struct {
	address     net.Addr
	connections chan *admittedSocket
	closed      chan struct{}
	close       sync.Once
}

// Multiplex 业务作用：在主监听地址同时开放原生 TCP 和标准 WebSocket 升级。
// 参数说明：
// - enabled：是否在主地址按协议首字节分类。
// 返回：当前构造器。单独 WebSocket 地址或歧义帧大小由 Build 拒绝。
func (b *ServerBuilder) Multiplex(enabled bool) *ServerBuilder {
	b.config.Multiplex = enabled
	return b
}

// serveMultiplex 业务作用：复用已放行的同一监听，将选定的 HTTP 连接交给统一升级入口。
// 参数说明：
// - ln：承载全部物理连接的主监听器。
// 返回：无返回值。主监听停止后结束其派生 HTTP 入口。
func (sh *shared) serveMultiplex(ln net.Listener) {
	httpInput := &classifiedHTTPListener{
		address:     ln.Addr(),
		connections: make(chan *admittedSocket),
		closed:      make(chan struct{}),
	}
	defer httpInput.Close()
	sh.tasks.Go(func() {
		sh.serveHTTP(httpInput)
	})
	sh.acceptConnections(ln, func(conn *admittedSocket) {
		sh.handleMultiplex(conn, httpInput)
	})
}

// handleMultiplex 业务作用：在原鉴权期限内只探测一个字节并移交给唯一的协议解析器。
// 参数说明：
// - conn：已经取得全局额度的原物理连接。
// - httpInput：接收已分类连接的 HTTP 入口。
// 返回：无返回值。未知前缀、超时或关闭时归还接入额度。
func (sh *shared) handleMultiplex(conn *admittedSocket, httpInput *classifiedHTTPListener) {
	stop := context.AfterFunc(sh.ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	if err := conn.SetReadDeadline(conn.authDeadline); err != nil {
		_ = conn.Close()
		return
	}
	var first [1]byte
	if _, err := io.ReadFull(conn.Conn, first[:]); err != nil || sh.ctx.Err() != nil {
		// 首字节缺失或接入已撤销时关闭原连接，不能给另一解析器重新计时。
		_ = conn.Close()
		return
	}
	conn.mu.Lock()
	conn.firstByte = first[0]
	conn.hasFirstByte = true
	conn.upgradePending = first[0] == 'G'
	conn.mu.Unlock()
	switch {
	case first[0] == 'G':
		select {
		case httpInput.connections <- conn:
		case <-httpInput.closed:
			_ = conn.Close()
		case <-sh.ctx.Done():
			_ = conn.Close()
		}
	case first[0] <= 4:
		sh.handleTCP(conn)
	default:
		// 未知首字节不能进入备用协议解析路径。
		_ = conn.Close()
	}
}

// Read 业务作用：让选定的协议栈收到未被分类改变的原始字节流。
// 参数说明：
// - data：当前唯一读者提供的缓冲。
// 返回：先交付分类取出的首字节，此后按原连接读取。
func (c *admittedSocket) Read(data []byte) (int, error) {
	c.mu.Lock()
	if !c.hasFirstByte || len(data) == 0 {
		c.mu.Unlock()
		return c.Conn.Read(data)
	}
	data[0] = c.firstByte
	c.hasFirstByte = false
	c.mu.Unlock()
	return 1, nil
}

// SetReadDeadline 业务作用：保证 HTTP 报头读取不会重新扩张原连接的鉴权期限。
// 参数说明：
// - deadline：当前协议读者要求的读取期限。
// 返回：实际底层设置结果。复用入口完成升级前使用较早的有效期限。
func (c *admittedSocket) SetReadDeadline(deadline time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.upgradePending && (deadline.IsZero() || deadline.After(c.authDeadline)) {
		deadline = c.authDeadline
	}
	return c.Conn.SetReadDeadline(deadline)
}

// finishUpgrade 业务作用：在 HTTP 升级成功后将后续读期限交还给原生或 Socket.IO 会话。
// 参数说明: 无。
// 返回：无返回值。后续鉴权仍沿用首次接受时确定的截止点。
func (c *admittedSocket) finishUpgrade() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.upgradePending {
		c.upgradePending = false
		_ = c.Conn.SetReadDeadline(time.Time{})
	}
}

// Accept 业务作用：交付已经按 HTTP 首字节分类且已持有额度的连接。
// 参数说明: 无。
// 返回：传给 HTTP 服务的原物理连接，入口关闭时返回 net.ErrClosed。
func (l *classifiedHTTPListener) Accept() (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	case conn := <-l.connections:
		return conn, nil
	}
}

// Addr 业务作用：为派生 HTTP 入口报告它实际共享的主监听地址。
// 参数说明: 无。
// 返回：原物理监听地址。
func (l *classifiedHTTPListener) Addr() net.Addr {
	return l.address
}

// Close 业务作用：关闭派生 HTTP 交接入口并唤醒等待者。
// 参数说明: 无。
// 返回：重复关闭成功，主物理监听仍归其原宿主关闭。
func (l *classifiedHTTPListener) Close() error {
	l.close.Do(func() {
		close(l.closed)
	})
	return nil
}
