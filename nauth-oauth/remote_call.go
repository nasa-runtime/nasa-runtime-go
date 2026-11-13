package oauth

import (
	"context"
	"crypto/tls"
	"net"
	"sync"
)

type remoteCallKey struct{}

type remoteCallState struct {
	ctx         context.Context
	cancel      context.CancelFunc
	source      *remoteKeySourceState
	mu          sync.Mutex
	changed     *sync.Cond
	stopping    bool
	dials       int
	connections map[*remoteConn]struct{}
	closeFailed bool
}

type remoteConn struct {
	net.Conn
	call *remoteCallState
	once sync.Once
	err  error
}

// newRemoteCall 业务作用：为一次已受理GET固定原预算，并建立其实际拨号、TLS及连接关闭责任域。
// 参数说明：
// - ctx：组件自建的原调用context，不含调用者值或trace回调。
// - source：原固定来源，连接关闭失败时进入永久停止准入状态。
// 返回：仅供私有传输使用的本次票据，不能按URL或名称重新绑定。
func newRemoteCall(ctx context.Context, source *remoteKeySourceState) *remoteCallState {
	call := &remoteCallState{
		ctx:         ctx,
		source:      source,
		connections: make(map[*remoteConn]struct{}),
	}
	call.changed = sync.NewCond(&call.mu)
	return call
}

// dial 业务作用：将传输层的延迟连接动作重新绑定原预算，防止请求已结束后继续建立未计费连接。
// 参数说明：
// - dialer：组件私有原生拨号器，禁止借用外部实现。
// - network：传输层固定TCP网络类别。
// - endpoint：固定URL产生的实际连接目标。
// - security：HTTPS时使用的原信任配置，nil代表受本机IP门禁保护的HTTP。
// 返回：受本次作用域跟踪的原生连接；任何失败都完成实际连接Close，延迟调用在停止后拒绝。
func (c *remoteCallState) dial(dialer *net.Dialer, network, endpoint string, security *tls.Config) (result net.Conn, err error) {
	c.mu.Lock()
	// Stop与实际拨号受理共用门禁，关闭协调不能跨过尚未开始的后台连接动作。
	if c.stopping {
		c.mu.Unlock()
		return nil, ErrRemoteSourceClosed
	}
	c.dials++
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.dials--
		c.changed.Broadcast()
		c.mu.Unlock()
	}()
	completed := false
	var tracked *remoteConn
	defer func() {
		_ = recover()
		if !completed {
			// 宿主CA约束在传输层goroutine异常时不能逃逸为进程崩溃，也不能遗失尚未关闭的socket。
			c.source.mu.Lock()
			c.source.closing = true
			c.source.nativeAborted.Store(true)
			if c.source.closeErr == nil {
				c.source.closeErr = ErrRemoteFetchAborted
			}
			c.source.mu.Unlock()
			if c.cancel != nil {
				// Goexit不会向标准库拨号等待者交付返回值，必须先通知原请求失败，再等待真实关闭和栈退出。
				c.cancel()
			}
			if tracked != nil {
				_ = tracked.Close()
			}
			result, err = nil, ErrRemoteFetchAborted
		}
	}()
	connection, err := dialer.DialContext(c.ctx, network, endpoint)
	if err != nil {
		completed = true
		return nil, ErrRemoteFetchFailed
	}
	tracked = &remoteConn{
		Conn: connection,
		call: c,
	}
	c.mu.Lock()
	c.connections[tracked] = struct{}{}
	stopping := c.stopping
	c.mu.Unlock()
	if stopping {
		// 迟到的拨号成功不能扩展旧调用资格，先实际关闭新连接，再交付固定拒绝。
		_ = tracked.Close()
		completed = true
		return nil, ErrRemoteSourceClosed
	}
	if security == nil {
		completed = true
		return tracked, nil
	}
	tlsConnection := tls.Client(tracked, security)
	if err := tlsConnection.HandshakeContext(c.ctx); err != nil {
		_ = tlsConnection.Close()
		completed = true
		return nil, ErrRemoteFetchFailed
	}
	completed = true
	return tlsConnection, nil
}

// Close 业务作用：仅在原生连接Close实际返回后解除本次物理责任，不能用重复Close掩盖首次失败。
// 参数说明: 无。
// 返回：同一固定关闭结局；未知关闭或异常退出保留来源错误并永久停止新拉取。
func (c *remoteConn) Close() error {
	c.once.Do(func() {
		normal := false
		defer func() {
			if !normal {
				c.err = ErrRemoteSourceClose
			}
			if c.err != nil {
				// 无法证明实际连接关闭时先停止来源，后续成功拉取不能清空该关闭证据。
				c.call.source.mu.Lock()
				c.call.source.closing = true
				c.call.source.nativeCloseFailed.Store(true)
				c.call.source.mu.Unlock()
			}
			c.call.mu.Lock()
			if c.err != nil {
				c.call.closeFailed = true
			}
			delete(c.call.connections, c)
			c.call.changed.Broadcast()
			c.call.mu.Unlock()
		}()
		if err := c.Conn.Close(); err != nil {
			c.err = ErrRemoteSourceClose
		}
		normal = true
	})
	return c.err
}

// closeAndWait 业务作用：停止本次所有延迟连接、关闭实际socket并等待已进入的拨号及TLS栈退出。
// 参数说明: 无。
// 返回：实际动作结束后的固定关闭结局，不以请求取消或客户端Do返回代替拨号和验证实际结束。
func (c *remoteCallState) closeAndWait() error {
	c.mu.Lock()
	c.stopping = true
	connections := make([]*remoteConn, 0, len(c.connections))
	for connection := range c.connections {
		connections = append(connections, connection)
	}
	c.mu.Unlock()
	for _, connection := range connections {
		_ = connection.Close()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.dials != 0 || len(c.connections) != 0 {
		c.changed.Wait()
	}
	if c.closeFailed {
		return ErrRemoteSourceClose
	}
	return nil
}
