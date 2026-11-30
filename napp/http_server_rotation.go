package napp

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"
)

const (
	minHTTPConnectionAge = time.Minute
	maxHTTPConnectionAge = 24 * time.Hour
)

type httpConnectionLifetime struct {
	accepted time.Time
	closed   chan struct{}
}

type httpConnectionRotation struct {
	age       time.Duration
	handshake time.Duration
	engine    func(bool) *http.Server
	draining  chan struct{}
	children  sync.WaitGroup
}

type singleHTTPConnectionListener struct {
	conn    *ownedHTTPConnection
	closed  chan struct{}
	initial bool
	once    sync.Once
}

// serve 为每条已接纳的 TCP 连接安排单独的协议关闭权。
//
// 业务作用：一条连接到期时禁止它的后续请求；原地址、连接额度和其它连接仍由同一应用管理。
// 参数说明:
//   - listener：原应用拥有的真实监听及物理额度。
//
// 返回：真实接受循环停止的原因；已经接管的连接由调用方继续排干。
func (rotation *httpConnectionRotation) serve(listener *applicationHTTPListener) error {
	return acceptHTTPConnections(listener, rotation.draining, func(conn *ownedHTTPConnection) {
		rotation.children.Add(1)
		go rotation.drive(conn)
	})
}

// drive 让独立协议引擎接管一条当前应用的物理连接。
//
// 业务作用：从已确定的协议时刻计算连接年龄，使用协议原生排干，并持有接管后的物理连接。
// 参数说明:
//   - conn：原接受循环登记并计入同一监听额度的连接。
//
// 返回：实际连接退出并回收本次协议监听后结束。
func (rotation *httpConnectionRotation) drive(conn *ownedHTTPConnection) {
	defer rotation.children.Done()
	defer conn.Close()
	isHTTP2 := false
	since := conn.lifetime.accepted
	if conn.owner.http2 {
		var err error
		isHTTP2, err = conn.selectProtocol(rotation.handshake)
		if err != nil {
			return
		}
		// 探测前言使用独立接入期限，轮转从实际选定协议起计时。
		since = time.Now()
	}
	listener := &singleHTTPConnectionListener{
		conn:    conn,
		closed:  make(chan struct{}),
		initial: true,
	}
	engine := rotation.engine(isHTTP2)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = engine.Serve(listener)
	}()
	defer func() {
		_ = listener.Close()
		<-served
	}()
	timer := time.NewTimer(rotation.age - time.Since(since))
	defer timer.Stop()
	select {
	case <-conn.lifetime.closed:
		return
	case <-served:
		return
	case <-rotation.draining:
	case <-timer.C:
	}
	// 单连接引擎关闭 HTTP/1 复用或发送 HTTP/2 GOAWAY，已经接纳的请求继续处理。
	// 应用停机期限仍由父监听在到期时关闭真实套接字，接管的连接也须实际归还。
	_ = engine.Shutdown(context.Background())
	<-conn.lifetime.closed
}

// Accept 只向协议引擎移交真实接受循环已登记的那一条连接。
//
// 业务作用：标准 Shutdown 只撤销这条连接的协议复用，不影响原监听地址的后续连接。
// 参数说明: 无。
//
// 返回：首次取得已接受连接，后续等该连接关闭或引擎主动排干。
func (listener *singleHTTPConnectionListener) Accept() (net.Conn, error) {
	if listener.initial {
		listener.initial = false
		return listener.conn, nil
	}
	select {
	case <-listener.closed:
	case <-listener.conn.lifetime.closed:
	}
	return nil, net.ErrClosed
}

// Close 撤销这一条连接交给协议引擎的接受入口。
//
// 业务作用：允许标准 Shutdown 结束接受循环，已接纳的流和原真实 TCP 套接字仍各自保有排干权。
// 参数说明: 无。
//
// 返回：首次和重复关闭接受入口均为 nil。
func (listener *singleHTTPConnectionListener) Close() error {
	listener.once.Do(func() {
		close(listener.closed)
	})
	return nil
}

// Addr 提供本连接所属的同一物理监听地址。
//
// 业务作用：协议上下文保留实际绑定身份，包括内核分配的临时端口。
// 参数说明: 无。
//
// 返回：已接受连接的本地地址。
func (listener *singleHTTPConnectionListener) Addr() net.Addr {
	return listener.conn.LocalAddr()
}
