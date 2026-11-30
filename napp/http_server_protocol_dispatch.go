package napp

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

type httpProtocolDispatch struct {
	engines     [2]httpListenerEngine
	entrances   [2]*httpProtocolListener
	handshake   time.Duration
	draining    chan struct{}
	stopOnce    sync.Once
	classifying sync.WaitGroup
	serving     sync.WaitGroup
}

type httpProtocolListener struct {
	address  net.Addr
	incoming chan *ownedHTTPConnection
	closed   chan struct{}
	once     sync.Once
}

// newHTTPProtocolDispatch 业务作用：让同一物理监听使用两个独立头部预算，共用原连接额度和停止职责。
// 参数说明：
// - address：两个引擎共同拥有的原物理监听地址。
// - timeout：连接进入任何协议引擎前的实际前言判定期限。
// - plain：接受 HTTP/1 的引擎及其默认头部预算。
// - framed：接受 HTTP/2 的引擎及其配置头部预算。
// 返回：能在独占外部监听上运行两个独立协议引擎的分流组件。
func newHTTPProtocolDispatch(address net.Addr, timeout time.Duration, plain, framed httpListenerEngine) *httpProtocolDispatch {
	dispatch := &httpProtocolDispatch{
		engines:   [2]httpListenerEngine{plain, framed},
		handshake: timeout,
		draining:  make(chan struct{}),
	}
	for index := range dispatch.entrances {
		dispatch.entrances[index] = &httpProtocolListener{
			address:  address,
			incoming: make(chan *ownedHTTPConnection),
			closed:   make(chan struct{}),
		}
	}
	return dispatch
}

// acceptHTTPConnections 业务作用：经原监听物理额度接入两个协议和轮转模式，保持共同停止门禁。
// 参数说明：
// - listener：当前应用实际持有的原 TCP 监听及连接额度。
// - stopping：同一应用的接入撤销通知。
// - receive：已经计入原额度的单条连接的同步移交入口。
// 返回：真实接受循环的终态。临时内核压力在限额内退避，撤权立即结束退避。
func acceptHTTPConnections(listener *applicationHTTPListener, stopping <-chan struct{}, receive func(*ownedHTTPConnection)) error {
	var retry time.Duration
	for {
		conn, err := listener.accept()
		if err == nil {
			retry = 0
			receive(conn)
			continue
		}
		transient, ok := err.(net.Error)
		if !ok || !transient.Temporary() {
			return err
		}
		// 短暂内核接入压力需要退避，应用撤权时不等待后续连接重试。
		if retry == 0 {
			retry = 5 * time.Millisecond
		} else {
			retry = min(2*retry, time.Second)
		}
		timer := time.NewTimer(retry)
		select {
		case <-stopping:
			timer.Stop()
			return http.ErrServerClosed
		case <-timer.C:
		}
	}
}

// serve 业务作用：沿同一物理接入独立分流，两种引擎只接收已经确立协议的原连接。
// 参数说明：
// - listener：由当前应用取得的原 TCP 监听。
// 返回：真实接入循环终态。单条慢前言占用其原连接额度，其他连接仍可进入对应引擎。
func (dispatch *httpProtocolDispatch) serve(listener *applicationHTTPListener) error {
	for index, engine := range dispatch.engines {
		receiver := dispatch.entrances[index]
		dispatch.serving.Go(func() {
			// 虚拟入口只在原分流撤销时返回关闭，真实监听失败由外层接受循环报告。
			_ = engine.Serve(receiver)
		})
	}
	defer dispatch.stop()
	return acceptHTTPConnections(listener, dispatch.draining, func(conn *ownedHTTPConnection) {
		dispatch.classifying.Go(func() {
			dispatch.deliver(conn)
		})
	})
}

// deliver 业务作用：在原期限内取得协议证据，完整移交或实际关闭该连接。
// 参数说明：
// - conn：已登记且计入同一物理连接预算的原连接。
// 返回：原连接被唯一引擎接纳时转移所有权；前言不完整、失败或停止时自行关闭。
func (dispatch *httpProtocolDispatch) deliver(conn *ownedHTTPConnection) {
	framed, err := conn.selectProtocol(dispatch.handshake)
	if err != nil {
		_ = conn.Close()
		return
	}
	entrance := dispatch.entrances[0]
	if framed {
		entrance = dispatch.entrances[1]
	}
	select {
	case entrance.incoming <- conn:
	case <-entrance.closed:
		// 尚未移交时仍承担物理退出责任，不能把已撤权连接留在队列里。
		_ = conn.Close()
	}
}

// stop 业务作用：停止对两个引擎移交新的连接，已接纳的请求与流以各自协议排干。
// 参数说明: 无。
// 返回：两份虚拟入口都已撤权，原物理连接由应用监听负责确认退出。
func (dispatch *httpProtocolDispatch) stop() {
	dispatch.stopOnce.Do(func() {
		close(dispatch.draining)
		for index, entrance := range dispatch.entrances {
			_ = entrance.Close()
			dispatch.engines[index].SetKeepAlivesEnabled(false)
		}
	})
}

// shutdown 业务作用：并行交给各协议原生的关闭动作，避免其中一个排干期间另一个仍在接受复用。
// 参数说明：
// - ctx：两个引擎共享的原停机期限。
// 返回：两边的实际排干结果，之后原监听仍须确认接管连接已归还。
func (dispatch *httpProtocolDispatch) shutdown(ctx context.Context) error {
	results := make(chan error, len(dispatch.engines))
	for _, engine := range dispatch.engines {
		go func() {
			results <- engine.Shutdown(ctx)
		}()
	}
	return errors.Join(<-results, <-results)
}

// wait 业务作用：在发布实际监听退出前确认全部分流任务和协议接受栈都已结束。
// 参数说明: 无。
// 返回：原接入循环已退场且两份分流责任均已归还。
func (dispatch *httpProtocolDispatch) wait() {
	dispatch.classifying.Wait()
	dispatch.serving.Wait()
}

// Accept 业务作用：只允许已经分流且取得原物理容量的连接进入当前协议引擎。
// 参数说明: 无。
// 返回：同步接管唯一连接或在原入口撤销时报告关闭。
func (listener *httpProtocolListener) Accept() (net.Conn, error) {
	select {
	case conn := <-listener.incoming:
		return conn, nil
	case <-listener.closed:
		return nil, net.ErrClosed
	}
}

// Close 业务作用：撤销当前协议的等待入口，已接管的连接由标准引擎继续排干。
// 参数说明: 无。
// 返回：同步关闭逻辑入口，重复关闭保持相同状态。
func (listener *httpProtocolListener) Close() error {
	listener.once.Do(func() {
		close(listener.closed)
	})
	return nil
}

// Addr 业务作用：为两个协议保留同一物理监听的实际本地端口。
// 参数说明: 无。
// 返回：实际应用监听地址。
func (listener *httpProtocolListener) Addr() net.Addr {
	return listener.address
}
