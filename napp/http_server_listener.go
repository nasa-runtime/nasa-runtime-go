package napp

import (
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type applicationHTTPListener struct {
	net.Listener
	mu          sync.Mutex
	max         int
	http2       bool
	rotates     bool
	counters    *httpServerCounters
	connections map[*ownedHTTPConnection]http.ConnState
	closed      bool
	idle        chan struct{}
	once        sync.Once
}

type ownedHTTPConnection struct {
	net.Conn
	owner    *applicationHTTPListener
	once     sync.Once
	read     sync.Mutex
	probe    http2PrefaceProbe
	h2Output atomic.Pointer[http2ConnectionOutcome]
	lifetime *httpConnectionLifetime
}

// newApplicationHTTPListener 给已绑定的 TCP 端口装入同一物理连接预算。
//
// 业务作用：协议处理之前取得连接容量，停止后可确认所有实际连接均退出。
// 参数说明:
//   - listener：当前应用已独占的真实 TCP 端口。
//   - maximum：当前监听可同时持有的真实连接数。
//   - http2：本监听是否允许明文协议前言判定。
//   - rotates：是否按连接年龄启用独立协议排干。
//   - counters：与原监听能力句柄共用的物理运输计数。
//
// 返回：共享准入和退出责任的私有监听装饰。
func newApplicationHTTPListener(listener net.Listener, maximum int, http2, rotates bool, counters *httpServerCounters) *applicationHTTPListener {
	return &applicationHTTPListener{
		Listener:    listener,
		max:         maximum,
		http2:       http2,
		rotates:     rotates,
		counters:    counters,
		connections: make(map[*ownedHTTPConnection]http.ConnState),
		idle:        make(chan struct{}),
	}
}

// Accept 先执行 TCP 接入，再凭同一监听的容量移交协议处理。
//
// 业务作用：容量用尽时立即关闭新连接，不分配 HTTP 请求或等待队列。
// 参数说明: 无。
// 返回：已取得物理容量的连接，监听实际失败时返回原错误。
func (listener *applicationHTTPListener) Accept() (net.Conn, error) {
	conn, err := listener.accept()
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// accept 将已经取得额度的真实连接移交给当前协议引擎。
//
// 业务作用：整套监听只有一个连接额度；开启年龄轮转时保存协议确定和物理退出的事实。
// 参数说明: 无。
//
// 返回：已登记的连接，或底层接受失败的原错误。
func (listener *applicationHTTPListener) accept() (*ownedHTTPConnection, error) {
	for {
		conn, err := listener.Listener.Accept()
		if err != nil {
			listener.mu.Lock()
			if !listener.closed {
				incrementHTTPServerCounter(&listener.counters.acceptErrors)
			}
			listener.mu.Unlock()
			return nil, err
		}
		incrementHTTPServerCounter(&listener.counters.accepted)
		listener.mu.Lock()
		if !listener.closed && len(listener.connections) < listener.max {
			owned := &ownedHTTPConnection{
				Conn:  conn,
				owner: listener,
			}
			if listener.rotates {
				owned.lifetime = &httpConnectionLifetime{
					selected: make(chan time.Time, 1),
					closed:   make(chan struct{}),
				}
				if !listener.http2 {
					// 纯 HTTP/1 已经确定协议，连接年龄从当前接纳时刻起算。
					owned.lifetime.selected <- time.Now()
				}
			}
			listener.connections[owned] = http.StateNew
			listener.counters.active.Add(1)
			listener.mu.Unlock()
			return owned, nil
		}
		if !listener.closed {
			incrementHTTPServerCounter(&listener.counters.rejected)
		}
		listener.mu.Unlock()
		// 已关闭或已经满载时先释放新连接，避免未经资格检查的请求进入协议解析。
		_ = conn.Close()
	}
}

// Close 撤销监听的连接接纳权并关闭实际监听。
//
// 业务作用：先固定停止事实，之前已获准连接仍须各自实际关闭后归还容量。
// 参数说明: 无。
// 返回：本次真实监听关闭结果。
func (listener *applicationHTTPListener) Close() (err error) {
	listener.once.Do(func() {
		listener.mu.Lock()
		listener.closed = true
		if len(listener.connections) == 0 {
			close(listener.idle)
		}
		listener.mu.Unlock()
		err = listener.Listener.Close()
	})
	return err
}

// recordProtocolState 记录真实 HTTP 连接已到达的协议阶段。
//
// 业务作用：停机可以及时关闭等待请求头的连接，同时保留已经开始处理或已接管的连接。
// 参数说明:
//   - conn：实际从当前监听取得的受控连接。
//   - state：net/http 已观察的原连接阶段。
//
// 返回：更新仍持有的连接状态，已物理归还时不复活额度。
func (listener *applicationHTTPListener) recordProtocolState(conn net.Conn, state http.ConnState) {
	owned, ok := conn.(*ownedHTTPConnection)
	if !ok {
		return
	}
	listener.mu.Lock()
	if _, live := listener.connections[owned]; live {
		listener.connections[owned] = state
	}
	listener.mu.Unlock()
}

// closeConnections 关闭一次已撤销准入的监听中待处置的物理连接。
//
// 业务作用：摘流先关闭慢请求头，原期限届满后才允许撤销活动和接管连接。
// 参数说明:
//   - pendingOnly：为 true 时只关闭未开始协议处理的连接。
//
// 返回：同步关闭符合当前停止条件的物理连接，锁外执行原套接字操作。
func (listener *applicationHTTPListener) closeConnections(pendingOnly bool) {
	listener.mu.Lock()
	var pending []*ownedHTTPConnection
	for conn, state := range listener.connections {
		if !pendingOnly || state == http.StateNew {
			pending = append(pending, conn)
		}
	}
	listener.mu.Unlock()
	for _, conn := range pending {
		_ = conn.Close()
	}
}

// release 在原 TCP 连接关闭后归还单个协议容量。
//
// 业务作用：停止只在最后一个实际连接由原 owner 归还时完成。
// 参数说明:
//   - conn：其物理传输已由原持有者关闭的连接。
//
// 返回：剩余连接计数减少，满足排干条件时发布 idle。
func (listener *applicationHTTPListener) release(conn *ownedHTTPConnection) {
	listener.mu.Lock()
	defer listener.mu.Unlock()
	delete(listener.connections, conn)
	listener.counters.active.Add(^uint64(0))
	if listener.closed && len(listener.connections) == 0 {
		close(listener.idle)
	}
}

// recordProtocolFailure 将已有明确证据的协议失败归入原连接。
//
// 业务作用：计入初始判定失败或已接管协议的连接级终止；原应用停止引起的连接关闭不增加故障计数。
// 参数说明: 无。
// 返回：持有中的连接首次确认故障时推进当前监听累计数。
func (conn *ownedHTTPConnection) recordProtocolFailure() {
	listener := conn.owner
	listener.mu.Lock()
	defer listener.mu.Unlock()
	if _, live := listener.connections[conn]; live && !listener.closed {
		incrementHTTPServerCounter(&listener.counters.connErrors)
	}
}

// Close 关闭真实连接并归还同一监听持有的调用额度。
//
// 业务作用：HTTP 重复关闭或宿主接管连接后关闭都只归还一次额度。
// 参数说明: 无。
// 返回：第一次实际关闭的错误；已关闭时不重复释放。
func (conn *ownedHTTPConnection) Close() (err error) {
	conn.once.Do(func() {
		err = conn.Conn.Close()
		conn.owner.release(conn)
		if conn.lifetime != nil {
			close(conn.lifetime.closed)
		}
	})
	return err
}

// mountHTTPServerContext 把静态前缀内的路由送到原授权目录。
//
// 业务作用：路由使用相对路径，密码 AAD 与签名仍固定真实线上 RequestURI 和原查询。
// 参数说明:
//   - prefix：本应用已验证的固定上下文路径。
//   - next：使用相对路由的授权与探针入口。
//
// 返回：无前缀直接交付。只移除完整线上路径段，外部路径保持 404。
func mountHTTPServerContext(prefix string, next http.Handler) http.Handler {
	if prefix == "" {
		return next
	}
	reference := url.URL{Path: prefix}
	wirePrefix := reference.EscapedPath()
	return http.HandlerFunc(func(output http.ResponseWriter, request *http.Request) {
		suffix, found := strings.CutPrefix(request.URL.EscapedPath(), wirePrefix)
		if !found || suffix == "/" || suffix != "" && suffix[0] != '/' {
			// 挂载根由无尾斜线的前缀独占，路径别名不得获得原目录的处理资格。
			http.NotFound(output, request)
			return
		}
		forward := request.WithContext(request.Context())
		relative := *request.URL
		relative.Path = strings.TrimPrefix(relative.Path, prefix)
		if relative.Path == "" {
			relative.Path = "/"
		}
		if relative.RawPath != "" {
			relative.RawPath = suffix
		}
		// 原线 RequestURI 从未改写；仅让同一目录匹配其声明的相对模板。
		forward.URL = &relative
		next.ServeHTTP(output, forward)
	})
}
