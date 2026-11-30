package napp

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nasa/internal/nawebscope"
	"nasa/nabudget"
	metrics "nasa/nametrics-core"
	"nasa/napp/internal/http2server"
)

const HTTPServerAddressResource = "http_server_address"

const (
	defaultHTTPServerHost             = "127.0.0.1"
	defaultHTTPServerConnections      = 256
	maxHTTPServerConnections          = 4096
	defaultHTTPServerHandshakeTimeout = 10 * time.Second
	maxHTTPServerHandshakeTimeout     = time.Minute
)

var (
	ErrHTTPServerOptions = errors.New("napp: invalid HTTP server declaration")
	ErrHTTPServerListen  = errors.New("napp: HTTP listener failed")
	ErrHTTPServerMount   = errors.New("napp: HTTP listener and authorization paths differ")
)

// HTTPServerOptions 声明独立 HTTP 服务所借用的授权目录和实际监听。
type HTTPServerOptions struct {
	Name                    string
	AuthorizationOwner      string
	Host                    string
	Port                    uint16
	ContextPath             string
	MaxConnections          int
	HandshakeTimeout        time.Duration
	MaxConnectionAge        time.Duration
	GracefulShutdownTimeout time.Duration
	HTTP2                   *HTTP2TransportOptions

	requirePolicyContext bool
}

type applicationHTTPServerOwner struct {
	options    HTTPServerOptions
	http2      *http.HTTP2Config
	exactHTTP2 *http2server.Config
	headers    int
	sendBuffer int
	app        atomic.Pointer[Application]
	live       atomic.Pointer[applicationHTTPServer]
}

type applicationHTTPServer struct {
	server   httpListenerEngine
	listener *applicationHTTPListener
	rotation *httpConnectionRotation
	dispatch *httpProtocolDispatch
	started  atomic.Bool
	done     chan struct{}
	work     *httpServerRequests
	stopOnce sync.Once
	forced   sync.Once
	stopped  time.Time
}

type httpListenerEngine interface {
	Serve(net.Listener) error
	Shutdown(context.Context) error
	SetKeepAlivesEnabled(bool)
}

// NewHTTPServerComponent 将一个明确选定的授权目录交给应用自有监听。
//
// 业务作用：启动前完整核对来源、监听地址和前缀，套接字只归原应用所有并随实际连接排干。
// 参数说明:
//   - options：组件名称、授权资源所属组件及有界监听声明。零端口由内核分配，空主机使用回环。
//
// 返回：具备准备、激活和排干责任的组件；非法声明不创建套接字。
func NewHTTPServerComponent(options HTTPServerOptions) (Component, error) {
	if options.Name == "" {
		options.Name = "web"
	}
	if options.Host == "" {
		options.Host = defaultHTTPServerHost
	}
	if options.MaxConnections == 0 {
		options.MaxConnections = defaultHTTPServerConnections
	}
	if options.HandshakeTimeout == 0 {
		options.HandshakeTimeout = defaultHTTPServerHandshakeTimeout
	}
	if !validResourceName(options.Name) || !validResourceName(options.AuthorizationOwner) ||
		options.Name == options.AuthorizationOwner || !validHTTPServerHost(options.Host) ||
		!nawebscope.ValidMountPath(options.ContextPath) ||
		options.MaxConnections < 1 || options.MaxConnections > maxHTTPServerConnections ||
		options.HandshakeTimeout < time.Millisecond || options.HandshakeTimeout > maxHTTPServerHandshakeTimeout ||
		options.MaxConnectionAge != 0 && (options.MaxConnectionAge < minHTTPConnectionAge || options.MaxConnectionAge > maxHTTPConnectionAge) ||
		options.GracefulShutdownTimeout < 0 || options.GracefulShutdownTimeout > nabudget.MaxRequestDuration {
		return Component{}, ErrHTTPServerOptions
	}
	owner := &applicationHTTPServerOwner{options: options}
	if options.HTTP2 != nil {
		plan, headers, err := freezeHTTP2Transport(*options.HTTP2)
		if err != nil {
			return Component{}, err
		}
		owner.http2, owner.headers = plan, headers
		owner.sendBuffer = positiveHTTP2Value(options.HTTP2.MaxSendBufferSize, defaultHTTP2SendBufferSize)
		if usesExactHTTP2Engine(*options.HTTP2) {
			config := exactHTTP2Config(plan, headers+http2HeaderOverhead, options.HTTP2.EnableConnectProtocol)
			owner.exactHTTP2 = &config
		}
		owner.options.HTTP2 = nil
	}
	return Component{
		Name:          options.Name,
		Dependencies:  []string{options.AuthorizationOwner},
		Prepare:       owner.prepare,
		Start:         owner.start,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
		httpListener:  owner,
	}, nil
}

// prepare 借用原应用的授权目录并预占真实端口。
//
// 业务作用：只有指定来源和地址均有效才公开绑定地址，授权资源仍由原直接依赖所有。
// 参数说明:
//   - ctx：整个应用的共享准备预算。
//   - scope：声明的依赖范围及本应用原资源目录。
//
// 返回：完整准备后发布实际绑定地址；失败由本组件归还已取得的监听。
func (owner *applicationHTTPServerOwner) prepare(ctx context.Context, scope *Scope) error {
	if ctx == nil || !validResourceScope(scope) || scope.directory.application == nil {
		return ErrResourceInvalid
	}
	app := scope.directory.application
	if !owner.app.CompareAndSwap(nil, app) {
		// 同一描述只能取得一次应用权威，另一应用不能接管原监听。
		return ErrResourceRegistrationClosed
	}
	handler, err := Lookup[http.Handler](scope, owner.options.AuthorizationOwner, AuthorizationHTTPResource)
	if err != nil {
		return err
	}
	var manifest []HTTPServerRouteInfo
	var discoveryOwner string
	// 先核对借来的实际授权目录，再占用套接字，避免错误外部地址取得同一条策略的接流资格。
	if err := handler.Use(ctx, func(entry http.Handler) error {
		boundary, _ := entry.(managedAuthorizationRoute)
		if err := owner.validateAuthorizationMount(boundary.owner); err != nil {
			return err
		}
		manifest = boundary.serverRouteManifest()
		if boundary.owner != nil {
			discoveryOwner = boundary.owner.options.DiscoveryEligibilityOwner
		}
		return nil
	}); err != nil {
		return err
	}
	address := net.JoinHostPort(owner.options.Host, strconv.Itoa(int(owner.options.Port)))
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", address)
	if err != nil {
		return errors.Join(ErrHTTPServerListen, err)
	}
	counters := new(httpServerCounters)
	bounded := newApplicationHTTPListener(listener, owner.options.MaxConnections, owner.http2 != nil, owner.options.MaxConnectionAge != 0, counters)
	work := &httpServerRequests{idle: make(chan struct{})}
	requests := mountHTTPServerContext(owner.options.ContextPath, borrowedHTTPAuthorization{
		gate: scope.gate, handler: handler, work: work,
	})
	observed := counters.observeRequest(requests)
	newEngine := func(framed bool) httpListenerEngine {
		protocols := new(http.Protocols)
		protocols.SetHTTP1(!framed)
		protocols.SetUnencryptedHTTP2(framed)
		engine := &http.Server{
			Handler:           observed,
			Protocols:         protocols,
			ReadHeaderTimeout: owner.options.HandshakeTimeout,
			ConnState:         bounded.recordProtocolState,
		}
		if framed {
			// 声明的 HTTP/2 头列表预算只由该协议应用，HTTP/1 保留自己的解析边界。
			engine.HTTP2 = owner.http2
			engine.MaxHeaderBytes = owner.headers
			engine.Handler = http2SendBuffer{
				next:  observed,
				limit: owner.sendBuffer,
			}
			if owner.exactHTTP2 != nil {
				return http2server.New(engine, *owner.exactHTTP2)
			}
		}
		return engine
	}
	server := &applicationHTTPServer{
		listener: bounded,
		done:     make(chan struct{}),
		work:     work,
	}
	if age := owner.options.MaxConnectionAge; age != 0 {
		server.rotation = &httpConnectionRotation{
			age:       age,
			handshake: owner.options.HandshakeTimeout,
			engine:    newEngine,
			draining:  make(chan struct{}),
		}
	} else if owner.http2 != nil {
		server.dispatch = newHTTPProtocolDispatch(bounded.Addr(), owner.options.HandshakeTimeout, newEngine(false), newEngine(true))
	} else {
		server.server = newEngine(false)
	}
	// 先接管真实监听责任，再发布地址。此后发布失败或启动取消都能关掉同一个套接字。
	owner.live.Store(server)
	physical, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		return ErrHTTPServerListen
	}
	bound := physical.AddrPort()
	if err := Provide[netip.AddrPort](scope, HTTPServerAddressResource, bound); err != nil {
		return err
	}
	// 地址和已审核清单由同一只读能力发布，读取者不能拼出另一套监听身份。
	if err := Provide[HTTPServerInfo](scope, HTTPServerInfoResource, &httpServerInfo{
		address:        bound,
		contextPath:    owner.options.ContextPath,
		discoveryOwner: discoveryOwner,
		routes:         manifest,
		gate:           scope.gate,
		counters:       counters,
	}); err != nil {
		return err
	}
	// 导出器只取得原监听的本地计数，即使采集停机尾批也没有重新开放套接字的权限。
	return Provide[metrics.Reader](scope, HTTPServerMetricsResource, httpServerMetricsReader{counters: counters})
}

// validateAuthorizationMount 核对实际监听声明与原授权目录。
//
// 业务作用：文件或宿主固定的外部路径必须与真实监听一致，以免策略模板对准未开放的路径。
// 参数说明:
//   - authority：直接依赖的受管授权目录，nil 表示宿主提供了其它 HTTP 处理器或尚未登记。
//
// 返回：一致时允许后续绑定；明确约束的目录缺失或与监听配置不同则拒绝。
func (owner *applicationHTTPServerOwner) validateAuthorizationMount(authority *authorizationComponent) error {
	if authority == nil {
		if owner.options.requirePolicyContext {
			return ErrHTTPServerMount
		}
		return nil
	}
	if (owner.options.requirePolicyContext || authority.boundPolicyContext) &&
		authority.options.PolicyContextPath != owner.options.ContextPath {
		return ErrHTTPServerMount
	}
	return nil
}

// start 把待激活的监听交给原应用监督的实际运行责任。
//
// 业务作用：端口可以先登记，实际 HTTP 接流必须仍拥有全应用开放权。
// 参数说明:
//   - ctx：当前应用的启动预算。
//
// 返回：已开始等待原激活信号时为 nil，启动取消时不会启动接流循环。
func (owner *applicationHTTPServerOwner) start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	server := owner.live.Load()
	if server == nil {
		return ErrNotReady
	}
	server.started.Store(true)
	go server.run(owner.app.Load())
	return nil
}

// run 在全应用开放后启动本次真实监听循环。
//
// 业务作用：启动和停机同时发生时复验原权威，运行期意外失去监听应撤销本应用准入。
// 参数说明:
//   - app：当前监听唯一原应用。
//
// 返回：实际监听和终态处理退出后通知排干。
func (server *applicationHTTPServer) run(app *Application) {
	defer close(server.done)
	select {
	case <-app.Stopping():
		return
	case <-app.gate.Activation():
	}
	if !app.gate.Ready() {
		return
	}
	var err error
	switch {
	case server.rotation != nil:
		defer server.rotation.children.Wait()
		err = server.rotation.serve(server.listener)
	case server.dispatch != nil:
		defer server.dispatch.wait()
		err = server.dispatch.serve(server.listener)
	default:
		err = server.server.Serve(server.listener)
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		select {
		case <-app.Stopping():
		default:
			app.Fail(errors.Join(ErrHTTPServerListen, err))
		}
	}
}

// stoppingServer 只在原应用已撤销接流权后取得可关闭监听。
//
// 业务作用：组件被错误复用时，失败的新应用不得关闭仍属健康原应用的套接字。
// 参数说明: 无。
//
// 返回：同一原应用已开始停止时返回实际资源，否则为空。
func (owner *applicationHTTPServerOwner) stoppingServer() *applicationHTTPServer {
	if app := owner.app.Load(); app != nil {
		select {
		case <-app.Stopping():
			return owner.live.Load()
		default:
		}
	}
	return nil
}

// stop 在等待其它组件之前关掉当前应用的新增连接入口。
//
// 业务作用：从原停机事实起停止接收新 TCP 连接，原已接纳请求继续处于排干责任之内。
// 参数说明: 无。
//
// 返回：同步撤销监听准入，原进行中的协议工作交给 drain 收取。
func (owner *applicationHTTPServerOwner) stop() {
	if server := owner.stoppingServer(); server != nil {
		server.stopOnce.Do(func() {
			// 子期限从第一次撤权开始；后续重复等待不能延长原连接的关闭窗口。
			server.stopped = time.Now()
			server.work.seal()
			_ = server.listener.Close()
			// 未经协议处理的连接无需持有已摘流监听；已经接纳的活动连接保留原排干权。
			server.listener.closeConnections(true)
			switch {
			case server.rotation != nil:
				close(server.rotation.draining)
			case server.dispatch != nil:
				server.dispatch.stop()
			default:
				server.server.SetKeepAlivesEnabled(false)
			}
		})
	}
}

// drain 等待同一应用实际 HTTP 请求与连接退出。
//
// 业务作用：虚假停机或观察超时不能释放底层授权资源，包括已由宿主接管但尚未关闭的连接。
// 参数说明:
//   - ctx：首次停止确定的全局停机上下文。
//
// 返回：真实 HTTP 运行、任务和监听连接均结束时为 nil，失败持续保留资源责任。
func (owner *applicationHTTPServerOwner) drain(ctx context.Context) error {
	server := owner.stoppingServer()
	if server == nil {
		return nil
	}
	owner.stop()
	transportCtx := ctx
	cancel := func() {}
	if timeout := owner.options.GracefulShutdownTimeout; timeout != 0 {
		transportCtx, cancel = context.WithDeadline(ctx, server.stopped.Add(timeout))
	}
	defer cancel()
	if err := server.drainTransport(transportCtx); err != nil {
		if transportCtx.Err() == nil {
			return err
		}
		// 原期限已到时撤销剩余连接的物理传输，仍须持有未退出的原 Go 请求。
		server.forced.Do(func() {
			server.listener.closeConnections(false)
			applicationLogger.Warn("HTTP socket drain deadline reached", "operation", "http_server_transport_deadline")
		})
		if err := server.drainTransport(ctx); err != nil {
			return err
		}
	}
	return waitHTTPCompletion(ctx, server.work.idle)
}

// drainTransport 验证 HTTP 引擎和所有物理 TCP 连接实际退出。
//
// 业务作用：标准引擎等待协议流，监听另持有接管后仍打开的连接，两份责任同时保留。
// 参数说明:
//   - ctx：应用或当前监听的原传输排干期限。
//
// 返回：实际传输全部关闭时为 nil，期限结束时交付原状态。
func (server *applicationHTTPServer) drainTransport(ctx context.Context) error {
	if server.dispatch != nil {
		if err := server.dispatch.shutdown(ctx); err != nil {
			return err
		}
	} else if server.server != nil {
		if err := server.server.Shutdown(ctx); err != nil {
			return err
		}
	}
	if err := waitHTTPCompletion(ctx, server.listener.idle); err != nil {
		return err
	}
	if !server.started.Load() {
		return nil
	}
	return waitHTTPCompletion(ctx, server.done)
}

type borrowedHTTPAuthorization struct {
	gate    *Gate
	handler Handle[http.Handler]
	work    *httpServerRequests
}

// ServeHTTP 在本应用仍接流时向准确授权 owner 借用实际请求处理能力。
//
// 业务作用：资源借用覆盖真实响应和回调退出，停止之后旧连接不能再进入新的业务请求。
// 参数说明:
//   - output：真实响应出口。
//   - request：当前请求及其连接事实。
//
// 返回：正常使用原授权处理链；未开放或资源不可用时返回固定 503。
func (source borrowedHTTPAuthorization) ServeHTTP(output http.ResponseWriter, request *http.Request) {
	// 登记实际处理责任与全局撤权用同一门禁，防止在排干确认之后启动新的原资源借用。
	if err := source.gate.Admit(source.work.admit); err != nil {
		http.Error(output, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	defer source.work.release()
	if err := source.handler.Use(request.Context(), func(handler http.Handler) error {
		handler.ServeHTTP(output, request)
		return nil
	}); err != nil {
		http.Error(output, "service unavailable", http.StatusServiceUnavailable)
	}
}

// validHTTPServerHost 检查宿主声明的原 TCP 主机字符串。
//
// 业务作用：只授予一处明确地址，拒绝隐式修改空白、不安全分隔符或预嵌入端口。
// 参数说明:
//   - host：不含端口的显式主机或 IP。
//
// 返回：可用于 net.JoinHostPort 时为 true，解析与端口绑定由网络层完成。
func validHTTPServerHost(host string) bool {
	if len(host) == 0 || len(host) > 253 || strings.TrimSpace(host) != host ||
		strings.ContainsAny(host, "/\\[]?# \t\r\n\x00") {
		return false
	}
	if strings.Contains(host, ":") {
		_, err := netip.ParseAddr(host)
		return err == nil
	}
	return true
}
