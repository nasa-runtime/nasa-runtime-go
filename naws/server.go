// Package naws 提供 TCP、WebSocket 和 Socket.IO 长连接及 Redis 集群通信。
// 连接准入、端点身份与发送队列有独立约束；入队成功不等于远端业务确认。
// 公共消息编码由独立的 naws-proto 组件提供。
package naws

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"nasa/naws-proto"
)

// MinMaxFrame max_frame 构建期下限:必须容得下最大成功控制帧(AUTH_RESP/OPEN/CLOSE)。
// 对照 Rust MIN_MAX_FRAME。
const MinMaxFrame = 512

// MaxReasonLen 动态错误文本(auth 失败原因 / CLOSE reason / sio connect_error message)的统一
// 截断上限:业务返回的 reason 不可控,不截断会让控制帧超 max_frame 被丢。对照 Rust MAX_REASON_LEN。
const MaxReasonLen = 100

// sessionSeq 会话序号(仅排障用;ID 随机部分保证不可预测)。
var sessionSeq atomic.Uint64

// newSessionID 会话 ID:s{seq}-{随机 hex}。随机部分用 crypto/rand(不可预测,作 sessionId/sid 下发)。
// 对照 Rust new_session_id(UUID v4)。
func newSessionID() string {
	seq := sessionSeq.Add(1)
	var b [16]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("s%d-%s", seq, hex.EncodeToString(b[:]))
}

// truncateReason 按 UTF-8 字符边界截断 reason(超限取前缀)。对照 Rust truncate_reason。
func truncateReason(s string) string {
	if len(s) <= MaxReasonLen {
		return s
	}
	end := MaxReasonLen
	for end > 0 && !utf8StartBoundary(s, end) {
		end--
	}
	return s[:end]
}

// utf8StartBoundary s[i] 是否是一个 UTF-8 字符的起始字节(非 continuation 0b10xxxxxx)。
func utf8StartBoundary(s string, i int) bool {
	if i <= 0 || i >= len(s) {
		return true
	}
	return s[i]&0xC0 != 0x80
}

// ── ServerConfig / BuildError ───────────────────────────────────────────────

// ServerConfig 服务端配置。对照 Rust struct ServerConfig。
type ServerConfig struct {
	Addr                string        // TCP 监听地址
	WSAddr              string        // WS 监听地址("" = 不启 WS)
	Multiplex           bool          // 主地址接受原生 TCP 与 WebSocket。
	AuthTimeout         time.Duration // 连接级鉴权 deadline(接入即起算)
	HeartbeatTimeout    time.Duration // 心跳超时
	MaxFrame            int           // 单条 NASA frame 内层 declared 上限(type+mode+payload)
	MaxWSMessageBytes   int           // WS 单条 message 外层聚合上限(0 = 自动 4×(MaxFrame+4))
	MaxConnections      int           // 两个入口共用的物理连接上限，零表示不限制。
	MaxUnauthenticated  int           // 入站握手及实际业务鉴权的并发上限，零表示不限制。
	OutboxCap           int           // 业务出站队列条数上限
	OutboxMaxBytes      int           // 业务出站队列字节上限
	Backpressure        BackpressurePolicy
	MaxInflightHandlers int  // Async handler 在飞并发上限
	ClusterDegraded     bool // true=集群未就绪也继续 bind(打 warning);false=FailFast(bind 失败)
	ClusterReadyTimeout time.Duration
}

// DefaultServerConfig 业务作用：给新建长连接服务提供统一监听、容量和启动默认值。
// 参数说明: 无。
// 返回：独立的服务配置。连接和集群设施在实际绑定时才启动。
func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		Addr:                "127.0.0.1:9090",
		AuthTimeout:         5 * time.Second,
		HeartbeatTimeout:    60 * time.Second,
		MaxFrame:            16 * 1024 * 1024,
		MaxConnections:      100_000,
		MaxUnauthenticated:  4096,
		OutboxCap:           256,
		OutboxMaxBytes:      64 * 1024 * 1024,
		Backpressure:        DropNew,
		MaxInflightHandlers: 4096,
		ClusterReadyTimeout: defaultClusterReadyTimeout,
	}
}

// wsMessageLimit WS 外层 message 上限生效值:显式配置或自动 4×(MaxFrame+4)。对照 Rust ws_message_limit。
func (c *ServerConfig) wsMessageLimit() int {
	if c.MaxWSMessageBytes > 0 {
		return c.MaxWSMessageBytes
	}
	return (c.MaxFrame + 4) * 4
}

// BuildError 装配期配置错误(启动期校验,不静默用错误默认)。对照 Rust enum BuildError。
type BuildError struct{ msg string }

func (e *BuildError) Error() string { return "ws build: " + e.msg }

var (
	errNoAuthorize             = &BuildError{"authorize provider required"}
	errEmptyNodeID             = &BuildError{"cluster node_id must not be empty"}
	errIncarnationWithoutClust = &BuildError{"cluster_incarnation set but cluster() not enabled"}
	errClusterRequiresIncarn   = &BuildError{"cluster requires an injected Incarnation"}
	errMaxFrameTooSmall        = &BuildError{"max_frame too small (< MinMaxFrame)"}
	errWSMessageLimitTooSmall  = &BuildError{"max_ws_message_bytes must be >= max_frame + 4"}
	errClusterReadyTimeout     = &BuildError{"cluster readiness timeout must be positive"}
	errConnectionCapacity      = &BuildError{"connection limits cannot be negative"}
	errMultiplexConfiguration  = &BuildError{"multiplex requires no separate WebSocket address and a frame limit of at most 64 MiB"}
	errProtocolCluster         = &BuildError{"custom protocol cannot use built-in cluster relay"}
)

// ── Shared:框架内部共享状态 ───────────────────────────────────────────────

type shared struct {
	config    ServerConfig
	registry  *SessionRegistry
	endpoints *EndpointRegistry
	sender    *Sender
	authorize AuthorizeFunc
	policy    InboundPolicyFunc
	cluster   *Cluster
	bridge    PayloadBridge
	protocol  ProtocolHandler

	handlerSem chan struct{} // Async handler 在飞并发上限(有界信号量;占位 = 抢 permit)

	connectionMu         sync.Mutex
	activeConns          int64
	unauthenticatedConns int64
	bound                atomic.Bool // 已由唯一运行句柄接管网络入口。

	// ctx/cancel 全局取消:所有 accept/连接/writer/handler 循环 select 它,cancel 即退。
	ctx    context.Context
	cancel context.CancelFunc
	// tasks 所有后台任务(accept + 连接 + writer + async handler)跟踪器,graceful join。
	tasks sync.WaitGroup
}

// ── ServerBuilder ───────────────────────────────────────────────────────────

// ServerBuilder 服务端构造器。对照 Rust ServerBuilder。
type ServerBuilder struct {
	config        ServerConfig
	endpoints     *EndpointRegistry
	authorize     AuthorizeFunc
	policy        InboundPolicyFunc
	clusterNode   string
	notifier      Notifier
	dataPublisher ClusterDataPublisher
	incarnation   *Incarnation
	bridge        PayloadBridge
	protocol      ProtocolHandler
}

// NewServerBuilder 起一个 builder(默认 DenyAll 策略 + JSON 透传桥接)。对照 Rust Server::builder。
func NewServerBuilder() *ServerBuilder {
	return &ServerBuilder{
		config:    DefaultServerConfig(),
		endpoints: NewEndpointRegistry(),
		policy:    DenyAll(),
		bridge:    DefaultBridge(),
	}
}

func (b *ServerBuilder) Addr(addr string) *ServerBuilder   { b.config.Addr = addr; return b }
func (b *ServerBuilder) WSAddr(addr string) *ServerBuilder { b.config.WSAddr = addr; return b }
func (b *ServerBuilder) AuthTimeout(d time.Duration) *ServerBuilder {
	b.config.AuthTimeout = d
	return b
}
func (b *ServerBuilder) HeartbeatTimeout(d time.Duration) *ServerBuilder {
	b.config.HeartbeatTimeout = d
	return b
}
func (b *ServerBuilder) MaxFrameBytes(n int) *ServerBuilder {
	b.config.MaxFrame = max(n, 1)
	return b
}
func (b *ServerBuilder) MaxWSMessageBytes(n int) *ServerBuilder {
	b.config.MaxWSMessageBytes = n
	return b
}
func (b *ServerBuilder) OutboxCapacity(n int) *ServerBuilder {
	b.config.OutboxCap = max(n, 1)
	return b
}
func (b *ServerBuilder) OutboxMaxBytes(n int) *ServerBuilder {
	b.config.OutboxMaxBytes = max(n, 1)
	return b
}
func (b *ServerBuilder) Backpressure(p BackpressurePolicy) *ServerBuilder {
	b.config.Backpressure = p
	return b
}
func (b *ServerBuilder) MaxInflightHandlers(n int) *ServerBuilder {
	b.config.MaxInflightHandlers = max(n, 1)
	return b
}
func (b *ServerBuilder) ClusterDegraded(on bool) *ServerBuilder {
	b.config.ClusterDegraded = on
	return b
}

// ClusterReadyTimeout 业务作用：为集群控制通知器设置宿主监听准备阶段的总时限。
// 参数说明：
// - timeout：等待真实集群接收入口就绪的正时长。
// 返回：同一 builder，Build 在开放端口前拒绝无效时限。
func (b *ServerBuilder) ClusterReadyTimeout(timeout time.Duration) *ServerBuilder {
	b.config.ClusterReadyTimeout = timeout
	return b
}
func (b *ServerBuilder) Authorize(f AuthorizeFunc) *ServerBuilder      { b.authorize = f; return b }
func (b *ServerBuilder) Policy(p InboundPolicyFunc) *ServerBuilder     { b.policy = p; return b }
func (b *ServerBuilder) PayloadBridge(br PayloadBridge) *ServerBuilder { b.bridge = br; return b }

// Endpoint 注册一个 endpoint;重复/非法 path → panic(配置期编程错误,快速失败)。对照 Rust endpoint。
func (b *ServerBuilder) Endpoint(ep *Endpoint) *ServerBuilder {
	if err := b.endpoints.Register(ep); err != nil {
		panic("ws: endpoint register: " + err.Error())
	}
	return b
}

// Cluster 启用集群:本节点 ID + 跨节点 transport。对照 Rust cluster。
func (b *ServerBuilder) Cluster(nodeID string, notifier Notifier) *ServerBuilder {
	b.clusterNode = nodeID
	b.notifier = notifier
	return b
}

// ClusterIncarnation 注入已校验的集群 incarnation fencing token。对照 Rust cluster_incarnation。
func (b *ServerBuilder) ClusterIncarnation(inc Incarnation) *ServerBuilder {
	b.incarnation = &inc
	return b
}

// HasCluster 业务作用：识别已经声明的集群策略，防止受管装配覆盖原控制或数据通道。
// 参数说明: 无。
// 返回：已配置节点、通知器、来源代际或数据发布任一项时为 true。
func (b *ServerBuilder) HasCluster() bool {
	return b.clusterNode != "" || b.notifier != nil || b.incarnation != nil || b.dataPublisher != nil
}

// Build 业务作用：核对鉴权、帧边界及集群资源，然后构造无监听的服务端。
// 参数说明: 无。
// 返回：所有本地配置和控制、数据绑定有效时交付服务端。不合规时不会开放网络接入。
func (b *ServerBuilder) Build() (*Server, error) {
	if b.authorize == nil && b.protocol == nil {
		return nil, errNoAuthorize
	}
	if b.protocol != nil && b.HasCluster() {
		// 应用协议独占认证和路由解释，不能同时依赖内置协议的集群转发。
		return nil, errProtocolCluster
	}
	if b.config.MaxFrame < MinMaxFrame {
		return nil, errMaxFrameTooSmall
	}
	if b.config.MaxWSMessageBytes > 0 && b.config.MaxWSMessageBytes < b.config.MaxFrame+4 {
		return nil, errWSMessageLimitTooSmall
	}
	if b.config.ClusterReadyTimeout <= 0 {
		return nil, errClusterReadyTimeout
	}
	if b.config.MaxConnections < 0 || b.config.MaxUnauthenticated < 0 {
		return nil, errConnectionCapacity
	}
	if b.config.Multiplex && (b.config.WSAddr != "" || b.config.MaxFrame > 64<<20) {
		// 固定帧长度的最高字节必须与 HTTP GET 首字节区分，主入口才有唯一解释。
		return nil, errMultiplexConfiguration
	}
	if b.dataPublisher != nil && (b.notifier == nil || b.clusterNode == "" ||
		!b.dataPublisher.MatchesControl(b.notifier, b.clusterNode)) {
		// 先验证配对控制实例和身份，避免开放一个无法安全确认来源及回环的数据通道。
		return nil, ErrClusterDataPublisher
	}
	// 集群配置一致性校验。
	switch {
	case b.clusterNode == "" && b.incarnation != nil:
		return nil, errIncarnationWithoutClust
	case b.clusterNode != "":
		if strings.TrimSpace(b.clusterNode) == "" {
			return nil, errEmptyNodeID
		}
		if b.incarnation == nil {
			return nil, errClusterRequiresIncarn
		}
	}

	registry := NewSessionRegistry()
	sender := NewSender(registry, b.bridge)

	ctx, cancel := context.WithCancel(context.Background())
	sh := &shared{
		config:     b.config,
		registry:   registry,
		endpoints:  b.endpoints,
		sender:     sender,
		authorize:  b.authorize,
		policy:     b.policy,
		bridge:     b.bridge,
		protocol:   b.protocol,
		handlerSem: make(chan struct{}, b.config.MaxInflightHandlers),
		ctx:        ctx,
		cancel:     cancel,
	}

	// 端点替换或注销会关闭旧代际会话。按当前代际处理，避免乱序回调关闭新会话。
	b.endpoints.setMutationHook(func(path string) {
		survive, hasSurvive := b.endpoints.currentGeneration(path)
		for _, id := range registry.IDsByEndpoint(path) {
			s, ok := registry.byIDArc(id)
			if !ok {
				continue
			}
			if bg, has := s.boundGeneration(); has && hasSurvive && bg == survive {
				continue
			}
			s.sendEndpointRemovedClose()
			// 仅取得关闭权的调用者执行离线回调，避免重复通知业务。
			if s.cleanup() {
				sh.fireDisconnect(s)
			}
			s.closeOutbox()
		}
	})
	// 端点关闭期间，出站投递仍须以当前代际过滤旧会话。
	sender.setEndpointGenResolver(func(path string) (uint64, bool) {
		return b.endpoints.currentGeneration(path)
	})

	if b.clusterNode != "" && b.notifier != nil {
		c := NewCluster(b.clusterNode, b.notifier, func(m *naws_proto.Message, mode naws_proto.Mode) {
			sender.SendLocal(m, mode)
		}, *b.incarnation)
		if b.dataPublisher != nil {
			// 在暴露发送入口前固定独立数据通道，避免业务正文进入控制通道。
			c.dataPublisher.Store(&clusterDataBinding{publisher: b.dataPublisher})
		}
		// 全量 presence 从同一快照读取版本和本地群组，避免广播不一致的视图。
		c.SetPresenceProvider(func() (int64, []string) {
			return registry.PresenceSnapshot()
		})
		registry.setGroupChangeHook(func(group string, delta GroupDelta, version int64) {
			c.PublishPresenceDelta(group, delta == GroupGained, version)
		})
		sender.setClusterPublish(func(m *naws_proto.Message, mode naws_proto.Mode) {
			c.Publish(m, mode)
		})
		sh.cluster = c
	}

	return &Server{shared: sh}, nil
}

// ── Server / RunningServer ──────────────────────────────────────────────────

// Server 已装配未运行的服务端。对照 Rust struct Server。
type Server struct {
	shared *shared
}

// Sender 取 Sender(bind 前即可注入到业务 handler 上下文,消除丢消息窗口)。对照 Rust Server::sender。
func (s *Server) Sender() *Sender { return s.shared.sender }

// Endpoints 取端点注册表(运行期热替换用)。
func (s *Server) Endpoints() *EndpointRegistry { return s.shared.endpoints }

// RunningServer 持有已绑定的端口、统一接流屏障及关闭责任。
type RunningServer struct {
	LocalAddr   net.Addr
	WSLocalAddr net.Addr
	shared      *shared
	admission   chan struct{}
	activate    sync.Once
	stop        sync.Once
	join        sync.Once
	drained     chan struct{}
}

// Bind 业务作用：准备服务及集群并立即开放 TCP 和 WebSocket 业务接入。
// 参数说明: 无。
// 返回：已经开放接流的唯一运行句柄。监听冲突或集群启动失败时返回错误。
func (s *Server) Bind() (*RunningServer, error) {
	running, err := s.BindSuspended(context.Background())
	if err != nil {
		return nil, err
	}
	running.Activate()
	return running, nil
}

// ActiveConns 业务作用：观察已经接管、尚未关闭的实际 TCP 与 WebSocket 连接。
// 参数说明: 无。
// 返回：包括尚未完成协议握手的物理连接数。未接管或已关闭的连接不计入其中。
func (rs *RunningServer) ActiveConns() int64 {
	rs.shared.connectionMu.Lock()
	defer rs.shared.connectionMu.Unlock()
	return rs.shared.activeConns
}

// Registry 会话反查表。
func (rs *RunningServer) Registry() *SessionRegistry { return rs.shared.registry }

// Sender 出站 fan-out 器。
func (rs *RunningServer) Sender() *Sender { return rs.shared.sender }

// Endpoints 端点注册表。
func (rs *RunningServer) Endpoints() *EndpointRegistry { return rs.shared.endpoints }

// ClusterStats 集群规模快照;单机返回 (zero, false)。
func (rs *RunningServer) ClusterStats() (ClusterStats, bool) {
	if rs.shared.cluster == nil {
		return ClusterStats{}, false
	}
	return rs.shared.cluster.Stats(), true
}

// Shutdown 业务作用：撤销本地和集群接入，通知已接管的连接开始排干。
// 参数说明: 无。
// 返回：无返回值。Graceful 关闭可等待实际退出，关停后 Activate 不会恢复业务。
func (rs *RunningServer) Shutdown() {
	rs.stop.Do(func() {
		// 先关闭集群业务入口，避免本地连接收尾期间继续从对端注入新消息。
		if rs.shared.cluster != nil {
			rs.shared.cluster.Shutdown()
		}
		rs.shared.cancel()
	})
}

// ShutdownGraceful 业务作用：撤销接入，并用一次时间预算等待网络和集群退出。
// 参数说明：
// - deadline：从调用开始计算的总关闭时间。
// 返回：全部任务实际退出时返回 true，超时返回 false 并保留已发出的关闭信号。
func (rs *RunningServer) ShutdownGraceful(deadline time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	return rs.ShutdownContext(ctx) == nil
}

// ── accept ──────────────────────────────────────────────────────────────────

// acceptLoop 业务作用：在宿主放行后接管 TCP 连接，关闭时停止接收新会话。
// 参数说明：
// - ln：当前运行句柄拥有的已放行监听器。
// 返回：无返回值。服务取消后关闭阻塞的监听请求，连接处理继续纳入同一排干责任。
func (sh *shared) acceptLoop(ln net.Listener) {
	sh.acceptConnections(ln, sh.handleTCP)
}

// acceptConnections 业务作用：为当前监听原子取得额度并跟踪所选连接处理过程。
// 参数说明：
// - ln：已经由宿主放行的物理监听器。
// - handle：接管已经取得额度的物理连接的处理入口。
// 返回：无返回值。监听取消或关闭时停止接管。
func (sh *shared) acceptConnections(ln net.Listener, handle func(*admittedSocket)) {
	stopClose := context.AfterFunc(sh.ctx, func() {
		_ = ln.Close()
	})
	defer stopClose()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if sh.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue // 瞬时 accept 错误:继续
		}
		admitted := sh.admitConnection(conn)
		if admitted != nil {
			sh.tasks.Go(func() {
				handle(admitted)
			})
		}
	}
}

// serveWS 业务作用：在宿主放行后启动 WebSocket 升级入口，并在取消时关闭 HTTP 监听。
// 参数说明：
// - ln：当前运行句柄已经放行的 WebSocket 监听器。
// 返回：无返回值。底层监听结束时返回，已升级的连接按本服务的取消信号收尾。
func (sh *shared) serveWS(ln net.Listener) {
	sh.serveHTTP(&socketAdmissionListener{
		Listener: ln,
		server:   sh,
	})
}

// serveHTTP 业务作用：在已经受接入额度保护的连接上提供 WebSocket HTTP 升级。
// 参数说明：
// - ln：直接接管物理连接或由主监听分类后的 HTTP 监听视图。
// 返回：无返回值。关闭时回收尚未升级的 HTTP 连接。
func (sh *shared) serveHTTP(ln net.Listener) {
	// 在协议升级前限制 HTTP 报头的等待，避免不完整请求一直占用连接。
	handshakeTO := sh.config.AuthTimeout
	if handshakeTO <= 0 {
		handshakeTO = 10 * time.Second // 兜底:未配置鉴权超时时给一个保守默认
	}
	readTO := handshakeTO
	if readTO < 30*time.Second {
		readTO = 30 * time.Second
	}
	srv := &http.Server{
		Handler: http.HandlerFunc(sh.wsHTTPHandler),
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			return context.WithValue(ctx, socketConnectionKey{}, conn)
		},
		ReadHeaderTimeout: handshakeTO, // 限定读完 Upgrade 请求头(=握手)的时间
		ReadTimeout:       readTO,      // HTTP 阶段读总上界(WS 升级后不生效)
	}
	stopClose := context.AfterFunc(sh.ctx, func() {
		_ = ln.Close()
	})
	defer stopClose()
	// 关闭监听后在已跟踪的任务中回收尚未升级的 HTTP 连接。
	defer srv.Close()
	_ = srv.Serve(ln)
}

// wsHTTPHandler 业务作用：对已取得物理额度的 WebSocket 请求分类并升级。
// 参数说明：
// - w：本次 HTTP 升级响应入口。
// - r：包含接受阶段物理连接凭据的请求。
// 返回：无返回值。升级与认证共用原连接的期限，处理过程纳入关闭等待。
func (sh *shared) wsHTTPHandler(w http.ResponseWriter, r *http.Request) {
	conn, ok := r.Context().Value(socketConnectionKey{}).(*admittedSocket)
	if !ok || !conn.trackHandler() {
		return
	}
	defer sh.tasks.Done()

	// 拒绝升级时关闭 HTTP 连接，避免失败请求持续占着未认证额度。
	w.Header().Set("Connection", "close")
	if !time.Now().Before(conn.authDeadline) {
		http.Error(w, "upgrade timeout", http.StatusRequestTimeout)
		return
	}
	path := r.URL.Path
	// 探测 socket.io / engine.io v4:?EIO=4 且 transport=websocket(精确判定,不用子串 contains)。
	isSio := isSocketIOQuery(r.URL.RawQuery)
	// NASA WS:URL path 即 endpoint,握手期校验;不存在 → 404(不升级)。
	// socket.io:逻辑 endpoint 来自 CONNECT 的 namespace,握手期不校验 path。
	if !isSio && !sh.endpoints.Contains(path) {
		http.Error(w, "endpoint not found", http.StatusNotFound)
		return
	}
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{})
	if err != nil {
		return
	}
	conn.finishUpgrade()
	c.SetReadLimit(int64(sh.config.wsMessageLimit())) // 外层 message 上限(粗粒度 DoS 保护)

	if isSio {
		sh.handleSocketIO(c, path, conn)
		return
	}
	// NASA 原生 WS。
	outbox := newOutbox(sh.config.OutboxCap, sh.config.OutboxMaxBytes, sh.config.Backpressure)
	sh.tasks.Add(1)
	go sh.wsBinaryWriterLoop(c, outbox)

	session := sh.newSession(TransportWS, ProtocolNasa, outbox)
	session.setEndpoint(path) // WS:endpoint 来自 URL path
	in := newWSInbound(sh.ctx, c, sh.config.MaxFrame, sh.config.HeartbeatTimeout)
	sh.serve(in, session, conn)
	_ = c.CloseNow()
}

// ── inbound 抽象 ──────────────────────────────────────────────────────────

// inbound 入站帧来源:TCP 直读 bufio;WS 把 binary message 累积后用同一 FrameCodec 解。
// 对照 Rust enum Inbound。
type wsTimeoutError struct{}

func (e wsTimeoutError) Error() string   { return "ws read timeout" }
func (e wsTimeoutError) Timeout() bool   { return true }
func (e wsTimeoutError) Temporary() bool { return true }

type inbound interface {
	// nextFrame 读下一帧;EOF/错误返回 err。
	nextFrame() (Frame, error)
	setReadDeadline(t time.Time) error
	close() error
}

// tcpInbound TCP 入站:bufio.Reader + FrameCodec.ReadFrame。
type tcpInbound struct {
	conn  net.Conn
	r     *bufio.Reader
	codec *FrameCodec
}

func (t *tcpInbound) nextFrame() (Frame, error) { return t.codec.ReadFrame(t.r) }

func (t *tcpInbound) setReadDeadline(tm time.Time) error {
	return t.conn.SetReadDeadline(tm)
}

func (t *tcpInbound) close() error {
	return t.conn.Close()
}

// wsInbound WS 入站适配:累积 binary 字节 → 同一 FrameCodec 解;支持 1 帧/消息、多帧/消息、
// 帧跨消息。对照 Rust WsInbound。
type wsInbound struct {
	conn      *websocket.Conn
	ctx       context.Context
	maxFrame  int
	buf       []byte // 已收到、尚未切出完整帧的字节累积
	hbTimeout time.Duration
	deadline  time.Time
}

func newWSInbound(ctx context.Context, conn *websocket.Conn, maxFrame int, hbTimeout time.Duration) *wsInbound {
	return &wsInbound{conn: conn, ctx: ctx, maxFrame: max(maxFrame, 2), hbTimeout: hbTimeout}
}

func (w *wsInbound) setReadDeadline(tm time.Time) error {
	w.deadline = tm
	return nil
}

func (w *wsInbound) close() error {
	return w.conn.CloseNow()
}

func (w *wsInbound) nextFrame() (Frame, error) {
	for {
		// 先试从累积 buf 头部切一帧(长度前缀切帧,与 FrameCodec 同语义)。
		f, n, ok, err := tryDecodeFromBuf(w.maxFrame, w.buf)
		if err != nil {
			return Frame{}, err // 帧非法(too large/small):上抛
		}
		if ok {
			// 消耗已切出的 n 字节(剩余字节可能含下一帧的半包/整帧)。
			w.buf = w.buf[n:]
			return f, nil
		}
		// buf 不足一帧 → 读下一条 WS message 追加累积。
		var readCtx context.Context
		var cancel context.CancelFunc
		if !w.deadline.IsZero() {
			readCtx, cancel = context.WithDeadline(w.ctx, w.deadline)
		} else {
			readCtx = w.ctx
		}
		typ, data, rerr := w.conn.Read(readCtx)
		if cancel != nil {
			cancel()
		}
		if rerr != nil {
			if errors.Is(rerr, context.DeadlineExceeded) || (readCtx.Err() != nil && errors.Is(readCtx.Err(), context.DeadlineExceeded)) {
				return Frame{}, wsTimeoutError{}
			}
			return Frame{}, rerr
		}
		switch typ {
		case websocket.MessageBinary:
			w.buf = append(w.buf, data...)
		case websocket.MessageText:
			return Frame{}, errors.New("ws: text frame not allowed (binary only)")
		default:
			// 其它:忽略,继续读。
		}
	}
}

// tryDecodeFromBuf 尝试从 buf 头部切一帧:[4B len BE][len bytes body],body[0]=type、body[1]=mode。
// 返回 (frame, 消耗字节数, 是否切出, err)。buf 不足完整帧 → (zero, 0, false, nil)(继续读)。
// 长度非法 → err(ErrFrameTooSmall/ErrFrameTooLarge)。与 FrameCodec.ReadFrame 逐字段对齐。
func tryDecodeFromBuf(maxFrame int, buf []byte) (Frame, int, bool, error) {
	if len(buf) < 4 {
		return Frame{}, 0, false, nil // 长度头未到齐
	}
	length := int(buf[0])<<24 | int(buf[1])<<16 | int(buf[2])<<8 | int(buf[3])
	if length < 2 {
		return Frame{}, 0, false, ErrFrameTooSmall
	}
	if length > maxFrame {
		return Frame{}, 0, false, ErrFrameTooLarge
	}
	total := 4 + length
	if len(buf) < total {
		return Frame{}, 0, false, nil // body 未到齐(半包)
	}
	body := buf[4:total]
	// payload 复制一份:buf 后续会被切片/追加复用,避免别名(对齐 ReadFrame 用独立 body)。
	payload := make([]byte, len(body)-2)
	copy(payload, body[2:])
	return Frame{Typ: body[0], Mode: body[1], Payload: payload}, total, true, nil
}

// ── TCP 接入 ───────────────────────────────────────────────────────────────

// handleTCP 业务作用：处理已获得接入额度的原生 TCP 会话。
// 参数说明：
// - conn：具备实际连接和未认证额度的 TCP 接入。
// 返回：无返回值。会话结束时关闭原连接，实际在途鉴权独立归还其责任。
func (sh *shared) handleTCP(conn *admittedSocket) {
	defer conn.Close()
	outbox := newOutbox(sh.config.OutboxCap, sh.config.OutboxMaxBytes, sh.config.Backpressure)
	// writer goroutine:从 outbox 排空写到 conn(进 WaitGroup → graceful 等其 flush)。
	sh.tasks.Add(1)
	go sh.tcpWriterLoop(conn, outbox)

	session := sh.newSession(TransportTCP, ProtocolNasa, outbox)
	in := &tcpInbound{
		conn:  conn,
		r:     bufio.NewReader(conn),
		codec: NewFrameCodec(sh.config.MaxFrame),
	}
	sh.serve(in, session, conn)
}

// tcpWriterLoop writer goroutine:Outbox.Recv 排空写整帧字节到 conn。对照 Rust tcp_writer_task。
func (sh *shared) tcpWriterLoop(conn net.Conn, outbox *Outbox) {
	defer sh.tasks.Done()
	for {
		frame, ok := outbox.Recv()
		if !ok {
			break // outbox 关闭且排空 → 退出
		}
		if _, err := conn.Write(frame); err != nil {
			break
		}
	}
	_ = conn.Close()
}

// ── WebSocket 接入 ─────────────────────────────────────────────────────────

// wsBinaryWriterLoop NASA WS 出站:每个 outbox 帧 → 一个 WS Binary message。对照 Rust ws_writer_task。
func (sh *shared) wsBinaryWriterLoop(c *websocket.Conn, outbox *Outbox) {
	defer sh.tasks.Done()
	for {
		frame, ok := outbox.Recv()
		if !ok {
			break
		}
		if err := c.Write(sh.ctx, websocket.MessageBinary, frame); err != nil {
			break
		}
	}
	_ = c.CloseNow()
}

// wsTextWriterLoop socket.io 出站:每个 outbox 帧(UTF-8 文本字节)→ 一个 WS Text message。
// 对照 Rust ws_text_writer_task。
func (sh *shared) wsTextWriterLoop(c *websocket.Conn, outbox *Outbox) {
	defer sh.tasks.Done()
	for {
		frame, ok := outbox.Recv()
		if !ok {
			break
		}
		if err := c.Write(sh.ctx, websocket.MessageText, frame); err != nil {
			break
		}
	}
	_ = c.CloseNow()
}

// isSocketIOQuery socket.io / engine.io v4 WebSocket 精确判定:要求 EIO=4 且 transport=websocket。
// 不用子串 contains("EIO")(会误分流 ?NOT_EIO=1 等)。对照 Rust is_socketio_query。
func isSocketIOQuery(query string) bool {
	eioV4 := false
	wsTransport := false
	for _, pair := range strings.Split(query, "&") {
		k, v, _ := strings.Cut(pair, "=")
		switch k {
		case "EIO":
			eioV4 = v == "4"
		case "transport":
			wsTransport = v == "websocket"
		}
	}
	return eioV4 && wsTransport
}

// ── socket.io 接入 ────────────────────────────────────────────────────────

// handleSocketIO 业务作用：在已升级连接上维护 Engine.IO 心跳、鉴权和事件路由。
// 参数说明：
// - c：已升级的 WebSocket 连接。
// - path：升级使用的 HTTP 路径。
// - conn：原物理连接的接入责任和鉴权期限。
// 返回：无返回值。连接停止、握手超时或协议失败时结束本会话。
func (sh *shared) handleSocketIO(c *websocket.Conn, path string, conn *admittedSocket) {
	authDeadline := conn.authDeadline
	outbox := newOutbox(sh.config.OutboxCap, sh.config.OutboxMaxBytes, sh.config.Backpressure)
	sh.tasks.Add(1)
	go sh.wsTextWriterLoop(c, outbox)

	session := sh.newSession(TransportWS, ProtocolSocketIo, outbox)
	// defer cleanup(替 Rust ConnCleanup Drop):退出时若已认证 → exactly-once 注销 + on_disconnect。
	defer sh.connCleanup(session)

	// engine.io OPEN:首帧告知 sid + 心跳参数。
	pingInterval := maxI64(sh.config.HeartbeatTimeout.Milliseconds()/2, 1000)
	pingTimeout := sh.config.HeartbeatTimeout.Milliseconds()
	open := engineioOpen(session.ID(), pingInterval, pingTimeout, sh.config.MaxFrame)
	session.sendControl([]byte(open))

	var lastSeen atomic.Int64
	lastSeen.Store(time.Now().UnixNano())
	var authed atomic.Bool

	connDone := make(chan struct{})
	defer close(connDone)

	// Spawn a background ticker goroutine for the connection lifetime
	go func() {
		ticker := time.NewTicker(time.Duration(pingInterval) * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-connDone:
				return
			case <-session.closedChan():
				return
			case <-sh.ctx.Done():
				return
			case <-ticker.C:
				lastSeenTime := time.Unix(0, lastSeen.Load())
				if time.Since(lastSeenTime) >= sh.config.HeartbeatTimeout {
					_ = c.CloseNow()
					return
				}
				// 未认证且过 deadline → 关闭。
				if !authed.Load() && time.Now().After(authDeadline) {
					session.sendControl([]byte(sioConnectError("auth timeout", "/")))
					_ = c.CloseNow()
					return
				}
				session.sendControl([]byte(engineioPing()))
			}
		}
	}()

	for {
		var readTimeout time.Duration
		now := time.Now()
		if !authed.Load() {
			authRemaining := authDeadline.Sub(now)
			if authRemaining < 0 {
				authRemaining = 0
			}
			readTimeout = min(sh.config.HeartbeatTimeout, authRemaining)
		} else {
			readTimeout = sh.config.HeartbeatTimeout
		}

		readCtx, cancel := context.WithTimeout(sh.ctx, readTimeout)
		typ, data, err := c.Read(readCtx)
		cancel()

		if err != nil {
			if sh.ctx.Err() != nil {
				session.sendControl([]byte(sioDisconnect()))
			}
			return
		}
		if typ != websocket.MessageText {
			continue // 非文本:当 Ignore 处理
		}

		// 入站按 OPEN 广告的 maxPayload(=MaxFrame)精确检查。
		if len(data) > sh.config.MaxFrame {
			return
		}

		if !sh.handleSioText(string(data), path, session, &authed, &lastSeen, conn) {
			return
		}
	}
}

// handleSioText 业务作用：按会话状态处理 Socket.IO 的认证、心跳和业务事件。
// 参数说明：
// - text：实际收到的 Socket.IO 文本帧。
// - urlPath：默认命名空间使用的升级路径。
// - session：当前的本地会话。
// - authed：Socket.IO CONNECT 是否已经完成。
// - lastSeen：该会话最近一次心跳观察。
// - conn：原物理连接的鉴权责任。
// 返回：可继续接收数据时为 true。协议失败、关闭或失去准入时为 false。
func (sh *shared) handleSioText(text, urlPath string, session *Session, authed *atomic.Bool, lastSeen *atomic.Int64, conn *admittedSocket) bool {
	// select 竞态兜底:closed 会话的任何入站包都不得继续刷新心跳/执行逻辑。
	if session.IsClosed() {
		return false
	}
	in := parseSioInbound(text)
	switch in.Kind {
	case SioInAuth:
		if authed.Load() {
			return true // 重复 CONNECT:忽略
		}
		namespace := in.Namespace
		// namespace 长度前置校验(超长会让 CONNECT ok / connect_error 超 max_frame 被丢)。
		if len(namespace) > MaxEndpointLen {
			session.sendControl([]byte(sioConnectError("namespace too long", "/")))
			return false
		}
		// 逻辑 endpoint:非默认 namespace 即 endpoint;默认 "/" 回退到 URL path。
		ep := urlPath
		if namespace != "/" {
			ep = namespace
		}
		if !sh.endpoints.Contains(ep) {
			session.sendControl([]byte(sioConnectError("namespace not registered", namespace)))
			return false
		}
		session.setEndpoint(ep)
		session.setSioNamespace(namespace) // 出站事件按此 namespace 成帧
		req := &naws_proto.AuthRequest{
			Token:    optStr(in.Token),
			Endpoint: optStr(ep),
		}
		result, ok := sh.runAuthorize(req, session, conn)
		if !ok {
			session.sendControl([]byte(sioConnectError("auth timeout", namespace)))
			return false
		}
		switch result.Kind {
		case AuthOK:
			if strings.TrimSpace(result.UID) == "" {
				session.sendControl([]byte(sioConnectError("auth returned blank uid", namespace)))
				return false
			}
			// 鉴权 ready 状态机 + endpoint 代际绑定/复核(与 NASA runAuth 同一套)。
			session.setUID(result.UID)
			generation, endpoint, exists := sh.endpoints.slot(ep)
			if !exists {
				session.sendControl([]byte(sioConnectError("endpoint removed during auth", namespace)))
				return false
			}
			session.bindEndpoint(generation, endpoint)
			okPkt := sioConnectOK(session.ID(), namespace)
			if len(okPkt) > sh.config.MaxFrame {
				session.sendControl([]byte(sioConnectError("namespace too long", "/")))
				return false
			}
			if !sh.registry.register(session) {
				session.sendControl([]byte(sioConnectError("registration rejected", namespace)))
				return false
			}
			if g, has := sh.endpoints.currentGeneration(ep); !has || g != generation {
				session.sendControl([]byte(sioConnectError("endpoint replaced during auth", namespace)))
				return false
			}
			if session.sendControl([]byte(okPkt)) != Queued {
				return false // 连接已死:不置 authenticated、不 fireConnect
			}
			if !session.beginConnect() {
				return false
			}
			session.setAuthenticated(true)
			// 身份和成功响应已经按顺序发布，释放未认证额度以便接管下一连接。
			conn.authenticated()
			sh.fireConnect(session)
			if session.finishConnect() {
				sh.fireDisconnect(session) // on_connect 期间被下线:补配对 disconnect
				return false
			}
			authed.Store(true)
			return true
		default: // AuthFail
			session.sendControl([]byte(sioConnectError(truncateReason(result.Reason), namespace)))
			return false
		}

	case SioInEvent:
		if !authed.Load() {
			session.sendControl([]byte(sioConnectError("event before connect", "/")))
			return false
		}
		// socket.io EVENT 不带 NASA 路由字段,仅触发本端 handler。
		payload := sh.bridge.Inbound(in.Event, string(in.Data))
		ev := in.Event
		uidPtr := optStr(session.UID())
		idPtr := optStr(session.ID())
		msg := &naws_proto.Message{
			Events:     []*string{&ev},
			Payload:    payload,
			FromUID:    uidPtr,
			FromClient: idPtr,
		}
		epPath := session.Endpoint()
		if epPath == "" {
			return false
		}
		// 绑定快照分派 + 代际兜底。
		bound := session.boundEndpoint()
		if bound == nil {
			return false
		}
		if g, has := sh.endpoints.currentGeneration(epPath); !has || g != bound.generation {
			session.sendControl([]byte(sioDisconnect()))
			return false
		}
		sh.dispatchHandlers(bound.endpoint, msg, session)
		// 带 ackId → 回执 ACK(收到确认,空参数)。
		if in.AckIDSet {
			session.sendControl([]byte(sioAck(in.AckID, "[]")))
		}
		return true

	case SioInPing:
		lastSeen.Store(time.Now().UnixNano())
		session.sendControl([]byte(engineioPong()))
		return true
	case SioInPong:
		lastSeen.Store(time.Now().UnixNano())
		return true
	case SioInClose:
		return false
	default: // SioInIgnore
		return true
	}
}

// ── 公共连接生命周期 ───────────────────────────────────────────────────────

// newSession 框架内部构造会话。对照 Rust new_session。
func (sh *shared) newSession(transport Transport, protocol Protocol, outbox *Outbox) *Session {
	return newSession(newSessionID(), transport, protocol, outbox, sh.registry, sh.bridge, sh.config.MaxFrame)
}

// serve 业务作用：维护原生长连接的鉴权、事件分派和会话关闭责任。
// 参数说明：
// - in：当前物理连接上的原生帧输入。
// - session：本连接独立管理的会话。
// - conn：该连接接受时取得的鉴权额度和期限。
// 返回：无返回值。关闭或协议退出时清理会话，鉴权成功才开放业务分派。
func (sh *shared) serve(in inbound, session *Session, conn *admittedSocket) {
	connDone := make(chan struct{})
	defer close(connDone)

	go func() {
		select {
		case <-sh.ctx.Done():
			_ = in.close()
		case <-session.closedChan():
			_ = in.close()
		case <-connDone:
		}
	}()

	defer sh.connCleanup(session)
	if sh.runAuth(in, session, conn) {
		sh.dispatchLoop(in, session)
	}
}

// connCleanup 连接清理(替 Rust ConnCleanup Drop):lifecycle 锁内置 closed + 注销;首位关闭者
// 且已认证 → 触发 exactly-once 的 on_disconnect;最后关 outbox(writer 排空 CLOSE 后退出)。
func (sh *shared) connCleanup(session *Session) {
	wasAuth := session.cleanup()
	if wasAuth {
		sh.fireDisconnect(session)
	}
	session.closeOutbox()
}

// runAuthorize 业务作用：在原连接期限内等待业务鉴权，并保留真实回调的退出责任。
// 参数说明：
// - req：已通过协议解码与端点校验的鉴权请求。
// - session：提供只读鉴权上下文的会话。
// - conn：持有实际未认证额度的物理连接。
// 返回：期限内的业务结果及 true。超时、关闭或失去接入权时返回 false。
func (sh *shared) runAuthorize(req *naws_proto.AuthRequest, session *Session, conn *admittedSocket) (AuthResult, bool) {
	if !conn.beginAuthorize() {
		return AuthResult{}, false
	}
	ctx := authContextFromSession(session)
	resCh := make(chan AuthResult, 1)
	go func() {
		defer conn.finishAuthorize()
		defer func() {
			if r := recover(); r != nil {
				resCh <- AuthFailResult("authorize panicked") // 回调 panic 隔离 → 当失败
			}
		}()
		resCh <- sh.authorize(req, ctx)
	}()
	timer := time.NewTimer(time.Until(conn.authDeadline))
	defer timer.Stop()
	select {
	case res := <-resCh:
		// 回执和截止信号可以同时到达，期限已失效时不能发布会话身份。
		if sh.ctx.Err() != nil || !time.Now().Before(conn.authDeadline) {
			return AuthResult{}, false
		}
		return res, true
	case <-timer.C:
		return AuthResult{}, false
	case <-sh.ctx.Done():
		return AuthResult{}, false
	}
}

// runAuth 业务作用：在同一个连接期限内验证原生鉴权帧、端点代际和业务身份。
// 参数说明：
// - in：当前连接的原始鉴权帧输入。
// - session：待注册并核对代际的会话。
// - conn：在接收阶段已取得的鉴权额度与期限。
// 返回：身份及响应成功发布后允许业务分派，超时、拒绝或失权时结束会话。
func (sh *shared) runAuth(in inbound, session *Session, conn *admittedSocket) bool {
	authDeadline := conn.authDeadline
	if err := in.setReadDeadline(authDeadline); err != nil {
		return false
	}
	frame, err := in.nextFrame()
	if err != nil {
		if sh.ctx.Err() != nil {
			return sh.authFail(session, "server shutting down")
		}
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return sh.authFail(session, "auth timeout")
		}
		return false // 无 AUTH 帧(连接断/读错):直接收场
	}
	if frame.Typ != FrameAuth {
		return sh.authFail(session, "AUTH expected as first frame")
	}
	// 控制帧固定 VARINT。
	if frame.Mode != wireModeVarint {
		return sh.authFail(session, fmt.Sprintf("AUTH must be VARINT mode, got 0x%02x", frame.Mode))
	}
	req := &naws_proto.AuthRequest{}
	if err := req.Decode(naws_proto.VarintTlv, frame.Payload); err != nil {
		return sh.authFail(session, "auth payload malformed: "+err.Error())
	}
	// endpoint:WS 已由 path 预设;TCP 从 AUTH 帧取。
	ep := session.Endpoint()
	if ep == "" {
		if req.Endpoint == nil || *req.Endpoint == "" {
			return sh.authFail(session, "endpoint missing")
		}
		ep = *req.Endpoint
	}
	if !sh.endpoints.Contains(ep) {
		return sh.authFail(session, "endpoint not registered: "+ep)
	}
	session.setEndpoint(ep)

	// authorize(剩余 deadline 内,可被 shutdown 取消)。
	result, ok := sh.runAuthorize(req, session, conn)
	if !ok {
		// 超时还是 shutdown?ctx.Done 优先判 shutdown。
		if sh.ctx.Err() != nil {
			return sh.authFail(session, "server shutting down")
		}
		return sh.authFail(session, "auth timeout")
	}
	if result.Kind != AuthOK || strings.TrimSpace(result.UID) == "" {
		if result.Kind == AuthOK {
			return sh.authFail(session, "auth returned blank uid")
		}
		return sh.authFail(session, result.Reason)
	}

	// 鉴权 ready 状态机 + endpoint 代际绑定/复核(与 socket.io 同一套)。
	session.setUID(result.UID)
	epPath := session.Endpoint()
	generation, endpoint, exists := sh.endpoints.slot(epPath)
	if !exists {
		return sh.authFail(session, "endpoint removed during auth")
	}
	session.bindEndpoint(generation, endpoint)
	if !sh.registry.register(session) {
		return sh.authFail(session, "registration rejected")
	}
	if g, has := sh.endpoints.currentGeneration(epPath); !has || g != generation {
		return sh.authFail(session, "endpoint replaced during auth")
	}
	hbMs := sh.config.HeartbeatTimeout.Milliseconds()
	sid := session.ID()
	resp := &naws_proto.AuthResponse{
		OK:                 true,
		SessionID:          &sid,
		HeartbeatTimeoutMs: hbMs,
	}
	body, err := resp.Encode(naws_proto.VarintTlv)
	if err != nil {
		return false
	}
	if session.sendControl(EncodeFrame(FrameAuthResp, wireModeVarint, body)) != Queued {
		return false // 连接已死:不置 authenticated、不 fireConnect
	}
	// 生命周期串行:beginConnect(先于 authenticated)→ on_connect → finishConnect。
	if !session.beginConnect() {
		return false
	}
	session.setAuthenticated(true)
	// 成功响应已排队，现可释放未认证额度，物理连接额度仍归当前会话。
	conn.authenticated()
	sh.fireConnect(session)
	if session.finishConnect() {
		sh.fireDisconnect(session) // on_connect 期间被下线:此刻补配对 disconnect
		return false
	}
	return true
}

// authFail 发 AUTH_RESP(ok=false)+ CLOSE(AUTH_FAILED),reason 截断。对照 Rust auth_fail。
func (sh *shared) authFail(session *Session, reason string) bool {
	reason = truncateReason(reason)
	resp := &naws_proto.AuthResponse{OK: false, ErrMsg: &reason}
	if body, err := resp.Encode(naws_proto.VarintTlv); err == nil {
		session.sendControl(EncodeFrame(FrameAuthResp, wireModeVarint, body))
	}
	cr := &naws_proto.CloseReason{Code: naws_proto.CodeAuthFailed, Reason: &reason}
	if body, err := cr.Encode(naws_proto.VarintTlv); err == nil {
		session.sendControl(EncodeFrame(FrameClose, wireModeVarint, body))
	}
	return false
}

// dispatchLoop 分派循环:心跳 + 帧分派。reader goroutine + select(closedChan / shutdown / ticker)。
// 对照 Rust dispatch_loop。
func (sh *shared) dispatchLoop(in inbound, session *Session) {
	hbTimeout := sh.config.HeartbeatTimeout
	lastPing := time.Now()

	for {
		if err := in.setReadDeadline(lastPing.Add(hbTimeout)); err != nil {
			return
		}
		frame, err := in.nextFrame()
		if err != nil {
			if sh.ctx.Err() != nil {
				reason := "server shutdown"
				cr := &naws_proto.CloseReason{Code: naws_proto.CodeServerShutdown, Reason: &reason}
				if body, err := cr.Encode(naws_proto.VarintTlv); err == nil {
					session.sendControl(EncodeFrame(FrameClose, wireModeVarint, body))
				}
				return
			}
			if session.IsClosed() {
				return
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				reason := fmt.Sprintf("heartbeat timeout %dms", hbTimeout.Milliseconds())
				cr := &naws_proto.CloseReason{Code: naws_proto.CodeTimeout, Reason: &reason}
				if body, err := cr.Encode(naws_proto.VarintTlv); err == nil {
					session.sendControl(EncodeFrame(FrameClose, wireModeVarint, body))
				}
			}
			return
		}
		if !sh.handleFrame(frame, session, &lastPing) {
			return
		}
	}
}

// handleFrame 处理一帧。返回 false 表示连接应关闭。对照 Rust handle_frame。
func (sh *shared) handleFrame(frame Frame, session *Session, lastPing *time.Time) bool {
	// select 竞态兜底:closed 会话的任何帧(含合法 PING)都不得继续刷新心跳/执行逻辑。
	if session.IsClosed() {
		return false
	}
	switch frame.Typ {
	case FramePing:
		// 控制帧固定 VARINT + PING 必须空 payload。
		if frame.Mode != wireModeVarint {
			return sh.closeProtocol(session, "PING must be VARINT mode")
		}
		if len(frame.Payload) != 0 {
			return sh.closeProtocol(session, "PING must have empty payload")
		}
		*lastPing = time.Now() // 只有 PING 刷新心跳
		session.sendControl(pongFrame())
		return true
	case FrameEvent:
		return sh.handleEvent(frame, session)
	case FrameClose:
		// CLOSE 固定 VARINT + 必须合法 CloseReason。
		cr := &naws_proto.CloseReason{}
		if frame.Mode != wireModeVarint || cr.Decode(naws_proto.VarintTlv, frame.Payload) != nil {
			return sh.closeProtocol(session, "malformed CLOSE frame")
		}
		return false
	default:
		reason := fmt.Sprintf("unexpected frame type 0x%02x", frame.Typ)
		cr := &naws_proto.CloseReason{Code: naws_proto.CodeProtocolError, Reason: &reason}
		if body, err := cr.Encode(naws_proto.VarintTlv); err == nil {
			session.sendControl(EncodeFrame(FrameClose, wireModeVarint, body))
		}
		return false
	}
}

// handleEvent 处理 EVENT 帧:解 Message → 路由授权(policy)→ relay/handler。对照 Rust handle_event。
func (sh *shared) handleEvent(frame Frame, session *Session) bool {
	mode, ok := naws_proto.ModeFromOrdinal(frame.Mode)
	if !ok {
		return sh.closeProtocol(session, "bad mode byte")
	}
	msg := &naws_proto.Message{}
	if msg.Decode(mode, frame.Payload) != nil {
		return sh.closeProtocol(session, "message payload malformed")
	}
	msg.FromUID = optStr(session.UID())
	msg.FromClient = optStr(session.ID())

	epPath := session.Endpoint()
	if epPath == "" {
		return false
	}
	// 绑定快照分派 + 代际兜底。
	bound := session.boundEndpoint()
	if bound == nil {
		return false
	}
	if g, has := sh.endpoints.currentGeneration(epPath); !has || g != bound.generation {
		reason := "endpoint removed or replaced: " + epPath
		cr := &naws_proto.CloseReason{Code: naws_proto.CodeEndpointRemoved, Reason: &reason}
		if body, err := cr.Encode(naws_proto.VarintTlv); err == nil {
			session.sendControl(EncodeFrame(FrameClose, wireModeVarint, body))
		}
		return false
	}

	if hasRouting(msg) {
		// policy 是用户闭包,panic 隔离;panic 时按最安全的 Deny 处理。
		decision := sh.runPolicy(session, msg)
		switch decision {
		case RouteDeny:
			return true
		case RouteHandleOnly:
		case RouteRelayAndHandle:
			sh.sender.Relay(msg, mode)
		}
	}
	sh.dispatchHandlers(bound.endpoint, msg, session)
	return true
}

// runPolicy 调路由授权策略,panic 隔离(panic → Deny)。
func (sh *shared) runPolicy(session *Session, msg *naws_proto.Message) (decision RouteDecision) {
	decision = RouteDeny
	defer func() {
		if r := recover(); r != nil {
			decision = RouteDeny
		}
	}()
	decision = sh.policy(newPolicyContext(session), msg)
	return
}

// dispatchHandlers 按 events 分派到 endpoint 的 handler:Inline 同步(panic 隔离)、Async 起
// goroutine(有界并发:抢 handlerSem permit)。对照 Rust dispatch_handlers。
func (sh *shared) dispatchHandlers(endpoint *Endpoint, msg *naws_proto.Message, session *Session) {
	if len(msg.Events) == 0 {
		return
	}
	payload := msg.Payload
	seen := make(map[string]struct{})
	for _, evp := range msg.Events {
		if evp == nil || *evp == "" {
			continue
		}
		ev := *evp
		if _, dup := seen[ev]; dup {
			continue
		}
		seen[ev] = struct{}{}
		handler, ok := endpoint.Event(ev)
		if !ok {
			continue
		}
		h := newSessionHandle(session)
		switch handler.Kind {
		case HandlerInline:
			// Inline:读循环内同步调;panic 隔离防 unwind 跳过清理。
			isolate(func() { handler.Fn(h, payload) })
		case HandlerAsync:
			// Async:有界并发——抢到 permit 才 spawn(过载保护)。
			select {
			case sh.handlerSem <- struct{}{}:
				sh.tasks.Add(1)
				go func() {
					defer sh.tasks.Done()
					defer func() { <-sh.handlerSem }() // 释放 permit
					// shutdown 时不强杀 handler(Go 无法抢占),但 handler 应自查 ctx;此处 panic 隔离。
					isolate(func() { handler.Fn(h, payload) })
				}()
			default:
				// 在飞上限:拒绝该事件(过载保护;warn 留给接入层)。
			}
		}
	}
}

// hasRouting Message 是否带路由字段(group/uids/routers 任一非空)。对照 Rust has_routing。
func hasRouting(m *naws_proto.Message) bool {
	if m.Group != nil && *m.Group != "" {
		return true
	}
	nonempty := func(v []*string) bool {
		for _, s := range v {
			if s != nil && *s != "" {
				return true
			}
		}
		return false
	}
	return nonempty(m.UIDs) || nonempty(m.Routers)
}

// closeProtocol 发 CLOSE(PROTOCOL_ERROR),reason 截断。对照 Rust close_protocol。
func (sh *shared) closeProtocol(session *Session, reason string) bool {
	reason = truncateReason(reason)
	cr := &naws_proto.CloseReason{Code: naws_proto.CodeProtocolError, Reason: &reason}
	if body, err := cr.Encode(naws_proto.VarintTlv); err == nil {
		session.sendControl(EncodeFrame(FrameClose, wireModeVarint, body))
	}
	return false
}

// fireConnect on_connect hook(恒用会话绑定的 endpoint 快照;panic 隔离)。对照 Rust fire_connect。
func (sh *shared) fireConnect(session *Session) {
	if b := session.boundEndpoint(); b != nil {
		if f := b.endpoint.OnConnect(); f != nil {
			h := newSessionHandle(session)
			isolate(func() { f(h) })
		}
	}
}

// fireDisconnect on_disconnect hook(恒用绑定快照;panic 隔离)。对照 Rust fire_disconnect。
func (sh *shared) fireDisconnect(session *Session) {
	if b := session.boundEndpoint(); b != nil {
		if f := b.endpoint.OnDisconnect(); f != nil {
			h := newSessionHandle(session)
			isolate(func() { f(h) })
		}
	}
}

// isolate 调用户回调并隔离 panic(防回调 panic 让连接 goroutine 崩、跳过清理)。对照 Rust isolate。
func isolate(f func()) {
	defer func() { _ = recover() }()
	f()
}

// maxI64 两数取大(心跳参数计算用)。
func maxI64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
