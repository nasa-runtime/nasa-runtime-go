package http2server

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// Config 是监听在接受 HTTP/2 流前冻结的协议额度。
type Config struct {
	MaxConcurrentStreams         uint32
	MaxDecoderHeaderTableSize    uint32
	MaxEncoderHeaderTableSize    uint32
	MaxReadFrameSize             uint32
	MaxHeaderListSize            uint32
	MaxPendingAcceptResetStreams uint32
	MaxLocalErrorResetStreams    uint32
	MaxUploadBufferPerConnection int32
	MaxUploadBufferPerStream     int32
	SendPingTimeout              time.Duration
	PingTimeout                  time.Duration
	WriteByteTimeout             time.Duration
	EnableConnectProtocol        bool
	CloseAfterGracefulFlush      bool
	ConfirmGracefulGoAway        bool
	OnPeerSettings               func() error
	OnConnectionEnd              func()
	RejectInvalidPath            http.Handler
	RejectOversizedHeaders       http.Handler
	CountError                   func(string)
}

const TrailerPrefix = http.TrailerPrefix

var (
	ErrRecursivePush    = errors.New("http2: recursive push not allowed")
	ErrPushLimitReached = errors.New("http2: push would exceed peer's SETTINGS_MAX_CONCURRENT_STREAMS")
)

// Server 接管外层监听已确认协议模式的 HTTP/2 连接。
type Server struct {
	base     *http.Server
	config   Config
	state    *serverInternalState
	listener net.Listener
	draining chan struct{}
	retired  chan struct{}
}

// New 业务作用：让每个监听或轮转连接持有独立的协议配置和排干责任。
//
// 参数说明:
//   - base：应用原有的 HTTP handler、期限和连接状态回调。
//   - config：业务监听已验证的非零协议额度。
//
// 返回：尚未接入任何网络连接的 HTTP/2 引擎。
func New(base *http.Server, config Config) *Server {
	return &Server{
		base:   base,
		config: config,
		state: &serverInternalState{
			activeConns: make(map[*serverConn]struct{}),
			errChanPool: sync.Pool{
				New: func() any {
					return make(chan error, 1)
				},
			},
		},
		draining: make(chan struct{}),
		retired:  make(chan struct{}),
	}
}

// Serve 业务作用：从应用的分流入口独占接管 TCP 连接。
//
// 参数说明:
//   - listener：分享原物理端口和容量的单协议入口。
//
// 返回：逻辑接入退出时返回原错误，已取得的物理连接仍由排干流程监督。
func (s *Server) Serve(listener net.Listener) error {
	s.state.mu.Lock()
	if s.listener != nil || s.admissionClosed() {
		s.state.mu.Unlock()
		_ = listener.Close()
		return http.ErrServerClosed
	}
	s.listener = listener
	s.state.mu.Unlock()
	for {
		c, err := listener.Accept()
		if err != nil {
			return err
		}
		go s.ServeConn(context.Background(), c)
	}
}

// SetKeepAlivesEnabled 业务作用：在应用撤销准入时关闭 HTTP/2 复用并开始排干。
//
// 参数说明:
//   - enabled：true 保持当前状态，false 关闭后续接流。
//
// 返回：已同步撤销入口，仍在运行的流由 Shutdown 等待。
func (s *Server) SetKeepAlivesEnabled(enabled bool) {
	if !enabled {
		s.stop()
	}
}

// Shutdown 业务作用：发送 GOAWAY 后等待原连接实际退出。
//
// 参数说明:
//   - ctx：应用现在允许等待的期限。
//
// 返回：所有已接管连接归还时成功，观察超时返回上下文错误。
func (s *Server) Shutdown(ctx context.Context) error {
	s.stop()
	select {
	case <-s.retired:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// stop 业务作用：先关协议接流权，再撤销虚拟接受入口。
//
// 参数说明: 无。
// 返回：现有流得到排干信号，重复关闭沿用同一状态。
func (s *Server) stop() {
	s.state.mu.Lock()
	if s.admissionClosed() {
		s.state.mu.Unlock()
		return
	}
	// 接流与排干共享同一保护，防止入口关闭时接入的新连接漏出 GOAWAY 管理。
	close(s.draining)
	if len(s.state.activeConns) == 0 {
		close(s.retired)
	}
	listener := s.listener
	s.state.mu.Unlock()
	if listener != nil {
		_ = listener.Close()
	}
}

// admissionClosed 业务作用：复验当前连接或接受循环是否仍拥有接入权。
//
// 参数说明: 无。
// 返回：接入已撤销为 true，状态不可重新打开。
func (s *Server) admissionClosed() bool {
	select {
	case <-s.draining:
		return true
	default:
		return false
	}
}

// registerConnection 业务作用：把真实连接原子登记到排干流程。
//
// 参数说明:
//   - sc：尚未开始解析并接纳 stream 的协议状态。
//
// 返回：具备接入权并登记成功时为 true。
func (s *Server) registerConnection(sc *serverConn) bool {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	if s.admissionClosed() {
		// 已经停止时应由调用者关闭实际连接，不启动不受监管的协议循环。
		return false
	}
	s.state.activeConns[sc] = struct{}{}
	return true
}

// unregisterConnection 业务作用：只有协议结束并关闭原连接后才归还排干责任。
//
// 参数说明:
//   - sc：已退出的协议状态。
//
// 返回：原监听已停且所有已登记连接均退出时发布排干完成。
func (s *Server) unregisterConnection(sc *serverConn) {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	delete(s.state.activeConns, sc)
	if s.admissionClosed() && len(s.state.activeConns) == 0 {
		close(s.retired)
	}
}

// connectionContext 业务作用：给 stream 传递真实本地地址和原 HTTP 配置。
//
// 参数说明:
//   - parent：外层监听授予本连接的原始上下文。
//   - conn：已分流的真实物理连接。
//
// 返回：随协议连接终止而取消的根上下文及取消函数。
func (s *Server) connectionContext(parent context.Context, conn net.Conn) (context.Context, context.CancelFunc) {
	ctx := context.WithValue(parent, http.ServerContextKey, s.base)
	ctx = context.WithValue(ctx, http.LocalAddrContextKey, conn.LocalAddr())
	return context.WithCancel(ctx)
}
