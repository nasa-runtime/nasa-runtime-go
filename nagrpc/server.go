package nagrpc

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
)

type Phase uint8

const (
	Bound Phase = iota + 1
	Activating
	Running
	Draining
	Stopped
)

type Server struct {
	state *serverState
}

type Snapshot struct {
	Address              netip.AddrPort
	Phase                Phase
	OpenConnections      int
	ActiveRPCs           int
	InflightMessageBytes uint64
	Forced               bool
}

type serverState struct {
	config        ServerConfig
	address       netip.AddrPort
	listener      net.Listener
	rpc           *grpc.Server
	health        *health.Server
	healthContext context.Context
	cancelHealth  context.CancelFunc
	hostAdmission func(func() error) error
	ready         chan struct{}
	stopping      chan struct{}
	serveDone     chan struct{}
	done          chan struct{}
	mu            sync.Mutex
	calls         sync.WaitGroup
	phase         Phase
	active        int
	inflightBytes uint64
	connections   map[net.Addr]*acceptedConnection
	methods       map[string]*methodAdmission
	shapes        map[string]bool
	forced        bool
	err           error
}

type activatingListener struct {
	net.Listener
	once  sync.Once
	owner *serverState
}

// Activate 业务作用：消耗本监听器唯一接流资格，等待传输开始受理后才交付 Running。
// 参数说明：
// - ctx：宿主本轮激活的取消和期限，未完成时取消会关闭新准入并启动排干。
// 返回：真实 Accept 入口与健康状态开放时成功。重复激活、并发停止或传输出错保留固定原因。
func (n *Server) Activate(ctx context.Context) error {
	if n == nil || n.state == nil || ctx == nil {
		return ErrServerState
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s := n.state
	s.mu.Lock()
	if s.phase != Bound {
		s.mu.Unlock()
		return ErrServerState
	}
	// 接流启动权与停机共用状态锁。已进入排干的监听器不能再发布健康或业务资格。
	s.phase = Activating
	go s.serve()
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		s.beginDraining()
		return ctx.Err()
	case <-s.stopping:
	case <-s.ready:
	}
	if err := ctx.Err(); err != nil {
		s.beginDraining()
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	if s.phase != Running {
		return ErrServerState
	}
	return nil
}

// StopAdmission 业务作用：不可逆地关闭新 RPC 与健康准入，启动一次真实排干。
// 参数说明: 无。
// 返回：成功提交停止意图时返回 nil。实际传输及业务是否退出由 Wait 确认。
func (n *Server) StopAdmission() error {
	if n == nil || n.state == nil {
		return ErrServerState
	}
	n.state.beginDraining()
	return nil
}

// Stopping 业务作用：让宿主在监听器撤销准入时立即观测失权，无需等待已受理业务结束。
// 参数说明: 无。
// 返回：首次进入排干后关闭的固定通道；无效监听器返回 nil，实际退出由 Wait 确认。
func (n *Server) Stopping() <-chan struct{} {
	if n == nil || n.state == nil {
		return nil
	}
	return n.state.stopping
}

// Wait 业务作用：等待原监听器、传输与全部已受理 Handler 彻底退出。
// 参数说明：
// - ctx：本次等待的取消和期限，结束等待时节点仍拥有实际排干责任。
// 返回：真实退出时交付服务端结果，等待被取消时交付原上下文原因。
func (n *Server) Wait(ctx context.Context) error {
	if n == nil || n.state == nil || ctx == nil {
		return ErrServerState
	}
	s := n.state
	select {
	case <-s.done:
		return s.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Snapshot 业务作用：从同一状态临界区观察监听地址、生命周期、TCP、RPC 与在途消息字节。
// 参数说明: 无。
// 返回：独立快照。Forced 表示排干期限已触发传输取消，在途计数持续保留到处理器退出。
func (n *Server) Snapshot() (Snapshot, error) {
	if n == nil || n.state == nil {
		return Snapshot{}, ErrServerState
	}
	s := n.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return Snapshot{
		Address:              s.address,
		Phase:                s.phase,
		OpenConnections:      len(s.connections),
		ActiveRPCs:           s.active,
		InflightMessageBytes: s.inflightBytes,
		Forced:               s.forced,
	}, nil
}

// Accept 业务作用：发布真实接流就绪，并保存连接所有权以便排干期限到时取消未完成的握手。
// 参数说明: 无。
// 返回：节点开放时返回受管连接；晚于撤销准入的连接关闭并返回 net.ErrClosed。
func (l *activatingListener) Accept() (net.Conn, error) {
	s := l.owner
	l.once.Do(s.publishRunning)
	for {
		connection, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		accepted, err := s.registerConnection(connection.(*net.TCPConn))
		if accepted != nil {
			// 保活或低延迟设置失败的 socket 不进入协议握手，并立即归还原连接额度。
			if err := s.config.Connections.TCP.apply(accepted.TCPConn); err != nil {
				_ = accepted.Close()
				continue
			}
			return accepted, nil
		}
		// 容量拒绝只关闭本次套接字，监听器继续保有服务资格。
		_ = connection.Close()
		if err != nil {
			return nil, err
		}
	}
}

// publishRunning 业务作用：在监听器进入接流入口后同时开启 RPC 准入与标准健康状态。
// 参数说明: 无。
// 返回：原激活仍有效时发布 Running 与就绪通知，永久停止后的迟到激活不产生影响。
func (s *serverState) publishRunning() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.phase != Activating {
		return
	}
	// 健康发布与接流状态同锁，读到 Serving 的请求已经通过当前 owner 的完整激活。
	s.health.Resume()
	s.phase = Running
	close(s.ready)
}

// serve 业务作用：承担唯一监听循环并交付退出结果，异常停止时触发同一排干入口。
// 参数说明: 无。
// 返回：保存意外传输失败并关闭原退出通知，正常停机使用当前排干结果。
func (s *serverState) serve() {
	defer close(s.serveDone)
	err := s.rpc.Serve(&activatingListener{
		Listener: s.listener,
		owner:    s,
	})
	s.mu.Lock()
	if s.phase == Draining {
		s.mu.Unlock()
		return
	}
	if err == nil {
		s.err = ErrServerServe
	} else {
		s.err = fmt.Errorf("%w: %w", ErrServerServe, err)
	}
	s.mu.Unlock()
	// 传输意外退出后关闭所有新入口，仍保留已经受理的 Handler 直到真实排干。
	s.beginDraining()
}

// beginDraining 业务作用：串行化激活与停机，撤销新调用并移交唯一实际排干责任。
// 参数说明: 无。
// 返回：第一次请求关闭健康状态及新准入并启动排干，重复调用共享原结局。
func (s *serverState) beginDraining() {
	s.mu.Lock()
	if s.phase == Draining || s.phase == Stopped {
		s.mu.Unlock()
		return
	}
	started := s.phase != Bound
	// 先永久撤销业务和健康准入，再通知传输排干，防止迟到 Accept 恢复资格。
	s.phase = Draining
	s.health.Shutdown()
	s.cancelHealth()
	close(s.stopping)
	s.mu.Unlock()
	go s.drain(started)
}

// drain 业务作用：正常排干已接流调用，期限耗尽时取消传输，同时继续等待业务真实退出。
// 参数说明：
// - started：同一 owner 是否已经启动 Serve，决定是否等待原监听调用归还。
// 返回：全部监听与 gRPC Handler 已退出后发布 Stopped。传输的强退计入原快照。
func (s *serverState) drain(started bool) {
	if started {
		forcedDone := make(chan struct{})
		timer := time.AfterFunc(s.config.DrainTimeout, func() {
			s.forceDrain()
			close(forcedDone)
		})
		s.rpc.GracefulStop()
		if !timer.Stop() {
			<-forcedDone
		}
		<-s.serveDone
	} else {
		// 已绑定的 socket 尚未交给 grpc-go，直接归还原监听器。
		_ = s.listener.Close()
		s.rpc.Stop()
	}
	// gRPC 已停止接流，等待解码前的最后一份传输预约也真实归还后才发布停止。
	s.calls.Wait()
	s.mu.Lock()
	s.phase = Stopped
	close(s.done)
	s.mu.Unlock()
}

// forceDrain 业务作用：排干期限到时取消 TCP 和 gRPC 传输，等待已经受理的业务真正退出。
// 参数说明: 无。
// 返回：所有连接、握手及 RPC Handler 已结束后返回。
func (s *serverState) forceDrain() {
	s.mu.Lock()
	s.forced = true
	connections := make([]*acceptedConnection, 0, len(s.connections))
	for _, connection := range s.connections {
		connections = append(connections, connection)
	}
	s.mu.Unlock()
	// 先关闭原 TCP socket，避免未完成 HTTP/2 握手让 gRPC 无法取消其它在途调用。
	for _, connection := range connections {
		_ = connection.Close()
	}
	// WaitForHandlers 保留仍在处理取消或运行 defer 的 Handler 责任。
	s.rpc.Stop()
}
