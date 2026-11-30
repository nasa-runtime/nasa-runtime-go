package nagrpc

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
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
	Address               netip.AddrPort
	Phase                 Phase
	OpenConnections       int
	ActiveRPCs            int
	InflightMessageBytes  uint64
	Forced                bool
	TLSCertificateExpiry  time.Time
	TLSCertificateWarning time.Duration
	ConnectionsAccepted   uint64
	AcceptFailures        uint64
	AcceptFailuresInRow   uint64
	AcceptStall           time.Duration
}

type serverState struct {
	config              ServerConfig
	address             netip.AddrPort
	listener            net.Listener
	rpc                 *grpc.Server
	credentials         credentials.TransportCredentials
	health              *health.Server
	healthContext       context.Context
	cancelHealth        context.CancelFunc
	hostAdmission       func(func() error) error
	ready               chan struct{}
	stopping            chan struct{}
	drainChanged        chan struct{}
	serveDone           chan struct{}
	done                chan struct{}
	mu                  sync.Mutex
	calls               sync.WaitGroup
	transports          sync.WaitGroup
	phase               Phase
	active              int
	inflightBytes       uint64
	connections         map[net.Addr]*acceptedConnection
	methods             map[string]*methodAdmission
	shapes              map[string]RPCMethod
	rpcMethods          []RPCMethod
	rpcCounters         map[string]*rpcMethodCounters
	drainDeadline       time.Time
	acceptedTotal       uint64
	acceptFailures      uint64
	acceptFailuresInRow uint64
	acceptStalledSince  time.Time
	forced              bool
	err                 error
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
		s.beginDraining(time.Time{})
		return ctx.Err()
	case <-s.stopping:
	case <-s.ready:
	}
	if err := ctx.Err(); err != nil {
		s.beginDraining(time.Time{})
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
	return n.StopAdmissionBy(time.Time{})
}

// StopAdmissionBy 业务作用：退出新 RPC 准入，按原监听器与上层停机截止时间中的较早值保留优雅排干。
// 参数说明：
// - deadline：上层绝对截止时间，零值使用监听器配置；优先传入携带单调时钟的时间。
// 返回：停止已登记时返回 nil；重复提交只可收紧期限，到期取消传输，Handler 是否退出由 Wait 确认。
func (n *Server) StopAdmissionBy(deadline time.Time) error {
	if n == nil || n.state == nil {
		return ErrServerState
	}
	n.state.beginDraining(deadline)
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
		// 同时可见真实退出和观察取消时，优先交付原监听器终态。
		select {
		case <-s.done:
			return s.err
		default:
			return ctx.Err()
		}
	}
}

// Snapshot 业务作用：观察监听器活动状态及当前新握手使用的证书期限。
// 参数说明: 无。
// 返回：独立快照。Forced 表示排干期限已触发传输取消，在途计数持续保留到处理器退出。明文的证书字段为零。
func (n *Server) Snapshot() (Snapshot, error) {
	if n == nil || n.state == nil {
		return Snapshot{}, ErrServerState
	}
	s := n.state
	s.mu.Lock()
	defer s.mu.Unlock()
	var expiry time.Time
	var warning time.Duration
	var stall time.Duration
	if identity := s.config.tlsIdentity(); identity != nil {
		expiry, warning = identity.identityExpiry, s.config.TLSCertificateWarning
	}
	if !s.acceptStalledSince.IsZero() {
		stall = time.Since(s.acceptStalledSince)
	}
	return Snapshot{
		Address:               s.address,
		Phase:                 s.phase,
		OpenConnections:       len(s.connections),
		ActiveRPCs:            s.active,
		InflightMessageBytes:  s.inflightBytes,
		Forced:                s.forced,
		TLSCertificateExpiry:  expiry,
		TLSCertificateWarning: warning,
		ConnectionsAccepted:   s.acceptedTotal,
		AcceptFailures:        s.acceptFailures,
		AcceptFailuresInRow:   s.acceptFailuresInRow,
		AcceptStall:           stall,
	}, nil
}

// Accept 业务作用：发布真实接流就绪，并保存连接所有权以便排干期限到时取消未完成的握手。
// 参数说明: 无。
// 返回：节点开放时返回受管连接；晚于撤销准入的连接关闭并返回 net.ErrClosed。
func (l *activatingListener) Accept() (net.Conn, error) {
	s := l.owner
	l.once.Do(s.publishRunning)
	backoff := initialAcceptBackoff
	for {
		connection, err := l.Listener.Accept()
		if err != nil {
			if !s.recordAcceptFailure(err) {
				return nil, err
			}
			// 暂时资源不足时保有同一个端口，按有界退避等待资源归还。撤销准入立即中断重试。
			select {
			case <-s.stopping:
				return nil, net.ErrClosed
			case <-time.After(backoff):
				backoff = min(backoff*2, maxAcceptBackoff)
			}
			continue
		}
		backoff = initialAcceptBackoff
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
	listener := &activatingListener{
		Listener: s.listener,
		owner:    s,
	}
	var err error
	for {
		var connection net.Conn
		connection, err = listener.Accept()
		if err != nil {
			break
		}
		s.transports.Add(1)
		go s.serveConnection(connection.(*acceptedConnection))
	}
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
	s.beginDraining(time.Time{})
}

// beginDraining 业务作用：串行化激活与停机，撤销新调用并移交唯一实际排干责任。
// 参数说明：
// - deadline：上层本次允许的最晚排干时刻，零值表示无额外约束。
// 返回：首次请求关闭健康与准入并启动排干；后续只允许收紧同一次排干的期限。
func (s *serverState) beginDraining(deadline time.Time) {
	s.mu.Lock()
	if s.phase == Draining {
		// 其他停止来源可以传入同一应用更早的期限；晚到观察者不能延长原传输的资格。
		if !deadline.IsZero() && deadline.Before(s.drainDeadline) {
			s.drainDeadline = deadline
			select {
			case s.drainChanged <- struct{}{}:
			default:
			}
		}
		s.mu.Unlock()
		return
	}
	if s.phase == Stopped {
		s.mu.Unlock()
		return
	}
	started := s.phase != Bound
	s.drainDeadline = time.Now().Add(s.config.DrainTimeout)
	if !deadline.IsZero() && deadline.Before(s.drainDeadline) {
		s.drainDeadline = deadline
	}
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
		graceful, watched := make(chan struct{}), make(chan struct{})
		go s.watchDrainDeadline(graceful, watched)
		// 先撤销物理入口，等 HTTP/2 发送 GOAWAY 并归还连接后再结束 grpc-go 的请求分派。
		_ = s.listener.Close()
		<-s.serveDone
		s.transports.Wait()
		s.rpc.Stop()
		close(graceful)
		<-watched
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

// watchDrainDeadline 业务作用：监督唯一传输排干，可按宿主剩余预算提前取消连接。
// 参数说明：
// - graceful：原 gRPC 优雅收尾完成通知。
// - done：期限监督和可能触发的强退真实结束后关闭。
// 返回：优雅完成或强退收尾后退出，原排干同步等待该监督责任。
func (s *serverState) watchDrainDeadline(graceful <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	s.mu.Lock()
	timer := time.NewTimer(time.Until(s.drainDeadline))
	s.mu.Unlock()
	defer timer.Stop()
	for {
		select {
		case <-graceful:
			return
		case <-s.drainChanged:
			s.mu.Lock()
			timer.Reset(time.Until(s.drainDeadline))
			s.mu.Unlock()
		case <-timer.C:
			// 若原传输已经归还，则无需发送迟到的取消或记录发生过强退。
			select {
			case <-graceful:
				return
			default:
				s.forceDrain()
				return
			}
		}
	}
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
