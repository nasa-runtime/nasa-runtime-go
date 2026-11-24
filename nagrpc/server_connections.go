package nagrpc

import (
	"context"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/stats"
)

const MaxOpenConnections = 4096
const maxKeepaliveDuration = 365 * 24 * time.Hour

// ConnectionLimits 控制单个绑定节点的真实连接、协议握手与连接活动窗口。
type ConnectionLimits struct {
	MaxOpen             int
	MaxConcurrentRPCs   int
	HandshakeTimeout    time.Duration
	FirstRequestTimeout time.Duration
	IdleTimeout         time.Duration
	KeepaliveInterval   time.Duration
	KeepaliveTimeout    time.Duration
	MaxAge              time.Duration
	EvictionGrace       time.Duration
	TCP                 TCPSocketOptions
}

type acceptedConnection struct {
	*net.TCPConn
	owner               *serverState
	address             net.Addr
	firstRequestTimer   *time.Timer
	firstRequestDue     time.Time
	firstRequestExpired bool
}

type acceptedConnectionKey struct{}

// defaultConnectionLimits 业务作用：为监听器提供保守的 TCP 容量与协议活动边界。
// 参数说明: 无。
// 返回：默认 256 条连接，每条最多 128 个 RPC，握手 10 秒、首请求 30 秒、空闲 5 分钟。保活 30 秒、等待 10 秒，年龄轮转关闭。
func defaultConnectionLimits() ConnectionLimits {
	return ConnectionLimits{
		MaxOpen:             256,
		MaxConcurrentRPCs:   128,
		HandshakeTimeout:    10 * time.Second,
		FirstRequestTimeout: 30 * time.Second,
		IdleTimeout:         5 * time.Minute,
		KeepaliveInterval:   30 * time.Second,
		KeepaliveTimeout:    10 * time.Second,
		EvictionGrace:       15 * time.Second,
		TCP:                 defaultTCPSocketOptions(),
	}
}

// withDefaults 业务作用：保持旧的连接设置入口并填入本次未显式配置的保活和轮转参数。
// 参数说明: 无。
// 返回：拥有实际运行默认值的独立配置。MaxAge 零值保持关闭。
func (c ConnectionLimits) withDefaults() ConnectionLimits {
	defaults := defaultConnectionLimits()
	if c == (ConnectionLimits{}) {
		return defaults
	}
	if c.KeepaliveInterval == 0 {
		c.KeepaliveInterval = defaults.KeepaliveInterval
	}
	if c.KeepaliveTimeout == 0 {
		c.KeepaliveTimeout = defaults.KeepaliveTimeout
	}
	if c.EvictionGrace == 0 {
		c.EvictionGrace = defaults.EvictionGrace
	}
	c.TCP = c.TCP.withDefaults()
	return c
}

// valid 业务作用：保证实际连接窗口可用，逐连接轮转不能占用监听器的完整排干时间。
// 参数说明：
// - drain：当前监听器整体排干期限。
// 返回：容量、期限与已启用的轮转边界都合法时通过。
func (c ConnectionLimits) valid(drain time.Duration) bool {
	connection := c.MaxOpen > 0 && c.MaxOpen <= MaxOpenConnections &&
		c.MaxConcurrentRPCs > 0 && c.MaxConcurrentRPCs <= MaxActiveRPCs &&
		c.HandshakeTimeout > 0 && c.HandshakeTimeout <= time.Minute &&
		c.FirstRequestTimeout > 0 && c.FirstRequestTimeout <= 5*time.Minute &&
		c.IdleTimeout > 0 && c.IdleTimeout <= time.Hour &&
		c.KeepaliveInterval >= time.Second && c.KeepaliveInterval <= maxKeepaliveDuration &&
		c.KeepaliveTimeout > 0 && c.KeepaliveTimeout <= maxKeepaliveDuration &&
		c.EvictionGrace > 0 && c.EvictionGrace <= MaxDrainTimeout && c.TCP.valid()
	rotation := c.MaxAge == 0 || (c.MaxAge >= time.Minute && c.MaxAge <= 24*time.Hour && c.EvictionGrace < drain)
	return connection && rotation
}

// connectionOptions 业务作用：把冻结的连接配置交给 grpc-go 的握手、流量和空闲驱逐机制。
// 参数说明: 无。
// 返回：握手持续、每连接并发、空闲 GOAWAY 与真实连接和首请求证据的服务端选项。
func (s *serverState) connectionOptions() []grpc.ServerOption {
	limits := s.config.Connections
	return []grpc.ServerOption{
		grpc.ConnectionTimeout(limits.HandshakeTimeout),
		grpc.MaxConcurrentStreams(uint32(min(limits.MaxConcurrentRPCs, s.config.MaxConcurrentRPCs))),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     limits.IdleTimeout,
			MaxConnectionAge:      limits.MaxAge,
			MaxConnectionAgeGrace: limits.EvictionGrace,
			Time:                  limits.KeepaliveInterval,
			Timeout:               limits.KeepaliveTimeout,
		}),
		grpc.StatsHandler(s),
		grpc.InTapHandle(s.checkTransportAdmission),
	}
}

// registerConnection 业务作用：在状态锁内登记真实 TCP 所有权，在启动握手前复验容量与开放资格。
// 参数说明：
// - connection：底层监听器实际接受的 TCP 连接。
// 返回：开放且有容量时返回待交付连接；停机时返回 net.ErrClosed，容量满时只拒绝本次 socket。
func (s *serverState) registerConnection(connection *net.TCPConn) (*acceptedConnection, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Accept 可能晚于停机。不能接受新的套接字或把握手留到已经开始的排干之后。
	if s.phase != Running {
		return nil, net.ErrClosed
	}
	if len(s.connections) >= s.config.Connections.MaxOpen {
		return nil, nil
	}
	accepted := &acceptedConnection{
		TCPConn: connection,
		owner:   s,
		address: connection.RemoteAddr(),
	}
	s.connections[accepted.address] = accepted
	return accepted, nil
}

// Close 业务作用：释放原 TCP 连接并取消尚未结束的连接期限，真实关闭后归还容量。
// 参数说明: 无。
// 返回：底层关闭结果；已关闭的连接可安全重复回收。
func (c *acceptedConnection) Close() error {
	err := c.TCPConn.Close()
	s := c.owner
	s.mu.Lock()
	delete(s.connections, c.address)
	if c.firstRequestTimer != nil {
		c.firstRequestTimer.Stop()
		c.firstRequestTimer = nil
	}
	s.mu.Unlock()
	return err
}

// TagConn 业务作用：确认 gRPC 已实际完成握手，为同一原 TCP 连接开始首请求计时。
// 参数说明：
// - ctx：真实连接的 gRPC 传输上下文。
// - tag：同一连接由传输交付的地址身份。
// 返回：携带原连接所有权的上下文，已退出连接不会恢复准入。
func (s *serverState) TagConn(ctx context.Context, tag *stats.ConnTagInfo) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	connection := s.connections[tag.RemoteAddr]
	if connection == nil || s.phase != Running {
		return ctx
	}
	budget := s.config.Connections.FirstRequestTimeout
	connection.firstRequestDue = time.Now().Add(budget)
	connection.firstRequestTimer = time.AfterFunc(budget, connection.expireFirstRequest)
	return context.WithValue(ctx, acceptedConnectionKey{}, connection)
}

// HandleConn 业务作用：保留 grpc-go 的连接观测入口，连接退役以实际 socket 关闭为准。
// 参数说明: 无。
// 返回：观测事件不会提前归还原连接容量。
func (s *serverState) HandleConn(context.Context, stats.ConnStats) {
}

// TagRPC 业务作用：把原传输连接的上下文原样交给生成业务方法。
// 参数说明：
// - ctx：已经经过连接和方法准入的请求上下文。
// 返回：保留现有事实的上下文，请求观测不再次修改连接计时。
func (s *serverState) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

// HandleRPC 业务作用：用 gRPC 的实际解码与终态交付观察推进原预约。
// 参数说明：
// - ctx：已经带有原请求预约的传输上下文。
// - event：gRPC 交付的实际处理事件。
// 返回：记录真实开始、实际解压长度与结束。请求中途取消不会提前交还已经分派的预约。
func (s *serverState) HandleRPC(ctx context.Context, event stats.RPCStats) {
	reservation, _ := ctx.Value(callReservationKey{}).(*callReservation)
	if reservation == nil {
		return
	}
	switch event := event.(type) {
	case *stats.Begin:
		reservation.startDecoding()
	case *stats.InPayload:
		reservation.decodedBytes = event.Length
	case *stats.End:
		reservation.finish()
	}
}

// admitConnectionRequest 业务作用：在线性化的连接期限内确认首请求，并保留正常后续调用。
// 参数说明：
// - ctx：携带原 TCP 所有者的 gRPC 传输上下文。
// 返回：当前仍开放且首请求未过期时允许；已过期、已退役或所有权缺失时拒绝。
func (s *serverState) admitConnectionRequest(ctx context.Context) bool {
	connection, _ := ctx.Value(acceptedConnectionKey{}).(*acceptedConnection)
	s.mu.Lock()
	defer s.mu.Unlock()
	// 过期回调可能排队，实际期限和原连接所有权仍须在同一个状态锁内复验。
	if s.phase != Running || connection == nil || connection.firstRequestExpired ||
		s.connections[connection.address] != connection {
		return false
	}
	if connection.firstRequestTimer != nil {
		if !time.Now().Before(connection.firstRequestDue) {
			return false
		}
		connection.firstRequestTimer.Stop()
		connection.firstRequestTimer = nil
	}
	return true
}

// expireFirstRequest 业务作用：回收握手完成但在期限内从未请求业务的 TCP 连接。
// 参数说明: 无。
// 返回：逾期且仍为原连接的 socket 实际关闭。已经收到首请求的连接保持原生命周期。
func (c *acceptedConnection) expireFirstRequest() {
	s := c.owner
	s.mu.Lock()
	if c.firstRequestTimer == nil || s.connections[c.address] != c {
		s.mu.Unlock()
		return
	}
	// 先撤销首请求资格再释放锁，防止已经逾期的连接与 TCP 关闭竞争而进入业务。
	c.firstRequestExpired = true
	s.mu.Unlock()
	_ = c.Close()
}
