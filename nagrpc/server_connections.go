package nagrpc

import (
	"context"
	"errors"
	"net"
	"syscall"
	"time"

	"google.golang.org/grpc/stats"
)

const MaxOpenConnections = 4096
const maxKeepaliveDuration = 365 * 24 * time.Hour
const initialAcceptBackoff = 10 * time.Millisecond
const maxAcceptBackoff = time.Second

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
	activeRPCs          int
	firstRequestTimer   *time.Timer
	firstRequestDue     time.Time
	firstRequestExpired bool
}

type acceptedConnectionKey struct{}

type grpcAdmittedContext struct {
	context.Context
	transport context.Context
}

// Value 业务作用：把经准入核定的取消、认证和连接身份与 grpc-go 提供的请求元数据同时交给生成服务。
// 参数说明：
// - key：原上下文键。
// 返回：原预约的值优先，元数据及标准 gRPC 请求对象从传输上下文取得。
func (ctx grpcAdmittedContext) Value(key any) any {
	if value := ctx.Context.Value(key); value != nil {
		return value
	}
	return ctx.transport.Value(key)
}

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
	// 成功接入原端口是接流恢复的唯一依据，即使这条连接随后因容量无法进入协议。
	s.acceptFailuresInRow = 0
	s.acceptStalledSince = time.Time{}
	if len(s.connections) >= s.config.Connections.MaxOpen {
		return nil, nil
	}
	accepted := &acceptedConnection{
		TCPConn: connection,
		owner:   s,
		address: connection.RemoteAddr(),
	}
	s.connections[accepted.address] = accepted
	if s.acceptedTotal != ^uint64(0) {
		s.acceptedTotal++
	}
	return accepted, nil
}

// recordAcceptFailure 业务作用：记录实际接流错误，并裁决原监听在短暂资源故障期间是否仍可重试。
// 参数说明：
// - failure：实际 Accept 调用的原始错误。
// 返回：当前监听仍开放且错误可恢复时为 true。停机关闭不写入失败统计。
func (s *serverState) recordAcceptFailure(failure error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 关闭和错误可能并发，已经撤销的监听不能开始新的退避或记录为运行期故障。
	if s.phase != Running || errors.Is(failure, net.ErrClosed) {
		return false
	}
	if s.acceptFailures != ^uint64(0) {
		s.acceptFailures++
	}
	if s.acceptFailuresInRow != ^uint64(0) {
		s.acceptFailuresInRow++
	}
	if s.acceptStalledSince.IsZero() {
		s.acceptStalledSince = time.Now()
	}
	var temporary net.Error
	return (errors.As(failure, &temporary) && temporary.Temporary()) || errors.Is(failure, syscall.ENOBUFS) ||
		errors.Is(failure, syscall.ENOMEM) || errors.Is(failure, syscall.EMFILE) || errors.Is(failure, syscall.ENFILE)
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

// markConnectionReady 业务作用：确认对端已经发送合法 HTTP/2 SETTINGS，为同一 TCP 连接启动首请求计时。
// 参数说明：
// - connection：仍由当前监听器持有的真实 TCP 连接。
// 返回：完成握手后开启首请求窗口，已退出连接不能重新获得准入。
func (s *serverState) markConnectionReady(connection *acceptedConnection) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 并发停机可能已经撤销本连接资格，晚到的握手不能解除套接字期限。
	if s.phase != Running || s.connections[connection.address] != connection {
		return net.ErrClosed
	}
	if err := connection.SetDeadline(time.Time{}); err != nil {
		return err
	}
	budget := s.config.Connections.FirstRequestTimeout
	connection.firstRequestDue = time.Now().Add(budget)
	connection.firstRequestTimer = time.AfterFunc(budget, connection.expireFirstRequest)
	return nil
}

// TagConn 业务作用：保持真实连接上下文穿过 grpc-go 的请求级传输。
// 参数说明：
// - ctx：携带原 TCP 连接所有权的上下文。
// 返回：原上下文，首请求计时由实际 HTTP/2 握手确认。
func (s *serverState) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

// HandleConn 业务作用：保留 grpc-go 的连接观测入口，连接退役以实际 socket 关闭为准。
// 参数说明: 无。
// 返回：观测事件不会提前归还原连接容量。
func (s *serverState) HandleConn(context.Context, stats.ConnStats) {
}

// TagRPC 业务作用：把原传输连接的上下文原样交给生成业务方法。
// 参数说明：
// - ctx：已经经过连接和方法准入的请求上下文。
// 返回：同时保留监听器预约期限和 grpc-go 传输元数据，上下文缺少预约时按原值返回。
func (s *serverState) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	if reservation, _ := ctx.Value(callReservationKey{}).(*callReservation); reservation != nil {
		return grpcAdmittedContext{Context: reservation.context, transport: ctx}
	}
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
		reservation.finish(event.Error)
	}
}

// admitConnectionRequest 业务作用：在线性化的连接期限内确认首请求，并保留正常后续调用。
// 参数说明：
// - ctx：携带原 TCP 所有者的 gRPC 传输上下文。
// 返回：仍开放且首请求未过期时交付原连接。已过期、已退役或所有权缺失时返回 nil。
func (s *serverState) admitConnectionRequest(ctx context.Context) *acceptedConnection {
	connection, _ := ctx.Value(acceptedConnectionKey{}).(*acceptedConnection)
	s.mu.Lock()
	defer s.mu.Unlock()
	// 过期回调可能排队，实际期限和原连接所有权仍须在同一个状态锁内复验。
	if s.phase != Running || connection == nil || connection.firstRequestExpired ||
		s.connections[connection.address] != connection {
		return nil
	}
	if connection.firstRequestTimer != nil {
		if !time.Now().Before(connection.firstRequestDue) {
			return nil
		}
		connection.firstRequestTimer.Stop()
		connection.firstRequestTimer = nil
	}
	return connection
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
