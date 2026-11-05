package cacheable

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/redis/go-redis/v9"
)

var errInvalidationConnection = errors.New("invalidation connection unavailable")

// invalidationConnections 保留原始 socket 的关闭责任，不以驱动内部连接状态代替真实关闭。
type invalidationConnections struct {
	mu        sync.Mutex
	dialer    func(context.Context, string, string) (net.Conn, error)
	capacity  int
	pending   int
	active    map[*invalidationConnection]struct{}
	closed    bool
	closeErr  error
	dials     sync.WaitGroup
	closeOnce sync.Once
}

type invalidationConnection struct {
	net.Conn
	owner     *invalidationConnections
	closeOnce sync.Once
	closeErr  error
}

// newInvalidationClient 业务作用：派生独立有限连接客户端，将原始传输关闭责任绑定到广播 owner。
// 参数说明：
// - options：只复制连接配置，不复制原客户端的 hook 或池；配置引用的回调必须持续有效。
// - capacity：真实 socket 与正在拨号数量的共同上限。
// 返回：独立客户端与传输 owner；调用方先排干使用者，再关闭两者，原客户端不受影响。
func newInvalidationClient(options *redis.Options, capacity int) (*redis.Client, *invalidationConnections) {
	frozen := *options
	connections := &invalidationConnections{
		dialer:   frozen.Dialer,
		capacity: capacity,
		active:   make(map[*invalidationConnection]struct{}),
	}
	if connections.dialer == nil {
		connections.dialer = redis.NewDialer(&frozen)
	}
	// 发布与订阅都有外层责任，禁用 SDK 自动重放及预建空闲连接，避免出现不可计量的旁路。
	frozen.MaxRetries = -1
	frozen.ContextTimeoutEnabled = true
	frozen.PoolSize = 1
	frozen.MaxActiveConns = 1
	frozen.MinIdleConns = 0
	frozen.MaxIdleConns = 1
	frozen.MaxConcurrentDials = 1
	frozen.Dialer = connections.dial
	return redis.NewClient(&frozen), connections
}

// dial 业务作用：在开始拨号前登记实际连接责任，关闭后拒绝晚到连接重新进入客户端。
// 参数说明：
// - ctx：驱动传入的拨号预算。
// - network：连接网络类型。
// - address：已冻结来源的地址。
// 返回：容量足够且未停止时交付受管 socket；失败归还拨号额度，迟到成功先关闭再拒绝。
func (s *invalidationConnections) dial(ctx context.Context, network, address string) (net.Conn, error) {
	s.mu.Lock()
	if s.closed || s.closeErr != nil {
		s.mu.Unlock()
		return nil, ErrInvalidationClosed
	}
	if len(s.active)+s.pending >= s.capacity {
		s.mu.Unlock()
		return nil, ErrInvalidationFull
	}
	s.pending++
	s.dials.Add(1)
	s.mu.Unlock()
	defer s.dials.Done()
	conn, err := s.dialer(ctx, network, address)
	s.mu.Lock()
	s.pending--
	closed := s.closed
	var tracked *invalidationConnection
	if conn != nil {
		tracked = &invalidationConnection{
			Conn:  conn,
			owner: s,
		}
		s.active[tracked] = struct{}{}
	}
	s.mu.Unlock()
	if err != nil || conn == nil || closed || ctx.Err() != nil {
		// 拨号成功不代表仍有交付资格；停止或取消后的 socket 必须回收后才结束拨号责任。
		if tracked != nil {
			_ = tracked.Close()
		}
		return nil, errors.Join(errInvalidationConnection, err, ctx.Err())
	}
	return tracked, nil
}

// close 业务作用：禁止新拨号并关闭全部已取得 socket，等待迟到拨号完成自己的关闭。
// 参数说明: 无。
// 返回：所有实际拨号和 socket 关闭调用结束后返回保留错误；并发调用共享同一收尾。
func (s *invalidationConnections) close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		active := make([]*invalidationConnection, 0, len(s.active))
		for conn := range s.active {
			active = append(active, conn)
		}
		s.mu.Unlock()
		for _, conn := range active {
			_ = conn.Close()
		}
		s.dials.Wait()
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeErr
}

// Close 业务作用：对同一原始 socket 执行一次真实关闭，并归还其容量。
// 参数说明: 无。
// 返回：保留底层 Close 结果；实际返回前不释放连接责任，异常错误纳入 owner 关闭结果。
func (c *invalidationConnection) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.Conn.Close()
		c.owner.mu.Lock()
		delete(c.owner.active, c)
		// 关闭未知后不再接纳新连接，避免反复失败积累无法确认退出的 socket。
		if c.owner.closeErr == nil {
			c.owner.closeErr = c.closeErr
		}
		c.owner.mu.Unlock()
	})
	return c.closeErr
}

// Read 业务作用：传输读取失败时关闭失效 socket，避免仅驱动状态变化后遗留连接。
// 参数说明：
// - target：驱动提供的接收空间。
// 返回：保持原始读取字节与错误，错误后的连接不再用于重试或新命令。
func (c *invalidationConnection) Read(target []byte) (int, error) {
	n, err := c.Conn.Read(target)
	if err != nil {
		_ = c.Close()
	}
	return n, err
}

// Write 业务作用：传输写入失败时撤下该 socket，不允许部分请求后的连接被继续复用。
// 参数说明：
// - data：驱动已经编码的协议字节。
// 返回：保持原始写入数量与错误，调用者按未确认语义处理，不自动重发。
func (c *invalidationConnection) Write(data []byte) (int, error) {
	n, err := c.Conn.Write(data)
	if err != nil {
		_ = c.Close()
	}
	return n, err
}
