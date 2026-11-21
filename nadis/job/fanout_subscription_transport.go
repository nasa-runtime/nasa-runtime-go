package job

import (
	"context"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

type fanoutSubscriptionLane struct {
	session    *fanoutSubscriptionState
	bucket     FanoutSubscriptionBucketDescription
	client     *redis.Client
	pubsub     *redis.PubSub
	window     time.Duration
	mu         sync.Mutex
	wire       *fanoutSubscriptionWire
	pending    time.Time
	validUntil time.Time
	dialed     atomic.Bool
	onConnect  func(context.Context, *redis.Conn) error
	dialer     func(context.Context, string, string) (net.Conn, error)
}

// openLane 业务作用：按原桶slot取得连接配置并确认两条精确频道，不修改借用客户端或跨slot合并命令。
// 参数说明：
// - ctx：本次初始化的有界期限。
// - bucket：冻结布局中的合法桶。
// 返回：收到两条唯一且计数递增的ACK才返回lane；任何失败均由会话保留真实清理责任。
func (s *fanoutSubscriptionState) openLane(ctx context.Context, bucket uint32) (*fanoutSubscriptionLane, error) {
	d, err := (&FanoutSubscriptionPlan{state: s.plan}).Bucket(bucket)
	if err != nil {
		return nil, ErrFanoutSubscription
	}
	var original *redis.Client
	switch source := s.plan.profile.layout.source.client.(type) {
	case *redis.Client:
		original = source
	case *redis.ClusterClient:
		original, err = source.MasterForKey(ctx, d.Channels[0])
	default:
		return nil, ErrFanoutSubscription
	}
	if err != nil || original == nil || !s.live() {
		return nil, ErrFanoutSubscriptionUnavailable
	}
	options := *original.Options()
	// 动态重认证可能在已订阅连接插入额外协议交换，本入口不把它解释为仍然有效的频道确认。
	if options.StreamingCredentialsProvider != nil || options.Dialer == nil {
		return nil, ErrFanoutSubscription
	}
	l := &fanoutSubscriptionLane{
		session:   s,
		bucket:    d,
		window:    min(options.ReadTimeout, 3*time.Second),
		onConnect: options.OnConnect,
		dialer:    options.Dialer,
	}
	options.Protocol = 2
	options.MaxRetries = -1
	options.DialerRetries = 1
	options.MinIdleConns = 0
	options.PoolSize = 1
	options.ReadBufferSize, options.WriteBufferSize = 16*1024, 16*1024
	options.MaintNotificationsConfig = &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}
	options.Dialer = l.dial
	options.OnConnect = l.connected
	l.client = redis.NewClient(&options)
	l.pubsub = l.client.Subscribe(ctx)
	s.mu.Lock()
	s.lanes = append(s.lanes, l)
	s.mu.Unlock()
	started := time.Now()
	if d.SubscribeCommand == "SSUBSCRIBE" {
		err = l.pubsub.SSubscribe(ctx, d.Channels[:]...)
	} else {
		err = l.pubsub.Subscribe(ctx, d.Channels[:]...)
	}
	if err != nil {
		return nil, ErrFanoutSubscriptionUnavailable
	}
	seen := [2]bool{}
	for count := 1; count <= 2; {
		frame, e := l.pubsub.ReceiveTimeout(ctx, l.window)
		if e != nil || !s.live() {
			return nil, ErrFanoutSubscriptionUnavailable
		}
		// 发布提示可能与初始化ACK交错；它不证明订阅完整，也不能提前交付给业务队列。
		if _, ok := frame.(*redis.Message); ok {
			continue
		}
		ack, ok := frame.(*redis.Subscription)
		if !ok || ack.Kind != strings.ToLower(d.SubscribeCommand) || ack.Count != count {
			return nil, ErrFanoutSubscriptionUnavailable
		}
		index := -1
		for at, channel := range d.Channels {
			if ack.Channel == channel {
				index = at
			}
		}
		if index < 0 || seen[index] {
			return nil, ErrFanoutSubscriptionUnavailable
		}
		seen[index] = true
		s.mu.Lock()
		s.status.ConfirmedChannels++
		s.mu.Unlock()
		count++
	}
	l.mu.Lock()
	l.validUntil = started.Add(l.window)
	l.mu.Unlock()
	return l, nil
}

// dial 业务作用：为每桶只授予一次物理拨号机会，让SDK的隐式重连无法继承旧ACK。
// 参数说明：
// - ctx：SDK提供的有界拨号期限。
// - network：原客户端选择的网络类型。
// - addr：按原slot路由确定的目标地址。
// 返回：原Dialer所得连接的有界包装；任何后续拨号在调用原Dialer前永久关闭整代。
func (l *fanoutSubscriptionLane) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	if !l.session.live() || l.dialed.Swap(true) {
		l.session.invalidate("reconnect")
		return nil, ErrFanoutSubscriptionUnavailable
	}
	conn, err := l.dialer(ctx, network, addr)
	if conn != nil {
		w := newFanoutSubscriptionWire(conn, l)
		l.mu.Lock()
		l.wire = w
		l.mu.Unlock()
	}
	if err != nil || conn == nil || !l.session.live() || ctx.Err() != nil {
		l.session.invalidate("transport")
		return nil, ErrFanoutSubscriptionUnavailable
	}
	l.mu.Lock()
	w := l.wire
	l.mu.Unlock()
	return w, nil
}

// connected 业务作用：保留原连接初始化合同，并在所有初始化命令结束后启用严格订阅帧校验。
// 参数说明：
// - ctx：原有界连接初始化期限。
// - conn：SDK实际初始化的专用连接，不向业务交付。
// 返回：原OnConnect成功且本代仍存活才成功；阻塞回调仍由Open持有真实资源责任。
func (l *fanoutSubscriptionLane) connected(ctx context.Context, conn *redis.Conn) error {
	if l.onConnect != nil {
		if err := l.onConnect(ctx, conn); err != nil {
			return ErrFanoutSubscriptionUnavailable
		}
	}
	if !l.session.live() || ctx.Err() != nil {
		return ErrFanoutSubscriptionUnavailable
	}
	l.mu.Lock()
	l.wire.subscribed.Store(true)
	l.mu.Unlock()
	return nil
}

// closeWire 业务作用：在SDK遗忘关闭失败的连接后仍保留并关闭精确原物理资源。
// 参数说明: 无。
// 返回：未取得连接或实际Close确认完成时true；关闭错误不清空指针，供后续Close重试。
func (l *fanoutSubscriptionLane) closeWire() bool {
	l.mu.Lock()
	w := l.wire
	l.mu.Unlock()
	return w == nil || w.Close() == nil
}

// read 业务作用：持续检查原独占连接上的消息和健康回执，任何异常先失效再退出。
// 参数说明: 无。
// 返回：退出时解除实际读取责任；初始化消息直接丢弃，已失效代次绝不重新就绪。
func (l *fanoutSubscriptionLane) read() {
	defer l.session.readers.Done()
	defer func() {
		_ = recover()
		l.session.invalidate("receive")
	}()
	for l.session.live() {
		frame, err := l.pubsub.ReceiveTimeout(context.Background(), l.window)
		if err != nil || !l.session.live() {
			return
		}
		switch frame := frame.(type) {
		case *redis.Message:
			l.session.offer(l.bucket.Bucket, frame.Channel == l.bucket.Channels[1], frame.Payload)
		case *redis.Pong:
			l.mu.Lock()
			now := time.Now()
			valid := frame.Payload == "nasa-runtime-go" && !l.pending.IsZero() && now.Before(l.validUntil) && now.Before(l.pending.Add(l.window))
			if valid {
				// 用发送前的单调时刻扣除完整往返耗时，迟到回执不能续回已经经过的旧窗口。
				l.validUntil = l.pending.Add(l.window)
			}
			l.pending = time.Time{}
			l.mu.Unlock()
			if !valid {
				return
			}
		default:
			return
		}
	}
}

// heartbeat 业务作用：在已确认的同一物理连接上监督有限健康窗口，不以PING替代订阅ACK。
// 参数说明: 无。
// 返回：写失败、无及时PONG或取消后永久关闭本代；不重新拨号或恢复旧Ready。
func (l *fanoutSubscriptionLane) heartbeat() {
	defer l.session.readers.Done()
	defer func() {
		_ = recover()
		l.session.invalidate("heartbeat")
	}()
	ticker := time.NewTicker(l.window / 4)
	defer ticker.Stop()
	for {
		select {
		case <-l.session.bad:
			return
		case now := <-ticker.C:
			l.mu.Lock()
			pending := l.pending
			validUntil := l.validUntil
			if pending.IsZero() {
				l.pending = now
			}
			l.mu.Unlock()
			if !time.Now().Before(validUntil) {
				return
			}
			if !pending.IsZero() {
				if time.Since(pending) >= l.window {
					return
				}
				continue
			}
			ctx, cancel := l.subscriptionContext()
			err := l.pubsub.Ping(ctx, "nasa-runtime-go")
			cancel()
			if err != nil {
				return
			}
		}
	}
}
