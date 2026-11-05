package cacheable

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrInvalidationSubscribe = errors.New("invalidation subscription unavailable")
	ErrInvalidationSubClose  = errors.New("invalidation subscription close failed")
	ErrInvalidationHandler   = errors.New("invalidation handler failed")
	ErrInvalidationCallPanic = errors.New("invalidation handler panicked")
	ErrInvalidationCallExit  = errors.New("invalidation handler exited without returning")
)

// InvalidationSubscriberConfig 冻结连接观察、回调预算与待处理正文容量。
type InvalidationSubscriberConfig struct {
	// MaxPending 包含等待队列及正在执行的回调，满载时丢弃新广播并计数。
	MaxPending int
	// MaxPendingBytes 按收到的 JSON 正文字节计费，不含 Redis 解码缓冲。
	MaxPendingBytes int64
	// ConnectTimeout 限定一次订阅准备和心跳写入，构造还受宿主启动期限约束。
	ConnectTimeout time.Duration
	// HeartbeatInterval 为专用连接的 PING 周期。
	HeartbeatInterval time.Duration
	// SilenceTimeout 限定无任何确认或消息的观察宽限，必须至少为心跳周期的两倍。
	SilenceTimeout time.Duration
	// ReconnectDelay 为连接中断后的固定退避，停止信号可以打断。
	ReconnectDelay time.Duration
	// HandlerTimeout 从本地接纳消息时起覆盖排队与回调，等待者取消不释放实际回调责任。
	HandlerTimeout time.Duration
}

// InvalidationSubscriberSnapshot 描述最近连接证据与本地处理责任，不证明没有漏过广播。
type InvalidationSubscriberSnapshot struct {
	Stopped         bool
	Drained         bool
	Subscribed      bool
	Generation      uint64
	LastObservation time.Time
	Pending         int
	PendingBytes    int64
	Capacity        int
	ByteCapacity    int64
	Received        uint64
	Accepted        uint64
	Handled         uint64
	HandlerFailed   uint64
	Expired         uint64
	Invalid         uint64
	DroppedFull     uint64
	DroppedStopped  uint64
	Disconnects     uint64
	ConnectFailures uint64
	CloseFailed     bool
}

// InvalidationSubscriber 拥有派生的专用客户端、Pub/Sub、心跳和单个回调执行域。
// handler 应显式选择缓存实例，不自动把全局 L1 与 LocalCache 解释为同一份存储。
type InvalidationSubscriber struct {
	state *invalidationSubscriberState
}

type invalidationSubscriberState struct {
	mu       sync.Mutex
	client   *redis.Client
	config   InvalidationSubscriberConfig
	handler  func(context.Context, InvalidationMessage) error
	ctx      context.Context
	cancel   context.CancelFunc
	current  *invalidationSubscription
	queue    chan invalidationDelivery
	done     chan struct{}
	snapshot InvalidationSubscriberSnapshot
}

type invalidationSubscription struct {
	sub         *redis.PubSub
	client      *redis.Client
	connections *invalidationConnections
	closeOnce   sync.Once
	closeErr    error
}

type invalidationDelivery struct {
	message  InvalidationMessage
	bytes    int64
	deadline time.Time
}

// DefaultInvalidationSubscriberConfig 业务作用：提供独立订阅与回调的有限默认值。
// 参数说明: 无。
// 返回：128 条、4 MiB 待处理正文，三秒连接/静默/回调预算，一秒心跳及重连退避。
func DefaultInvalidationSubscriberConfig() InvalidationSubscriberConfig {
	return InvalidationSubscriberConfig{
		MaxPending:        128,
		MaxPendingBytes:   4 << 20,
		ConnectTimeout:    3 * time.Second,
		HeartbeatInterval: time.Second,
		SilenceTimeout:    3 * time.Second,
		ReconnectDelay:    time.Second,
		HandlerTimeout:    3 * time.Second,
	}
}

// NewInvalidationSubscriber 业务作用：确认首次 SUBSCRIBE 已生效后返回可关闭、可观察的订阅 owner。
// 参数说明：
// - ctx：宿主启动预算，只作用于首次准备。
// - client：只作为单节点连接配置模板，不接管原客户端或复制 hook；须启用 context I/O deadline 并设置正连接/读/写期限。
// - config：正的有界配置；条数最多 65536、正文最多 1 GiB，连接/心跳/退避/回调最多一分钟，静默最多五分钟。
// - handler：按精确 scene/key 同步执行本地失效，不自动重发广播，不派生无人接管的任务。
// 返回：首次真实订阅确认后成功；失败关闭派生连接且不留下循环，允许重新构造。
func NewInvalidationSubscriber(ctx context.Context, client *redis.Client, config InvalidationSubscriberConfig, handler func(context.Context, InvalidationMessage) error) (*InvalidationSubscriber, error) {
	if ctx == nil {
		return nil, ErrInvalidationContext
	}
	if client == nil || handler == nil || config.MaxPending < 1 || config.MaxPending > 65536 || config.MaxPendingBytes < 1 || config.MaxPendingBytes > 1<<30 ||
		config.ConnectTimeout <= 0 || config.ConnectTimeout > time.Minute || config.HeartbeatInterval <= 0 || config.HeartbeatInterval > time.Minute ||
		config.SilenceTimeout < 2*config.HeartbeatInterval || config.SilenceTimeout > 5*time.Minute ||
		config.ReconnectDelay <= 0 || config.ReconnectDelay > time.Minute || config.HandlerTimeout <= 0 || config.HandlerTimeout > time.Minute {
		return nil, ErrInvalidationConfig
	}
	options := client.Options()
	if !options.ContextTimeoutEnabled || options.DialTimeout <= 0 || options.ReadTimeout <= 0 || options.WriteTimeout <= 0 {
		return nil, ErrInvalidationConfig
	}
	startup, cancel := context.WithTimeout(ctx, config.ConnectTimeout)
	initial, err := openInvalidationSubscription(startup, client, config.ConnectTimeout)
	cancel()
	if err != nil {
		return nil, err
	}
	owner, stop := context.WithCancel(context.Background())
	s := &invalidationSubscriberState{
		client:  client,
		config:  config,
		handler: handler,
		ctx:     owner,
		cancel:  stop,
		current: initial,
		queue:   make(chan invalidationDelivery, config.MaxPending),
		done:    make(chan struct{}),
		snapshot: InvalidationSubscriberSnapshot{
			Subscribed:      true,
			Generation:      1,
			LastObservation: time.Now(),
			Capacity:        config.MaxPending,
			ByteCapacity:    config.MaxPendingBytes,
		},
	}
	go s.receiveLoop(initial)
	go s.handleLoop()
	return &InvalidationSubscriber{state: s}, nil
}

// openInvalidationSubscription 业务作用：建立独占订阅连接，并核对服务端的精确频道确认。
// 参数说明：
// - ctx：当前准备预算。
// - client：借用连接配置模板，派生客户端禁用命令重试和空闲预建连接。
// - timeout：读取订阅确认的上限。
// 返回：匹配 SUBSCRIBE 回执后取得连接所有权；失败先关闭派生连接再返回错误。
func openInvalidationSubscription(ctx context.Context, client *redis.Client, timeout time.Duration) (*invalidationSubscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dedicated, connections := newInvalidationClient(client.Options(), 1)
	sub := dedicated.Subscribe(ctx, invalidateChannel)
	value, err := sub.ReceiveTimeout(ctx, timeout)
	confirmation, ok := value.(*redis.Subscription)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil || !ok || confirmation.Kind != "subscribe" || confirmation.Channel != invalidateChannel || confirmation.Count != 1 {
		// 没有精确订阅证据时不能开放接收状态，部分建立的连接仍必须先收回。
		closeErr := errors.Join(sub.Close(), dedicated.Close(), connections.close())
		if closeErr != nil {
			closeErr = errors.Join(ErrInvalidationSubClose, closeErr)
		}
		return nil, errors.Join(ErrInvalidationSubscribe, err, closeErr)
	}
	return &invalidationSubscription{
		sub:         sub,
		client:      dedicated,
		connections: connections,
	}, nil
}

// close 业务作用：让接收者与心跳共享一次专用连接关闭，不关闭宿主客户端。
// 参数说明: 无。
// 返回：关闭完成后保留同一结果；并发调用等待首次真实 Close 返回。
func (c *invalidationSubscription) close() error {
	c.closeOnce.Do(func() {
		c.closeErr = errors.Join(c.sub.Close(), c.client.Close(), c.connections.close())
	})
	return c.closeErr
}

// receiveLoop 业务作用：持有唯一订阅连接，断线撤销当前证据并在有限退避后重建。
// 参数说明：
// - initial：构造阶段已确认的首次订阅。
// 返回：停止后关闭当前连接、等待心跳真实退出，再关闭本地队列，让处理者完成已受理责任。
func (s *invalidationSubscriberState) receiveLoop(initial *invalidationSubscription) {
	defer close(s.queue)
	current := initial
	for {
		heartbeatCtx, cancelHeartbeat := context.WithCancel(s.ctx)
		heartbeatDone := make(chan struct{})
		go s.heartbeat(heartbeatCtx, current, heartbeatDone)
		s.receive(current)
		cancelHeartbeat()
		s.markDisconnected(current)
		closeErr := current.close()
		<-heartbeatDone
		s.mu.Lock()
		s.snapshot.CloseFailed = s.snapshot.CloseFailed || closeErr != nil
		s.current = nil
		s.mu.Unlock()
		if s.ctx.Err() != nil {
			return
		}
		for {
			timer := time.NewTimer(s.config.ReconnectDelay)
			select {
			case <-s.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			attempt, cancel := context.WithTimeout(s.ctx, s.config.ConnectTimeout)
			next, err := openInvalidationSubscription(attempt, s.client, s.config.ConnectTimeout)
			cancel()
			if err != nil {
				s.mu.Lock()
				s.snapshot.ConnectFailures++
				s.snapshot.CloseFailed = s.snapshot.CloseFailed || errors.Is(err, ErrInvalidationSubClose)
				s.mu.Unlock()
				continue
			}
			s.mu.Lock()
			// 停止可能发生在订阅准备期间，不能把迟到成功的新连接重新发布为可用。
			if s.snapshot.Stopped {
				s.mu.Unlock()
				closeErr := next.close()
				s.mu.Lock()
				s.snapshot.CloseFailed = s.snapshot.CloseFailed || closeErr != nil
				s.mu.Unlock()
				return
			}
			s.current = next
			s.snapshot.Generation++
			s.snapshot.Subscribed = true
			s.snapshot.LastObservation = time.Now()
			s.mu.Unlock()
			current = next
			break
		}
	}
}

// markDisconnected 业务作用：在旧连接失去有效证据后撤销其可用状态，不影响后来的连接。
// 参数说明：
// - current：产生失败证据的专用连接。
// 返回：同一连接只统计一次断开，停止期间不把主动退出计为网络故障。
func (s *invalidationSubscriberState) markDisconnected(current *invalidationSubscription) {
	s.mu.Lock()
	if s.current == current && s.snapshot.Subscribed {
		s.snapshot.Subscribed = false
		if !s.snapshot.Stopped {
			s.snapshot.Disconnects++
		}
	}
	s.mu.Unlock()
}

// heartbeat 业务作用：在无业务消息时产生有限的连接活性证据，并在写入失败时中止旧连接。
// 参数说明：
// - ctx：当前连接的心跳寿命。
// - current：本轮连接，不向新连接借用旧心跳结果。
// - done：实际心跳退出通知。
// 返回：停止后退出；写入失败先撤销订阅状态再关闭连接，以唤醒接收者。
func (s *invalidationSubscriberState) heartbeat(ctx context.Context, current *invalidationSubscription, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(s.config.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		probe, cancel := context.WithTimeout(ctx, s.config.ConnectTimeout)
		err := current.sub.Ping(probe)
		cancel()
		if err != nil {
			s.markDisconnected(current)
			_ = current.close()
			return
		}
	}
}

// receive 业务作用：持续接收完整协议消息，并在有界本地容量内提交回调。
// 参数说明：
// - current：已确认频道的当前连接。
// 返回：停止、静默超时或协议/连接失败时结束本轮；无效广播只计数，不执行失效。
func (s *invalidationSubscriberState) receive(current *invalidationSubscription) {
	for s.ctx.Err() == nil {
		read, cancel := context.WithTimeout(s.ctx, s.config.SilenceTimeout)
		value, err := current.sub.ReceiveTimeout(read, s.config.SilenceTimeout)
		cancel()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.current == current && s.snapshot.Subscribed {
			s.snapshot.LastObservation = time.Now()
		}
		s.mu.Unlock()
		switch value := value.(type) {
		case *redis.Message:
			if value.Channel != invalidateChannel || value.Pattern != "" {
				return
			}
			s.accept(value.Payload)
		case *redis.Pong:
		case *redis.Subscription:
			if value.Kind != "subscribe" || value.Channel != invalidateChannel || value.Count != 1 {
				return
			}
		default:
			return
		}
	}
}

// accept 业务作用：解码后以精确数量和正文预算裁决一次本地失效受理。
// 参数说明：
// - payload：Redis 返回的完整正文，驱动缓冲不在此处的预算范围内。
// 返回：成功入队后由 handler owner 持有责任；非法、停止或容量不足分别计数并丢弃。
func (s *invalidationSubscriberState) accept(payload string) {
	var message InvalidationMessage
	var err error
	if len(payload) > MaxInvalidationBytes {
		err = ErrInvalidationMessage
	} else {
		message, err = DecodeInvalidation([]byte(payload))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot.Received++
	if err != nil {
		s.snapshot.Invalid++
		return
	}
	if s.snapshot.Stopped {
		s.snapshot.DroppedStopped++
		return
	}
	if s.snapshot.Pending == s.config.MaxPending || int64(len(payload)) > s.config.MaxPendingBytes-s.snapshot.PendingBytes {
		s.snapshot.DroppedFull++
		return
	}
	s.snapshot.Accepted++
	s.snapshot.Pending++
	s.snapshot.PendingBytes += int64(len(payload))
	s.queue <- invalidationDelivery{
		message:  message,
		bytes:    int64(len(payload)),
		deadline: time.Now().Add(s.config.HandlerTimeout),
	}
}

// handleLoop 业务作用：逐条执行已受理失效，并保留真实回调及其 defer 的资源责任。
// 参数说明: 无。
// 返回：接收循环关闭队列且全部回调裁决后发布 Drained；不因观察者取消而提前归还容量。
func (s *invalidationSubscriberState) handleLoop() {
	for delivery := range s.queue {
		var err error
		if !time.Now().Before(delivery.deadline) {
			err = ErrInvalidationExpired
		} else {
			completed := make(chan error, 1)
			go s.invoke(delivery, completed)
			err = <-completed
		}
		s.mu.Lock()
		s.snapshot.Pending--
		s.snapshot.PendingBytes -= delivery.bytes
		switch err {
		case nil:
			s.snapshot.Handled++
		case ErrInvalidationExpired:
			s.snapshot.Expired++
		default:
			s.snapshot.HandlerFailed++
		}
		s.mu.Unlock()
	}
	s.mu.Lock()
	s.snapshot.Drained = true
	close(s.done)
	s.mu.Unlock()
}

// invoke 业务作用：为回调使用原始入队期限，并隔离 panic/Goexit 对接收 owner 的影响。
// 参数说明：
// - delivery：已冻结的身份和截止时间。
// - completed：处理循环等待的真实退出通知。
// 返回：失败不重放，异常只记录稳定分类；忽略 context 的回调仍须真实退出。
func (s *invalidationSubscriberState) invoke(delivery invalidationDelivery, completed chan<- error) {
	var err error
	returned := false
	ctx, cancel := context.WithDeadline(context.Background(), delivery.deadline)
	defer func() {
		if recover() != nil {
			err = ErrInvalidationCallPanic
		} else if !returned {
			err = ErrInvalidationCallExit
		}
		cancel()
		completed <- err
	}()
	if ctx.Err() != nil {
		err = ErrInvalidationExpired
	} else if s.handler(ctx, delivery.message) != nil {
		err = ErrInvalidationHandler
	}
	returned = true
}

// StopAdmission 业务作用：停止新广播接纳与重连，保留已受理回调按原始预算收尾。
// 参数说明: 无。
// 返回：立即撤销订阅可用状态，不等待正在进行的读取或回调；专用连接随后由接收循环关闭。
func (s *InvalidationSubscriber) StopAdmission() {
	if s == nil || s.state == nil {
		return
	}
	state := s.state
	state.mu.Lock()
	state.snapshot.Stopped = true
	state.snapshot.Subscribed = false
	state.mu.Unlock()
	state.cancel()
}

// Wait 业务作用：观察专用连接、心跳、接收队列及实际回调的共同关闭结果。
// 参数说明：
// - ctx：本次观察预算，取消后可以再次等待。
// 返回：所有循环退出且专用 Close 成功时返回 nil；连接关闭失败或本次观察超时返回错误。
func (s *InvalidationSubscriber) Wait(ctx context.Context) error {
	if s == nil || s.state == nil {
		return ErrInvalidationConfig
	}
	if ctx == nil {
		return ErrInvalidationContext
	}
	select {
	case <-s.state.done:
	default:
		select {
		case <-s.state.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	if s.state.snapshot.CloseFailed {
		return ErrInvalidationSubClose
	}
	return nil
}

// Close 业务作用：关闭订阅准入并等待同一份持续收尾，不关闭宿主 Redis 客户端。
// 参数说明：
// - ctx：本次关闭观察期限。
// 返回：真实收尾完成后成功，超时可重复观察；不能在 handler 内同步等待自己的 owner。
func (s *InvalidationSubscriber) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalidationContext
	}
	s.StopAdmission()
	return s.Wait(ctx)
}

// Snapshot 业务作用：提供有时效的当前订阅证据和准确本地回调容量。
// 参数说明: 无。
// 返回：Subscribed 仅在当前确认仍处静默宽限内为 true；不代表过去没有漏消息或未来投递保证。
func (s *InvalidationSubscriber) Snapshot() InvalidationSubscriberSnapshot {
	if s == nil || s.state == nil {
		return InvalidationSubscriberSnapshot{
			Stopped: true,
			Drained: true,
		}
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	snapshot := s.state.snapshot
	snapshot.Subscribed = snapshot.Subscribed && !snapshot.Stopped && time.Since(snapshot.LastObservation) < s.state.config.SilenceTimeout
	return snapshot
}
