package cacheable

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrInvalidationConfig  = errors.New("invalidation owner configuration invalid")
	ErrInvalidationContext = errors.New("invalidation observation context missing")
	ErrInvalidationClosed  = errors.New("invalidation publication admission closed")
	ErrInvalidationFull    = errors.New("invalidation publication capacity exhausted")
	ErrInvalidationExpired = errors.New("invalidation publication expired before sending")
	ErrInvalidationPublish = errors.New("invalidation publication failed or unconfirmed")
	ErrInvalidationPanic   = errors.New("invalidation publication panicked")
	ErrInvalidationExited  = errors.New("invalidation publication exited without returning")
)

// InvalidationSender 限制广播发布者借用的 Redis 能力，不包含客户端关闭权。
type InvalidationSender interface {
	// Publish 业务作用：向指定频道发送一次广播命令，具体重试与连接由宿主客户端管理。
	// 参数说明：
	// - ctx：从入队时固定的剩余发布预算。
	// - channel：共享的失效广播频道。
	// - message：已经校验并冻结的 JSON 正文。
	// 返回：Redis 接收者数量或命令错误；成功不代表订阅者完成本地失效。
	Publish(ctx context.Context, channel string, message interface{}) *redis.IntCmd
}

// InvalidationPublisherConfig 限制排队与实际发送共同占用的责任和字节。
type InvalidationPublisherConfig struct {
	// MaxPending 包括队列和正在进行的单次发送，不因票据等待取消而减少。
	MaxPending int
	// MaxPendingBytes 计冻结 JSON 正文字节，不含票据、驱动缓冲及调用方保留的数据。
	MaxPendingBytes int64
	// PublishTimeout 从入队起覆盖等待与实际发送；过期且未发送的消息不会再调用 Redis。
	PublishTimeout time.Duration
}

// InvalidationPublisherSnapshot 区分受理、发送确认、未确认失败和发送前过期。
type InvalidationPublisherSnapshot struct {
	Closed         bool
	Drained        bool
	Pending        int
	PendingBytes   int64
	Capacity       int
	ByteCapacity   int64
	Accepted       uint64
	Confirmed      uint64
	Failed         uint64
	Expired        uint64
	RejectedFull   uint64
	RejectedClosed uint64
	RejectedInput  uint64
}

// InvalidationPublisher 拥有唯一发送循环，宿主在 Wait 完成前保留借用客户端。
// 值复制共享同一状态；只排空受理消息，不自行重试失败或未确认的发布。
type InvalidationPublisher struct {
	state *invalidationPublisherState
}

type invalidationPublisherState struct {
	mu       sync.Mutex
	sender   InvalidationSender
	config   InvalidationPublisherConfig
	queue    chan invalidationPublication
	done     chan struct{}
	snapshot InvalidationPublisherSnapshot
}

type invalidationPublication struct {
	data     []byte
	deadline time.Time
	ticket   *invalidationTicketState
}

// InvalidationTicket 为一次已受理发布保留可重复观察的结果，取消等待不撤销队列或实际发送。
type InvalidationTicket struct {
	state *invalidationTicketState
}

type invalidationTicketState struct {
	done      chan struct{}
	receivers int64
	err       error
}

type invalidationPublishResult struct {
	receivers int64
	err       error
}

// DefaultInvalidationPublisherConfig 业务作用：提供有界待发消息、正文和总发布预算。
// 参数说明: 无。
// 返回：最多 1024 条、4 MiB 正文和从入队起三秒的预算。
func DefaultInvalidationPublisherConfig() InvalidationPublisherConfig {
	return InvalidationPublisherConfig{
		MaxPending:      1024,
		MaxPendingBytes: 4 << 20,
		PublishTimeout:  3 * time.Second,
	}
}

// NewInvalidationPublisher 业务作用：创建独立有界发布 owner，不安装进程全局广播。
// 参数说明：
// - sender：宿主拥有的非 nil Redis 发布能力，不由 owner 关闭。
// - config：消息数 1..65536，正文字节 1..1 GiB，总期限大于零且不超过一分钟。
// 返回：本地配置有效后启动空发送循环；不执行网络探测，也不证明 PUBLISH 权限或订阅就绪。
func NewInvalidationPublisher(sender InvalidationSender, config InvalidationPublisherConfig) (*InvalidationPublisher, error) {
	if sender == nil || config.MaxPending < 1 || config.MaxPending > 65536 || config.MaxPendingBytes < 1 ||
		config.MaxPendingBytes > 1<<30 || config.PublishTimeout <= 0 || config.PublishTimeout > time.Minute {
		return nil, ErrInvalidationConfig
	}
	value := reflect.ValueOf(sender)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		if value.IsNil() {
			return nil, ErrInvalidationConfig
		}
	}
	s := &invalidationPublisherState{
		sender: sender,
		config: config,
		queue:  make(chan invalidationPublication, config.MaxPending),
		done:   make(chan struct{}),
		snapshot: InvalidationPublisherSnapshot{
			Capacity:     config.MaxPending,
			ByteCapacity: config.MaxPendingBytes,
		},
	}
	go s.run()
	return &InvalidationPublisher{state: s}, nil
}

// TryPublish 业务作用：在统一数量与字节容量内冻结消息并取得发布票据，不等待网络。
// 参数说明：
// - message：已经确定要失效的业务身份，不自行修改本地缓存。
// 返回：已受理时返回票据；关闭、容量不足或消息非法立即拒绝，不创建额外等待 goroutine。
func (p *InvalidationPublisher) TryPublish(message InvalidationMessage) (*InvalidationTicket, error) {
	if p == nil || p.state == nil {
		return nil, ErrInvalidationConfig
	}
	s := p.state
	s.mu.Lock()
	defer s.mu.Unlock()
	// 关闭和队列接纳使用同一门禁；旧发布器副本不能在排干后重新借用客户端。
	if s.snapshot.Closed {
		s.snapshot.RejectedClosed++
		return nil, ErrInvalidationClosed
	}
	if s.snapshot.Pending == s.config.MaxPending {
		s.snapshot.RejectedFull++
		return nil, ErrInvalidationFull
	}
	data, err := EncodeInvalidation(message)
	if err != nil {
		s.snapshot.RejectedInput++
		return nil, err
	}
	if int64(len(data)) > s.config.MaxPendingBytes-s.snapshot.PendingBytes {
		s.snapshot.RejectedFull++
		return nil, ErrInvalidationFull
	}
	ticket := &invalidationTicketState{done: make(chan struct{})}
	s.snapshot.Pending++
	s.snapshot.PendingBytes += int64(len(data))
	s.snapshot.Accepted++
	// Pending 同时覆盖队列与在途发送，已取得数量许可后队列一定有空位。
	s.queue <- invalidationPublication{
		data:     data,
		deadline: time.Now().Add(s.config.PublishTimeout),
		ticket:   ticket,
	}
	return &InvalidationTicket{state: ticket}, nil
}

// run 业务作用：顺序发送已受理消息，在实际调用结束后发布票据终态并归还容量。
// 参数说明: 无。
// 返回：准入关闭且所有消息已裁决后标记排干；网络未知不重放，不丢弃已受理票据。
func (s *invalidationPublisherState) run() {
	for publication := range s.queue {
		var result invalidationPublishResult
		if !time.Now().Before(publication.deadline) {
			result.err = ErrInvalidationExpired
		} else {
			completed := make(chan invalidationPublishResult, 1)
			go s.send(publication, completed)
			result = <-completed
		}
		s.mu.Lock()
		s.snapshot.Pending--
		s.snapshot.PendingBytes -= int64(len(publication.data))
		switch {
		case result.err == nil:
			s.snapshot.Confirmed++
		case result.err == ErrInvalidationExpired:
			s.snapshot.Expired++
		default:
			s.snapshot.Failed++
		}
		publication.ticket.receivers = result.receivers
		publication.ticket.err = result.err
		close(publication.ticket.done)
		s.mu.Unlock()
	}
	s.mu.Lock()
	s.snapshot.Drained = true
	close(s.done)
	s.mu.Unlock()
}

// send 业务作用：隔离客户端异常退出，并将真实命令返回纳入发布 owner 的持续责任。
// 参数说明：
// - publication：带原始截止时间的冻结消息。
// - completed：唯一发送循环等待的完成通道。
// 返回：普通返回、panic 或 Goexit 都通知发送循环；异常不公开原始 panic 正文。
func (s *invalidationPublisherState) send(publication invalidationPublication, completed chan<- invalidationPublishResult) {
	var result invalidationPublishResult
	returned := false
	ctx, cancel := context.WithDeadline(context.Background(), publication.deadline)
	defer func() {
		if recover() != nil {
			result.err = ErrInvalidationPanic
		} else if !returned {
			result.err = ErrInvalidationExited
		}
		cancel()
		completed <- result
	}()
	if ctx.Err() != nil {
		result.err = ErrInvalidationExpired
		returned = true
		return
	}
	result.receivers, result.err = s.sender.Publish(ctx, invalidateChannel, publication.data).Result()
	if result.err != nil {
		// 命令错误可能发生在服务端已发布之后，不把未确认解释为未发送或自动重放。
		result.err = errors.Join(ErrInvalidationPublish, result.err)
	} else if result.receivers < 0 {
		result.err = ErrInvalidationPublish
	}
	returned = true
}

// Wait 业务作用：独立观察一次已受理发布的真实结果。
// 参数说明：
// - ctx：本次等待预算，取消不改变票据或发送责任。
// 返回：成功时为 Redis 确认的接收者数量，零也是确认；失败不证明所有接收者都没收到。
func (t *InvalidationTicket) Wait(ctx context.Context) (int64, error) {
	if t == nil || t.state == nil {
		return 0, ErrInvalidationConfig
	}
	if ctx == nil {
		return 0, ErrInvalidationContext
	}
	select {
	case <-t.state.done:
		return t.state.receivers, t.state.err
	default:
	}
	select {
	case <-t.state.done:
		return t.state.receivers, t.state.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// StopAdmission 业务作用：永久停止新广播受理，并让发送循环按原预算处理全部已受理票据。
// 参数说明: 无。
// 返回：不等待网络；不会因停机或某个观察者取消而丢弃队列、归还在途容量。
func (p *InvalidationPublisher) StopAdmission() {
	if p == nil || p.state == nil {
		return
	}
	s := p.state
	s.mu.Lock()
	if !s.snapshot.Closed {
		s.snapshot.Closed = true
		close(s.queue)
	}
	s.mu.Unlock()
}

// Wait 业务作用：等待已停止发布 owner 的全部票据与客户端调用真实结束。
// 参数说明：
// - ctx：本次观察预算，不作为发送循环的寿命。
// 返回：排干后成功；等待超时可再次观察，借用客户端必须保留至成功。
func (p *InvalidationPublisher) Wait(ctx context.Context) error {
	if p == nil || p.state == nil {
		return ErrInvalidationConfig
	}
	if ctx == nil {
		return ErrInvalidationContext
	}
	select {
	case <-p.state.done:
		return nil
	default:
	}
	select {
	case <-p.state.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 业务作用：停止发布准入并等待同一份持续排干责任。
// 参数说明：
// - ctx：本次等待预算。
// 返回：全部已受理发布裁决后成功；各票据的失败仍由票据和 Snapshot 保存，不关闭宿主客户端。
func (p *InvalidationPublisher) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalidationContext
	}
	p.StopAdmission()
	return p.Wait(ctx)
}

// Snapshot 业务作用：观察发布容量、准入与已受理消息的最终裁决。
// 参数说明: 无。
// 返回：同一锁内的一致计数；Confirmed 仅是 Redis 发布确认，Failed 包含结果未知。
func (p *InvalidationPublisher) Snapshot() InvalidationPublisherSnapshot {
	if p == nil || p.state == nil {
		return InvalidationPublisherSnapshot{
			Closed:  true,
			Drained: true,
		}
	}
	p.state.mu.Lock()
	defer p.state.mu.Unlock()
	return p.state.snapshot
}
