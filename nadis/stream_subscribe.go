package nadis

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

// StreamStart 选择普通广播消费的固定起点。
type StreamStart string

const (
	StreamStartNow       StreamStart = "now"
	StreamStartBeginning StreamStart = "beginning"
	StreamStartAfter     StreamStart = "after"
)

// StreamGroupStart 只控制 Redis 首次建立消费组时的初始位置。
type StreamGroupStart string

const (
	StreamGroupNew     StreamGroupStart = "new"
	StreamGroupHistory StreamGroupStart = "history"
)

// StreamAckPolicy 决定消费组如何确认完成一次处理尝试的条目。
type StreamAckPolicy string

const (
	StreamAckAuto      StreamAckPolicy = "auto"
	StreamAckOnSuccess StreamAckPolicy = "on_success"
)

// StreamSubscribeConfig 固定消费模式、领取容量及业务期限。Group 和 Consumer 同时为空时使用广播。
type StreamSubscribeConfig struct {
	BroadcastStart StreamStart
	AfterID        string
	Group          string
	Consumer       string
	GroupStart     StreamGroupStart
	BatchSize      int
	Block          time.Duration
	IdleSleep      time.Duration
	HandlerTimeout time.Duration
	AckPolicy      StreamAckPolicy
}

// DefaultStreamSubscribeConfig 业务作用：提供从当前尾部起读的普通广播默认值。
// 参数说明：无。
// 返回：最多 100 条，阻塞 500 毫秒，空轮退避 200 毫秒，处理期限 30 秒，组模式默认 Auto 确认。
func DefaultStreamSubscribeConfig() StreamSubscribeConfig {
	return StreamSubscribeConfig{
		BroadcastStart: StreamStartNow,
		GroupStart:     StreamGroupNew,
		BatchSize:      100,
		Block:          500 * time.Millisecond,
		IdleSleep:      200 * time.Millisecond,
		HandlerTimeout: 30 * time.Second,
		AckPolicy:      StreamAckAuto,
	}
}

// StreamEvent 是普通 Stream 条目中的一个事件，Raw 保持事件字段原始值。
type StreamEvent struct {
	Stream string
	ID     string
	Event  string
	Raw    []byte
}

// StreamHandler 是一次同步事件处理。业务须响应 context 并在派生工作退出后返回。
type StreamHandler func(context.Context, StreamEvent) error

// StreamSubscriptionOptions 设置单流配置、固定处理器和可选的宿主开放频道。
type StreamSubscriptionOptions struct {
	Config     *StreamSubscribeConfig
	Handlers   map[string]StreamHandler
	Activation <-chan struct{}
}

// StreamTaskState 描述普通 Stream 读取任务的本地生命周期。
type StreamTaskState uint8

const (
	StreamTaskRunning StreamTaskState = iota
	StreamTaskStopped
	StreamTaskFailed
)

// ErrStreamTaskExited 表示原消费任务异常退出，远端 PEL 仍需按组规则处理。
var ErrStreamTaskExited = errors.New("nadis: stream task exited")

// StreamSubscriptionObservation 保存本地读取、回调与确认的证据。未完结数不代表 Redis PEL 总量。
type StreamSubscriptionObservation struct {
	State             StreamTaskState
	Activated         bool
	Closing           bool
	Cursor            string
	Fetched           uint64
	Completed         uint64
	HandlerFailures   uint64
	ReadFailures      uint64
	AckFailures       uint64
	Acknowledged      uint64
	Reconnected       uint64
	HandlerInProgress bool
}

// StreamSubscription 属于一次固定来源的普通 Stream 业务订阅。
type StreamSubscription struct {
	source   redis.UniversalClient
	stream   string
	config   StreamSubscribeConfig
	handlers map[string]StreamHandler
	ready    <-chan struct{}
	cancel   context.CancelFunc
	done     chan struct{}

	mu       sync.Mutex
	progress StreamSubscriptionObservation
}

// Validate 业务作用：在任何 Redis 副作用前确认普通订阅的来源、模式及有限领取参数。
// 参数说明：
// - stream：订阅使用的物理 Redis Stream key。
// 返回：原声明可准备时为 nil，身份、游标和运行参数不符时拒绝。
func (c StreamSubscribeConfig) Validate(stream string) error {
	const maxInterval = 365 * 24 * time.Hour
	if !validStreamConsumerName(stream) || c.BatchSize < 1 || c.BatchSize > maxStreamReadCount ||
		c.Block < 0 || c.Block > maxInterval || c.Block%time.Millisecond != 0 ||
		c.IdleSleep <= 0 || c.IdleSleep > maxInterval || c.HandlerTimeout < 0 || c.HandlerTimeout > maxInterval {
		return newErr(KindConfig, "Stream 消费来源、数量或等待期限无效")
	}
	if c.AckPolicy != "" && c.AckPolicy != StreamAckAuto && c.AckPolicy != StreamAckOnSuccess {
		return newErr(KindConfig, "Stream 消费确认策略无效")
	}
	if c.Group != "" || c.Consumer != "" {
		if !validStreamConsumerName(c.Group) || !validStreamConsumerName(c.Consumer) ||
			c.GroupStart != "" && c.GroupStart != StreamGroupNew && c.GroupStart != StreamGroupHistory ||
			c.AfterID != "" {
			return newErr(KindConfig, "Stream 消费组或新建组起点无效")
		}
		return nil
	}
	switch c.BroadcastStart {
	case "", StreamStartNow, StreamStartBeginning:
		if c.AfterID == "" {
			return nil
		}
	case StreamStartAfter:
		if _, _, valid := streamIDParts(c.AfterID); valid {
			return nil
		}
	}
	return newErr(KindConfig, "Stream 广播断点须为对应起点的完整条目身份")
}

// validStreamConsumerName 业务作用：约束普通 Stream 物理读取和消费组身份，避免不确定的别名。
// 参数说明：
// - value：要原样交给 Redis 的来源或消费者名称。
// 返回：非空、无首尾空白且不超过 256 个 UTF-8 字节时为真。
func validStreamConsumerName(value string) bool {
	return value != "" && len(value) <= 256 && strings.TrimSpace(value) == value && utf8.ValidString(value)
}

// StartStreamSubscription 业务作用：从固定 Redis 来源准备独占连接与消费起点并交付唯一后台任务。
// 参数说明：
// - ctx：真实准备期限。启动完成后使用句柄关闭原订阅。
// - source：订阅借用的普通 Redis 来源或 Cluster。
// - stream：实际读取的唯一 Redis Stream。
// - options：固定配置、事件处理器及可选的共享激活频道，省略则准备后立即开放。
// 返回：准备完成且拥有实际退出责任的订阅。失败时释放独占连接，已创建的原消费组由 Redis 保留。
func StartStreamSubscription(ctx context.Context, source redis.UniversalClient, stream string,
	options StreamSubscriptionOptions) (*StreamSubscription, error) {
	config := DefaultStreamSubscribeConfig()
	if options.Config != nil {
		config = *options.Config
	}
	if err := config.Validate(stream); err != nil {
		return nil, err
	}
	handlers := maps.Clone(options.Handlers)
	for event, handler := range handlers {
		if !utf8.ValidString(event) || handler == nil {
			return nil, newErr(KindConfig, "Stream 事件处理器登记无效")
		}
	}

	reader, cluster, err := newStreamReader(ctx, source, stream)
	if err != nil {
		return nil, err
	}
	stop, closed := stopStreamReaderOnCancel(ctx, reader)
	prepared := false
	detached := false
	defer func() {
		if !prepared {
			// 未交付后台责任时关闭原连接，准备失败不开放读取或确认。
			if detached || stop() {
				_ = reader.Close()
			} else {
				<-closed
			}
		}
	}()
	cursor, err := prepareStreamReader(ctx, reader, cluster, stream, config)
	if err != nil {
		return nil, err
	}
	detached = stop()
	if !detached {
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	life, cancel := context.WithCancel(context.Background())
	subscription := &StreamSubscription{
		source:   source,
		stream:   stream,
		config:   config,
		handlers: handlers,
		ready:    options.Activation,
		cancel:   cancel,
		done:     make(chan struct{}),
		progress: StreamSubscriptionObservation{
			State:  StreamTaskRunning,
			Cursor: cursor,
		},
	}
	// 从此独占连接与后台退出同属一个原任务，宿主的激活频道收到许可前不参与消费。
	prepared = true
	go subscription.run(life, reader, cluster, cursor)
	return subscription, nil
}

// Observation 业务作用：读取原消费任务和远端动作回执的本地快照。
// 参数说明：无。
// 返回：同一时刻的活动证据，Completed 包含业务失败和保留 PEL 的已处理条目。
func (s *StreamSubscription) Observation() StreamSubscriptionObservation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.progress
}

// WithRunning 业务作用：只在原任务仍能开放消费期间同步执行宿主的最终内存发布。
// 参数说明：
// - publish：短小且不重入订阅的内存裁决函数。
// 返回：原发布结果；实际任务已失去准入时拒绝。
func (s *StreamSubscription) WithRunning(publish func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 最终接流与开始退役共用短锁，拒绝依赖已关闭任务的迟到激活。
	if s.progress.Closing || s.progress.State != StreamTaskRunning {
		return ErrStreamTaskExited
	}
	return publish()
}

// BeginShutdown 业务作用：永久停止新读取及回调准入，向实际业务和独占连接传递取消。
// 参数说明：无。
// 返回：已经发出关闭请求，实际任务与回调仍需通过 Wait 等待。
func (s *StreamSubscription) BeginShutdown() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.progress.Closing {
		// 先撤销本地消费资格，再发出取消，避免遗留回调在退出阶段开启或确认新的条目。
		s.progress.Closing = true
		s.cancel()
	}
}

// Wait 业务作用：在调用者预算内等待原物理连接及实际业务回调退出。
// 参数说明：
// - ctx：限制这次观察，超时可以重新等待同一任务。
// 返回：正常停机为 nil，异常终态或当前观察取消时返回错误。
func (s *StreamSubscription) Wait(ctx context.Context) error {
	select {
	case <-s.done:
	case <-ctx.Done():
		select {
		case <-s.done:
		default:
			return ctx.Err()
		}
	}
	if s.Observation().State == StreamTaskFailed {
		return ErrStreamTaskExited
	}
	return nil
}

// Close 业务作用：撤销普通 Stream 消费能力后等待实际读取与回调退出。
// 参数说明：
// - ctx：本次等待的观察范围。
// 返回：原退出结果或观察超时，停止请求保持生效。
func (s *StreamSubscription) Close(ctx context.Context) error {
	s.BeginShutdown()
	return s.Wait(ctx)
}
