package nadis

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

var (
	ErrSubscriptionConfig      = errors.New("nadis: invalid confirmed subscription configuration")
	ErrSubscriptionUnavailable = errors.New("nadis: confirmed subscription unavailable")
	ErrSubscriptionProtocol    = errors.New("nadis: invalid subscription frame")
	ErrSubscriptionPayload     = errors.New("nadis: subscription message exceeds configured payload")
	ErrSubscriptionClosed      = errors.New("nadis: confirmed subscription closed")
	ErrSubscriptionBusy        = errors.New("nadis: confirmed subscription already receiving")
)

// ConfirmedSubscriptionOptions 固定一个独占 Pub/Sub 连接的频道、模式和交付额度。
type ConfirmedSubscriptionOptions struct {
	Channels        []string
	Patterns        []string
	MaxPayloadBytes int
}

// ConfirmedSubscription 管理全部订阅确认后的一个真实连接，断线要求另开并确认新代。
type ConfirmedSubscription struct {
	state *confirmedSubscriptionState
}

type confirmedSubscriptionState struct {
	client   *redis.Client
	pubsub   *redis.PubSub
	channels map[string]struct{}
	patterns map[string]struct{}
	maxBytes int
	dialed   atomic.Bool

	mu        sync.Mutex
	wire      net.Conn
	stopped   bool
	receiving chan struct{}
	done      chan struct{}
	closeErr  error
}

// OpenConfirmedSubscription 业务作用：在单一物理连接核对全部频道与模式的订阅确认，再交付实际读取。
// 参数说明：
// - ctx：实际建连与全部确认的期限，另外最多等待五秒。
// - source：宿主复用的单机 Redis 或 Cluster SDK。其原业务连接继续由宿主拥有。
// - options：原频道、模式和最大载荷。总订阅项为 1 至 128；零载荷上限采用 1 MiB。
// 返回：全部确认成功后的独立会话。新 socket、认证、部分确认或初始化超时时拒绝并回收本次连接。
func OpenConfirmedSubscription(ctx context.Context, source redis.UniversalClient, options ConfirmedSubscriptionOptions) (*ConfirmedSubscription, error) {
	if ctx == nil || len(options.Channels)+len(options.Patterns) < 1 || len(options.Channels)+len(options.Patterns) > 128 {
		return nil, ErrSubscriptionConfig
	}
	if options.MaxPayloadBytes == 0 {
		options.MaxPayloadBytes = 1 << 20
	}
	channels := slices.Clone(options.Channels)
	patterns := slices.Clone(options.Patterns)
	channelSet, channelsOK := fixedSubscriptionNames(channels)
	patternSet, patternsOK := fixedSubscriptionNames(patterns)
	if !channelsOK || !patternsOK || options.MaxPayloadBytes < 1 || options.MaxPayloadBytes > 16<<20 {
		return nil, ErrSubscriptionConfig
	}
	open, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	target := ""
	if len(channels) != 0 {
		target = channels[0]
	} else {
		target = patterns[0]
	}
	redisOptions, err := subscriptionRedisOptions(open, source, target)
	if err != nil {
		return nil, err
	}
	state := &confirmedSubscriptionState{
		channels: channelSet,
		patterns: patternSet,
		maxBytes: options.MaxPayloadBytes,
		done:     make(chan struct{}),
	}
	state.client = state.openClient(redisOptions)
	state.pubsub = state.client.Subscribe(open)
	subscription := &ConfirmedSubscription{state: state}
	published := false
	defer func() {
		if !published {
			// 部分确认或初始化栈异常退出时仍归还独占 socket，不能交付缺少完整证据的消息。
			_ = subscription.Close(context.Background())
		}
	}()
	if err := state.confirm(open, channels, patterns); err != nil {
		return nil, err
	}
	if err := open.Err(); err != nil {
		return nil, err
	}
	published = true
	return subscription, nil
}

// fixedSubscriptionNames 业务作用：冻结可验证的精确频道或模式身份，拒绝重复和无界名称。
// 参数说明：
// - names：固定订阅声明的一组频道或模式。
// 返回：由协议回执和业务消息共同核对的集合与是否合法。
func fixedSubscriptionNames(names []string) (map[string]struct{}, bool) {
	result := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name == "" || len(name) > 512 || !utf8.ValidString(name) {
			return nil, false
		}
		if _, duplicate := result[name]; duplicate {
			return nil, false
		}
		result[name] = struct{}{}
	}
	return result, true
}

// subscriptionRedisOptions 业务作用：从宿主已拥有的实际来源选取单机或当前 Cluster 节点的连接配置。
// 参数说明：
// - ctx：集群寻址使用的原共同启动预算。
// - source：原来源 SDK。
// - target：第一个确切频道或模式；经典 Pub/Sub 在选定节点上接收完整的频道集合。
// 返回：未改变原客户端的连接选项，缺少普通拨号器或需要异步重认证时拒绝。
func subscriptionRedisOptions(ctx context.Context, source redis.UniversalClient, target string) (*redis.Options, error) {
	var client *redis.Client
	switch value := source.(type) {
	case *redis.Client:
		client = value
	case *redis.ClusterClient:
		if value == nil {
			return nil, ErrSubscriptionConfig
		}
		var err error
		client, err = value.MasterForKey(ctx, target)
		if err != nil {
			return nil, ErrSubscriptionUnavailable
		}
	default:
		return nil, ErrSubscriptionConfig
	}
	if client == nil || client.Options().Dialer == nil || client.Options().StreamingCredentialsProvider != nil {
		return nil, ErrSubscriptionConfig
	}
	return client.Options(), nil
}

// openClient 业务作用：为已冻结来源建立只允许一次物理拨号的独占 SDK，禁止隐式恢复继承已确认条件。
// 参数说明：
// - original：原节点已经解析的连接与认证选项。
// 返回：未拨号独占客户端；关闭仅归还其自己的连接。
func (s *confirmedSubscriptionState) openClient(original *redis.Options) *redis.Client {
	options := *original
	dial := options.Dialer
	options.Protocol = 2
	options.MaxRetries = -1
	options.DialerRetries = 1
	options.MinIdleConns = 0
	options.PoolSize = 1
	options.MaintNotificationsConfig = &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}
	options.Dialer = func(ctx context.Context, network, address string) (net.Conn, error) {
		if s.dialed.Swap(true) {
			// 旧 socket 的确认不能转借给 SDK 自行重拨后的连接，须建立全新的受管会话。
			return nil, ErrSubscriptionClosed
		}
		wire, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.wire = wire
		s.mu.Unlock()
		return wire, nil
	}
	return redis.NewClient(&options)
}

// confirm 业务作用：逐一核对实际 Redis 回执的命令、频道身份及累计订阅数量。
// 参数说明：
// - ctx：原建连和全部确认的共同期限。
// - channels：经典频道的唯一名称。
// - patterns：模式订阅的唯一名称。
// 返回：全部原回执成立时成功；消息不能充当确认。
func (s *confirmedSubscriptionState) confirm(ctx context.Context, channels, patterns []string) error {
	count := 0
	if len(channels) != 0 {
		if err := s.pubsub.Subscribe(ctx, channels...); err != nil {
			return ErrSubscriptionUnavailable
		}
		if err := s.confirmNames(ctx, "subscribe", s.channels, 0); err != nil {
			return err
		}
		count = len(channels)
	}
	if len(patterns) != 0 {
		if err := s.pubsub.PSubscribe(ctx, patterns...); err != nil {
			return ErrSubscriptionUnavailable
		}
		if err := s.confirmNames(ctx, "psubscribe", s.patterns, count); err != nil {
			return err
		}
	}
	return nil
}

// confirmNames 业务作用：确认单批频道或模式在当前物理连接逐个生效，拒绝串批和重复证据。
// 参数说明：
// - ctx：当前整体确认期限。
// - kind：Redis 回执的确切类型。
// - names：本批声明的频道或模式集合。
// - base：前一批已经确立的订阅总数。
// 返回：本批所有回执均匹配时成功；提前到达的消息尚无完整资格而不交付。
func (s *confirmedSubscriptionState) confirmNames(ctx context.Context, kind string, names map[string]struct{}, base int) error {
	seen := make(map[string]struct{}, len(names))
	for len(seen) < len(names) {
		if err := ctx.Err(); err != nil {
			return err
		}
		frame, err := receiveSubscriptionFrame(ctx, s.pubsub)
		if err != nil {
			return err
		}
		if _, message := frame.(*redis.Message); message {
			continue
		}
		ack, ok := frame.(*redis.Subscription)
		if !ok || ack.Kind != kind || ack.Count != base+len(seen)+1 {
			return ErrSubscriptionProtocol
		}
		if _, ok := names[ack.Channel]; !ok {
			return ErrSubscriptionProtocol
		}
		if _, repeated := seen[ack.Channel]; repeated {
			return ErrSubscriptionProtocol
		}
		seen[ack.Channel] = struct{}{}
	}
	return nil
}

// receiveSubscriptionFrame 业务作用：从原专用 socket 读取协议帧并收敛 SDK 的解析异常。
// 参数说明：
// - ctx：本次实际读取的范围。
// - pubsub：仍属原确认的独占 SDK 订阅。
// 返回：完整帧或固定错误。远端解析材料不进入错误文本，不自动换连接。
func receiveSubscriptionFrame(ctx context.Context, pubsub *redis.PubSub) (frame any, err error) {
	defer func() {
		if recover() != nil {
			frame, err = nil, ErrSubscriptionProtocol
		}
	}()
	frame, err = pubsub.Receive(ctx)
	if err != nil {
		if canceled := ctx.Err(); canceled != nil {
			return nil, canceled
		}
		return nil, ErrSubscriptionUnavailable
	}
	return frame, nil
}

// IsOpen 业务作用：读取当前物理订阅代是否尚可接收业务消息。
// 参数说明: 无。
// 返回：精确会话已确认且尚未观察到关闭或失败时为真。
func (s *ConfirmedSubscription) IsOpen() bool {
	if s == nil || s.state == nil {
		return false
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	return !s.state.stopped
}

// Next 业务作用：在当前真实订阅代读取并核验一条原消息。
// 参数说明：
// - ctx：读取取消及期限；取消可关闭当前代的物理连接，敏感消息不在下一代重放。
// 返回：确切频道、模式和有界原字节。并发读者、失效、协议或容量错误明确报告。
func (s *ConfirmedSubscription) Next(ctx context.Context) (Message, error) {
	if ctx == nil {
		return Message{}, ErrSubscriptionConfig
	}
	if s == nil || s.state == nil {
		return Message{}, ErrSubscriptionClosed
	}
	state := s.state
	state.mu.Lock()
	if state.stopped {
		state.mu.Unlock()
		return Message{}, ErrSubscriptionClosed
	}
	if state.receiving != nil {
		state.mu.Unlock()
		return Message{}, ErrSubscriptionBusy
	}
	if err := ctx.Err(); err != nil {
		state.mu.Unlock()
		return Message{}, err
	}
	// 把唯一实际读取责任登记在关闭门禁内，关停之后不能开启第二个解析器或抢用旧连接。
	reading := make(chan struct{})
	state.receiving = reading
	state.mu.Unlock()
	defer func() {
		state.mu.Lock()
		state.receiving = nil
		close(reading)
		state.mu.Unlock()
	}()
	cancelRead := context.AfterFunc(ctx, s.StopAdmission)
	defer cancelRead()
	frame, err := receiveSubscriptionFrame(ctx, state.pubsub)
	if err != nil {
		s.StopAdmission()
		return Message{}, err
	}
	message, err := state.verifyMessage(frame)
	if err != nil {
		s.StopAdmission()
		return Message{}, err
	}
	if canceled := ctx.Err(); canceled != nil {
		s.StopAdmission()
		return Message{}, canceled
	}
	if !s.IsOpen() {
		return Message{}, ErrSubscriptionClosed
	}
	return message, nil
}

// verifyMessage 业务作用：只交付当前确认身份的原始字节，拒绝错误帧类型、错源与超量负载。
// 参数说明：
// - frame：由原 socket 解出的单条 Redis 帧。
// 返回：独占消息副本或协议、容量错误。
func (s *confirmedSubscriptionState) verifyMessage(frame any) (Message, error) {
	message, ok := frame.(*redis.Message)
	if !ok || message.Channel == "" || !utf8.ValidString(message.Channel) || message.PayloadSlice != nil {
		return Message{}, ErrSubscriptionProtocol
	}
	if message.Pattern != "" {
		if _, ok := s.patterns[message.Pattern]; !ok {
			return Message{}, ErrSubscriptionProtocol
		}
	} else if _, ok := s.channels[message.Channel]; !ok {
		return Message{}, ErrSubscriptionProtocol
	}
	if len(message.Payload) > s.maxBytes {
		return Message{}, ErrSubscriptionPayload
	}
	return Message{
		Channel: message.Channel,
		Pattern: message.Pattern,
		Payload: []byte(message.Payload),
	}, nil
}

// StopAdmission 业务作用：永久撤销当前已确认连接，安排一次真正关闭以唤醒可能阻塞的旧读者。
// 参数说明: 无。
// 返回：无。已开始的读取及关闭继续保留真实退出责任。
func (s *ConfirmedSubscription) StopAdmission() {
	if s == nil || s.state == nil {
		return
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.stopped {
		return
	}
	// 永久关闭证据先发布，再打断原 socket，不依赖调用者本轮等待期限。
	state.stopped = true
	go state.retire(state.wire, state.receiving)
}

// retire 业务作用：先打断原 socket，再等实际读取与 SDK 关闭归还。
// 参数说明：
// - wire：确切的原物理连接。
// - reading：止流时存在的在途读取完成信号，空值表示无在途读取。
// 返回：无。失败保留原错误，不能由下次请求解释成复原。
func (s *confirmedSubscriptionState) retire(wire net.Conn, reading <-chan struct{}) {
	defer close(s.done)
	var failure error
	if wire != nil {
		if err := wire.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			failure = ErrSubscriptionUnavailable
		}
	}
	if err := s.pubsub.Close(); err != nil && !errors.Is(err, redis.ErrClosed) {
		failure = ErrSubscriptionUnavailable
	}
	if reading != nil {
		<-reading
	}
	if err := s.client.Close(); err != nil && !errors.Is(err, redis.ErrClosed) {
		failure = ErrSubscriptionUnavailable
	}
	s.closeErr = failure
}

// Close 业务作用：永久撤销实际订阅并等待接收和连接关闭真实完成。
// 参数说明：
// - ctx：当前观察原会话收尾的期限。
// 返回：实际结束时为 nil 或固定关闭错误；超时不影响独立收尾，可重复观察。
func (s *ConfirmedSubscription) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrSubscriptionConfig
	}
	if s == nil || s.state == nil {
		return nil
	}
	s.StopAdmission()
	select {
	case <-s.state.done:
		return s.state.closeErr
	case <-ctx.Done():
		select {
		case <-s.state.done:
			return s.state.closeErr
		default:
			return ctx.Err()
		}
	}
}
