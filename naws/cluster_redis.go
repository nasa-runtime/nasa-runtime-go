package naws

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisNotifierConfig 声明共享 Stream、分批读取和独立发布队列的边界。
type RedisNotifierConfig struct {
	StreamKey  string        // 共享 stream key(全节点同一个)
	ReadBlock  time.Duration // XREAD BLOCK 时长(>0;0 在 Redis 表示永久阻塞,禁用)
	ReadCount  int64         // 每次 XREAD 最多取多少条(>0)
	MaxLen     int64         // XADD MAXLEN~ 上限(0 = 不裁剪)
	PubBufSize int           // 发布有界 chan 容量
}

// DefaultRedisNotifierConfig 业务作用：提供共享 Stream 的有界发布和分批读取设置。
// 参数说明: 无。
// 返回：可用作宿主配置起点的独立值。
func DefaultRedisNotifierConfig() RedisNotifierConfig {
	return RedisNotifierConfig{
		StreamKey:  "nasa:cluster:events",
		ReadBlock:  5 * time.Second,
		ReadCount:  256,
		MaxLen:     10000,
		PubBufSize: 1024,
	}
}

// RedisNotifier 以独立游标接收共享 Stream，通过有限队列向其它节点广播控制事件。
// 收发任务借用宿主 Redis 客户端，游标确定后断线保留原进度，实际交付仍受 Redis 裁剪及网络影响。
type RedisNotifier struct {
	client redis.UniversalClient
	config RedisNotifierConfig

	mu      sync.Mutex
	pubTx   chan []byte
	closed  bool
	started bool
	cancel  context.CancelFunc
	ctx     context.Context
	wg      sync.WaitGroup

	readerConnected    atomic.Bool
	publisherConnected atomic.Bool
	dropped            atomic.Uint64
	xaddFailed         atomic.Uint64
}

// NewRedisNotifier 业务作用：冻结同一 Redis Stream 的游标、读取方式和有限发布入口。
// 参数说明：
// - client：宿主持有的 Redis 客户端，通知器停止后仍由宿主负责关闭。
// - config：Stream 和收发参数，未提供 StreamKey 或 PubBufSize 时采用默认值。
// 返回：未建立任何网络任务的通知器；空客户端、无限阻塞读取或无效上限时拒绝。
func NewRedisNotifier(client redis.UniversalClient, config RedisNotifierConfig) (*RedisNotifier, error) {
	value := reflect.ValueOf(client)
	if client == nil || value.Kind() == reflect.Pointer && value.IsNil() {
		return nil, errors.New("ws: Redis notifier client is required")
	}
	if config.ReadBlock <= 0 {
		return nil, errors.New("ws: RedisNotifierConfig.ReadBlock must be > 0 (0 = block forever)")
	}
	if config.ReadCount <= 0 {
		return nil, errors.New("ws: RedisNotifierConfig.ReadCount must be > 0")
	}
	if config.MaxLen < 0 {
		return nil, errors.New("ws: RedisNotifierConfig.MaxLen must be >= 0")
	}
	if config.PubBufSize <= 0 {
		config.PubBufSize = 1024
	}
	if config.StreamKey == "" {
		config.StreamKey = "nasa:cluster:events"
	}
	return &RedisNotifier{
		client: client,
		config: config,
	}, nil
}

// Dropped 业务作用：观察未取得发布队列资格的次数。
// 参数说明: 无。
// 返回：队列满或未开放导致的同步拒绝数。
func (n *RedisNotifier) Dropped() uint64 {
	return n.dropped.Load()
}

// XaddFailed 业务作用：区分排队后实际发送未确认与同步队列拒绝。
// 参数说明: 无。
// 返回：非关停取消的 Redis 写失败累计次数。
func (n *RedisNotifier) XaddFailed() uint64 {
	return n.xaddFailed.Load()
}

// Healthy 业务作用：从双方任务最近的实际 Redis 操作观察广播通道健康。
// 参数说明: 无。
// 返回：同一通知器仍在运行且读写两侧最近都取得成功证据时为 true。
func (n *RedisNotifier) Healthy() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.started && !n.closed && n.ctx.Err() == nil && n.readerConnected.Load() && n.publisherConnected.Load()
}

// Start 业务作用：登记唯一的读写任务，读侧取得实际起始游标后再发布准备证据。
// 参数说明：
// - parent：宿主集群的取消范围。
// - onMessage：逐条接收 Stream 已读取原文的同步回调。
// 返回：已经取得首轮游标且仍有启动资格时成功；取消、关闭及重复启动时拒绝。
func (n *RedisNotifier) Start(parent context.Context, onMessage OnMessageFunc) error {
	if parent == nil || onMessage == nil {
		return &StartError{
			Kind: StartNotReady,
			Msg:  "redis notifier requires a parent and receiver",
		}
	}
	ctx, cancel := context.WithCancel(parent)
	n.mu.Lock()
	if n.closed || ctx.Err() != nil {
		// 已关停的通知器是终态，迟到的启动不能重新取得收发资格。
		n.mu.Unlock()
		cancel()
		return &StartError{
			Kind: StartNotReady,
			Msg:  "redis notifier is stopped",
		}
	}
	if n.started {
		n.mu.Unlock()
		cancel()
		return &StartError{Kind: StartAlreadyStarted}
	}
	// 启动先登记读写责任，再公布可用队列；同步停机不会越过尚未启动的实际任务。
	n.ctx, n.cancel = ctx, cancel
	n.started = true
	n.pubTx = make(chan []byte, n.config.PubBufSize)
	tx := n.pubTx
	n.wg.Add(2)
	n.mu.Unlock()
	ready := make(chan struct{})
	go n.publishLoop(tx)
	go n.readLoop(onMessage, ready)
	select {
	case <-ready:
		n.mu.Lock()
		defer n.mu.Unlock()
		if !n.closed && ctx.Err() == nil {
			return nil
		}
	case <-ctx.Done():
	}
	return &StartError{
		Kind: StartNotReady,
		Msg:  "redis reader stopped before ready",
	}
}

// publishLoop 业务作用：从有限队列向同一 Stream 投递，并维持写侧观察与实际退出责任。
// 参数说明：
// - tx：当前生命周期唯一的发布队列。
// 返回：无返回值，关停后尽力排空先前接管的入队事件再结束。
func (n *RedisNotifier) publishLoop(tx <-chan []byte) {
	defer n.wg.Done()
	defer n.publisherConnected.Store(false)
	probe := time.NewTimer(0)
	defer probe.Stop()
	for {
		if n.ctx.Err() != nil {
			// 即使仅父范围取消，也先封闭入队门禁再排空，以免回执发给已经退出的发布任务。
			n.Shutdown()
			n.drainRemaining(tx)
			return
		}
		select {
		case <-n.ctx.Done():
		case payload := <-tx:
			n.xadd(n.ctx, payload)
		case <-probe.C:
			n.probePublisher()
			probe.Reset(time.Second)
		}
	}
}

// probePublisher 业务作用：在队列空闲时也观察写任务使用的实际 Redis 连接。
// 参数说明: 无。
// 返回：无返回值。成功更新写侧健康，失败清除原观察；不向广播流写入探针事件。
func (n *RedisNotifier) probePublisher() {
	ctx, cancel := context.WithTimeout(n.ctx, time.Second)
	defer cancel()
	n.publisherConnected.Store(n.client.Ping(ctx).Err() == nil)
}

// xadd 业务作用：发布一个已接管事件，并更新当前写侧真实结果。
// 参数说明：
// - ctx：正常发布或关停前有界排空的范围。
// - payload：已经由当前队列持有的原文字节。
// 返回：无返回值。实际写命令失败且非取消时计数；未确认不证明 Redis 没有执行命令。
func (n *RedisNotifier) xadd(ctx context.Context, payload []byte) {
	args := &redis.XAddArgs{
		Stream: n.config.StreamKey,
		Values: map[string]any{"d": payload},
	}
	if n.config.MaxLen > 0 {
		args.MaxLen = n.config.MaxLen
		args.Approx = true // MAXLEN ~(近似裁剪,效率更高)
	}
	err := n.client.XAdd(ctx, args).Err()
	n.publisherConnected.Store(err == nil)
	if err != nil {
		if ctx.Err() != nil {
			return // 被取消(shutdown):不计失败
		}
		n.xaddFailed.Add(1) // 入队后写 Redis 失败 → 这条消息丢失
	}
}

// drainRemaining 业务作用：在同步退出入队后尽力发送已经接管的缓冲事件。
// 参数说明：
// - tx：已经不再允许新增的唯一发布队列。
// 返回：无返回值。发送使用同一独立的有限范围，等待结束不能保证 Redis 最终交付。
func (n *RedisNotifier) drainRemaining(tx <-chan []byte) {
	// 正常上下文已经撤销，关停缓冲共用短期限使旧责任有机会完成。
	drainCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		select {
		case payload := <-tx:
			n.xadd(drainCtx, payload)
		default:
			return // 缓冲已空
		}
	}
}

// readLoop 业务作用：用独立 Stream 游标持续读取本节点接收的新增事件，异常后沿同一位置续读。
// 参数说明：
// - onMessage：同步交付已读取的原文字节。
// - ready：第一次获得真实游标后关闭的准备通知。
// 返回：无返回值。停止后不再接管读取，已进入的回调必须实际结束。
func (n *RedisNotifier) readLoop(onMessage OnMessageFunc, ready chan<- struct{}) {
	defer n.wg.Done()
	defer n.readerConnected.Store(false)
	var cursor string
	for n.ctx.Err() == nil {
		if cursor == "" {
			id, err := n.resolveStartID()
			if err != nil {
				// 尚无实际历史边界，查询失败后只能重试，不能从流的开头重放旧消息。
				if !n.sleepCancelable(time.Second) {
					return
				}
				continue
			}
			cursor = id
			n.readerConnected.Store(true)
			close(ready)
		}
		streams, err := n.client.XRead(n.ctx, &redis.XReadArgs{
			Streams: []string{n.config.StreamKey, cursor},
			Count:   n.config.ReadCount,
			Block:   n.config.ReadBlock,
		}).Result()
		if n.ctx.Err() != nil {
			return
		}
		if errors.Is(err, redis.Nil) {
			// 空结果仍是读侧正常响应。短暂退避让没有实际阻塞的后端也不会空转。
			n.readerConnected.Store(true)
			if !n.sleepCancelable(20 * time.Millisecond) {
				return
			}
			continue
		}
		if err != nil {
			// 连接异常立即撤销读侧证据，恢复后沿最后实际读取的记录继续。
			n.readerConnected.Store(false)
			if !n.sleepCancelable(time.Second) {
				return
			}
			continue
		}
		n.readerConnected.Store(true)
		for _, stream := range streams {
			for _, msg := range stream.Messages {
				if n.ctx.Err() != nil {
					// 停机后的余下记录不再交给应用，已经进入的同步回调仍占用排干责任。
					return
				}
				cursor = msg.ID
				if payload := redisFieldBytes(msg.Values["d"]); len(payload) > 0 {
					onMessage(payload)
				}
			}
		}
	}
}

// resolveStartID 业务作用：从 Redis 读取广播起点，从而只接收当前实例加入后的新事件。
// 参数说明: 无。
// 返回：末条记录 ID，已确认流为空时为零游标；读取失败时没有可用起点。
func (n *RedisNotifier) resolveStartID() (string, error) {
	msgs, err := n.client.XRevRangeN(n.ctx, n.config.StreamKey, "+", "-", 1).Result()
	if err != nil {
		return "", err
	}
	if len(msgs) == 0 {
		return "0-0", nil
	}
	return msgs[0].ID, nil
}

// sleepCancelable 业务作用：限制连接失败的重试频率，停机可提前结束退避。
// 参数说明：
// - d：本轮退避时间。
// 返回：到达下一次尝试时为 true；原范围撤销时为 false。
func (n *RedisNotifier) sleepCancelable(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-n.ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// Publish 业务作用：在有限通道中接管自己的原文副本，与停机在线性顺序中裁决。
// 参数说明：
// - payload：待广播的原始字节，在本调用返回前保持稳定。
// 返回：排队成功、容量已满或入口已关闭，不等待远端确认。
func (n *RedisNotifier) Publish(payload []byte) PublishOutcome {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed || n.pubTx == nil || n.ctx.Err() != nil {
		n.dropped.Add(1)
		return PublishClosed
	}
	if len(n.pubTx) == cap(n.pubTx) {
		n.dropped.Add(1)
		return PublishFull
	}
	// 所有发送者持有同一锁，读取只能释放空间，因此复制完成后立即入队并与关闭保持原顺序。
	n.pubTx <- slices.Clone(payload)
	return PublishQueued
}

// Shutdown 业务作用：先永久撤销同步发布资格，再通知原任务退出读取和发布。
// 参数说明: 无。
// 返回：无返回值。重复调用不会启动任务，实际退出由 Wait 观察。
func (n *RedisNotifier) Shutdown() {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	// 同一门禁撤销启动和发布；写任务之后只能处理此前已经接管的消息。
	n.closed = true
	cancel := n.cancel
	n.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Wait 业务作用：观察当前已登记的广播读写任务及实际同步回调退出。
// 参数说明: 无。
// 返回：没有已启动任务或原任务全部退出后返回，不改变宿主 Redis 客户端。
func (n *RedisNotifier) Wait() {
	n.mu.Lock()
	started := n.started
	n.mu.Unlock()
	if started {
		n.wg.Wait()
	}
}

// redisFieldBytes 业务作用：按 Redis 消息中的实际可用表示交付原始协议字节。
// 参数说明：
// - v：Stream 的单个字段值。
// 返回：字符串或字节形式的原文，其它类型无可用正文。
func redisFieldBytes(v any) []byte {
	switch x := v.(type) {
	case string:
		return []byte(x)
	case []byte:
		return x
	default:
		return nil
	}
}
