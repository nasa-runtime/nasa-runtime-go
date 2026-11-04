// ============================================================================
// ws/cluster_redis.go —— Redis Stream transport(Notifier 的 go-redis 实现)。
// 对照 Rust ws/src/cluster/redis_notifier.rs。
//
// 全广播 fanout 语义:所有节点共享同一 stream key,各自独立游标(不重放历史、不用
// consumer group——那是负载均衡,不适合 fanout)。
//   - 发布:独立 goroutine + 有界 chan → XADD MAXLEN~(不在连接读 goroutine 里同步等 Redis)。
//   - 接收:独立 goroutine,XREAD BLOCK 循环,解出 "d" 字段交给 onMessage。
//
// 投递语义:**at-most-once**——XADD 失败 / 发布队列满 / 重连窗口内的消息可能丢失。
//
// 【Rust→Go 映射】
//   - tokio::spawn 两个 task → 两个 goroutine,WaitGroup 跟踪供 graceful join。
//   - CancellationToken → context.Context;XREAD BLOCK 的取消用 go-redis 的 ctx 传递
//     (ctx.Done() 时 XRead 返回 context.Canceled,立即退出,不必等满 read_block_ms)。
//   - oneshot ready → chan error(reader 定好起始游标后发 nil;就绪前退出发非 nil)。
//   - **游标只解析一次**(首连);重连时保留 lastID 续读,不跳过断连期间消息、不退化 0-0 重放。
// ============================================================================

package naws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisNotifierConfig RedisNotifier 配置。对照 Rust RedisNotifierConfig。
type RedisNotifierConfig struct {
	StreamKey  string        // 共享 stream key(全节点同一个)
	ReadBlock  time.Duration // XREAD BLOCK 时长(>0;0 在 Redis 表示永久阻塞,禁用)
	ReadCount  int64         // 每次 XREAD 最多取多少条(>0)
	MaxLen     int64         // XADD MAXLEN~ 上限(0 = 不裁剪)
	PubBufSize int           // 发布有界 chan 容量
}

// DefaultRedisNotifierConfig 默认配置(对照 Rust Default)。
func DefaultRedisNotifierConfig() RedisNotifierConfig {
	return RedisNotifierConfig{
		StreamKey:  "nasa:cluster:events",
		ReadBlock:  5 * time.Second,
		ReadCount:  256,
		MaxLen:     10000,
		PubBufSize: 1024,
	}
}

// RedisNotifier Redis Stream transport。对照 Rust struct RedisNotifier。
// 直接复用传入的 go-redis 客户端(单机 *redis.Client 或集群,均满足 UniversalClient)。
type RedisNotifier struct {
	client redis.UniversalClient
	config RedisNotifierConfig

	// 【send-on-closed-channel panic 修复·对照本仓库 client.go:402-417 的成熟做法】
	// pubTx **从不 close**(close 后并发 Publish 的 send 会 panic,select 的 default 救不了已 ready 的
	// send-on-closed);改用 done channel 通知 publisher 排空退出。closed(mu 保护)供 Publish 早退。
	mu     sync.Mutex
	pubTx  chan []byte   // 发布有界 chan;**永不 close**(用 done 收尾)
	done   chan struct{} // Shutdown 时 close,通知 publisher 排空剩余 pubTx 后退出
	closed bool          // Shutdown 置位(mu 保护);Publish 据此早退,不再向队列发送

	started atomic.Bool // 单次启动门禁:重复 Start 不再生成第二套 reader/publisher

	dropped    atomic.Uint64 // 入队前丢弃(队列满/已关闭)
	xaddFailed atomic.Uint64 // 入队后 XADD 写失败丢弃

	cancel context.CancelFunc
	ctx    context.Context
	wg     sync.WaitGroup // reader + publisher 后台 goroutine,graceful join
}

// NewRedisNotifier 构造。启动期配置校验:ReadBlock<=0(0 在 Redis = 永久阻塞)、ReadCount<=0、
// MaxLen<0 → 拒绝。对照 Rust RedisNotifier::new。
func NewRedisNotifier(client redis.UniversalClient, config RedisNotifierConfig) (*RedisNotifier, error) {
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
	return &RedisNotifier{client: client, config: config}, nil
}

// Dropped 累计发布丢弃数(入队前:队列满/已关闭)。
func (n *RedisNotifier) Dropped() uint64 { return n.dropped.Load() }

// XaddFailed 累计 XADD 写失败丢弃数(入队后写 Redis 失败)。
func (n *RedisNotifier) XaddFailed() uint64 { return n.xaddFailed.Load() }

// Start 启动收发;reader 定好起始游标后返回 nil(就绪),否则返回 *StartError。对照 Rust start。
// parent 为 Cluster 的 ctx:Cluster.Shutdown → cancel → 本实现的 ctx 也随之取消(双保险:
// 本实现自己也建子 ctx,Shutdown() 会 cancel 它)。
func (n *RedisNotifier) Start(parent context.Context, onMessage OnMessageFunc) error {
	// 单次启动门禁:重复 Start 返回 AlreadyStarted。
	if !n.started.CompareAndSwap(false, true) {
		return &StartError{Kind: StartAlreadyStarted}
	}
	n.ctx, n.cancel = context.WithCancel(parent)

	// 发布有界 chan + done 收尾信号(pubTx 永不 close,见结构体字段说明)。
	n.mu.Lock()
	n.pubTx = make(chan []byte, n.config.PubBufSize)
	n.done = make(chan struct{})
	tx := n.pubTx
	n.mu.Unlock()

	// reader 就绪信号:定好起始游标后发 nil;就绪前退出发非 nil(不"假就绪")。
	ready := make(chan error, 1)

	// ── 发布 goroutine:有界 chan → XADD;XADD 失败计数(at-most-once,不重试该条)──
	n.wg.Add(1)
	go n.publishLoop(tx)

	// ── 接收 goroutine:解析一次起始游标,XREAD BLOCK 循环;断开重连;ctx 取消退出 ──
	n.wg.Add(1)
	go n.readLoop(onMessage, ready)

	// 等就绪(或失败/取消)。
	select {
	case err := <-ready:
		return err
	case <-n.ctx.Done():
		return &StartError{Kind: StartNotReady, Msg: "redis reader stopped before ready"}
	}
}

// publishLoop 发布循环:从有界 chan 取 payload → XADD MAXLEN~。对照 Rust 发布任务。
// 【panic 修复·对照 client.go:404 clientWriterLoop】select 在 n.done 与 n.pubTx 之间二选一
// (pubTx 永不 close,故不再有 recv ok=false 分支);done 触发后排空缓冲里剩余的已入队事件再退。
func (n *RedisNotifier) publishLoop(tx <-chan []byte) {
	defer n.wg.Done()
	for {
		select {
		case <-n.done:
			// Shutdown:best-effort 排空缓冲里剩余的已入队事件再退(对齐任务要求的"排空")。
			n.drainRemaining(tx)
			return
		case payload := <-tx:
			// 正常路径:XADD 用 n.ctx,shutdown 取消时该写立即失败、计入 xaddFailed(at-most-once)。
			n.xadd(n.ctx, payload)
		}
	}
}

// xadd 写一条 XADD MAXLEN~;失败(非取消)计入 xaddFailed(at-most-once,不重试该条)。
func (n *RedisNotifier) xadd(ctx context.Context, payload []byte) {
	args := &redis.XAddArgs{
		Stream: n.config.StreamKey,
		Values: map[string]any{"d": payload},
	}
	if n.config.MaxLen > 0 {
		args.MaxLen = n.config.MaxLen
		args.Approx = true // MAXLEN ~(近似裁剪,效率更高)
	}
	if err := n.client.XAdd(ctx, args).Err(); err != nil {
		if ctx.Err() != nil {
			return // 被取消(shutdown):不计失败
		}
		n.xaddFailed.Add(1) // 入队后写 Redis 失败 → 这条消息丢失
	}
}

// drainRemaining Shutdown 后排空缓冲里剩余的已入队事件:非阻塞逐条取出再 XADD,取完即返回。
// 排空用一个独立的有界 context(不用已被 Shutdown cancel 的 n.ctx,否则 XADD 会立即失败发不出),
// 给一个保守上限避免 Redis 卡死时拖住 graceful;总耗时再受 Wait 的调用方 deadline 约束。
func (n *RedisNotifier) drainRemaining(tx <-chan []byte) {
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

// readLoop 接收循环。游标只解析一次(首连);重连保留 lastID 续读,不跳过断连期间消息。
// 对照 Rust 接收任务。
func (n *RedisNotifier) readLoop(onMessage OnMessageFunc, ready chan<- error) {
	defer n.wg.Done()
	var (
		lastID    string // 游标:只解析一次,跨重连保留(防 $ 漏窗 / 防 0-0 重放)
		haveID    bool
		readyOnce sync.Once
	)
	signalReady := func() { readyOnce.Do(func() { ready <- nil }) }

	for {
		if n.ctx.Err() != nil {
			return
		}
		// 游标只解析一次(首连):取流末尾 id(XREVRANGE COUNT 1),之后只读更新的消息。
		if !haveID {
			id, err := n.resolveStartID()
			if err != nil {
				if n.ctx.Err() != nil {
					return
				}
				// 游标查询失败:重连重试,**不**退化成 0-0 重放整条流。
				if !n.sleepCancelable(time.Second) {
					return
				}
				continue
			}
			lastID = id
			haveID = true
		}
		// 起始游标已定(= 当前流末尾)→ 触发 ready;此后 id>cursor 的新消息必被读到,不丢。
		signalReady()

		cursor := lastID
		for {
			if n.ctx.Err() != nil {
				return
			}
			// XREAD BLOCK:go-redis 用 Block 时长 + ctx;ctx 取消时立即返回(不必等满 ReadBlock)。
			res, err := n.client.XRead(n.ctx, &redis.XReadArgs{
				Streams: []string{n.config.StreamKey, cursor},
				Count:   n.config.ReadCount,
				Block:   n.config.ReadBlock,
			}).Result()
			if err != nil {
				if n.ctx.Err() != nil {
					return
				}
				if errors.Is(err, redis.Nil) {
					// BLOCK 超时无新消息:正常,继续读(游标不变)。
					// 兜底:某些后端(如 miniredis)不真正阻塞、立即返回 Nil——加一小段可取消退避,
					// 避免热自旋(真实 Redis 会阻塞满 ReadBlock,这里几乎不触发)。
					if !n.sleepCancelable(20 * time.Millisecond) {
						return
					}
					continue
				}
				// 连接异常 → 跳出内层重连(保留 lastID 续读)。
				break
			}
			for _, stream := range res {
				for _, msg := range stream.Messages {
					cursor = msg.ID // 始终推进为具体 id,无 $ 漏窗
					lastID = cursor // 跨重连保留
					if d, ok := msg.Values["d"]; ok {
						b := redisFieldBytes(d)
						if len(b) > 0 {
							onMessage(b)
						}
					}
				}
			}
		}
		// 重连前退避:ctx 取消时立即退出。
		if !n.sleepCancelable(time.Second) {
			return
		}
	}
}

// resolveStartID 解析起始游标:取流末尾 id(XREVRANGE + COUNT 1);流为空 → "0-0"。
// 查询出错 → 返回 err(调用方重连重试,绝不退化成 0-0 重放)。对照 Rust resolve_start_id。
func (n *RedisNotifier) resolveStartID() (string, error) {
	msgs, err := n.client.XRevRangeN(n.ctx, n.config.StreamKey, "+", "-", 1).Result()
	if err != nil {
		return "", err
	}
	if len(msgs) == 0 {
		return "0-0", nil // 流为空(无历史,等价于只读新)
	}
	return msgs[0].ID, nil
}

// sleepCancelable 睡 d,期间 ctx 取消则立即返回 false(已取消),否则返回 true。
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

// Publish 入有界发布 chan,返回结果。对照 Rust publish。
// 【panic 修复】先在 mu 内查 closed 早退;随后向 pubTx 做非阻塞 send——因 pubTx **永不 close**,
// 此 send 永远安全(不会撞 send-on-closed-channel panic)。注意:非阻塞 select-default,
// 不在持 mu 时阻塞发送,避免与 publisher/Shutdown 形成死锁。
func (n *RedisNotifier) Publish(payload []byte) PublishOutcome {
	n.mu.Lock()
	if n.closed || n.pubTx == nil {
		n.mu.Unlock()
		n.dropped.Add(1)
		return PublishClosed // 未 start / 已 shutdown
	}
	tx := n.pubTx
	n.mu.Unlock()
	// 非阻塞入队(try_send 语义):满则丢(at-most-once),不阻塞 fan-out 热路径。pubTx 永不 close → send 永远安全。
	select {
	case tx <- payload:
		return PublishQueued
	default:
		n.dropped.Add(1)
		return PublishFull
	}
}

// Shutdown 停收发:cancel(打断 XREAD BLOCK / sleep / 正常路径的 XADD)+ close(done) 通知
// publisher 排空退出。对照 Rust shutdown。
// 【panic 修复】**不再 close(pubTx)**(避免并发 Publish 的 send-on-closed panic),改 close(done);
// closed 标志位 + done 的 close 均幂等(closed 守卫防重复 close(done) 自身 panic)。
func (n *RedisNotifier) Shutdown() {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return // 幂等:已关闭
	}
	n.closed = true // Publish 据此早退;pubTx 不置 nil(publisher 仍要排空它),不 close
	if n.done != nil {
		close(n.done) // 通知 publisher 排空剩余 pubTx 后退出(等价 Rust drop 发送端 → recv None)
	}
	n.mu.Unlock()
	if n.cancel != nil {
		n.cancel() // 立即打断 reader 的 XREAD BLOCK / sleep(publisher 的排空用独立 ctx,不受此影响)
	}
}

// Wait 等 reader + publisher goroutine 退出(graceful join)。对照 Rust task_tracker().wait()。
func (n *RedisNotifier) Wait() { n.wg.Wait() }

// redisFieldBytes 把 XMessage 的字段值(go-redis 返回 string)转成字节。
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
