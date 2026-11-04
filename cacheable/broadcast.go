// ============================================================================
// broadcast.go —— 跨节点 L1 失效广播(Redis pub/sub)
// 对照 Rust cacheable/src/lib.rs 的 B 步(init_broadcast / run_subscriber / publish_invalidate)。
//
// 思路(对标 Java Cacheable cacheType=BOTH 的本地缓存失效广播):
//
//	写节点 Invalidate 时,除删本地 L1 + 删 L2,还 PUBLISH 一条 "scene|key" 到固定频道;
//	每个节点启动时 spawn 一个订阅 goroutine,收到广播就删本节点 L1。
//	这样某节点改了数据,所有节点的 L1 都被清,而不是只清写节点自己的。
//
// 注:用【专用的普通 redis 连接】做 pub/sub(SUBSCRIBE 会独占连接,不能复用 CacheLayer 的命令连接)。
// Go 用包级 var + sync.Once(对照 Rust 的 OnceLock + tokio::spawn 常驻任务)。
// ============================================================================
package cacheable

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// invalidateChannel 失效广播频道名(所有节点订阅同一个)。对照 Rust INVALIDATE_CHANNEL。
const invalidateChannel = "cacheable:invalidate"

// ── 发布端(对照 Rust static PUBLISHER)──
// 发布用一个 *redis.Client;InitBroadcast 时建好存这。pub/sub 用单节点连接即可
// (Redis Cluster 会把普通 PUBLISH 跨节点传播给所有订阅者)。
var (
	publisher     *redis.Client
	broadcastOnce sync.Once
	// broadcastReady 在首个订阅【确认生效】后关闭,用于 InitBroadcast 等待广播就绪。
	// 【为什么必须等订阅确认】Redis pub/sub 不排队:若 PUBLISH 早于 SUBSCRIBE 在服务端生效,
	// 该消息会被永久丢弃(再长的轮询也收不到)。故 InitBroadcast 须在订阅确认后才返回,
	// 保证返回后任何 PUBLISH 都能被本进程订阅端收到。
	broadcastReady = make(chan struct{})
)

// InitBroadcast 初始化失效广播:建发布连接 + spawn 订阅 goroutine(对照 Rust init_broadcast)。
// ★ main 启动时调一次。redisURL = 普通 redis 连接串(如 "redis://host:port")。
// 失败上抛 —— 建议 main 降级处理(广播是增强,挂了不该让启动崩)。
//
// sync.Once 保证只初始化一次(重复调用忽略,对标 Rust OnceLock::set)。
func InitBroadcast(redisURL string) error {
	var initErr error
	broadcastOnce.Do(func() {
		opt, err := redis.ParseURL(redisURL)
		if err != nil {
			initErr = err
			return
		}
		// 发布端:一个普通 client。
		publisher = redis.NewClient(opt)

		// 订阅端:独立 goroutine 常驻循环收消息;断线则 3s 后重连(对照 Rust loop + sleep 重连)。
		// firstReady 只在首个订阅确认生效时关闭 broadcastReady 一次(用局部 flag 防重复 close panic)。
		go func() {
			firstReady := true
			markReady := func() {
				if firstReady {
					close(broadcastReady)
					firstReady = false
				}
			}
			for {
				if err := runSubscriber(redisURL, markReady); err != nil {
					time.Sleep(3 * time.Second)
				}
			}
		}()
	})
	if initErr != nil {
		return initErr
	}
	// 等首个订阅确认生效(最多 5s)再返回,保证广播就绪;超时也返回(降级为暂不可靠广播,
	// 由重连 goroutine 兜底)——避免启动被一个挂掉的 redis 永久卡住。
	select {
	case <-broadcastReady:
	case <-time.After(5 * time.Second):
	}
	return nil
}

// runSubscriber 订阅循环:SUBSCRIBE 频道 → 确认订阅生效(onReady)→ 每收一条 "scene|key" → 删本节点 L1。
// 正常不返回(除非连接断,返回非 nil 触发外层重连)。对照 Rust run_subscriber。
func runSubscriber(redisURL string, onReady func()) error {
	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		return err
	}
	client := redis.NewClient(opt)
	defer client.Close()

	ctx := context.Background()
	sub := client.Subscribe(ctx, invalidateChannel)
	defer sub.Close()

	// 先用 Receive 阻塞等服务端回 *Subscription 确认,确保订阅真正生效后再消费;
	// 之后此连接的后续消息由 Channel() 的内部 goroutine 接管。确认后才标记广播就绪。
	if _, err := sub.Receive(ctx); err != nil {
		return err
	}
	onReady()

	ch := sub.Channel()
	for msg := range ch {
		// payload 形如 "scene|key";split 一次。
		scene, key, ok := strings.Cut(msg.Payload, "|")
		if !ok {
			continue // 非法载荷,跳过
		}
		// 删【本节点】L1(非泛型,按 scene+key)。对照 Rust local_cache::remove_any。
		l1RemoveAny(scene, key)
	}
	// 通道关闭 = 连接断,返回错误触发外层重连。
	return errSubscriberClosed
}

// errSubscriberClosed 订阅流结束(连接断)。
var errSubscriberClosed = &subscriberClosedError{}

type subscriberClosedError struct{}

func (*subscriberClosedError) Error() string { return "cacheable: pubsub 流结束(连接断开)" }

// publishInvalidate 发布一条失效广播(fire-and-forget:发布失败不影响写操作,仅本地已失效)。
// 未调 InitBroadcast(没注入发布连接)则跳过 —— 退化为仅本地失效。对照 Rust publish_invalidate。
func publishInvalidate(scene, key string) {
	if publisher == nil {
		return
	}
	payload := scene + "|" + key
	// 后台发布,不阻塞调用方;失败忽略(广播是增强,本地已失效)。
	go func() {
		_ = publisher.Publish(context.Background(), invalidateChannel, payload).Err()
	}()
}
