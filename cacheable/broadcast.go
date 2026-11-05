package cacheable

import (
	"context"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// invalidateChannel 是所有兼容节点共同使用的广播频道。
const invalidateChannel = "cacheable:invalidate"

var (
	publisher      *redis.Client
	broadcastOnce  sync.Once
	broadcastReady = make(chan struct{})
)

// InitBroadcast 业务作用：安装进程级广播发布客户端并启动持续订阅循环。
// 参数说明：
// - redisURL：普通 Redis 连接地址，由宿主提供认证与连接配置。
// 返回：地址解析失败返回错误；首次订阅最多等待五秒，超时仍返回 nil，不代表已经就绪。
// 此全局入口不提供实例化关闭，且一次初始化失败后不能重新安装。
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
	select {
	case <-broadcastReady:
	case <-time.After(5 * time.Second):
	}
	return nil
}

// runSubscriber 业务作用：在专用连接确认订阅后，把合法 JSON 消息应用于本节点全局 L1。
// 参数说明：
// - redisURL：当前订阅连接的地址。
// - onReady：首次订阅确认回调，不表示以后一直保持连接。
// 返回：连接或订阅结束返回错误；非法广播忽略，不中止后续接收。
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
		message, err := DecodeInvalidation([]byte(msg.Payload))
		if err != nil {
			continue
		}
		l1RemoveAny(message.Scene, message.Key)
	}
	// 通道关闭 = 连接断,返回错误触发外层重连。
	return errSubscriberClosed
}

var errSubscriberClosed = &subscriberClosedError{}

type subscriberClosedError struct{}

// Error 业务作用：提供不包含连接地址或凭据的订阅结束说明。
// 参数说明: 无。
// 返回：固定的订阅终止分类文本。
func (*subscriberClosedError) Error() string {
	return "cacheable: pubsub stream closed"
}

// publishInvalidate 业务作用：以共享 JSON 编码向其它节点尽力通知精确缓存身份失效。
// 参数说明：
// - scene：全局 L1 场景原文。
// - key：完整缓存 key 原文。
// 返回：不等待发布确认；未安装、非法身份及网络失败不改变本地操作结果，此入口没有发布容量限制。
func publishInvalidate(scene, key string) {
	if publisher == nil {
		return
	}
	payload, err := EncodeInvalidation(InvalidationMessage{
		Scene: scene,
		Key:   key,
	})
	if err != nil {
		return
	}
	// 后台发布,不阻塞调用方;失败忽略(广播是增强,本地已失效)。
	go func() {
		_ = publisher.Publish(context.Background(), invalidateChannel, payload).Err()
	}()
}
