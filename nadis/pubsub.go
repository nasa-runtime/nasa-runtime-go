package nadis

import (
	"context"
	"sync"

	"github.com/redis/go-redis/v9"
)

// Message 是收到的一条 Pub/Sub 消息。
type Message struct {
	// Channel 实际命中的频道名（模式订阅时是被匹配到的具体频道，而非模式本身）。
	Channel string
	// Pattern 命中的模式（仅 PSubscribe 时非空；普通 Subscribe 为空）。
	Pattern string
	// Payload 保留原始字节，调用方根据实际业务编码解释。
	Payload []byte
}

// String 业务作用：供文字协议调用方读取同一消息字节。
// 参数说明: 无。
// 返回：原字节的字符串表示，由调用方决定编码是否合法。
func (m Message) String() string {
	return string(m.Payload)
}

// Subscription 是订阅句柄：持有 go-redis 的 *redis.PubSub 专用连接 + 一条出站消息 channel。
//
// 兼容消息队列由 SDK 管理重连，逐频道确认或失效观察使用 ConfirmedSubscription。
type Subscription struct {
	ps   *redis.PubSub
	src  <-chan *redis.Message // go-redis 高层消息源（Channel() 返回，Close 后自动关闭）
	out  chan Message
	stop chan struct{}

	closeOnce sync.Once
	wg        sync.WaitGroup
	closeErr  error
}

// Messages 业务作用：交付同一兼容订阅的实际消息队列。
// 参数说明: 无。
// 返回：只读通道，关闭并排干转发后结束。
func (s *Subscription) Messages() <-chan Message {
	return s.out
}

// Close 业务作用：先撤销消息转发，再关闭独占 SDK 订阅并等待本地转发退出。
// 参数说明: 无。
// 返回：原关闭结论；未消费的满队列不会阻止实际退出。
func (s *Subscription) Close() error {
	s.closeOnce.Do(func() {
		// 先撤销输出责任，避免无人消费已满队列时关闭等待转发永远结束。
		close(s.stop)
		s.closeErr = s.ps.Close()
		s.wg.Wait()
		close(s.out)
	})
	return s.closeErr
}

// Subscribe 业务作用：使用兼容队列接收配置的 Redis 普通频道。
// 参数说明：
// - ctx：构造订阅时的请求范围。
// - client：宿主持有的 Redis 客户端。
// - channels：普通频道名称。
// 返回：由 SDK 负责重连的消息队列；需要完整逐频道证据时使用 OpenConfirmedSubscription。
func Subscribe(ctx context.Context, client redis.UniversalClient, channels ...string) (*Subscription, error) {
	ps := client.Subscribe(ctx, channels...)
	return finishSubscribe(ctx, ps)
}

// PSubscribe 业务作用：使用兼容队列接收 Redis 匹配模式的消息。
// 参数说明：
// - ctx：构造订阅时的请求范围。
// - client：宿主持有的 Redis 客户端。
// - patterns：交由 Redis 匹配的原模式。
// 返回：由 SDK 负责重连的消息队列，消息保留服务端报告的具体频道与模式。
func PSubscribe(ctx context.Context, client redis.UniversalClient, patterns ...string) (*Subscription, error) {
	ps := client.PSubscribe(ctx, patterns...)
	return finishSubscribe(ctx, ps)
}

// finishSubscribe 业务作用：启动兼容订阅队列的原转发责任。
// 参数说明：
// - ctx：构造订阅时的范围。
// - ps：本队列拥有的 SDK 专用订阅。
// 返回：允许 SDK 重连的队列，原接口不将 Ping 写入等同于完整订阅确认。
func finishSubscribe(ctx context.Context, ps *redis.PubSub) (*Subscription, error) {
	src := ps.Channel()
	_ = ps.Ping(ctx)
	sub := &Subscription{
		ps:   ps,
		src:  src,
		out:  make(chan Message, 64),
		stop: make(chan struct{}),
	}
	sub.wg.Add(1)
	go sub.pump()
	return sub, nil
}

// pump 业务作用：将原 SDK 消息转换为向业务交付的独立字节，关闭时可中断队列背压。
// 参数说明: 无。
// 返回：无。收到止流或 SDK 队列退出后归还转发责任。
func (s *Subscription) pump() {
	defer s.wg.Done()
	for {
		select {
		case <-s.stop:
			return
		case msg, ok := <-s.src:
			if !ok {
				return
			}
			message := Message{
				Channel: msg.Channel,
				Pattern: msg.Pattern,
				Payload: []byte(msg.Payload),
			}
			select {
			case <-s.stop:
				return
			case s.out <- message:
			}
		}
	}
}

// Publish 业务作用：将原消息发往确定频道并保留所到节点答复。
// 参数说明：
// - ctx：发布命令范围。
// - client：宿主持有的 Redis。
// - channel：确切发布频道。
// - payload：交给 SDK 编码的原字节或其它 Redis 参数。
// 返回：原节点报告的订阅者数量或发布错误，Cluster 数量仅代表接收命令的节点视角。
func Publish(ctx context.Context, client redis.UniversalClient, channel string, payload any) (int64, error) {
	n, err := client.Publish(ctx, channel, payload).Result()
	if err != nil {
		return 0, wrapRedis(err, "发布到频道 %s 失败", channel)
	}
	return n, nil
}
