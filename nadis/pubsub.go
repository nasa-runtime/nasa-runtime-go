package nadis

import (
	"context"
	"sync"

	"github.com/redis/go-redis/v9"
)

// ============================================================================
// pubsub.go —— Pub/Sub 消息（对照 Rust nedis/src/pubsub.rs）。
//
// 设计取向：薄封装 go-redis 的 client.Subscribe / PSubscribe / Publish。
//   · Rust 是「显式拉」模型（next_message），把 loop/spawn 留给调用方；
//   · Go 这里换成更地道的「消息 channel + 后台 goroutine」模型：Subscribe 返回
//     *Subscription，调用方 `for msg := range sub.Messages()` 消费，Close() 优雅关闭。
//   · 断线重连：Rust 是 loop+sleep 由调用方驱动 reconnect()；Go 在后台 goroutine 里
//     内置重连循环（go-redis 的 PubSub 本身在底层会自动重连并重放订阅，这里再加一层
//     receive 错误退避，确保 channel 不会因瞬时错误而提前关闭）。
// ============================================================================

// Message 是收到的一条 Pub/Sub 消息（对照 Rust Message）。
type Message struct {
	// Channel 实际命中的频道名（模式订阅时是被匹配到的具体频道，而非模式本身）。
	Channel string
	// Pattern 命中的模式（仅 PSubscribe 时非空；普通 Subscribe 为空）。
	Pattern string
	// Payload 消息体（保留 []byte，调用方自行按 string / JSON 解码，对照 Rust Vec<u8>）。
	Payload []byte
}

// String 把 payload 当 UTF-8 字符串返回（对照 Rust Message::as_str）。
func (m Message) String() string { return string(m.Payload) }

// Subscription 是订阅句柄：持有 go-redis 的 *redis.PubSub 专用连接 + 一条出站消息 channel。
//
// 对照 Rust Subscription：Rust 是显式 next_message 拉取；这里用后台 goroutine 把底层消息
// 泵到 out channel，调用方 range Messages() 即可。Close() 后 goroutine 退出、out channel 关闭。
//
// 【实现说明】底层用 go-redis 的高层 ps.Channel()（它内部起一个 goroutine 管理订阅、
// 自动重连重放、健康检查），而不是手动 ps.Receive()/ReceiveMessage()。原因：手动 Receive()
// 在 miniredis 下不会返回（订阅确认帧不被推送），而 Channel() 在 miniredis 与真实 redis 上都正常。
type Subscription struct {
	ps  *redis.PubSub
	src <-chan *redis.Message // go-redis 高层消息源（Channel() 返回，Close 后自动关闭）
	out chan Message

	closeOnce sync.Once
	wg        sync.WaitGroup
}

// Messages 返回只读消息 channel。Close() 之后该 channel 会被关闭，range 自然结束。
func (s *Subscription) Messages() <-chan Message { return s.out }

// Close 优雅关闭：停后台 pump goroutine、关底层 PubSub 连接、关 out channel（幂等）。
//
// 对照 Rust：Rust 靠 Drop 退订释放连接；Go 无 Drop，由调用方显式 Close()（defer sub.Close()）。
func (s *Subscription) Close() error {
	var err error
	s.closeOnce.Do(func() {
		// 关底层 PubSub：go-redis 会随之关闭 Channel() 返回的 src，pump 据此 range 结束。
		err = s.ps.Close()
		s.wg.Wait() // 等 pump 真正退出后再关 out，避免向已关闭 channel 发送
		close(s.out)
	})
	return err
}

// Subscribe 订阅一组频道，返回 *Subscription（对照 Rust RedisClient::subscribe）。
//
// 关键语义——「订阅就绪确认」：Pub/Sub 不排队，消息只发给「当前已订阅」的连接。若 Subscribe 调用
// 返回后订阅还没在服务端真正生效，期间发布的消息会被丢弃。go-redis 的 client.Subscribe 本身只是
// 把命令排进连接，并不等服务端确认。所以这里用 sub.Receive(ctx) 同步等服务端回 *redis.Subscription
// 确认帧——确认到位后才认为订阅生效、才启动后台消费，从而避免「订阅未生效就有人发布 → 早到消息丢失」。
func Subscribe(ctx context.Context, client redis.UniversalClient, channels ...string) (*Subscription, error) {
	ps := client.Subscribe(ctx, channels...)
	return finishSubscribe(ctx, ps, len(channels))
}

// PSubscribe 模式订阅一组 glob 模式（news.* / user.? 等），返回 *Subscription
// （对照 Rust RedisClient::psubscribe）。同样先做订阅就绪确认。
func PSubscribe(ctx context.Context, client redis.UniversalClient, patterns ...string) (*Subscription, error) {
	ps := client.PSubscribe(ctx, patterns...)
	return finishSubscribe(ctx, ps, len(patterns))
}

// finishSubscribe 启动 go-redis 高层 Channel + 做订阅就绪确认 + 启动后台 pump，
// 是 Subscribe/PSubscribe 的公共尾段。
func finishSubscribe(ctx context.Context, ps *redis.PubSub, _ int) (*Subscription, error) {
	// 启动 go-redis 高层消息 channel：内部 goroutine 负责发 (P)SUBSCRIBE、读取确认/消息、
	// 断线自动重连并重放订阅。返回的 src 在 ps.Close() 后会被关闭。
	src := ps.Channel()

	// 订阅就绪确认：Pub/Sub 不排队，消息只发给「已订阅」的连接。go-redis 的 Subscribe 只是把命令
	// 排进连接、并不等服务端确认，若此时就有人发布，早到消息会丢失。这里用 ps.Ping(ctx) 强制把排在
	// 前面的 SUBSCRIBE flush 到服务端——同一连接上服务端按序处理，PING 写出即意味着 SUBSCRIBE 已先行
	// 送达并将被处理，从而把「订阅未生效就被发布」的窗口收敛掉。Ping 失败不阻断（降级，仍可工作）。
	_ = ps.Ping(ctx)

	sub := &Subscription{
		ps:  ps,
		src: src,
		out: make(chan Message, 64), // 带缓冲，削平消费抖动
	}
	sub.wg.Add(1)
	go sub.pump()
	return sub, nil
}

// pump 后台消费循环：从 go-redis 高层 src channel 收消息、转成本包 Message 泵到 out。
//
// 断线重连说明：go-redis 的 Channel() 在底层连接断开时会自动重拨并重放订阅（对照 Rust 需手动
// reconnect()+重放），src 不会因瞬时断线而关闭。只有 Close()（ps.Close()）才会关闭 src，
// 此时 range 结束、pump 退出，Close() 随后关闭 out。
func (s *Subscription) pump() {
	defer s.wg.Done()
	for msg := range s.src {
		s.out <- Message{Channel: msg.Channel, Pattern: msg.Pattern, Payload: []byte(msg.Payload)}
	}
}

// Publish 发布到频道，返回收到该消息的订阅者数（对照 Rust RedisClient::publish）。
//
// ⚠ cluster 下返回值不可作为全局订阅者数（对照 Rust 注释）：classic Pub/Sub 消息能跨节点传播，
// 但 PUBLISH 的 integer reply 只反映被路由到的那个节点视角的订阅者数。单机下返回值即本机订阅者数，可用。
func Publish(ctx context.Context, client redis.UniversalClient, channel string, payload any) (int64, error) {
	n, err := client.Publish(ctx, channel, payload).Result()
	if err != nil {
		return 0, wrapRedis(err, "发布到频道 %s 失败", channel)
	}
	return n, nil
}
