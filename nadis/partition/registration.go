package partition

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

const (
	// MaxHandlerRoutes 限定一个消费组冻结的业务路由数量，不限制共享消息协议的事件总数。
	MaxHandlerRoutes = 4096
	// MaxHandlerNameBytes 与共享路由名称边界一致，按 UTF-8 字节计算。
	MaxHandlerNameBytes = 256
)

// HandlerKey 使用两个独立原文维度匹配路由，不拼接分隔符或执行名称归一化。
type HandlerKey struct {
	Topic string
	Event string
}

// HandlerRegistration 保留逐项注册输入，使重复路由可以在覆盖业务回调之前被拒绝。
type HandlerRegistration struct {
	Topic   string
	Event   string
	Handler Handler
}

// NewWithHandlers 业务作用：逐项核对业务路由，拒绝重复后冻结一个未启动的消费组。
// 参数说明：
// - client：宿主拥有的 Redis 来源，构造不进行网络操作。
// - cfg：固定消费组及执行配置。
// - registrations：最多 4096 条精确 topic/event 路由；回调必须非 nil，名称不得被归一化。
// 返回：全部有效且不重复时返回 owner；任一注册失败则整体拒绝，不开放消费或覆盖既有 handler。
func NewWithHandlers(client redis.UniversalClient, cfg PartitionCfg, registrations ...HandlerRegistration) (*PollCoordinator, error) {
	if len(registrations) > MaxHandlerRoutes {
		return nil, errConfig("partition handler 路由数量超过上限")
	}
	handlers := make(map[HandlerKey]Handler, len(registrations))
	for _, registration := range registrations {
		key := HandlerKey{
			Topic: registration.Topic,
			Event: registration.Event,
		}
		// 重复必须在覆盖之前拒绝，不能让配置加载顺序决定实际执行哪个业务函数。
		if _, exists := handlers[key]; exists {
			return nil, errConfig("partition handler 路由重复")
		}
		handlers[key] = registration.Handler
	}
	return New(client, cfg, handlers)
}

// freezeHandlers 业务作用：在运行时分配或外部准备之前核对并复制完整业务回调表。
// 参数说明：
// - handlers：调用方在构造返回前保持不变的路由表。
// 返回：成功返回只供 coordinator 读取的独立表；非法名称、nil handler 或数量超限整体拒绝。
func freezeHandlers(handlers map[HandlerKey]Handler) (map[handlerKey]Handler, error) {
	if len(handlers) > MaxHandlerRoutes {
		return nil, errConfig("partition handler 路由数量超过上限")
	}
	frozen := make(map[handlerKey]Handler, len(handlers))
	for key, handler := range handlers {
		if !validHandlerName(key.Topic) || !validHandlerName(key.Event) || handler == nil {
			return nil, errConfig("partition handler 名称非法或回调缺失")
		}
		frozen[handlerKey{
			topic: key.Topic,
			event: key.Event,
		}] = handler
	}
	return frozen, nil
}

// validHandlerName 业务作用：保持业务路由在注册和跨语言消息匹配中的原文身份。
// 参数说明：
// - value：主题或事件原文。
// 返回：非空、有效 UTF-8、最多 256 字节且无首尾空白/控制字符时接受；不裁剪或猜测替代名称。
func validHandlerName(value string) bool {
	if len(value) == 0 || len(value) > MaxHandlerNameBytes || !utf8.ValidString(value) || strings.TrimSpace(value) != value {
		return false
	}
	for _, character := range value {
		if unicode.IsControl(character) {
			return false
		}
	}
	return true
}
