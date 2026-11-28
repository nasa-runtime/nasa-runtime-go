package kafka

import (
	"context"
	"errors"
	"slices"
	"strings"

	"nasa/nafka"
	"nasa/naws"
	proto "nasa/naws-proto"
)

var ErrLocalDeliveryConfig = errors.New("Kafka socket local delivery configuration is invalid")

// FanoutOverflow 决定本地目标超限时对整条 Kafka 原文执行的处置。
type FanoutOverflow uint8

const (
	OverflowHalt FanoutOverflow = iota
	OverflowDeadLetter
)

// DeliveryPolicy 决定收到本地入队失败后的源确认条件。
type DeliveryPolicy uint8

const (
	RequireAllEnqueued DeliveryPolicy = iota
	BestEffort
)

// SourceFence 按逻辑节点和标准十进制代际判断当前记录的来源是否仍有效。
// 实现应支持不同分区并发调用。来源身份的认证由 Kafka 的独立权限承担。
type SourceFence func(node, incarnation string) bool

// LocalDeliveryConfig 为 Kafka 原文指定本节点、固定本地目标及其投递策略。
type LocalDeliveryConfig struct {
	LocalNode     string
	DefaultSender *naws.Sender
	Sinks         map[string]*naws.Sender
	Fence         SourceFence
	MaxTargets    int
	Overflow      FanoutOverflow
	Delivery      DeliveryPolicy
}

// NewLocalConsumerRoute 业务作用：把指定 Kafka 主题的原文安全地接入本地长连接发送器。
// 参数说明：
// - topic：实际业务数据主题。
// - policy：与发布方一致的固定头规则。
// - config：本地节点、Sender 白名单、来源代际判断及投递上限。零 MaxTargets 使用 10000。
// 返回：可注册到原文消费组的独立路由。允许来源身份时须同时提供代际判断，声明无效时拒绝。
func NewLocalConsumerRoute(topic string, policy *HeaderPolicy, config LocalDeliveryConfig) (nafka.ConsumerRoute, error) {
	if policy == nil || policy.maxHeaders == 0 || config.DefaultSender == nil ||
		!validHeaderValue(config.LocalNode) || strings.TrimSpace(config.LocalNode) == "" ||
		config.MaxTargets < 0 || config.Overflow > OverflowDeadLetter || config.Delivery > BestEffort {
		return nafka.ConsumerRoute{}, ErrLocalDeliveryConfig
	}
	// 允许携带集群来源的入口同时需要代际权威，避免仅凭记录的来源文本放行旧实例。
	if policy.sourceIdentity != SourceIdentityForbidden && config.Fence == nil {
		return nafka.ConsumerRoute{}, ErrLocalDeliveryConfig
	}
	if config.MaxTargets == 0 {
		config.MaxTargets = 10_000
	}
	sinks := make(map[string]*naws.Sender, len(config.Sinks))
	for id, sender := range config.Sinks {
		if !validHeaderValue(id) || strings.TrimSpace(id) == "" || sender == nil {
			return nafka.ConsumerRoute{}, ErrLocalDeliveryConfig
		}
		sinks[id] = sender
	}
	config.Sinks = sinks
	return policy.ConsumerRoute(topic, config.deliver)
}

// deliver 业务作用：对经过线路校验的记录核对本地消费资格并实际入队。
// 参数说明：
// - ctx：受当前消费分配和原调用约束的回调范围。
// - route：已验证的固定路由，包含可选来源代际和显式 sink。
// - record：当前回调拥有的 Kafka 原文。
// 返回：有效入队或尽力投递按原组确认，节点不适用时安全跳过，超限或失败走声明的策略。
func (c LocalDeliveryConfig) deliver(ctx context.Context, route PushRoute, record nafka.ConsumerRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// 先限定逻辑节点并剔除回环，避免无关记录改变本节点看到的来源代际。
	if len(route.TargetNodes) != 0 && !slices.Contains(route.TargetNodes, c.LocalNode) ||
		route.SourceNode == c.LocalNode {
		return nafka.ErrPassthroughSkip
	}
	if route.SourceNode != "" && !c.Fence(route.SourceNode, route.SourceIncarnation) {
		// 旧代际的迟到记录只能推进自身 Kafka 处理位置，不能影响本地会话。
		return nafka.ErrPassthroughSkip
	}
	sender := c.DefaultSender
	if route.SinkID != "" {
		sender = c.Sinks[route.SinkID]
		if sender == nil {
			// 未知的显式 sink 无权进入默认服务，以免把数据投往其它端点。
			return nafka.ErrPassthroughInvalid
		}
	}
	// 来源判断可能与分配撤销并发。原回调失去准入时不开始本地入队。
	if err := ctx.Err(); err != nil {
		return err
	}
	report, err := sender.SendLocalBounded(route.message(record.Value), route.MessageMode, c.MaxTargets)
	switch {
	case errors.Is(err, naws.ErrFanoutLimit):
		if c.Overflow == OverflowDeadLetter {
			return nafka.ErrConsumerRequestDeadLetter
		}
		return nafka.ErrPassthroughHalt
	case errors.Is(err, naws.ErrFanoutConfig):
		return nafka.ErrPassthroughFatal
	case errors.Is(err, naws.ErrFanoutFrameLimit), errors.Is(err, proto.ErrLengthExceeds):
		return nafka.ErrPassthroughHalt
	case err != nil:
		return nafka.ErrPassthroughInvalid
	case report == (naws.SendReport{}):
		return nafka.ErrPassthroughSkip
	case c.Delivery == RequireAllEnqueued && (report.Dropped != 0 || report.Closed != 0):
		// 保留源记录以供普通重试。其它会话已经入队的结果不能撤回。
		return nafka.ErrConsumerHandler
	default:
		// 只有通过本地投递策略后才能使用当前手动槽，自动确认继续交由原组。
		if err := record.Acknowledge(); err != nil && !errors.Is(err, nafka.ErrConsumerAckMode) {
			return err
		}
		return nil
	}
}

// message 业务作用：将 Kafka socket 路由转换为本地会话信封并保留原始载荷。
// 参数说明：
// - payload：当前同步回调仍持有的 Kafka 原文。
// 返回：用于当前投递的消息。文本和正文在本地编码期间有效。
func (r PushRoute) message(payload []byte) *proto.Message {
	return &proto.Message{
		Events:     routeValues(r.Events),
		FromUID:    optionalRouteValue(r.FromUID),
		FromClient: optionalRouteValue(r.FromClient),
		Routers:    routeValues(r.Routers),
		Group:      optionalRouteValue(r.Group),
		UIDs:       routeValues(r.UIDs),
		Excludes:   routeValues(r.ExcludeUIDs),
		Payload:    payload,
	}
}

// routeValues 业务作用：向本地信封传递已核对的有序路由文本。
// 参数说明：
// - values：本次原文解析得到的客户端事件或筛选字段。
// 返回：本次同步投递可读取的文本引用，缺失字段保留 nil。
func routeValues(values []string) []*string {
	if len(values) == 0 {
		return nil
	}
	fields := make([]*string, len(values))
	for i := range values {
		fields[i] = &values[i]
	}
	return fields
}

// optionalRouteValue 业务作用：保留原文单值路由字段的缺省语义。
// 参数说明：
// - value：可能缺失的路由字段。
// 返回：达到投递信封的已验证值或 nil。
func optionalRouteValue(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
