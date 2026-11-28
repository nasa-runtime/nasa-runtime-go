package kafka

import (
	"context"
	"errors"

	"nasa/nafka"
	"nasa/naws"
	proto "nasa/naws-proto"
)

// KafkaDataPublisher 发布与同源控制通知器隔离的跨节点原文。
type KafkaDataPublisher struct {
	control   *KafkaNotifier
	topic     string
	publisher *Publisher
}

var _ naws.ClusterDataPublisher = (*KafkaDataPublisher)(nil)

// NewKafkaDataPublisher 业务作用：从控制通知器的真实来源取得独立业务主题和生产通道。
// 参数说明：
// - control：与数据通道配对的固定 Kafka 控制实例。
// - topic：实际接收 NAWS_PUSH 原文的数据主题。
// - lane：原来源内专门承载业务原文的生产通道。
// - policy：要求完整可信来源声明并限制路由头的生产规则。
// 返回：可安装到同一个集群节点的发布器。共享控制主题或通道、缺少来源约束时拒绝。
func NewKafkaDataPublisher(control *KafkaNotifier, topic, lane string, policy *HeaderPolicy) (*KafkaDataPublisher, error) {
	if control == nil || control.source == nil || lane == control.config.Lane || topic == control.config.Topic ||
		policy == nil || policy.sourceIdentity != SourceIdentityRequired {
		return nil, nafka.ErrConfig
	}
	identity := nafka.TopicSpec{
		Name:              topic,
		Partitions:        1,
		ReplicationFactor: 1,
	}
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	data, err := control.source.Lane(lane)
	if err != nil {
		return nil, err
	}
	publisher, err := NewPublisher(data, policy)
	if err != nil {
		return nil, err
	}
	return &KafkaDataPublisher{
		control:   control,
		topic:     topic,
		publisher: publisher,
	}, nil
}

// MatchesControl 业务作用：核对装配期的来源节点与实际控制通知器是否仍为同一权威。
// 参数说明：
// - notifier：宿主绑定的控制通知器。
// - node：宿主用于来源声明和回环判断的逻辑节点。
// 返回：当前发布器和同一控制实例、同一节点配对时为 true。
func (p *KafkaDataPublisher) MatchesControl(notifier naws.Notifier, node string) bool {
	return p != nil && p.control != nil && p.control == notifier && p.control.config.LocalNode == node
}

// PublishClusterData 业务作用：使用可信节点 key 和独立 data lane 接管跨节点原文。
// 参数说明：
// - source：当前集群提供的来源节点与代际。
// - message：宿主已授权的消息。业务正文和路由在同步调用返回前保持稳定。
// - mode：对端构造最终信封的编码模式。
// - targetNodes：nil 表示广播，其余须明确至少一个接收节点。
// 返回：实际本地接管、超额、关闭或参数拒绝。接管后的远端回执仍由源生产通道持有。
func (p *KafkaDataPublisher) PublishClusterData(source naws.ClusterSource, message *proto.Message, mode proto.Mode,
	targetNodes []string) naws.DataPublishOutcome {
	if p == nil || p.control == nil {
		return naws.DataPublishClosed
	}
	control := p.control
	control.mu.Lock()
	defer control.mu.Unlock()
	// 与控制实例关闭共享准入范围。源停止后业务记录不能进入另一条独立 lane。
	if !control.open || control.ctx.Err() != nil {
		return naws.DataPublishClosed
	}
	if source.Node != control.config.LocalNode || message == nil || message.Payload == nil ||
		targetNodes != nil && len(targetNodes) == 0 {
		// 错误的本节点声明会破坏对端的回环和代际判断，不能以当前通道名为其补齐权威。
		return naws.DataPublishRejected
	}
	route, ok := p.relayRoute(source, message, mode, targetNodes)
	if !ok {
		return naws.DataPublishRejected
	}
	_, err := p.publisher.Submit(control.ctx, PushRecord{
		Topic: p.topic,
		Key:   []byte(source.Node),
		Value: message.Payload,
		Route: route,
	})
	switch {
	case err == nil:
		return naws.DataPublishQueued
	case errors.Is(err, nafka.ErrClosed), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return naws.DataPublishClosed
	case errors.Is(err, nafka.ErrCapacity):
		return naws.DataPublishFull
	default:
		return naws.DataPublishRejected
	}
}

// relayRoute 业务作用：从原业务信封提取数据头，不将正文或确认标记包入中间信封。
// 参数说明：
// - source：集群提供的实际来源节点和实例代际。
// - message：已获得发送资格的完整业务消息。
// - mode：对端需要使用的信封编码模式。
// - targetNodes：可选的明确目标节点。
// 返回：可交给生产器进一步核对的路由；文本声明不完整或目标列表超额时无可用结果。
func (p *KafkaDataPublisher) relayRoute(source naws.ClusterSource, message *proto.Message, mode proto.Mode,
	targetNodes []string) (PushRoute, bool) {
	route := PushRoute{
		SourceNode:        source.Node,
		SourceIncarnation: source.Incarnation,
		TargetNodes:       targetNodes,
		MessageMode:       mode,
	}
	remaining := p.publisher.policy.maxHeaders - len(targetNodes)
	for _, field := range []struct {
		target *[]string
		values []*string
	}{
		{
			target: &route.Events,
			values: message.Events,
		},
		{
			target: &route.Routers,
			values: message.Routers,
		},
		{
			target: &route.UIDs,
			values: message.UIDs,
		},
		{
			target: &route.ExcludeUIDs,
			values: message.Excludes,
		},
	} {
		// 在创建拥有型路由列表前限制数量，避免先复制无法进入生产通道的任意数量目标。
		if len(field.values) > remaining {
			return PushRoute{}, false
		}
		remaining -= len(field.values)
		for _, value := range field.values {
			if value == nil || *value == "" {
				return PushRoute{}, false
			}
			*field.target = append(*field.target, *value)
		}
	}
	for _, field := range []struct {
		target *string
		value  *string
	}{
		{
			target: &route.Group,
			value:  message.Group,
		},
		{
			target: &route.FromUID,
			value:  message.FromUID,
		},
		{
			target: &route.FromClient,
			value:  message.FromClient,
		},
	} {
		if field.value != nil {
			if *field.value == "" {
				return PushRoute{}, false
			}
			*field.target = *field.value
		}
	}
	return route, true
}
