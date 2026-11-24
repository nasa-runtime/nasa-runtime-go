package nafka

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var ErrDeadLetterRetention = errors.New("Kafka dead-letter target retention is invalid")

// DeadLetterTarget 是同一物理 Kafka 主题当前符合死信保留要求的完整证据。
type DeadLetterTarget struct {
	Topic           string
	ClusterID       string
	TopicID         [16]byte
	RetentionMillis int64
	RetentionBytes  int64
}

// InspectDeadLetterTarget 业务作用：观测当前固定来源中的实际死信目标及删除保留策略。
// 参数说明：
// - ctx：元数据和主题配置的共同等待范围。
// - topic：固定来源允许访问的精确死信主题。
// 返回：当前物理主题的完整证据；压缩、立即删除、隐藏配置、代次变化或读取失败时不交付证据。
func (s *Source) InspectDeadLetterTarget(ctx context.Context, topic string) (DeadLetterTarget, error) {
	lease, err := s.acquireObservation(ctx, topic, 0)
	if err != nil {
		return DeadLetterTarget{}, err
	}
	defer lease.release()
	ctx, cancel := context.WithTimeout(ctx, min(lease.requestTimeout, 5*time.Minute))
	defer cancel()
	target, err := inspectDeadLetterTarget(ctx, lease.client, topic)
	if err := lease.checkOutcome(ctx, err); err != nil {
		return DeadLetterTarget{}, err
	}
	return target, nil
}

// InspectDeadLetterTarget 业务作用：在业务句柄已绑定的同一 Kafka 来源核对当前死信保留策略。
// 参数说明：
// - ctx：本次实际观测预算。
// - topic：该来源明确允许的死信主题。
// 返回：完整的当前目标证据或分类错误。
func (h *SourceHandle) InspectDeadLetterTarget(ctx context.Context, topic string) (DeadLetterTarget, error) {
	if h == nil {
		return DeadLetterTarget{}, ErrClosed
	}
	return h.source.InspectDeadLetterTarget(ctx, topic)
}

// inspectDeadLetterTarget 业务作用：把有效配置夹在两次物理主题校验之间，避免把同名新旧主题证据混用。
// 参数说明：
// - ctx：本次查询的共同截止范围。
// - client：已经绑定到明确来源的 Kafka 客户端。
// - topic：唯一目标主题。
// 返回：同一代次中的当前有效策略；没有证据时保持拒绝。
func inspectDeadLetterTarget(ctx context.Context, client *kgo.Client, topic string) (DeadLetterTarget, error) {
	before, err := readTopicIdentity(ctx, client, topic)
	if err != nil {
		return DeadLetterTarget{}, err
	}
	millis, capacity, err := readDeadLetterRetention(ctx, client, topic)
	if err != nil {
		return DeadLetterTarget{}, err
	}
	after, err := readTopicIdentity(ctx, client, topic)
	if err != nil {
		return DeadLetterTarget{}, err
	}
	if before.cluster != after.cluster || before.topicID != after.topicID {
		return DeadLetterTarget{}, ErrTopologyChanged
	}
	return DeadLetterTarget{
		Topic:           topic,
		ClusterID:       before.cluster,
		TopicID:         before.topicID,
		RetentionMillis: millis,
		RetentionBytes:  capacity,
	}, nil
}

// readDeadLetterRetention 业务作用：读取死信历史所依赖的主题有效策略，剔除会立即或按键丢弃历史的配置。
// 参数说明：
// - ctx：当前实际 broker 查询的等待范围。
// - client：目标来源私有的 Kafka 请求客户端。
// - topic：已经确认存在的唯一主题。
// 返回：毫秒和字节保留值；必须有完整非隐藏的 delete 策略和正值或 -1。
func readDeadLetterRetention(ctx context.Context, client *kgo.Client, topic string) (int64, int64, error) {
	request := kmsg.NewPtrDescribeConfigsRequest()
	request.Resources = []kmsg.DescribeConfigsRequestResource{{
		ResourceType: kmsg.ConfigResourceTypeTopic,
		ResourceName: topic,
		ConfigNames:  []string{"cleanup.policy", "retention.ms", "retention.bytes"},
	}}
	response, err := request.RequestWith(ctx, client)
	if err != nil || len(response.Resources) != 1 {
		return 0, 0, ErrObservation
	}
	resource := response.Resources[0]
	if resource.ErrorCode != 0 || resource.ResourceType != kmsg.ConfigResourceTypeTopic || resource.ResourceName != topic {
		return 0, 0, ErrObservation
	}
	values := make(map[string]string, 3)
	if len(resource.Configs) != 3 {
		return 0, 0, ErrDeadLetterRetention
	}
	for _, config := range resource.Configs {
		if config.Value == nil || config.IsSensitive {
			return 0, 0, ErrDeadLetterRetention
		}
		if _, duplicate := values[config.Name]; duplicate {
			return 0, 0, ErrDeadLetterRetention
		}
		values[config.Name] = *config.Value
	}
	if strings.TrimSpace(values["cleanup.policy"]) != "delete" {
		return 0, 0, ErrDeadLetterRetention
	}
	millis, millisErr := strconv.ParseInt(values["retention.ms"], 10, 64)
	capacity, capacityErr := strconv.ParseInt(values["retention.bytes"], 10, 64)
	if millisErr != nil || capacityErr != nil || millis != -1 && millis <= 0 || capacity != -1 && capacity <= 0 {
		return 0, 0, ErrDeadLetterRetention
	}
	return millis, capacity, nil
}
