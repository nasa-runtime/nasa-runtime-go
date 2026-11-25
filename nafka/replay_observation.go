package nafka

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// ErrReplayConfig 表示无法将配置解释为明确、有界的回放范围。
var ErrReplayConfig = errors.New("Kafka replay configuration is invalid")

const maxReplayPartitions = 4096

// ReplayPartition 提供回放规划可使用的物理分区范围和可选时间查询结果。
type ReplayPartition struct {
	PartitionObservation
	TimestampOffset *int64
}

// ReplayObservation 是未加入组的完整 Kafka 回放观测，按主题和分区排序。
type ReplayObservation struct {
	ClusterID       string
	TimestampMillis *int64
	Partitions      []ReplayPartition
}

// ObserveReplay 业务作用：一次获取所选 Kafka 主题全部实际分区的保留范围及已提交末尾。
// 参数说明：
// - ctx：本次只读请求的取消范围。
// - topics：当前来源明确允许的主题。
// - timestampMillis：可选的非负 Unix 毫秒时间。
// - timeout：全部原生往返共享的观测期限，最长五分钟。
// 返回：完整的物理范围。不加入消费组、不推进位点，源或查询期间拓扑变化时拒绝局部结果。
func (s *Source) ObserveReplay(ctx context.Context, topics []string, timestampMillis *int64, timeout time.Duration) (ReplayObservation, error) {
	if s == nil || s.state == nil {
		return ReplayObservation{}, ErrClosed
	}
	if len(topics) == 0 || len(topics) > maxReplayPartitions || timeout <= 0 || timeout > 5*time.Minute {
		return ReplayObservation{}, ErrReplayConfig
	}
	var timestamp *int64
	if timestampMillis != nil {
		value := *timestampMillis
		if value < 0 {
			return ReplayObservation{}, ErrReplayConfig
		}
		timestamp = &value
	}
	names := slices.Clone(topics)
	slices.Sort(names)
	allowed := s.state.lanes[DefaultLane].state.topics
	for i, topic := range names {
		if _, ok := allowed[topic]; !ok || i > 0 && names[i-1] == topic {
			// 所有主题先服从固定来源，防止将部分观测或默认来源混入回放合同。
			return ReplayObservation{}, ErrReplayConfig
		}
	}
	lease, err := s.acquireObservation(ctx, names[0], 0)
	if err != nil {
		return ReplayObservation{}, err
	}
	defer lease.release()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	observation, err := inspectReplayObservation(ctx, lease.client, names, timestamp)
	if err := lease.checkOutcome(ctx, err); err != nil {
		return ReplayObservation{}, err
	}
	return observation, nil
}

// ObserveReplay 业务作用：使用已绑定 Kafka 来源规划一轮完整的已提交回放范围。
// 参数说明：
// - ctx：整个物理观测的取消范围。
// - topics：同一来源内的明确主题集合。
// - timestampMillis：可选的非负 Unix 毫秒时间。
// - timeout：所有元数据和位点查询的共同期限。
// 返回：完整独立证据，来源关闭或任一分区失配时无局部证据。
func (h *SourceHandle) ObserveReplay(ctx context.Context, topics []string, timestampMillis *int64, timeout time.Duration) (ReplayObservation, error) {
	if h == nil {
		return ReplayObservation{}, ErrClosed
	}
	return h.source.ObserveReplay(ctx, topics, timestampMillis, timeout)
}

// inspectReplayObservation 业务作用：用两轮原生 Metadata 将已提交位点绑定到同一组物理分区。
// 参数说明：
// - ctx：观测共同截止范围。
// - client：同一个物理来源的只读 Kafka 客户端。
// - topics：已经排序的批准主题集合。
// - timestamp：可选已冻结的 Unix 毫秒时间。
// 返回：全部真实分区和查询证据。物理身份或 leader 代次不一致时不发布。
func inspectReplayObservation(ctx context.Context, client *kgo.Client, topics []string, timestamp *int64) (ReplayObservation, error) {
	identities := make(map[string]topicIdentity, len(topics))
	var cluster string
	var partitionCount int
	for _, topic := range topics {
		identity, err := readTopicIdentity(ctx, client, topic)
		if err != nil {
			return ReplayObservation{}, err
		}
		if cluster != "" && cluster != identity.cluster {
			return ReplayObservation{}, ErrTopologyChanged
		}
		cluster = identity.cluster
		partitionCount += len(identity.partitions)
		if partitionCount > maxReplayPartitions {
			return ReplayObservation{}, ErrReplayConfig
		}
		identities[topic] = identity
	}
	begin, err := readReplayOffsets(ctx, client, topics, identities, partitionCount, -2)
	if err != nil {
		return ReplayObservation{}, err
	}
	end, err := readReplayOffsets(ctx, client, topics, identities, partitionCount, -1)
	if err != nil {
		return ReplayObservation{}, err
	}
	var timeOffsets map[ConsumerPartition]int64
	if timestamp != nil {
		timeOffsets, err = readReplayOffsets(ctx, client, topics, identities, partitionCount, *timestamp)
		if err != nil {
			return ReplayObservation{}, err
		}
	}
	partitions := make([]ReplayPartition, 0, partitionCount)
	for _, topic := range topics {
		before := identities[topic]
		after, err := readTopicIdentity(ctx, client, topic)
		if err != nil {
			return ReplayObservation{}, err
		}
		// 已提交位点不能跨同名主题代次或不同 leader 拼接成回放范围。
		if after.cluster != cluster || after.topicID != before.topicID || !slices.Equal(before.partitions, after.partitions) {
			return ReplayObservation{}, ErrTopologyChanged
		}
		for n := range before.partitions {
			coordinate := ConsumerPartition{
				Topic:     topic,
				Partition: int32(n),
			}
			if begin[coordinate] > end[coordinate] {
				return ReplayObservation{}, ErrTopologyChanged
			}
			item := ReplayPartition{
				PartitionObservation: PartitionObservation{
					ClusterID:       cluster,
					TopicID:         before.topicID,
					Topic:           topic,
					Partition:       int32(n),
					PartitionCount:  int32(len(before.partitions)),
					BeginningOffset: begin[coordinate],
					StableEndOffset: end[coordinate],
				},
			}
			if offset, ok := timeOffsets[coordinate]; ok && offset >= 0 {
				item.TimestampOffset = &offset
			}
			partitions = append(partitions, item)
		}
	}
	return ReplayObservation{
		ClusterID:       cluster,
		TimestampMillis: timestamp,
		Partitions:      partitions,
	}, nil
}

// readReplayOffsets 业务作用：按真实 leader 代次批量查询全部物理分区的 read_committed 位点。
// 参数说明：
// - ctx：全部原生分片共用的等待期限。
// - client：固定来源的 Kafka 客户端。
// - topics：排序后的全部批准主题。
// - identities：先前实际 Metadata 返回的完整分区和 leader 代次。
// - count：该轮必须完成的实际分区数量。
// - selector：Kafka 最早、稳定末尾或 Unix 毫秒查询值。
// 返回：每个请求坐标恰好一份已提交位点。时间查询无命中使用 -1，缺失或重复拒绝。
func readReplayOffsets(ctx context.Context, client *kgo.Client, topics []string, identities map[string]topicIdentity,
	count int, selector int64) (map[ConsumerPartition]int64, error) {
	request := kmsg.NewPtrListOffsetsRequest()
	request.IsolationLevel = 1
	for _, name := range topics {
		topic := kmsg.NewListOffsetsRequestTopic()
		topic.Topic = name
		for index, identity := range identities[name].partitions {
			partition := kmsg.NewListOffsetsRequestTopicPartition()
			partition.Partition = int32(index)
			partition.CurrentLeaderEpoch = identity.epoch
			partition.Timestamp = selector
			topic.Partitions = append(topic.Partitions, partition)
		}
		request.Topics = append(request.Topics, topic)
	}
	result, err := readKafkaOffsetVector(ctx, client, request, selector)
	if err != nil || len(result) != count {
		return nil, ErrObservation
	}
	return result, nil
}

// readKafkaOffsetVector 业务作用：用唯一请求坐标验证所有实际 Kafka 分片结果，拒绝部分、重复或错误位点。
// 参数说明：
// - ctx：全部真实 broker 分片共用的等待范围。
// - client：所属物理来源的原生客户端。
// - request：已经固定分区、隔离级别和 leader 代次的原生请求。
// - selector：只有非负时间查找允许 broker 明示无匹配的 -1。
// 返回：完整位点向量；保留明确原生错误供调用方区分。
func readKafkaOffsetVector(ctx context.Context, client *kgo.Client, request *kmsg.ListOffsetsRequest, selector int64) (map[ConsumerPartition]int64, error) {
	expected := make(map[ConsumerPartition]struct{})
	for _, topic := range request.Topics {
		for _, partition := range topic.Partitions {
			expected[ConsumerPartition{
				Topic:     topic.Topic,
				Partition: partition.Partition,
			}] = struct{}{}
		}
	}
	result := make(map[ConsumerPartition]int64, len(expected))
	for _, shard := range client.RequestSharded(ctx, request) {
		if shard.Err != nil {
			return nil, shard.Err
		}
		response, ok := shard.Resp.(*kmsg.ListOffsetsResponse)
		if !ok || response == nil || response.Version < 4 {
			return nil, ErrObservation
		}
		for _, topic := range response.Topics {
			if len(topic.Partitions) == 0 {
				return nil, ErrObservation
			}
			for _, partition := range topic.Partitions {
				coordinate := ConsumerPartition{
					Topic:     topic.Topic,
					Partition: partition.Partition,
				}
				if _, allowed := expected[coordinate]; !allowed {
					return nil, ErrObservation
				}
				if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
					return nil, err
				}
				if _, duplicate := result[coordinate]; duplicate || partition.Offset < 0 && (selector < 0 || partition.Offset != -1) {
					return nil, ErrObservation
				}
				result[coordinate] = partition.Offset
			}
		}
	}
	if len(result) != len(expected) {
		return nil, ErrObservation
	}
	return result, nil
}
