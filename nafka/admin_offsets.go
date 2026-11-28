package nafka

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// KafkaPartitionWatermark 保存分区的保留起点和不受事务可见性限制的日志末尾。
type KafkaPartitionWatermark struct {
	ConsumerPartition
	BeginningOffset int64
	EndOffset       int64
}

// KafkaCommittedOffset 保存组已经提交的位置，nil 代表 broker 明确没有提交记录。
type KafkaCommittedOffset struct {
	ConsumerPartition
	Offset *int64
}

// KafkaPartitionLag 保存组位点到实际日志末尾的非负 offset 距离。
type KafkaPartitionLag struct {
	ConsumerPartition
	Committed *int64
	End       int64
	Lag       *int64
}

type adminPartitionPosition struct {
	partition ConsumerPartition
	beginning int64
	end       int64
	committed *int64
}

type adminOffsetScope struct {
	topics     []string
	partitions map[string][]int32
	expected   map[ConsumerPartition]struct{}
	identity   map[string]topicIdentity
}

// Watermarks 业务作用：读取指定分区的保留起点和普通物理日志末尾，供可见性之外的诊断使用。
// 参数说明：
// - ctx：全部 Kafka 元数据与位点分片的共同期限。
// - partitions：唯一、非空且顺序明确的目标坐标。
// 返回：同输入顺序的完整水位。物理末尾可以超过未决事务的可见边界。
func (a *KafkaAdmin) Watermarks(ctx context.Context, partitions []ConsumerPartition) ([]KafkaPartitionWatermark, error) {
	positions, err := a.readAdminPositions(ctx, "", partitions, true)
	if err != nil {
		return nil, err
	}
	result := make([]KafkaPartitionWatermark, 0, len(positions))
	for _, item := range positions {
		result = append(result, KafkaPartitionWatermark{
			ConsumerPartition: item.partition,
			BeginningOffset:   item.beginning,
			EndOffset:         item.end,
		})
	}
	return result, nil
}

// CommittedOffsets 业务作用：不加入消费组地读取稳定提交位置，便于离线核对进度。
// 参数说明：
// - ctx：原生元数据及协调器查询共用的期限。
// - group：业务实际使用的完整消费组身份。
// - partitions：唯一、非空且顺序明确的实际分区坐标。
// 返回：顺序一致的完整结果。明确未提交表示 nil，权限拒绝、缺项和未决事务不会伪造空位点。
func (a *KafkaAdmin) CommittedOffsets(ctx context.Context, group string, partitions []ConsumerPartition) ([]KafkaCommittedOffset, error) {
	if !validConsumerGroup(group) {
		return nil, ErrConfig
	}
	positions, err := a.readAdminPositions(ctx, group, partitions, false)
	if err != nil {
		return nil, err
	}
	result := make([]KafkaCommittedOffset, 0, len(positions))
	for _, item := range positions {
		result = append(result, KafkaCommittedOffset{
			ConsumerPartition: item.partition,
			Offset:            item.committed,
		})
	}
	return result, nil
}

// CommittedLag 业务作用：在同一总预算中比较组稳定提交位置与普通物理末尾。
// 参数说明：
// - ctx：元数据、消费组位置与物理末尾查询的共同期限。
// - group：业务实际使用的完整组身份。
// - partitions：唯一、非空且顺序明确的分区集合。
// 返回：完整 offset 距离。无组提交时 Lag 为 nil；读取期间日志可推进，距离并非消息条数。
func (a *KafkaAdmin) CommittedLag(ctx context.Context, group string, partitions []ConsumerPartition) ([]KafkaPartitionLag, error) {
	if !validConsumerGroup(group) {
		return nil, ErrConfig
	}
	positions, err := a.readAdminPositions(ctx, group, partitions, true)
	if err != nil {
		return nil, err
	}
	result := make([]KafkaPartitionLag, 0, len(positions))
	for _, item := range positions {
		entry := KafkaPartitionLag{
			ConsumerPartition: item.partition,
			Committed:         item.committed,
			End:               item.end,
		}
		if item.committed != nil {
			lag := max(0, item.end-*item.committed)
			entry.Lag = &lag
		}
		result = append(result, entry)
	}
	return result, nil
}

// readAdminPositions 业务作用：在源级管理连接及同一总期限内读取批准范围，发布前复验物理主题和分区。
// 参数说明：
// - ctx：本次全部 Kafka 请求的共同期限。
// - group：需读取的确切组，空字符串表示只查询水位。
// - partitions：实际目标集合与输出顺序。
// - watermarks：是否还需要读取物理保留起点与末尾。
// 返回：全部原始证据。代次、权限或分片任何一环不能确认时拒绝整批。
func (a *KafkaAdmin) readAdminPositions(ctx context.Context, group string, partitions []ConsumerPartition, watermarks bool) ([]adminPartitionPosition, error) {
	if len(partitions) == 0 || len(partitions) > maxReplayPartitions {
		return nil, ErrConfig
	}
	order := slices.Clone(partitions)
	seen := make(map[ConsumerPartition]struct{}, len(order))
	byTopic := make(map[string][]int32)
	for _, partition := range order {
		if _, duplicate := seen[partition]; duplicate || !kafkaIdentity(partition.Topic, 249) || partition.Partition < 0 {
			return nil, ErrConfig
		}
		seen[partition] = struct{}{}
		byTopic[partition.Topic] = append(byTopic[partition.Topic], partition.Partition)
	}
	return readKafkaAdmin(ctx, a, func(ctx context.Context, client *kgo.Client) ([]adminPartitionPosition, error) {
		scope := adminOffsetScope{
			topics:     slices.Sorted(maps.Keys(byTopic)),
			partitions: byTopic,
			expected:   seen,
			identity:   make(map[string]topicIdentity, len(byTopic)),
		}
		if err := scope.readAdminIdentity(ctx, client, false); err != nil {
			return nil, err
		}
		var committed, begin, end map[ConsumerPartition]int64
		if group != "" {
			var err error
			committed, err = scope.readAdminCommitted(ctx, client, group)
			if err != nil {
				return nil, err
			}
		}
		if watermarks {
			var err error
			begin, err = scope.readAdminWatermark(ctx, client, -2)
			if err != nil {
				return nil, err
			}
			end, err = scope.readAdminWatermark(ctx, client, -1)
			if err != nil {
				return nil, err
			}
		}
		// 组位点与水位分开读取，主题或 leader 已变化时不能拼接成同一物理分区的结果。
		if err := scope.readAdminIdentity(ctx, client, true); err != nil {
			return nil, err
		}
		result := make([]adminPartitionPosition, 0, len(order))
		for _, coordinate := range order {
			position := adminPartitionPosition{
				partition: coordinate,
				beginning: begin[coordinate],
				end:       end[coordinate],
			}
			if position.beginning > position.end {
				return nil, ErrTopologyChanged
			}
			if offset, found := committed[coordinate]; found && offset >= 0 {
				position.committed = &offset
			}
			result = append(result, position)
		}
		return result, nil
	})
}

// readAdminIdentity 业务作用：取得或复验指定集合实际使用的主题与 leader 代次，保留 broker 的权限证据。
// 参数说明：
// - ctx：当前读取的剩余期限。
// - client：原物理来源管理连接。
// - verify：查询完成后的复验阶段，已存在主题消失表示代次变化。
// 返回：所有指定坐标仍有同一物理集群证据时成功，不把权限失败或拓扑变化当成空历史。
func (s adminOffsetScope) readAdminIdentity(ctx context.Context, client *kgo.Client, verify bool) error {
	var cluster string
	for _, topic := range s.topics {
		actualCluster, item, err := readAdminTopic(ctx, client, topic)
		if verify && errors.Is(err, ErrTopicNotFound) {
			return ErrTopologyChanged
		}
		if err != nil {
			return err
		}
		if cluster != "" && actualCluster != cluster {
			return ErrTopologyChanged
		}
		cluster = actualCluster
		actual, err := buildTopicIdentity(cluster, item)
		if err != nil {
			return err
		}
		if verify {
			before := s.identity[topic]
			if before.cluster != actual.cluster || before.topicID != actual.topicID || !slices.Equal(before.partitions, actual.partitions) {
				return ErrTopologyChanged
			}
			continue
		}
		for _, partition := range s.partitions[topic] {
			if partition >= int32(len(actual.partitions)) {
				return ErrRecord
			}
		}
		s.identity[topic] = actual
	}
	return nil
}

// readAdminWatermark 业务作用：按已证明的 leader 代次查询明确分区的普通水位，不使用事务 LSO。
// 参数说明：
// - ctx：实际 Kafka 请求的剩余期限。
// - client：该物理来源的原生客户端。
// - selector：Kafka 最早或最新位点选择值。
// 返回：每个实际分区的完整日志位置；任一错误拒绝整批。
func (s adminOffsetScope) readAdminWatermark(ctx context.Context, client *kgo.Client, selector int64) (map[ConsumerPartition]int64, error) {
	return s.readAdminOffsetVector(ctx, client, selector, OffsetReadUncommitted)
}

// readAdminOffsetVector 业务作用：以明确隔离级别批量取得已经固定物理身份的分区位置。
// 参数说明：
// - ctx：实际 Kafka 请求的剩余期限。
// - client：该物理来源的原生客户端。
// - selector：Kafka 最早、最新位点或非负时间选择值。
// - isolation：普通日志位置或已提交记录的可见边界。
// 返回：全部经原分片与坐标复验的位置，任何缺项或原生错误拒绝整批。
func (s adminOffsetScope) readAdminOffsetVector(ctx context.Context, client *kgo.Client, selector int64, isolation OffsetIsolation) (map[ConsumerPartition]int64, error) {
	request := s.adminOffsetRequest(selector, isolation)
	result, err := readKafkaOffsetVector(ctx, client, request, selector)
	if err != nil {
		return nil, kafkaAdminError(err)
	}
	return result, nil
}

// adminOffsetRequest 业务作用：为所有实际目标生成绑定 leader 代次的原生位置查询。
// 参数说明：
// - selector：所用的公共边界或时间选择值。
// - isolation：Kafka 查询的读取隔离级别。
// 返回：可用于完整物理范围核验的原生请求。
func (s adminOffsetScope) adminOffsetRequest(selector int64, isolation OffsetIsolation) *kmsg.ListOffsetsRequest {
	request := kmsg.NewPtrListOffsetsRequest()
	request.IsolationLevel = int8(isolation)
	for _, name := range s.topics {
		topic := kmsg.NewListOffsetsRequestTopic()
		topic.Topic = name
		for _, id := range s.partitions[name] {
			partition := kmsg.NewListOffsetsRequestTopicPartition()
			partition.Partition = id
			partition.CurrentLeaderEpoch = s.identity[name].partitions[id].epoch
			partition.Timestamp = selector
			topic.Partitions = append(topic.Partitions, partition)
		}
		request.Topics = append(request.Topics, topic)
	}
	return request
}

// readAdminCommitted 业务作用：只向组协调器读取稳定提交证据，在原期限内等待交易位点完成裁决。
// 参数说明：
// - ctx：组位点查询及等待的剩余期限。
// - client：不加入消费组的管理客户端。
// - group：目标实际消费组。
// 返回：每个要求的分区具有有效提交值或明确空记录。暂态协调器错误允许只读重查。
func (s adminOffsetScope) readAdminCommitted(ctx context.Context, client *kgo.Client, group string) (map[ConsumerPartition]int64, error) {
	request := kmsg.NewPtrOffsetFetchRequest()
	request.RequireStable = true
	item := kmsg.NewOffsetFetchRequestGroup()
	item.Group = group
	for _, topic := range s.topics {
		item.Topics = append(item.Topics, kmsg.OffsetFetchRequestGroupTopic{
			Topic:      topic,
			TopicID:    s.identity[topic].topicID,
			Partitions: s.partitions[topic],
		})
	}
	request.Groups = []kmsg.OffsetFetchRequestGroup{item}
	for {
		response, err := request.RequestWith(ctx, client)
		var offsets map[ConsumerPartition]int64
		if err == nil {
			offsets, err = s.adminCommittedResponse(group, response)
		}
		switch {
		case err == nil:
			return offsets, nil
		case errors.Is(err, ErrReadIdentity):
			return nil, ErrTopologyChanged
		case errors.Is(err, kerr.UnstableOffsetCommit), errors.Is(err, kerr.CoordinatorLoadInProgress),
			errors.Is(err, kerr.NotCoordinator), errors.Is(err, kerr.CoordinatorNotAvailable):
			// 同一检查周期的未稳定提交不能被明示为无历史，且协调器切换不能重新取得总预算。
			waitKafkaDelay(ctx, 50*time.Millisecond)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		default:
			return nil, kafkaAdminError(err)
		}
	}
}

// adminCommittedResponse 业务作用：逐组、逐主题及逐分区核对原生响应，防止响应缺项被解释成未提交。
// 参数说明：
// - group：此次请求的组原文。
// - response：Group Coordinator 的真实位点响应。
// 返回：完整稳定结果。组明确不存在时全空，资源拒绝或不完整响应交付失败。
func (s adminOffsetScope) adminCommittedResponse(group string, response *kmsg.OffsetFetchResponse) (map[ConsumerPartition]int64, error) {
	if response == nil || response.Version < 7 || len(response.Groups) != 1 || response.Groups[0].Group != group {
		return nil, ErrObservation
	}
	actual := response.Groups[0]
	if actual.ErrorCode == kerr.GroupIDNotFound.Code {
		return nil, nil
	}
	if err := kerr.ErrorForCode(actual.ErrorCode); err != nil {
		return nil, err
	}
	if len(actual.Topics) != len(s.topics) {
		return nil, ErrObservation
	}
	offsets := make(map[ConsumerPartition]int64, len(s.expected))
	observedTopics := make(map[string]struct{}, len(s.topics))
	for _, topic := range actual.Topics {
		wanted, exists := s.partitions[topic.Topic]
		if _, duplicate := observedTopics[topic.Topic]; !exists || duplicate || len(topic.Partitions) != len(wanted) {
			return nil, ErrObservation
		}
		observedTopics[topic.Topic] = struct{}{}
		if topic.TopicID != [16]byte{} && topic.TopicID != s.identity[topic.Topic].topicID ||
			response.Version >= 10 && topic.TopicID != s.identity[topic.Topic].topicID {
			return nil, ErrReadIdentity
		}
		for _, partition := range topic.Partitions {
			coordinate := ConsumerPartition{
				Topic:     topic.Topic,
				Partition: partition.Partition,
			}
			if _, requested := s.expected[coordinate]; !requested {
				return nil, ErrObservation
			}
			if _, duplicate := offsets[coordinate]; duplicate || partition.Offset < -1 {
				return nil, ErrObservation
			}
			if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
				return nil, err
			}
			offsets[coordinate] = partition.Offset
		}
	}
	return offsets, nil
}
