package nafka

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var (
	ErrFixedOffset        = errors.New("Kafka fixed position is outside the retained log")
	ErrFixedCommitMissing = errors.New("Kafka fixed partition has no committed group offset")
)

// FixedStartKind 选择固定分区第一次取得读取位置时使用的 Kafka 证据。
type FixedStartKind uint8

const (
	FixedStartLatest FixedStartKind = iota
	FixedStartEarliest
	FixedStartTimestamp
	FixedStartOffset
	FixedStartCommitted
)

// FixedPartitionStart 绑定实际分区及起点策略。
// Value 仅用于绝对 offset 或 Unix 毫秒时间戳。MissingCommit 仅用于无已提交位置时。
type FixedPartitionStart struct {
	ConsumerPartition
	Kind          FixedStartKind
	Value         int64
	MissingCommit ConsumerStart
}

// FixedPartitionPosition 是一次只读解析确认的物理分区证据与候选起点。
type FixedPartitionPosition struct {
	ConsumerPartition
	ClusterID       string
	TopicID         [16]byte
	PartitionCount  int32
	LeaderEpoch     int32
	BeginningOffset int64
	HighWatermark   int64
	Offset          int64
}

// ResolveFixedPartitions 业务作用：在同一来源的只读预算内解析固定分区的实际起点，不加入消费组。
// 参数说明：
// - ctx：全部主题身份和位点查询共用的取消范围。
// - group：读取已提交位点时使用的确切 Kafka 组。
// - starts：待解析的唯一分区及其起始要求。
// 返回：按主题和分区排序的完整结果，任何坐标或权限失败时不发布局部结果。
func (s *Source) ResolveFixedPartitions(ctx context.Context, group string, starts []FixedPartitionStart) ([]FixedPartitionPosition, error) {
	if s == nil || s.state == nil {
		return nil, ErrClosed
	}
	if !validConsumerGroup(group) || len(starts) == 0 || len(starts) > 10_000 {
		return nil, ErrConfig
	}
	ordered, err := fixedPartitionStarts(starts, s.state.lanes[DefaultLane].state.topics)
	if err != nil {
		return nil, err
	}
	first := ordered[0]
	lease, err := s.acquireObservation(ctx, first.Topic, first.Partition)
	if err != nil {
		return nil, err
	}
	defer lease.release()
	ctx, cancel := context.WithTimeout(ctx, min(lease.requestTimeout, 5*time.Minute))
	defer cancel()
	positions, err := resolveFixedPositions(ctx, lease.client, group, ordered)
	if err := lease.checkOutcome(ctx, err); err != nil {
		return nil, err
	}
	return positions, nil
}

// ResolveFixedPartitions 业务作用：使用句柄固定的 Kafka 来源解析显式分区起点。
// 参数说明：
// - ctx：全部观察请求的共同截止范围。
// - group：读取提交位点时使用的确切组名。
// - starts：来源范围内的分区和起点声明。
// 返回：完整物理证据和候选起点，来源无效或查询失败时拒绝。
func (h *SourceHandle) ResolveFixedPartitions(ctx context.Context, group string, starts []FixedPartitionStart) ([]FixedPartitionPosition, error) {
	if h == nil {
		return nil, ErrClosed
	}
	return h.source.ResolveFixedPartitions(ctx, group, starts)
}

// fixedPartitionStarts 业务作用：在进行原生查询前冻结全部固定分区的来源范围和参数。
// 参数说明：
// - starts：调用方声明的固定分区起点。
// - topics：当前来源允许访问的精确主题。
// 返回：排序后的独立副本，非法位置、重复项或外部主题都拒绝。
func fixedPartitionStarts(starts []FixedPartitionStart, topics map[string]struct{}) ([]FixedPartitionStart, error) {
	ordered := slices.Clone(starts)
	slices.SortFunc(ordered, func(first, second FixedPartitionStart) int {
		if result := cmp.Compare(first.Topic, second.Topic); result != 0 {
			return result
		}
		return cmp.Compare(first.Partition, second.Partition)
	})
	for i, start := range ordered {
		if _, allowed := topics[start.Topic]; !allowed || start.Partition < 0 || start.Partition >= 4096 ||
			i > 0 && start.ConsumerPartition == ordered[i-1].ConsumerPartition {
			return nil, ErrRecord
		}
		if start.Kind > FixedStartCommitted || start.Value < 0 ||
			start.Kind != FixedStartTimestamp && start.Kind != FixedStartOffset && start.Value != 0 ||
			start.MissingCommit > ConsumerCommitted || start.Kind != FixedStartCommitted && start.MissingCommit != ConsumerLatest {
			return nil, ErrConfig
		}
	}
	return ordered, nil
}

// resolveFixedPositions 业务作用：用前后两组实际主题身份核验固定分区起点所属的物理代次。
// 参数说明：
// - ctx：全部原生请求共用的期限。
// - client：原来源绑定的只读客户端。
// - group：需要查询的稳定已提交组身份。
// - starts：已经验证并排序的完整分区声明。
// 返回：每条固定分区位置或一个整体错误。
func resolveFixedPositions(ctx context.Context, client *kgo.Client, group string, starts []FixedPartitionStart) ([]FixedPartitionPosition, error) {
	identities := make(map[string]topicIdentity)
	positions := make([]FixedPartitionPosition, 0, len(starts))
	var cluster string
	for _, start := range starts {
		identity, ok := identities[start.Topic]
		if !ok {
			var err error
			identity, err = readTopicIdentity(ctx, client, start.Topic)
			if err != nil {
				return nil, err
			}
			if cluster != "" && cluster != identity.cluster {
				return nil, ErrReadIdentity
			}
			cluster = identity.cluster
			identities[start.Topic] = identity
		}
		if start.Partition >= int32(len(identity.partitions)) {
			return nil, ErrRecord
		}
		position, err := resolveFixedPosition(ctx, client, group, start, identity)
		if err != nil {
			return nil, err
		}
		positions = append(positions, position)
	}
	for topic, before := range identities {
		after, err := readTopicIdentity(ctx, client, topic)
		if err != nil {
			return nil, err
		}
		// 先复验全部物理主题，再交付任一候选位置，避免部分结果跨集群或主题代次生效。
		if before.cluster != after.cluster || before.topicID != after.topicID || !slices.Equal(before.partitions, after.partitions) {
			return nil, ErrTopologyChanged
		}
	}
	return positions, nil
}

// resolveFixedPosition 业务作用：依指定首访策略从同一物理分区边界解析绝对起点。
// 参数说明：
// - ctx：当前观察的剩余时间。
// - client：已固定来源的 Kafka 客户端。
// - group：查询已提交位置时所属的组。
// - start：已核对的分区与起点声明。
// - identity：本轮观察得到的主题、leader 及分区数。
// 返回：原分区身份、保留边界和可表示的绝对起点。
func resolveFixedPosition(ctx context.Context, client *kgo.Client, group string, start FixedPartitionStart,
	identity topicIdentity) (FixedPartitionPosition, error) {
	epoch := identity.partitions[start.Partition].epoch
	begin, err := readKafkaOffset(ctx, client, start.Topic, start.Partition, epoch, -2, 0, false)
	if err != nil {
		return FixedPartitionPosition{}, err
	}
	high, err := readKafkaOffset(ctx, client, start.Topic, start.Partition, epoch, -1, 0, false)
	if err != nil {
		return FixedPartitionPosition{}, err
	}
	if begin > high {
		return FixedPartitionPosition{}, ErrTopologyChanged
	}
	offset := high
	switch start.Kind {
	case FixedStartEarliest:
		offset = begin
	case FixedStartOffset:
		offset = start.Value
	case FixedStartTimestamp:
		offset, err = readKafkaOffset(ctx, client, start.Topic, start.Partition, epoch, start.Value, 0, true)
		if offset == -1 {
			offset = high
		}
	case FixedStartCommitted:
		offset, err = readFixedCommit(ctx, client, group, start.ConsumerPartition, identity.topicID)
		if err == nil && offset == -1 {
			switch start.MissingCommit {
			case ConsumerEarliest:
				offset = begin
			case ConsumerLatest:
				offset = high
			default:
				err = ErrFixedCommitMissing
			}
		}
	}
	if err != nil {
		return FixedPartitionPosition{}, err
	}
	if offset < begin || offset > high {
		return FixedPartitionPosition{}, ErrFixedOffset
	}
	return FixedPartitionPosition{
		ConsumerPartition: start.ConsumerPartition,
		ClusterID:         identity.cluster,
		TopicID:           identity.topicID,
		PartitionCount:    int32(len(identity.partitions)),
		LeaderEpoch:       epoch,
		BeginningOffset:   begin,
		HighWatermark:     high,
		Offset:            offset,
	}, nil
}

// readFixedCommit 业务作用：请求组协调器返回确切主题分区的稳定已提交位置。
// 参数说明：
// - ctx：本次只读操作的期限。
// - client：已绑定来源的 Kafka 客户端。
// - group：实际 Kafka 组身份。
// - partition：请求的确切来源分区。
// - topicID：之前已从真实 Metadata 观察到的物理主题身份。
// 返回：稳定提交位置，-1 表示不存在，身份或协议不能证明时拒绝。
func readFixedCommit(ctx context.Context, client *kgo.Client, group string, partition ConsumerPartition, topicID [16]byte) (int64, error) {
	request := kmsg.NewPtrOffsetFetchRequest()
	request.RequireStable = true
	item := kmsg.NewOffsetFetchRequestGroup()
	item.Group = group
	item.Topics = []kmsg.OffsetFetchRequestGroupTopic{{
		Topic:      partition.Topic,
		TopicID:    topicID,
		Partitions: []int32{partition.Partition},
	}}
	request.Groups = []kmsg.OffsetFetchRequestGroup{item}
	for {
		offset, err := requestFixedCommit(ctx, client, request, group, partition, topicID)
		if !errors.Is(err, kerr.UnstableOffsetCommit) {
			return offset, err
		}
		// Kafka 已经开始裁决前任事务时，等标记写入位点分区，不能把未稳定响应解释为缺少提交。
		waitKafkaDelay(ctx, 50*time.Millisecond)
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
}

// requestFixedCommit 业务作用：核对稳定 OffsetFetch 的响应范围和精确物理位置。
// 参数说明：
// - ctx：共享的只读操作期限。
// - client：已绑定来源的 Kafka 客户端。
// - request：冻结的 Kafka 稳定组位点请求。
// - group：请求的精确组身份。
// - partition：请求的来源坐标。
// - topicID：前序原生元数据确认的物理主题 ID。
// 返回：稳定位置或 -1。Kafka 明确报告位点正在裁决时返回可重查的原生错误。
func requestFixedCommit(ctx context.Context, client *kgo.Client, request *kmsg.OffsetFetchRequest, group string,
	partition ConsumerPartition, topicID [16]byte) (int64, error) {
	response, err := request.RequestWith(ctx, client)
	if err != nil || response.Version < 7 || len(response.Groups) != 1 || response.Groups[0].Group != group {
		return 0, ErrObservation
	}
	observed := response.Groups[0]
	if errors.Is(kerr.ErrorForCode(observed.ErrorCode), kerr.GroupIDNotFound) {
		return -1, nil
	}
	if observed.ErrorCode != 0 || len(observed.Topics) != 1 {
		return 0, ErrObservation
	}
	actual := observed.Topics[0]
	if actual.Topic != partition.Topic || actual.TopicID != [16]byte{} && actual.TopicID != topicID ||
		response.Version >= 10 && actual.TopicID != topicID || len(actual.Partitions) != 1 {
		return 0, ErrReadIdentity
	}
	offset := actual.Partitions[0]
	if offset.Partition != partition.Partition || offset.Offset < -1 {
		return 0, ErrObservation
	}
	if offset.ErrorCode == kerr.UnstableOffsetCommit.Code {
		return 0, kerr.UnstableOffsetCommit
	}
	if offset.ErrorCode != 0 {
		return 0, ErrObservation
	}
	return offset.Offset, nil
}
