package nafka

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type consumerLatestAssignment struct {
	client     *kgo.Client
	partitions map[ConsumerPartition]struct{}
	member     groupGeneration
}

type consumerLatestFloor struct {
	clusterID string
	topicID   [16]byte
	offset    int64
}

// stageLatestAssignment 业务作用：仅保存实际 broker 分配候选，在冻结第一组可复验读取位置前保留业务门禁。
// 参数说明：
// - client：本次分配和原生请求的唯一会话。
// - partitions：本次协调器实际授予的范围。
// - member：协调器当前的完整组代次。
// 返回：无返回值。正在关闭或退役的会话不再具有发布权。
func (s *consumerState) stageLatestAssignment(client *kgo.Client, partitions map[ConsumerPartition]struct{}, member groupGeneration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.retiring || s.source.admission.Load() {
		return
	}
	// 早前代次的派发和确认不能跨过原生位点准备阶段，先撤销旧分配再记录候选。
	s.replaceAssignmentLocked(nil, groupGeneration{})
	s.latestCandidate = &consumerLatestAssignment{
		client:     client,
		partitions: partitions,
		member:     member,
	}
}

// adjustLatestOffsets 业务作用：仅在每个分区第一次真正入组且没有提交时解析实际末尾，后继会话保留原可重投起点。
// 参数说明：
// - ctx：本次真实候选会话或协调分配撤销时取消。
// - offsets：实际协调器取得的完整组位点，负值表示没有历史提交。
// 返回：提交优先于原冻结起点；物理主题变化、范围不完整或已失权时拒绝打开该分配。
func (s *consumerState) adjustLatestOffsets(ctx context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	s.mu.Lock()
	candidate := s.latestCandidate
	old := maps.Clone(s.latestFloors)
	s.mu.Unlock()
	if candidate == nil {
		if len(offsets) == 0 {
			return offsets, nil
		}
		return nil, ErrConsumerAssignment
	}
	ctx, cancel := context.WithTimeout(ctx, min(s.requestTimeout, 5*time.Minute))
	defer cancel()
	floors, err := prepareLatestConsumerOffsets(ctx, candidate, offsets, old)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closing || s.retiring || s.source.admission.Load() || s.latestCandidate != candidate {
		return nil, ErrConsumerAssignment
	}
	if s.latestFloors == nil {
		s.latestFloors = make(map[ConsumerPartition]consumerLatestFloor, len(floors))
	}
	for coordinate, floor := range floors {
		s.latestFloors[coordinate] = floor
	}
	// 原组位点和所有物理坐标均已核实，才允许新代次进入业务流程。
	s.replaceAssignmentLocked(candidate.partitions, candidate.member)
	s.rememberConsumerStarts(offsets)
	return offsets, nil
}

// prepareLatestConsumerOffsets 业务作用：在同一会话下核对原坐标并解析首次缺少提交的读取位置。
// 参数说明：
// - ctx：全部物理元数据和实际末尾共用的本次期限。
// - candidate：已知完整原生分配和绑定客户端。
// - offsets：协调器给出的完整组位置；缺省位置会用实际冻结的绝对位置替换。
// - old：从已经核验的同一组历史分配保留的独立起点。
// 返回：本轮新增长期下界；失权、代次漂移、缺坐标或额度不足时拒绝整个候选。
func prepareLatestConsumerOffsets(ctx context.Context, candidate *consumerLatestAssignment, offsets map[string]map[int32]kgo.Offset,
	old map[ConsumerPartition]consumerLatestFloor) (map[ConsumerPartition]consumerLatestFloor, error) {
	query := kmsg.NewPtrListOffsetsRequest()
	query.IsolationLevel = 1
	identities := make(map[string]topicIdentity, len(offsets))
	floors := make(map[ConsumerPartition]consumerLatestFloor)
	count := 0
	for topic, partitions := range offsets {
		identity, err := readTopicIdentity(ctx, candidate.client, topic)
		if err != nil {
			return nil, err
		}
		identities[topic] = identity
		ends := kmsg.NewListOffsetsRequestTopic()
		ends.Topic = topic
		for id, offset := range partitions {
			coordinate := ConsumerPartition{Topic: topic, Partition: id}
			if _, owned := candidate.partitions[coordinate]; !owned || id < 0 || int(id) >= len(identity.partitions) {
				return nil, ErrConsumerAssignment
			}
			count++
			floor, known := old[coordinate]
			if known {
				if identity.cluster != floor.clusterID || identity.topicID != floor.topicID {
					return nil, ErrReadIdentity
				}
				if offset.EpochOffset().Offset < 0 {
					partitions[id] = kgo.NewOffset().At(floor.offset)
				}
				continue
			}
			value := offset.EpochOffset().Offset
			floors[coordinate] = consumerLatestFloor{
				clusterID: identity.cluster,
				topicID:   identity.topicID,
				offset:    value,
			}
			if value < 0 {
				partition := kmsg.NewListOffsetsRequestTopicPartition()
				partition.Partition = id
				partition.CurrentLeaderEpoch = identity.partitions[id].epoch
				partition.Timestamp = -1
				ends.Partitions = append(ends.Partitions, partition)
			}
		}
		if len(ends.Partitions) != 0 {
			query.Topics = append(query.Topics, ends)
		}
	}
	if count != len(candidate.partitions) {
		return nil, ErrConsumerAssignment
	}
	if len(old)+len(floors) > 4096 {
		return nil, ErrCapacity
	}
	if len(query.Topics) != 0 {
		ends, err := readKafkaOffsetVector(ctx, candidate.client, query, -1)
		if err != nil {
			return nil, err
		}
		for _, query := range query.Topics {
			before := identities[query.Topic]
			after, err := readTopicIdentity(ctx, candidate.client, query.Topic)
			if err != nil || after.cluster != before.cluster || after.topicID != before.topicID || !slices.Equal(after.partitions, before.partitions) {
				return nil, ErrReadIdentity
			}
		}
		for coordinate, end := range ends {
			floor := floors[coordinate]
			floor.offset = end
			floors[coordinate] = floor
			offsets[coordinate.Topic][coordinate.Partition] = kgo.NewOffset().At(end)
		}
	}
	return floors, nil
}
