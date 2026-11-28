package nafka

import (
	"context"
	"slices"

	"github.com/twmb/franz-go/pkg/kgo"
)

// ConsumerPosition 保存当前分配代次的下一消费位置。未确定绝对位置时 NextOffset 为空。
type ConsumerPosition struct {
	ConsumerPartition
	Assignment uint64
	NextOffset *int64
}

type consumerPositionProof struct {
	offset    int64
	clusterID string
	topicID   [16]byte
	seekEpoch uint64
}

// Position 业务作用：观察当前 owner 已获得的绝对起点或最后接管原文后的消费位置，供运行诊断使用。
// 参数说明：
// - partitions：要观察的坐标。空列表使用当前完整分配。
// 返回：同一有效分配的排序快照。未知或未分配坐标的 NextOffset 为空，失权与关停时拒绝旧快照。
func (g *ConsumerGroup) Position(partitions ...ConsumerPartition) ([]ConsumerPosition, error) {
	if g == nil || g.state == nil {
		return nil, ErrClosed
	}
	if len(partitions) > 4096 {
		return nil, ErrConfig
	}
	order := slices.Clone(partitions)
	for _, coordinate := range order {
		if !kafkaIdentity(coordinate.Topic, 249) || coordinate.Partition < 0 {
			return nil, ErrConfig
		}
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return nil, ErrClosed
	}
	if s.partitions == nil || s.recovering || s.retiring {
		// 只读诊断也必须经过当前分配门禁，不能让业务根据早先的会话选择恢复位置。
		return nil, ErrConsumerAssignment
	}
	if len(order) == 0 {
		order = make([]ConsumerPartition, 0, len(s.partitions))
		for coordinate := range s.partitions {
			order = append(order, coordinate)
		}
	}
	slices.SortFunc(order, compareKafkaPartition)
	order = slices.Compact(order)
	positions := make([]ConsumerPosition, 0, len(order))
	for _, coordinate := range order {
		item := ConsumerPosition{
			ConsumerPartition: coordinate,
			Assignment:        s.assignment,
		}
		if proof, known := s.nextPositions[coordinate]; known {
			offset := proof.offset
			item.NextOffset = &offset
		}
		positions = append(positions, item)
	}
	return positions, nil
}

// observeConsumerStarts 业务作用：在原生协调器已有绝对位置时记下当前起点，逻辑重置位置留待实际返回。
// 参数说明：
// - ctx：对应 Kafka 分配的位点准备范围。
// - offsets：原生消费客户端使用的本轮坐标与位点。
// 返回：原始位点原样交还原生客户端，本地观察在失权后不接纳。
func (s *consumerState) observeConsumerStarts(ctx context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() == nil && !s.closing && !s.retiring && !s.source.admission.Load() {
		s.rememberConsumerStarts(offsets)
	}
	return offsets, nil
}

// rememberConsumerStarts 业务作用：在分配锁内记录属于当前分配的确定读取起点。
// 参数说明：
// - offsets：Kafka 协调器或固定计划给出的真实起始坐标。
// 返回：只记录有绝对位置且仍属当前分配的坐标。
func (s *consumerState) rememberConsumerStarts(offsets map[string]map[int32]kgo.Offset) {
	for topic, partitions := range offsets {
		for partition, start := range partitions {
			coordinate := ConsumerPartition{
				Topic:     topic,
				Partition: partition,
			}
			offset := start.EpochOffset().Offset
			if _, assigned := s.partitions[coordinate]; assigned && offset >= 0 {
				// 原生起点回调可能与定位相遇，不能用旧启动快照覆盖已应用的操作方位置。
				if _, known := s.nextPositions[coordinate]; !known {
					s.rememberConsumerPosition(coordinate, consumerPositionProof{offset: offset})
				}
			}
		}
	}
}

// rememberConsumerPosition 业务作用：在持有分配锁时保存下一可读取的实际绝对位置。
// 参数说明：
// - coordinate：当前分配中已核实的坐标。
// - proof：绝对位置和所关联的物理主题及定位代次。
// 返回：位置快照更新，提交进度及分区权威不受影响。
func (s *consumerState) rememberConsumerPosition(coordinate ConsumerPartition, proof consumerPositionProof) {
	if s.nextPositions == nil {
		s.nextPositions = make(map[ConsumerPartition]consumerPositionProof)
	}
	s.nextPositions[coordinate] = proof
}
