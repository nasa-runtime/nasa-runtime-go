package nafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kgo"
)

var ErrConsumerSeekCommitMissing = errors.New("Kafka consumer seek target has no stable group commit")

type consumerSeekMode uint8

const (
	consumerSeekAbsolute consumerSeekMode = iota
	consumerSeekBeginning
	consumerSeekEnd
	consumerSeekTime
	consumerSeekCommitted
)

// SeekToBeginning 业务作用：定位到各目标分区当前真正保留的首个位置。
// 参数说明：
// - ctx：全部原生查询及应用的共同期限。
// - partitions：一到四千零九十六个当前分区。
// 返回：目标起始位置全部核实并应用后成功，任一目标失败时未移动整批。
func (g *ConsumerGroup) SeekToBeginning(ctx context.Context, partitions ...ConsumerPartition) error {
	return g.seekConsumerPartitions(ctx, consumerSeekBeginning, partitions)
}

// SeekToEnd 业务作用：定位到各分区当前事务可见的最后稳定位置，保留未裁决事务的记录。
// 参数说明：
// - ctx：全部原生查询及应用的共同期限。
// - partitions：一到四千零九十六个当前分区。
// 返回：全部稳定末尾已应用后成功，任一目标失败时未移动整批。
func (g *ConsumerGroup) SeekToEnd(ctx context.Context, partitions ...ConsumerPartition) error {
	return g.seekConsumerPartitions(ctx, consumerSeekEnd, partitions)
}

// SeekToTimestamp 业务作用：定位到满足各目标 Unix 毫秒时间戳的首个事务可见位置。
// 参数说明：
// - ctx：全部原生查询及应用的共同期限。
// - times：当前分区到非负 Unix 毫秒的映射。
// 返回：全部位置成功应用。仅在 broker 明确无时间匹配时使用该分区已核实的稳定末尾。
func (g *ConsumerGroup) SeekToTimestamp(ctx context.Context, times map[ConsumerPartition]int64) error {
	return g.seekConsumerMap(ctx, consumerSeekTime, times)
}

// SeekToCommitted 业务作用：以真实协调器的稳定组提交定位全部当前分区。
// 参数说明：
// - ctx：协调器位点、可读范围、最终成员复验和定位的共同期限。
// - partitions：一到四千零九十六个当前分区。
// 返回：全部稳定提交位置已应用。任一目标无提交历史时返回 ErrConsumerSeekCommitMissing，整批保持原位置。
func (g *ConsumerGroup) SeekToCommitted(ctx context.Context, partitions ...ConsumerPartition) error {
	return g.seekConsumerPartitions(ctx, consumerSeekCommitted, partitions)
}

// seekConsumerPartitions 业务作用：复制共享选择规则的目标集合，使原 owner 执行时仅使用已经收到的分区。
// 参数说明：
// - ctx：本轮整组操作的共同期限。
// - mode：这些分区共用的起点、末尾或稳定提交选择。
// - partitions：进入定位前须核验的实际目标。
// 返回：原定位终态，未通过范围限制时不取得 owner 控制额度。
func (g *ConsumerGroup) seekConsumerPartitions(ctx context.Context, mode consumerSeekMode, partitions []ConsumerPartition) error {
	if len(partitions) > maxReplayPartitions {
		return ErrConfig
	}
	targets := make([]consumerSeekTarget, 0, len(partitions))
	for _, coordinate := range partitions {
		targets = append(targets, consumerSeekTarget{coordinate: coordinate})
	}
	return g.seekConsumerTargets(ctx, mode, targets, nil)
}

// seekConsumerMap 业务作用：为绝对位置或时间定位冻结各目标的独立值，由原 owner 统一执行。
// 参数说明：
// - ctx：本轮整组操作的共同期限。
// - mode：绝对位置或时间选择。
// - values：各目标独立声明的绝对偏移或毫秒时间。
// 返回：原定位终态，未通过范围限制时不取得 owner 控制额度。
func (g *ConsumerGroup) seekConsumerMap(ctx context.Context, mode consumerSeekMode, values map[ConsumerPartition]int64) error {
	if len(values) > maxReplayPartitions {
		return ErrConfig
	}
	targets := make([]consumerSeekTarget, 0, len(values))
	for coordinate, value := range values {
		targets = append(targets, consumerSeekTarget{
			coordinate: coordinate,
			value:      value,
		})
	}
	return g.seekConsumerTargets(ctx, mode, targets, nil)
}

// selectSeekOffsets 业务作用：将业务选择解析为同一物理范围上的绝对位置，明确区分未提交与时间无匹配。
// 参数说明：
// - client：本次成员所属的 Kafka 原生客户端。
// - job：固定选择、各分区的参数及共同期限。
// - scope：已经核实物理身份的目标范围。
// - beginnings：实际保留起点。
// - ends：本轮事务可见末尾。
// 返回：全部绝对位置，未获得必需协调器证据时拒绝整组。
func (s *consumerState) selectSeekOffsets(client *kgo.Client, job *consumerSeek, scope adminOffsetScope, beginnings, ends map[ConsumerPartition]int64) (map[ConsumerPartition]int64, error) {
	switch job.mode {
	case consumerSeekAbsolute:
		offsets := make(map[ConsumerPartition]int64, len(job.targets))
		for _, target := range job.targets {
			offsets[target.coordinate] = target.value
		}
		return offsets, nil
	case consumerSeekBeginning:
		return beginnings, nil
	case consumerSeekEnd:
		return ends, nil
	case consumerSeekTime:
		return queryConsumerSeekTimes(client, job, scope, ends)
	case consumerSeekCommitted:
		offsets, err := scope.readAdminCommitted(job.ctx, client, s.config.Group)
		if err != nil {
			return nil, err
		}
		for _, target := range job.targets {
			if offset, found := offsets[target.coordinate]; !found || offset < 0 {
				// 明确没有提交时不能猜测起点，否则可能在同一次控制中跳过仍需处理的原文。
				return nil, ErrConsumerSeekCommitMissing
			}
		}
		return offsets, nil
	default:
		return nil, ErrConfig
	}
}

// queryConsumerSeekTimes 业务作用：批量查询各分区的独立时间位置，只接受实际无匹配作为末尾回退依据。
// 参数说明：
// - client：原消费组的 Kafka 客户端。
// - job：已经冻结的分区时间与本轮期限。
// - scope：绑定实际主题和 leader 的查询范围。
// - ends：各分区刚取得的已提交可见末尾。
// 返回：按时间得出的绝对位置，原生取消、权限和不完整证据不会触发回退。
func queryConsumerSeekTimes(client *kgo.Client, job *consumerSeek, scope adminOffsetScope, ends map[ConsumerPartition]int64) (map[ConsumerPartition]int64, error) {
	times := make(map[ConsumerPartition]int64, len(job.targets))
	for _, target := range job.targets {
		times[target.coordinate] = target.value
	}
	const timestampSelector = 0
	request := scope.adminOffsetRequest(timestampSelector, OffsetReadCommitted)
	for _, topic := range request.Topics {
		for index := range topic.Partitions {
			partition := &topic.Partitions[index]
			coordinate := ConsumerPartition{
				Topic:     topic.Topic,
				Partition: partition.Partition,
			}
			partition.Timestamp = times[coordinate]
		}
	}
	offsets, err := readKafkaOffsetVector(job.ctx, client, request, timestampSelector)
	if err != nil {
		return nil, kafkaAdminError(err)
	}
	for coordinate, offset := range offsets {
		if offset == -1 {
			offsets[coordinate] = ends[coordinate]
		}
	}
	return offsets, nil
}
