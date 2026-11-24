package nafka

import (
	"errors"
	"maps"
	"math"
	"slices"
)

var (
	ErrCheckpointConfig        = errors.New("Kafka replay checkpoint is invalid")
	ErrReplayIdentityChanged   = errors.New("Kafka replay source identity changed")
	ErrReplayContractMismatch  = errors.New("Kafka replay checkpoint does not match the frozen plan")
	ErrReplayPartitionsChanged = errors.New("Kafka replay partition set changed")
)

// ReplayCheckpoint 保存冻结合同及全部分区的确认进度。Generation 属于独占权，Revision 属于条件更新。
type ReplayCheckpoint struct {
	TaskID              string
	ContractFingerprint string
	Generation          uint64
	Revision            uint64
	Positions           []ReplayPosition
}

// NewReplayCheckpoint 业务作用：冻结任务身份并规范化完整 checkpoint 分区集合。
// 参数说明：
// - taskID：不含路径语义的稳定任务身份。
// - fingerprint：绑定冻结计划的共同 SHA-256 摘要。
// - generation：独占权代次，零表示尚未取得独占权。
// - revision：条件更新序号。
// - positions：全部分区的冻结起止范围和确认位置。
// 返回：独立的有序 checkpoint，重复分区、非法范围或超出跨语言整数边界时拒绝。
func NewReplayCheckpoint(taskID, fingerprint string, generation, revision uint64, positions []ReplayPosition) (ReplayCheckpoint, error) {
	if len(positions) == 0 || len(positions) > maxReplayPartitions {
		return ReplayCheckpoint{}, ErrCheckpointConfig
	}
	checkpoint := ReplayCheckpoint{
		TaskID:              taskID,
		ContractFingerprint: fingerprint,
		Generation:          generation,
		Revision:            revision,
		Positions:           slices.Clone(positions),
	}
	slices.SortFunc(checkpoint.Positions, func(first, second ReplayPosition) int {
		return compareKafkaPartition(first.ConsumerPartition, second.ConsumerPartition)
	})
	if err := checkpoint.Validate(); err != nil {
		return ReplayCheckpoint{}, err
	}
	return checkpoint, nil
}

// Validate 业务作用：在持久化或恢复前复验全部公开可变 checkpoint 字段。
// 参数说明: 无。
// 返回：合法任务、处理合同、有符号整数可表示的代次和严格有序的范围均满足时成功。
func (c ReplayCheckpoint) Validate() error {
	if !validReplayTask(c.TaskID) || !replayFingerprint(c.ContractFingerprint) ||
		c.Generation > math.MaxInt64 || c.Revision > math.MaxInt64 ||
		len(c.Positions) < 1 || len(c.Positions) > maxReplayPartitions {
		return ErrCheckpointConfig
	}
	for i, position := range c.Positions {
		if position.Validate() != nil ||
			i > 0 && compareKafkaPartition(c.Positions[i-1].ConsumerPartition, position.ConsumerPartition) >= 0 {
			return ErrCheckpointConfig
		}
	}
	return nil
}

// Complete 业务作用：判断整个冻结范围是否已经形成完整确认。
// 参数说明: 无。
// 返回：合法且每分区进度都到达冻结末尾时为 true。
func (c ReplayCheckpoint) Complete() bool {
	if c.Validate() != nil {
		return false
	}
	for _, position := range c.Positions {
		if position.NextOffset != position.EndOffset {
			return false
		}
	}
	return true
}

// SameContract 业务作用：确认两份进度属于同一任务、同一处理合同和完全相同的冻结范围。
// 参数说明：
// - other：待比较的另一份 checkpoint。
// 返回：身份和范围完全一致时为 true，代次、更新序号及各分区下一位置可以不同。
func (c ReplayCheckpoint) SameContract(other ReplayCheckpoint) bool {
	if c.Validate() != nil || other.Validate() != nil || c.TaskID != other.TaskID ||
		c.ContractFingerprint != other.ContractFingerprint {
		return false
	}
	return slices.EqualFunc(c.Positions, other.Positions, func(first, second ReplayPosition) bool {
		return first.ConsumerPartition == second.ConsumerPartition && first.StartOffset == second.StartOffset &&
			first.EndOffset == second.EndOffset
	})
}

// InitialCheckpoint 业务作用：为原冻结计划生成尚未领取独占权的持久初始声明。
// 参数说明: 无。
// 返回：相同任务合同、代次与序号均为零、各分区下一位置等于冻结起点的独立快照。
func (p ReplayPlan) InitialCheckpoint() (ReplayCheckpoint, error) {
	fingerprint, err := p.Fingerprint()
	if err != nil {
		return ReplayCheckpoint{}, err
	}
	return ReplayCheckpoint{
		TaskID:              p.TaskID,
		ContractFingerprint: fingerprint,
		Positions:           slices.Clone(p.Ranges),
	}, nil
}

// ValidateResume 业务作用：在接管任务前拒绝物理集群错配、资源重建、分区变化及任何未确认历史缺口。
// 参数说明：
// - current：同一来源重新取得的实际 Kafka 观测。
// - generations：重新读取的外部资源代次，与冻结计划采用同一表示。
// - checkpoint：希望恢复的原持久进度。
// 返回：原冻结范围及处理合同仍可继续时成功。不重新计算起点和末尾，不授予任务执行权。
func (p ReplayPlan) ValidateResume(current ReplayObservation, generations map[string]string, checkpoint ReplayCheckpoint) error {
	initial, err := p.InitialCheckpoint()
	if err != nil {
		return err
	}
	if err := current.validate(); err != nil {
		return err
	}
	if p.ClusterID != current.ClusterID || !maps.Equal(p.TopicGenerations, generations) {
		// 相同 topic 名不能替代当前外部资源代次，错连或重建后禁止继续旧进度。
		return ErrReplayIdentityChanged
	}
	if !initial.SameContract(checkpoint) {
		return ErrReplayContractMismatch
	}
	if len(current.Partitions) != len(checkpoint.Positions) {
		return ErrReplayPartitionsChanged
	}
	for i, saved := range checkpoint.Positions {
		observed := current.Partitions[i]
		if saved.Topic != observed.Topic || saved.Partition != observed.Partition {
			return ErrReplayPartitionsChanged
		}
		// 不以新保留起点覆盖旧进度，不以移动 LSO 替换原固定末尾。
		if saved.NextOffset < observed.BeginningOffset {
			return ErrDataGap
		}
		if saved.EndOffset > observed.StableEndOffset {
			return ErrEndRegressed
		}
	}
	return nil
}
