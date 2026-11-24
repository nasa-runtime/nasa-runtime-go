package nafka

import (
	"encoding/base64"
	"errors"
	"maps"
	"math"
)

// ErrReplayTimestampMissing 表示显式时间起点要求有命中，但至少一个分区没有返回位置。
var ErrReplayTimestampMissing = errors.New("Kafka replay timestamp is missing for a required partition")

// ReplayLimits 固定与在线消费独立的回放速率、容量和分区并行度。
type ReplayLimits struct {
	RecordsPerSecond   uint64
	BytesPerSecond     uint64
	MaxInFlightRecords uint32
	MaxInFlightBytes   uint64
	Concurrency        uint32
}

// DefaultReplayLimits 业务作用：为有限回放提供与在线消费独立的默认资源预算。
// 参数说明: 无。
// 返回：每秒 1000 条与 16 MiB，最多 256 条、16 MiB 在途以及单分区执行。
func DefaultReplayLimits() ReplayLimits {
	return ReplayLimits{
		RecordsPerSecond:   1000,
		BytesPerSecond:     16 << 20,
		MaxInFlightRecords: 256,
		MaxInFlightBytes:   16 << 20,
		Concurrency:        1,
	}
}

// Validate 业务作用：确保回放额度可被跨语言执行端一致解释。
// 参数说明: 无。
// 返回：额度和分区并行度符合共同边界时成功。速率零表示无此限速。
func (l ReplayLimits) Validate() error {
	if l.RecordsPerSecond > math.MaxInt64 || l.BytesPerSecond > math.MaxInt64 ||
		l.MaxInFlightRecords < 1 || l.MaxInFlightRecords > 1_000_000 ||
		l.MaxInFlightBytes < 1 || l.MaxInFlightBytes > math.MaxInt64 ||
		l.Concurrency < 1 || l.Concurrency > 256 || l.Concurrency > l.MaxInFlightRecords {
		return ErrReplayConfig
	}
	return nil
}

// ReplayPosition 固定一个分区的开始、排他结束及下一读取位置。
type ReplayPosition struct {
	ConsumerPartition
	StartOffset int64
	EndOffset   int64
	NextOffset  int64
}

// Validate 业务作用：保证回放范围与进度是一个合法 Kafka 分区的连续坐标。
// 参数说明: 无。
// 返回：主题、分区、起止和进度均有确定解释时成功。
func (p ReplayPosition) Validate() error {
	if !kafkaIdentity(p.Topic, 249) || p.Partition < 0 || p.StartOffset < 0 ||
		p.EndOffset < p.StartOffset || p.NextOffset < p.StartOffset || p.NextOffset > p.EndOffset {
		return ErrReplayConfig
	}
	return nil
}

// ReplayStartKind 选择用于冻结已提交回放范围的起点。
type ReplayStartKind uint8

const (
	ReplayStartEarliest ReplayStartKind = iota
	ReplayStartOffsets
	ReplayStartTimestamp
)

// ReplayMissingTimestamp 指定 Kafka 时间查询无匹配时的显式处理规则。
type ReplayMissingTimestamp uint8

const (
	ReplayFreezeEnd ReplayMissingTimestamp = iota
	ReplayRejectMissingTimestamp
)

// ReplayStart 指定一次性起点。恢复使用原计划的固定范围和持久进度。
type ReplayStart struct {
	Kind             ReplayStartKind
	Offsets          map[ConsumerPartition]int64
	MissingTimestamp ReplayMissingTimestamp
}

// ReplayPlanConfig 为一次物理观测补充稳定任务、资源代次和业务处理合同。
type ReplayPlanConfig struct {
	TaskID              string
	SourceID            string
	TopicGenerations    map[string]string
	PipelineFingerprint string
	Limits              ReplayLimits
	Start               ReplayStart
}

// ReplayPlan 保存跨语言可归档的有限回放合同，Ranges 中 NextOffset 始终等于 StartOffset。
type ReplayPlan struct {
	TaskID              string
	SourceID            string
	ClusterID           string
	TopicGenerations    map[string]string
	PipelineFingerprint string
	Limits              ReplayLimits
	Ranges              []ReplayPosition
}

// TopicGenerations 业务作用：把同一轮 Kafka 真实 TopicID 写成可放入回放计划的资源代次。
// 参数说明: 无。
// 返回：每个主题独立的 URL 安全 Base64 代次字符串，观测不完整或代次互相矛盾时拒绝。
func (o ReplayObservation) TopicGenerations() (map[string]string, error) {
	if err := o.validate(); err != nil {
		return nil, err
	}
	result := make(map[string]string)
	for _, partition := range o.Partitions {
		if _, ok := result[partition.Topic]; !ok {
			result[partition.Topic] = base64.RawURLEncoding.EncodeToString(partition.TopicID[:])
		}
	}
	return result, nil
}

// validate 业务作用：使用公开观测前复验分区范围的完整性和共同物理身份。
// 参数说明: 无。
// 返回：同一集群内每个主题具有完整、严格排序的分区及时间证据时成功。
func (o ReplayObservation) validate() error {
	if !replayToken(o.ClusterID, 1024) || len(o.Partitions) == 0 || len(o.Partitions) > maxReplayPartitions ||
		o.TimestampMillis != nil && *o.TimestampMillis < 0 {
		return ErrReplayConfig
	}
	previous := PartitionObservation{Partition: -1}
	for _, partition := range o.Partitions {
		position := ReplayPosition{
			ConsumerPartition: ConsumerPartition{
				Topic:     partition.Topic,
				Partition: partition.Partition,
			},
			StartOffset: partition.BeginningOffset,
			EndOffset:   partition.StableEndOffset,
			NextOffset:  partition.BeginningOffset,
		}
		if err := position.Validate(); err != nil {
			return err
		}
		if partition.ClusterID != o.ClusterID || partition.TopicID == [16]byte{} ||
			partition.PartitionCount < 1 || partition.Partition >= partition.PartitionCount ||
			partition.TimestampOffset != nil && (*partition.TimestampOffset < 0 || o.TimestampMillis == nil) {
			return ErrReplayConfig
		}
		if partition.Topic == previous.Topic {
			if partition.Partition != previous.Partition+1 || partition.TopicID != previous.TopicID ||
				partition.PartitionCount != previous.PartitionCount {
				return ErrReplayConfig
			}
		} else if partition.Topic <= previous.Topic || partition.Partition != 0 ||
			previous.Partition != previous.PartitionCount-1 {
			return ErrReplayConfig
		}
		previous = partition.PartitionObservation
	}
	if previous.Partition != previous.PartitionCount-1 {
		return ErrReplayConfig
	}
	return nil
}

// FreezeReplayPlan 业务作用：冻结一次实际观测和业务授权的起点、身份、资源代次与处理合同。
// 参数说明：
// - observation：包含所有选定物理主题和分区的 Kafka 范围。
// - config：稳定任务、来源、处理摘要、外部资源代次、预算和起点政策。
// 返回：范围独立的完整计划。保留缺口、超出已提交末尾或不可满足的时间政策均拒绝。
func FreezeReplayPlan(observation ReplayObservation, config ReplayPlanConfig) (ReplayPlan, error) {
	if err := observation.validate(); err != nil {
		return ReplayPlan{}, err
	}
	start := config.Start
	if start.Kind > ReplayStartTimestamp || start.MissingTimestamp > ReplayRejectMissingTimestamp ||
		start.Kind != ReplayStartTimestamp && start.MissingTimestamp != ReplayFreezeEnd ||
		start.Kind != ReplayStartOffsets && start.Offsets != nil ||
		start.Kind == ReplayStartOffsets && len(start.Offsets) != len(observation.Partitions) ||
		start.Kind == ReplayStartTimestamp && observation.TimestampMillis == nil {
		return ReplayPlan{}, ErrReplayConfig
	}
	ranges := make([]ReplayPosition, 0, len(observation.Partitions))
	for _, partition := range observation.Partitions {
		coordinate := ConsumerPartition{
			Topic:     partition.Topic,
			Partition: partition.Partition,
		}
		offset := partition.BeginningOffset
		switch start.Kind {
		case ReplayStartOffsets:
			var found bool
			offset, found = start.Offsets[coordinate]
			if !found || offset < 0 {
				return ReplayPlan{}, ErrReplayConfig
			}
		case ReplayStartTimestamp:
			if partition.TimestampOffset != nil {
				offset = min(*partition.TimestampOffset, partition.StableEndOffset)
			} else if start.MissingTimestamp == ReplayFreezeEnd {
				offset = partition.StableEndOffset
			} else {
				return ReplayPlan{}, ErrReplayTimestampMissing
			}
		}
		if offset < partition.BeginningOffset {
			return ReplayPlan{}, ErrDataGap
		}
		if offset > partition.StableEndOffset {
			return ReplayPlan{}, ErrEndRegressed
		}
		ranges = append(ranges, ReplayPosition{
			ConsumerPartition: coordinate,
			StartOffset:       offset,
			EndOffset:         partition.StableEndOffset,
			NextOffset:        offset,
		})
	}
	plan := ReplayPlan{
		TaskID:              config.TaskID,
		SourceID:            config.SourceID,
		ClusterID:           observation.ClusterID,
		TopicGenerations:    maps.Clone(config.TopicGenerations),
		PipelineFingerprint: config.PipelineFingerprint,
		Limits:              config.Limits,
		Ranges:              ranges,
	}
	if err := plan.Validate(); err != nil {
		return ReplayPlan{}, err
	}
	return plan, nil
}

// Validate 业务作用：复验公开可变计划的冻结身份、预算和完整初始范围。
// 参数说明: 无。
// 返回：主题代次完整、范围严格有序且满足共同归档合同后成功。
func (p ReplayPlan) Validate() error {
	if !validReplayTask(p.TaskID) || !replayToken(p.SourceID, 128) || !replayToken(p.ClusterID, 1024) ||
		!replayFingerprint(p.PipelineFingerprint) || len(p.Ranges) < 1 || len(p.Ranges) > maxReplayPartitions ||
		len(p.TopicGenerations) < 1 || len(p.TopicGenerations) > len(p.Ranges) {
		return ErrReplayConfig
	}
	if err := p.Limits.Validate(); err != nil {
		return err
	}
	var topics int
	for i, position := range p.Ranges {
		if err := position.Validate(); err != nil {
			return err
		}
		if position.NextOffset != position.StartOffset ||
			i > 0 && compareKafkaPartition(p.Ranges[i-1].ConsumerPartition, position.ConsumerPartition) >= 0 {
			return ErrReplayConfig
		}
		if i == 0 || p.Ranges[i-1].Topic != position.Topic {
			if !replayToken(p.TopicGenerations[position.Topic], 1024) {
				return ErrReplayConfig
			}
			topics++
		}
	}
	if topics != len(p.TopicGenerations) {
		return ErrReplayConfig
	}
	return nil
}

// replayToken 业务作用：检查跨语言归档中的可见 ASCII 业务标识。
// 参数说明：
// - value：待编码的原始业务标识。
// - limit：该字段的最大原始字节长度。
// 返回：可见 ASCII 且有界时为 true。
func replayToken(value string, limit int) bool {
	if len(value) == 0 || len(value) > limit {
		return false
	}
	for i := range len(value) {
		if value[i] < 33 || value[i] > 126 {
			return false
		}
	}
	return true
}

// validReplayTask 业务作用：保证任务 ID 可跨语言用于独占权及持久状态。
// 参数说明：
// - task：稳定任务身份，首字节必须是字母或数字。
// 返回：不带目录语义且可由各端规范表示时为 true。
func validReplayTask(task string) bool {
	if !kafkaIdentity(task, 128) {
		return false
	}
	first := task[0]
	return first >= '0' && first <= '9' || first >= 'a' && first <= 'z' || first >= 'A' && first <= 'Z'
}

// replayFingerprint 业务作用：检查处理合同或持久进度使用的共同 SHA-256 摘要表示。
// 参数说明：
// - value：64 字节的小写十六进制摘要文本。
// 返回：能规范解读为完整 SHA-256 摘要时为 true。
func replayFingerprint(value string) bool {
	if len(value) != 64 {
		return false
	}
	for i := range len(value) {
		if c := value[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
