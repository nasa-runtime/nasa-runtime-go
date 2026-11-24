package nafka

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"regexp"
	"slices"
)

var (
	ErrTransferConfig           = errors.New("Kafka transfer configuration is invalid")
	ErrTransferPlanCorrupt      = errors.New("Kafka transfer plan archive is corrupt")
	ErrTransferContract         = errors.New("Kafka transfer processing contract does not match")
	ErrTransferTargetIdentity   = errors.New("Kafka transfer target identity changed")
	ErrTransferTargetPartitions = errors.New("Kafka transfer target partitions changed")
	ErrTransferObservation      = errors.New("Kafka transfer target observation is invalid")
)

var transferLaneName = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

// TransferRoute 将一个冻结来源分区映射到明确批准的目标分区。
type TransferRoute struct {
	Source      ConsumerPartition
	Destination ConsumerPartition
}

// TransferTarget 固定目标源、集群、独立发布通道、主题代次及选定主题的全部分区。
type TransferTarget struct {
	SourceID         string
	ClusterID        string
	Lane             string
	TopicGenerations map[string]string
	Partitions       []ConsumerPartition
}

// NewTransferTarget 业务作用：从真实目标观测提取资源身份，排除不断移动的日志位置。
// 参数说明：
// - sourceID：发布通道所在的逻辑数据源。
// - lane：本任务选定的目标发布通道。
// - observation：选定目标主题的完整 Kafka 观测。
// - generations：本次观测对应的每个主题资源代次。
// 返回：供路由和处理合同使用的独立目标声明。观测或身份不完整时拒绝。
func NewTransferTarget(sourceID, lane string, observation ReplayObservation, generations map[string]string) (TransferTarget, error) {
	if err := observation.validate(); err != nil {
		return TransferTarget{}, ErrTransferConfig
	}
	target := TransferTarget{
		SourceID:         sourceID,
		ClusterID:        observation.ClusterID,
		Lane:             lane,
		TopicGenerations: maps.Clone(generations),
		Partitions:       make([]ConsumerPartition, 0, len(observation.Partitions)),
	}
	for _, partition := range observation.Partitions {
		target.Partitions = append(target.Partitions, ConsumerPartition{
			Topic:     partition.Topic,
			Partition: partition.Partition,
		})
	}
	if err := target.Validate(); err != nil {
		return TransferTarget{}, err
	}
	return target, nil
}

// Validate 业务作用：复验公开目标的身份、分区顺序和资源目录之间的完整对应关系。
// 参数说明: 无。
// 返回：目标结构合法时成功。实际集群是否仍具有这些资源由 ValidateCurrent 确认。
func (t TransferTarget) Validate() error {
	if !replayToken(t.SourceID, 128) || !replayToken(t.ClusterID, 1024) || !transferLaneName.MatchString(t.Lane) ||
		len(t.Partitions) == 0 || len(t.Partitions) > maxReplayPartitions {
		return ErrTransferConfig
	}
	topics := 0
	var previous ConsumerPartition
	for index, partition := range t.Partitions {
		if !kafkaIdentity(partition.Topic, 249) || partition.Partition < 0 ||
			index > 0 && compareKafkaPartition(previous, partition) >= 0 {
			return ErrTransferConfig
		}
		if partition.Topic != previous.Topic {
			if !replayToken(t.TopicGenerations[partition.Topic], 1024) {
				return ErrTransferConfig
			}
			topics++
		}
		previous = partition
	}
	if len(t.TopicGenerations) != topics {
		return ErrTransferConfig
	}
	return nil
}

// ValidateCurrent 业务作用：在批准目标发生代次或分区变化时拒绝采用旧路由。
// 参数说明：
// - current：重新获取的完整目标集群观测。
// - generations：重新核对的目标主题代次目录。
// 返回：集群、代次和完整分区集合与批准目标一致时成功。日志增长不改变目标身份。
func (t TransferTarget) ValidateCurrent(current ReplayObservation, generations map[string]string) error {
	if err := t.Validate(); err != nil {
		return err
	}
	if err := current.validate(); err != nil {
		return ErrTransferObservation
	}
	// 同名主题可能已重建，必须先确认当前集群和代次才能比较原分区合同。
	if t.ClusterID != current.ClusterID || !maps.Equal(t.TopicGenerations, generations) {
		return ErrTransferTargetIdentity
	}
	if len(t.Partitions) != len(current.Partitions) {
		return ErrTransferTargetPartitions
	}
	for index, partition := range current.Partitions {
		approved := t.Partitions[index]
		if partition.Topic != approved.Topic || partition.Partition != approved.Partition {
			return ErrTransferTargetPartitions
		}
	}
	return nil
}

// TransferPayloadKind 指定转发时如何解释原始消息正文。
type TransferPayloadKind uint8

const (
	TransferPayloadOpaque TransferPayloadKind = iota
	TransferPayloadConfluent
)

// TransferSchemaKind 指定来源与目标共享的 Confluent schema 类别。
type TransferSchemaKind uint8

const (
	TransferSchemaAvro TransferSchemaKind = iota + 1
	TransferSchemaProtobuf
	TransferSchemaJSON
)

// TransferSchemaMapping 将同类且正文摘要一致的来源和目标 schema ID 配对。
type TransferSchemaMapping struct {
	SourceID          int32
	DestinationID     int32
	Kind              TransferSchemaKind
	SchemaFingerprint string
}

// TransferPayloadPolicy 保存明确的透传或双 Registry ID 映射策略，零值为原文透传。
type TransferPayloadPolicy struct {
	Kind                TransferPayloadKind
	SourceRegistry      string
	DestinationRegistry string
	Schemas             []TransferSchemaMapping
}

// NewConfluentTransferPolicy 业务作用：冻结按来源 ID 排序的批准映射，拒绝同一来源 ID 的多个解释。
// 参数说明：
// - sourceRegistry：来源 Registry 的稳定逻辑身份。
// - destinationRegistry：目标 Registry 的稳定逻辑身份。
// - schemas：已由业务批准的来源和目标 ID、类别及共同正文指纹。
// 返回：独立的规范策略。构造不连接或变更 Registry。
func NewConfluentTransferPolicy(sourceRegistry, destinationRegistry string, schemas []TransferSchemaMapping) (TransferPayloadPolicy, error) {
	if len(schemas) == 0 || len(schemas) > maxReplayPartitions {
		return TransferPayloadPolicy{}, ErrTransferConfig
	}
	policy := TransferPayloadPolicy{
		Kind:                TransferPayloadConfluent,
		SourceRegistry:      sourceRegistry,
		DestinationRegistry: destinationRegistry,
		Schemas:             slices.Clone(schemas),
	}
	slices.SortFunc(policy.Schemas, func(left, right TransferSchemaMapping) int {
		return cmp.Compare(left.SourceID, right.SourceID)
	})
	if err := policy.Validate(); err != nil {
		return TransferPayloadPolicy{}, err
	}
	return policy, nil
}

// Validate 业务作用：拒绝未声明的正文语义、类别、Registry 身份和歧义映射。
// 参数说明: 无。
// 返回：同一来源 ID 仅有一个合法解释且字段符合策略时成功。
func (p TransferPayloadPolicy) Validate() error {
	switch p.Kind {
	case TransferPayloadOpaque:
		if p.SourceRegistry != "" || p.DestinationRegistry != "" || len(p.Schemas) != 0 {
			return ErrTransferConfig
		}
	case TransferPayloadConfluent:
		if !replayToken(p.SourceRegistry, 128) || !replayToken(p.DestinationRegistry, 128) ||
			len(p.Schemas) == 0 || len(p.Schemas) > maxReplayPartitions {
			return ErrTransferConfig
		}
		var previous int32
		for _, schema := range p.Schemas {
			if schema.SourceID <= previous || schema.DestinationID <= 0 ||
				schema.Kind < TransferSchemaAvro || schema.Kind > TransferSchemaJSON || !replayFingerprint(schema.SchemaFingerprint) {
				return ErrTransferConfig
			}
			previous = schema.SourceID
		}
	default:
		return ErrTransferConfig
	}
	return nil
}

// TransferPlan 保留固定来源范围，并以目标、路由和正文策略绑定原任务的 checkpoint。
type TransferPlan struct {
	Replay        ReplayPlan
	Target        TransferTarget
	Routes        []TransferRoute
	PayloadPolicy TransferPayloadPolicy
	MaxHops       uint8
}

// FreezeTransferPlan 业务作用：在保留原来源范围的前提下，为转发成功条件冻结新的持久身份。
// 参数说明：
// - sourceRanges：一次只读来源观测冻结的范围。
// - target：完整目标物理身份及发布通道。
// - routes：覆盖全部来源分区的显式目标映射，冻结时按来源排序。
// - policy：完整正文语义及可能存在的 ID 映射。
// - maxHops：允许累计的转发上限，范围 1 至 16。
// 返回：独立的转发计划。处理指纹从目标合同重新派生，旧处理合同的 checkpoint 无法沿用。
func FreezeTransferPlan(sourceRanges ReplayPlan, target TransferTarget, routes []TransferRoute, policy TransferPayloadPolicy, maxHops uint8) (TransferPlan, error) {
	if err := sourceRanges.Validate(); err != nil || len(routes) != len(sourceRanges.Ranges) {
		return TransferPlan{}, ErrTransferConfig
	}
	if err := target.Validate(); err != nil {
		return TransferPlan{}, err
	}
	if err := policy.Validate(); err != nil {
		return TransferPlan{}, err
	}
	plan := TransferPlan{
		Replay:        sourceRanges,
		Target:        target,
		Routes:        slices.Clone(routes),
		PayloadPolicy: policy,
		MaxHops:       maxHops,
	}
	plan.Replay.TopicGenerations = maps.Clone(sourceRanges.TopicGenerations)
	plan.Replay.Ranges = slices.Clone(sourceRanges.Ranges)
	plan.Target.TopicGenerations = maps.Clone(target.TopicGenerations)
	plan.Target.Partitions = slices.Clone(target.Partitions)
	plan.PayloadPolicy.Schemas = slices.Clone(policy.Schemas)
	slices.SortFunc(plan.Routes, func(left, right TransferRoute) int {
		return compareKafkaPartition(left.Source, right.Source)
	})
	if err := plan.validateRoutes(); err != nil {
		return TransferPlan{}, err
	}
	// checkpoint 必须绑定新的目标与正文语义，原处理器的成功记录不能授权转发任务恢复。
	digest := sha256.Sum256(plan.encodeSpec())
	plan.Replay.PipelineFingerprint = hex.EncodeToString(digest[:])
	return plan, nil
}

// Validate 业务作用：复验可变字段后再使用任务合同，防止恢复时静默更换路由或正文语义。
// 参数说明: 无。
// 返回：来源、批准目标和处理指纹均对应同一计划时成功。
func (p TransferPlan) Validate() error {
	_, err := p.checkedSpec()
	return err
}

// validateRoutes 业务作用：要求每个来源都有唯一路由，并且所有目标主题都属于实际用到的白名单。
// 参数说明: 无。
// 返回：覆盖全部来源及目标主题，目标分区均明确批准且转发跳数有界时成功。
func (p TransferPlan) validateRoutes() error {
	if len(p.Routes) != len(p.Replay.Ranges) || p.MaxHops < 1 || p.MaxHops > 16 {
		return ErrTransferConfig
	}
	used := make(map[string]struct{}, len(p.Target.TopicGenerations))
	for index, route := range p.Routes {
		if route.Source != p.Replay.Ranges[index].ConsumerPartition {
			return ErrTransferConfig
		}
		if _, allowed := slices.BinarySearchFunc(p.Target.Partitions, route.Destination, compareKafkaPartition); !allowed {
			return ErrTransferConfig
		}
		used[route.Destination.Topic] = struct{}{}
	}
	if len(used) != len(p.Target.TopicGenerations) {
		return ErrTransferConfig
	}
	return nil
}
