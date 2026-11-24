package nafka

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"unicode/utf8"
)

var (
	ErrDltReplayPlanCorrupt = errors.New("Kafka dead-letter replay plan archive is corrupt")
	ErrDltReplayContract    = errors.New("Kafka dead-letter replay contract does not match")
)

const (
	// MaxDltReplayPlanBytes 限制完整回投计划的共同归档容量。
	MaxDltReplayPlanBytes = 16 << 20
	dltReplayPlanMagic    = "NSKDPL01"
	dltReplaySpecMagic    = "NSKDSP01"
	maxDltReplayGroups    = 256
)

// DltInvalidPolicy 指定无法安全回投的死信是否进入固定隔离分区。零值表示停止。
type DltInvalidPolicy struct {
	Quarantine *ConsumerPartition
}

// DltReplayPlan 固定已经观察到的死信读取范围、原坐标路由、处理及隔离策略。
type DltReplayPlan struct {
	Replay        ReplayPlan
	Target        TransferTarget
	Routes        []TransferRoute
	OriginGroups  []string
	PayloadPolicy TransferPayloadPolicy
	InvalidPolicy DltInvalidPolicy
	MaxReplays    uint8
}

// FreezeDltReplayPlan 业务作用：以固定目标、过滤规则和隔离语义为原有死信读取范围重绑持久合同。
// 参数说明：
// - sourceRanges：从真实死信 Kafka 观测冻结的只读范围。
// - target：经批准的完整目标集群、资源和发布通道。
// - routes：从原失败的主题及分区到固定输出的映射，来源来自死信证据。
// - originGroups：精确的原消费组列表，空集合允许所有有效来源组。
// - policy：回投使用的原文或双 Registry 策略。
// - invalid：失败时停止或隔离到独立固定分区的合同。
// - maxReplays：同一原事件允许的回投次数，范围 1 至 16。
// 返回：独立、可保存的完整计划。处理指纹从回投合同派生，构造不取得写入权。
func FreezeDltReplayPlan(sourceRanges ReplayPlan, target TransferTarget, routes []TransferRoute, originGroups []string,
	policy TransferPayloadPolicy, invalid DltInvalidPolicy, maxReplays uint8) (DltReplayPlan, error) {
	if err := sourceRanges.Validate(); err != nil || len(routes) == 0 || len(routes) > maxReplayPartitions ||
		len(originGroups) > maxDltReplayGroups || target.Validate() != nil || policy.Validate() != nil {
		return DltReplayPlan{}, ErrDltReplayConfig
	}
	for _, group := range originGroups {
		if !validDltReplayGroup(group) {
			return DltReplayPlan{}, ErrDltReplayConfig
		}
	}
	plan := DltReplayPlan{
		Replay:        sourceRanges,
		Target:        target,
		Routes:        slices.Clone(routes),
		OriginGroups:  slices.Clone(originGroups),
		PayloadPolicy: policy,
		InvalidPolicy: invalid,
		MaxReplays:    maxReplays,
	}
	plan.Replay.TopicGenerations = maps.Clone(sourceRanges.TopicGenerations)
	plan.Replay.Ranges = slices.Clone(sourceRanges.Ranges)
	plan.Target.TopicGenerations = maps.Clone(target.TopicGenerations)
	plan.Target.Partitions = slices.Clone(target.Partitions)
	plan.PayloadPolicy.Schemas = slices.Clone(policy.Schemas)
	if invalid.Quarantine != nil {
		coordinate := *invalid.Quarantine
		plan.InvalidPolicy.Quarantine = &coordinate
	}
	slices.SortFunc(plan.Routes, func(left, right TransferRoute) int {
		return compareKafkaPartition(left.Source, right.Source)
	})
	slices.Sort(plan.OriginGroups)
	spec, err := plan.spec()
	if err != nil {
		return DltReplayPlan{}, err
	}
	// 使用独立回投语义重绑持久范围，旧处理器或策略的 checkpoint 不能授权当前任务。
	digest := sha256.Sum256(spec)
	plan.Replay.PipelineFingerprint = hex.EncodeToString(digest[:])
	return plan, nil
}

// Validate 业务作用：复验当前公开字段仍属于原批准的回投合同。
// 参数说明: 无。
// 返回：过滤、目标、范围、隔离和持久处理摘要均匹配时成功。
func (p DltReplayPlan) Validate() error {
	_, err := p.checkedSpec()
	return err
}

// checkedSpec 业务作用：在保存和采用计划前核对完整规范策略对应同一持久处理指纹。
// 参数说明: 无。
// 返回：原批准策略正文。改变路由或过滤等成功条件后拒绝旧指纹复用。
func (p DltReplayPlan) checkedSpec() ([]byte, error) {
	spec, err := p.spec()
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(spec)
	if p.Replay.PipelineFingerprint != hex.EncodeToString(digest[:]) {
		return nil, ErrDltReplayContract
	}
	return spec, nil
}

// spec 业务作用：以共同大端正文明确定义回投成功语义，同时复用目标资源和 schema 的表达。
// 参数说明: 无。
// 返回：已校验的 NSKDSP01 正文。需要的输出分区、隔离与来源规则不完整时拒绝。
func (p DltReplayPlan) spec() ([]byte, error) {
	if p.Replay.Validate() != nil || p.Target.Validate() != nil || p.PayloadPolicy.Validate() != nil ||
		len(p.Routes) == 0 || len(p.Routes) > maxReplayPartitions || len(p.OriginGroups) > maxDltReplayGroups ||
		p.MaxReplays < 1 || p.MaxReplays > 16 {
		return nil, ErrDltReplayConfig
	}
	for index, group := range p.OriginGroups {
		if !validDltReplayGroup(group) || index > 0 && p.OriginGroups[index-1] >= group {
			return nil, ErrDltReplayConfig
		}
	}
	usedTopics := make(map[string]struct{}, len(p.Target.TopicGenerations))
	quarantine := p.InvalidPolicy.Quarantine
	for index, route := range p.Routes {
		if !kafkaIdentity(route.Source.Topic, 249) || route.Source.Partition < 0 ||
			index > 0 && compareKafkaPartition(p.Routes[index-1].Source, route.Source) >= 0 ||
			quarantine != nil && *quarantine == route.Destination || !p.allowedOutput(route.Destination) {
			return nil, ErrDltReplayConfig
		}
		usedTopics[route.Destination.Topic] = struct{}{}
	}
	if quarantine != nil {
		// 隔离分区也必须属于已批准的完整物理目标，且不能成为任何普通回投路由的输出。
		if !p.allowedOutput(*quarantine) {
			return nil, ErrDltReplayConfig
		}
		usedTopics[quarantine.Topic] = struct{}{}
	}
	if len(usedTopics) != len(p.Target.TopicGenerations) {
		return nil, ErrDltReplayConfig
	}
	common := TransferPlan{
		Target:        p.Target,
		Routes:        p.Routes,
		PayloadPolicy: p.PayloadPolicy,
		MaxHops:       p.MaxReplays,
	}.encodeSpec()
	payload := []byte(dltReplaySpecMagic)
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(common)))
	payload = append(payload, common...)
	payload = binary.BigEndian.AppendUint16(payload, uint16(len(p.OriginGroups)))
	for _, group := range p.OriginGroups {
		payload = appendReplayText(payload, group)
	}
	if quarantine == nil {
		return append(payload, 0), nil
	}
	return appendTransferPartition(append(payload, 1), *quarantine), nil
}

// allowedOutput 业务作用：将业务回投和隔离输出限定到批准分区，拒绝直接写回正在读取的同集群死信主题。
// 参数说明：
// - coordinate：拟使用的目标物理分区。
// 返回：属于固定输出且不会向当前读取的死信主题写回时为 true。
func (p DltReplayPlan) allowedOutput(coordinate ConsumerPartition) bool {
	if _, ok := slices.BinarySearchFunc(p.Target.Partitions, coordinate, compareKafkaPartition); !ok {
		return false
	}
	_, currentInput := p.Replay.TopicGenerations[coordinate.Topic]
	return p.Replay.ClusterID != p.Target.ClusterID || !currentInput
}

// validDltReplayGroup 业务作用：保持来源组筛选的原始 UTF-8 字节语义，不把不同名称合并。
// 参数说明：
// - group：控制面提供的原消费组。
// 返回：非空、有界且为有效 UTF-8 时为 true。
func validDltReplayGroup(group string) bool {
	return len(group) > 0 && len(group) <= 1024 && utf8.ValidString(group)
}

// Encode 业务作用：完整保存原死信范围与回投及隔离条件，接续不重新观察新的末尾。
// 参数说明: 无。
// 返回：有界 NSKDPL01 归档及 SHA-256。非法计划拒绝输出。
func (p DltReplayPlan) Encode() ([]byte, error) {
	spec, err := p.checkedSpec()
	if err != nil {
		return nil, err
	}
	replay, err := p.Replay.Encode()
	if err != nil || len(dltReplayPlanMagic)+4+len(replay)+len(spec)+sha256.Size > MaxDltReplayPlanBytes {
		return nil, ErrDltReplayConfig
	}
	archive := []byte(dltReplayPlanMagic)
	archive = binary.BigEndian.AppendUint32(archive, uint32(len(replay)))
	archive = append(archive, replay...)
	archive = append(archive, spec...)
	digest := sha256.Sum256(archive)
	return append(archive, digest[:]...), nil
}

// DecodeDltReplayPlan 业务作用：验证归档后恢复同一死信回投计划，不采用变更过的路由或过滤条件。
// 参数说明：
// - archive：从持久存储完整读出的有界计划字节。
// 返回：经过 SHA-256 和规范重编码的原计划。任何不明确的条件均拒绝。
func DecodeDltReplayPlan(archive []byte) (DltReplayPlan, error) {
	payload := replayArchivePayload(archive, dltReplayPlanMagic, MaxDltReplayPlanBytes)
	if payload == nil {
		return DltReplayPlan{}, ErrDltReplayPlanCorrupt
	}
	reader := replayArchiveReader{remaining: payload}
	length := reader.number(4)
	if length < 40 || length > MaxReplayPlanBytes {
		return DltReplayPlan{}, ErrDltReplayPlanCorrupt
	}
	replay, err := DecodeReplayPlan(reader.take(int(length)))
	if err != nil || !bytes.Equal(reader.take(len(dltReplaySpecMagic)), []byte(dltReplaySpecMagic)) {
		return DltReplayPlan{}, ErrDltReplayPlanCorrupt
	}
	length = reader.number(4)
	if length < uint64(len(transferSpecMagic)) || length > MaxTransferPlanBytes {
		return DltReplayPlan{}, ErrDltReplayPlanCorrupt
	}
	common, err := decodeTransferSpecification(reader.take(int(length)))
	if err != nil {
		return DltReplayPlan{}, ErrDltReplayPlanCorrupt
	}
	plan := DltReplayPlan{
		Replay:        replay,
		Target:        common.Target,
		Routes:        common.Routes,
		PayloadPolicy: common.PayloadPolicy,
		MaxReplays:    common.MaxHops,
	}
	count := int(reader.number(2))
	if reader.failed || count > maxDltReplayGroups {
		return DltReplayPlan{}, ErrDltReplayPlanCorrupt
	}
	for range count {
		size := int(reader.number(2))
		if size < 1 || size > 1024 {
			return DltReplayPlan{}, ErrDltReplayPlanCorrupt
		}
		group := string(reader.take(size))
		if reader.failed || !validDltReplayGroup(group) {
			return DltReplayPlan{}, ErrDltReplayPlanCorrupt
		}
		plan.OriginGroups = append(plan.OriginGroups, group)
	}
	switch reader.number(1) {
	case 0:
	case 1:
		coordinate := readTransferPartition(&reader)
		plan.InvalidPolicy.Quarantine = &coordinate
	default:
		return DltReplayPlan{}, ErrDltReplayPlanCorrupt
	}
	if reader.failed || len(reader.remaining) != 0 {
		return DltReplayPlan{}, ErrDltReplayPlanCorrupt
	}
	canonical, err := plan.Encode()
	if err != nil || !bytes.Equal(archive, canonical) {
		return DltReplayPlan{}, ErrDltReplayPlanCorrupt
	}
	return plan, nil
}
