package nafka

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"maps"
	"slices"
)

// MaxTransferPlanBytes 限制完整转发计划的共同归档容量。
const MaxTransferPlanBytes = 16 << 20

const (
	transferPlanMagic = "NSKTPL01"
	transferSpecMagic = "NSKTSP01"
)

// Encode 业务作用：归档原冻结来源和完整的目标合同，供后续从同一批准路由接续。
// 参数说明: 无。
// 返回：NSKTPL01 规范正文与 SHA-256 校验和。非法或超限计划拒绝归档。
func (p TransferPlan) Encode() ([]byte, error) {
	spec, err := p.checkedSpec()
	if err != nil {
		return nil, err
	}
	replay, err := p.Replay.Encode()
	if err != nil || len(transferPlanMagic)+4+len(replay)+len(spec)+sha256.Size > MaxTransferPlanBytes {
		return nil, ErrTransferConfig
	}
	archive := []byte(transferPlanMagic)
	archive = binary.BigEndian.AppendUint32(archive, uint32(len(replay)))
	archive = append(archive, replay...)
	archive = append(archive, spec...)
	digest := sha256.Sum256(archive)
	return append(archive, digest[:]...), nil
}

// checkedSpec 业务作用：先复验来源与目标合同，确认转发语义与持久处理指纹仍一致。
// 参数说明: 无。
// 返回：可用作共同处理指纹的规范目标正文。可变字段发生变化时拒绝旧指纹。
func (p TransferPlan) checkedSpec() ([]byte, error) {
	if err := p.Replay.Validate(); err != nil {
		return nil, ErrTransferConfig
	}
	if err := p.Target.Validate(); err != nil {
		return nil, err
	}
	if err := p.PayloadPolicy.Validate(); err != nil {
		return nil, err
	}
	if err := p.validateRoutes(); err != nil {
		return nil, err
	}
	spec := p.encodeSpec()
	digest := sha256.Sum256(spec)
	if p.Replay.PipelineFingerprint != hex.EncodeToString(digest[:]) {
		return nil, ErrTransferContract
	}
	return spec, nil
}

// encodeSpec 业务作用：将已校验的目标身份、固定路由和正文语义编码为可跨语言计算的指纹输入。
// 参数说明: 无。
// 返回：NSKTSP01 规范正文，映射顺序及整数宽度与归档保持一致。
func (p TransferPlan) encodeSpec() []byte {
	target := p.Target
	payload := []byte(transferSpecMagic)
	for _, field := range [...]string{target.SourceID, target.ClusterID, target.Lane} {
		payload = appendReplayText(payload, field)
	}
	payload = append(payload, p.MaxHops)
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(target.TopicGenerations)))
	for _, topic := range slices.Sorted(maps.Keys(target.TopicGenerations)) {
		payload = appendReplayText(payload, topic)
		payload = appendReplayText(payload, target.TopicGenerations[topic])
	}
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(target.Partitions)))
	for _, partition := range target.Partitions {
		payload = appendTransferPartition(payload, partition)
	}
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(p.Routes)))
	for _, route := range p.Routes {
		payload = appendTransferPartition(payload, route.Source)
		payload = appendTransferPartition(payload, route.Destination)
	}
	policy := p.PayloadPolicy
	payload = append(payload, byte(policy.Kind))
	payload = appendReplayText(payload, policy.SourceRegistry)
	payload = appendReplayText(payload, policy.DestinationRegistry)
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(policy.Schemas)))
	for _, schema := range policy.Schemas {
		payload = binary.BigEndian.AppendUint32(payload, uint32(schema.SourceID))
		payload = binary.BigEndian.AppendUint32(payload, uint32(schema.DestinationID))
		payload = append(payload, byte(schema.Kind))
		payload, _ = hex.AppendDecode(payload, []byte(schema.SchemaFingerprint))
	}
	return payload
}

// appendTransferPartition 业务作用：使用共同二进制坐标固定目标白名单及路由两端。
// 参数说明：
// - payload：正在构造的规范目标正文。
// - partition：已校验的 Kafka 主题及分区号。
// 返回：追加完整坐标后的正文缓冲。
func appendTransferPartition(payload []byte, partition ConsumerPartition) []byte {
	payload = appendReplayText(payload, partition.Topic)
	return binary.BigEndian.AppendUint32(payload, uint32(partition.Partition))
}

// DecodeTransferPlan 业务作用：恢复同一冻结转发计划，拒绝具有不同编码或未绑定来源的合同。
// 参数说明：
// - archive：已经完整读取的有界转发归档。
// 返回：通过共同校验和与完整重编码的计划。失败时不返回可使用的目标或范围。
func DecodeTransferPlan(archive []byte) (TransferPlan, error) {
	payload := replayArchivePayload(archive, transferPlanMagic, MaxTransferPlanBytes)
	if payload == nil {
		return TransferPlan{}, ErrTransferPlanCorrupt
	}
	reader := replayArchiveReader{remaining: payload}
	length := reader.number(4)
	if length < 40 || length > MaxReplayPlanBytes {
		return TransferPlan{}, ErrTransferPlanCorrupt
	}
	replay, err := DecodeReplayPlan(reader.take(int(length)))
	if err != nil {
		return TransferPlan{}, ErrTransferPlanCorrupt
	}
	plan, err := decodeTransferSpecification(reader.remaining)
	if err != nil {
		return TransferPlan{}, ErrTransferPlanCorrupt
	}
	plan.Replay = replay
	// 除了完整性，复编码还拒绝重复、重排和任何等价字段的非规范表示。
	canonical, err := plan.Encode()
	if err != nil || !bytes.Equal(canonical, archive) {
		return TransferPlan{}, ErrTransferPlanCorrupt
	}
	return plan, nil
}

// decodeTransferSpecification 业务作用：恢复转发和死信回投共用的目标及路由声明。
// 参数说明：
// - encoded：受外层归档约束的完整 NSKTSP01 正文。
// 返回：尚未绑定来源的共同字段。类型、截断或尾随数据不满足唯一表示时拒绝。
func decodeTransferSpecification(encoded []byte) (TransferPlan, error) {
	reader := replayArchiveReader{remaining: encoded}
	if !bytes.Equal(reader.take(len(transferSpecMagic)), []byte(transferSpecMagic)) {
		return TransferPlan{}, ErrTransferPlanCorrupt
	}
	var fields TransferPlan
	readTransferSpec(&reader, &fields)
	if reader.failed || len(reader.remaining) != 0 {
		return TransferPlan{}, ErrTransferPlanCorrupt
	}
	return fields, nil
}

// readTransferSpec 业务作用：在分配目标、路由和映射前按共同归档约束每个集合的容量。
// 参数说明：
// - reader：读取已确认归档标识后的正文游标。
// - plan：接收完整目标字段的计划，调用方在复验之前不使用其内容。
// 返回：无返回值。字段不完整、重复或超限时锁存失败状态。
func readTransferSpec(reader *replayArchiveReader, plan *TransferPlan) {
	plan.Target.SourceID = reader.text(128)
	plan.Target.ClusterID = reader.text(1024)
	plan.Target.Lane = reader.text(64)
	plan.MaxHops = uint8(reader.number(1))
	topicCount := reader.count()
	plan.Target.TopicGenerations = make(map[string]string, topicCount)
	for range topicCount {
		topic, generation := reader.text(249), reader.text(1024)
		if _, exists := plan.Target.TopicGenerations[topic]; exists || reader.failed {
			reader.failed = true
			return
		}
		plan.Target.TopicGenerations[topic] = generation
	}
	plan.Target.Partitions = make([]ConsumerPartition, reader.count())
	for index := range plan.Target.Partitions {
		plan.Target.Partitions[index] = readTransferPartition(reader)
	}
	plan.Routes = make([]TransferRoute, reader.count())
	for index := range plan.Routes {
		plan.Routes[index] = TransferRoute{
			Source:      readTransferPartition(reader),
			Destination: readTransferPartition(reader),
		}
	}
	plan.PayloadPolicy.Kind = TransferPayloadKind(reader.number(1))
	plan.PayloadPolicy.SourceRegistry = reader.textField(128, true)
	plan.PayloadPolicy.DestinationRegistry = reader.textField(128, true)
	count := reader.number(4)
	if reader.failed || count > maxReplayPartitions {
		reader.failed = true
		return
	}
	for range count {
		schema := TransferSchemaMapping{
			SourceID:          int32(reader.number(4)),
			DestinationID:     int32(reader.number(4)),
			Kind:              TransferSchemaKind(reader.number(1)),
			SchemaFingerprint: hex.EncodeToString(reader.take(sha256.Size)),
		}
		if reader.failed {
			return
		}
		plan.PayloadPolicy.Schemas = append(plan.PayloadPolicy.Schemas, schema)
	}
}

// readTransferPartition 业务作用：解读路由及白名单共有的固定物理坐标。
// 参数说明：
// - reader：已经限定正文边界的游标。
// 返回：保留原符号位模式的 Kafka 分区，合法性由目标及路由合同统一校验。
func readTransferPartition(reader *replayArchiveReader) ConsumerPartition {
	return ConsumerPartition{
		Topic:     reader.text(249),
		Partition: int32(reader.number(4)),
	}
}
