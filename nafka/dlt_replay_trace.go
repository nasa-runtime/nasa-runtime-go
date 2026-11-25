package nafka

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
	"unicode/utf8"
)

const (
	// DltReplayHeader 保存从首次死信读取开始的回投证据及稳定原始事件身份。
	DltReplayHeader      = "x-nasa-dlt-replay"
	dltReplayTraceLegacy = "NSKDRH01"
	dltReplayTraceOrigin = "NSKDRH02"
)

var (
	ErrDltMissingEvidence = errors.New("Kafka dead-letter replay requires original evidence")
	ErrDltReplayLimit     = errors.New("Kafka dead-letter replay count limit is reached")
)

// DltReplayTrace 保留首次物理死信坐标、其业务来源、稳定事件身份及历次回投计数。
type DltReplayTrace struct {
	Origin           TransferResource
	Partition        int32
	Offset           int64
	Timestamp        int64
	OriginalEvidence DltEvidence
	OriginalTransfer *TransferTrace
	EventID          string
	ReplayCount      uint8
	Destination      TransferResource
}

// Validate 业务作用：核对初始死信坐标、原来源和任何嵌套 Transfer 是否仍对应唯一原始事件。
// 参数说明: 无。
// 返回：所有证据均合法且事件 ID 一致才成功，校验不授予来源权限。
func (t DltReplayTrace) Validate() error {
	_, err := t.originalTransferWire()
	return err
}

// originalTransferWire 业务作用：统一验证回投结构，同时取得需保留的历史 Transfer 归档。
// 参数说明: 无。
// 返回：有效的原始 Transfer 证据字节或空，任何坐标、摘要、次数或证据不合法均拒绝。
func (t DltReplayTrace) originalTransferWire() ([]byte, error) {
	if !t.Origin.valid() || !t.Destination.valid() || t.OriginalEvidence.Validate() != nil ||
		t.Partition < 0 || t.Offset < 0 || t.Timestamp < -1 || t.ReplayCount < 1 || t.ReplayCount > 16 {
		return nil, ErrDltEvidence
	}
	if t.OriginalTransfer != nil {
		previous, err := t.OriginalTransfer.Encode()
		if err != nil || t.EventID != t.OriginalTransfer.EventID {
			return nil, ErrDltEvidence
		}
		return previous, nil
	}
	if t.EventID != dltEventID(t.Origin, t.Partition, t.Offset) {
		return nil, ErrDltEvidence
	}
	return nil, nil
}

// ReadDltReplayTrace 业务作用：从有序 Kafka 头取得有效历史回投计数和首次事件位置。
// 参数说明：
// - headers：完整消息头，包含重复项和 null。
// 返回：没有回投字段时返回 nil，别名、重复、损坏及超额内容拒绝。
func ReadDltReplayTrace(headers []Header) (*DltReplayTrace, error) {
	values, err := dltHeaderValues(headers, DltReplayHeader)
	if err != nil || len(values) == 0 {
		return nil, err
	}
	trace, err := DecodeDltReplayTrace(values[DltReplayHeader])
	if err != nil {
		return nil, err
	}
	return &trace, nil
}

// ForwardHeaders 业务作用：按已批准的原坐标路由为当前真实死信生成回投证据。
// 参数说明：
// - record：本次冻结范围内读到的完整死信。
// - destination：必须与原业务坐标绑定的批准回投分区。
// 返回：保留业务头的新集合。组、路由、原证据或回投次数不符时拒绝。
func (p DltReplayPlan) ForwardHeaders(record ReplayRecord, destination ConsumerPartition) ([]Header, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if err := p.validateDltInput(record); err != nil {
		return nil, err
	}
	evidence, err := ReadDltEvidence(record.Headers)
	if err != nil {
		return nil, err
	}
	if evidence == nil {
		return nil, ErrDltMissingEvidence
	}
	source := ConsumerPartition{
		Topic:     evidence.OriginTopic,
		Partition: evidence.OriginPartition,
	}
	index, found := slices.BinarySearchFunc(p.Routes, source, func(route TransferRoute, position ConsumerPartition) int {
		return compareKafkaPartition(route.Source, position)
	})
	_, groupAllowed := slices.BinarySearch(p.OriginGroups, evidence.OriginGroup)
	if !found || p.Routes[index].Destination != destination || len(p.OriginGroups) > 0 && !groupAllowed {
		return nil, ErrDltReplayContract
	}
	if quarantine, err := ReadDltQuarantineTrace(record.Headers); err != nil || quarantine != nil {
		return nil, ErrDltEvidence
	}
	return p.forwardDltHeaders(record, *evidence, destination)
}

// validateDltInput 业务作用：确保拟生成证据的物理来源位于既有死信读取合同内。
// 参数说明：
// - record：将要记录回投或隔离证据的实际 Kafka 记录。
// 返回：物理集群、分区和位点与原冻结范围一致时成功。
func (p DltReplayPlan) validateDltInput(record ReplayRecord) error {
	index, found := slices.BinarySearchFunc(p.Replay.Ranges, record.ConsumerPartition, func(position ReplayPosition, coord ConsumerPartition) int {
		return compareKafkaPartition(position.ConsumerPartition, coord)
	})
	if !found || record.ClusterID != p.Replay.ClusterID || record.Offset < p.Replay.Ranges[index].StartOffset ||
		record.Offset >= p.Replay.Ranges[index].EndOffset {
		return ErrDltReplayContract
	}
	return nil
}

// forwardDltHeaders 业务作用：增加受限回投计数，同时保留首次物理死信和其历史 Transfer 身份。
// 参数说明：
// - record：此前已按冻结计划读出的实际死信原文。
// - evidence：已解析并匹配路由的原业务来源。
// - destination：固定输出分区。
// 返回：去除旧活动 Transfer 及回投证据后追加统一回投头。无效来源或次数超限时拒绝。
func (p DltReplayPlan) forwardDltHeaders(record ReplayRecord, evidence DltEvidence, destination ConsumerPartition) ([]Header, error) {
	trace, err := ReadDltReplayTrace(record.Headers)
	if err != nil {
		return nil, err
	}
	transfer, err := ReadTransferTrace(record.Headers)
	if err != nil {
		return nil, ErrDltEvidence
	}
	output := TransferResource{
		ClusterID:  p.Target.ClusterID,
		Topic:      destination.Topic,
		Generation: p.Target.TopicGenerations[destination.Topic],
	}
	if trace == nil {
		origin := p.dltSourceResource(record)
		identity := dltEventID(origin, record.Partition, record.Offset)
		if transfer != nil {
			identity = transfer.EventID
		}
		trace = &DltReplayTrace{
			Origin:           origin,
			Partition:        record.Partition,
			Offset:           record.Offset,
			Timestamp:        replayTimestampMillis(record.CommittedRecord),
			OriginalEvidence: evidence,
			OriginalTransfer: transfer,
			EventID:          identity,
			ReplayCount:      1,
			Destination:      output,
		}
	} else {
		// 一旦写入历史计数，后续任务即使名称改变也不能重新开始计数。
		if trace.ReplayCount >= p.MaxReplays {
			return nil, ErrDltReplayLimit
		}
		trace.ReplayCount++
		trace.Destination = output
	}
	encoded, err := trace.Encode()
	if err != nil {
		return nil, err
	}
	// 回投已离开原 Transfer 的活动路径。旧身份和路径由回投证据封存，不能出现在活动头中。
	return appendDltTraceHeader(record.Headers, DltReplayHeader, encoded, DltReplayHeader, TransferHeader)
}

// Encode 业务作用：保存首次死信、原失败字段、稳定事件及最新回投条件的规范证据。
// 参数说明: 无。
// 返回：历史字段使用 NSKDRH01，扩展来源使用 NSKDRH02。均附带完整性摘要。
func (t DltReplayTrace) Encode() ([]byte, error) {
	history, err := t.originalTransferWire()
	if err != nil {
		return nil, err
	}
	evidence := t.OriginalEvidence
	magic := dltReplayTraceLegacy
	if evidence.Origin != nil {
		magic = dltReplayTraceOrigin
	}
	payload := appendDltCoordinates([]byte(magic), t.Origin, t.Partition, t.Offset, t.Timestamp)
	payload = appendReplayText(payload, evidence.OriginTopic)
	payload = binary.BigEndian.AppendUint32(payload, uint32(evidence.OriginPartition))
	payload = binary.BigEndian.AppendUint64(payload, uint64(evidence.OriginOffset))
	payload = appendReplayText(payload, evidence.OriginGroup)
	payload = appendReplayText(payload, evidence.Reason)
	payload = binary.BigEndian.AppendUint32(payload, evidence.DeliveryAttempts)
	if evidence.Origin != nil {
		payload = appendReplayText(payload, evidence.Origin.SourceID)
		payload = appendReplayText(payload, evidence.Origin.ClusterID)
	}
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(history)))
	payload = append(payload, history...)
	payload, _ = hex.AppendDecode(payload, []byte(t.EventID))
	payload = append(payload, t.ReplayCount)
	payload = appendTransferResource(payload, t.Destination)
	if len(payload)+sha256.Size > MaxDltEvidenceHeaderBytes {
		return nil, ErrDltEvidence
	}
	digest := sha256.Sum256(payload)
	return append(payload, digest[:]...), nil
}

// DecodeDltReplayTrace 业务作用：复验历史或当前回投头的范围、嵌套证据和唯一字节表达。
// 参数说明：
// - encoded：待使用的完整 Kafka 回投证据头值。
// 返回：完整合法的已回投证据。截断、篡改、错误类型或尾随内容全部拒绝。
func DecodeDltReplayTrace(encoded []byte) (DltReplayTrace, error) {
	if len(encoded) < len(dltReplayTraceLegacy) {
		return DltReplayTrace{}, ErrDltEvidence
	}
	magic := string(encoded[:len(dltReplayTraceLegacy)])
	if magic != dltReplayTraceLegacy && magic != dltReplayTraceOrigin {
		return DltReplayTrace{}, ErrDltEvidence
	}
	payload := replayArchivePayload(encoded, magic, MaxDltEvidenceHeaderBytes)
	if payload == nil {
		return DltReplayTrace{}, ErrDltEvidence
	}
	reader := replayArchiveReader{remaining: payload}
	trace := DltReplayTrace{
		Origin:    readTransferResource(&reader),
		Partition: int32(reader.number(4)),
		Offset:    int64(reader.number(8)),
		Timestamp: int64(reader.number(8)),
		OriginalEvidence: DltEvidence{
			OriginTopic:      readDltText(&reader, 249, false),
			OriginPartition:  int32(reader.number(4)),
			OriginOffset:     int64(reader.number(8)),
			OriginGroup:      readDltText(&reader, 1024, false),
			Reason:           readDltText(&reader, 1024, true),
			DeliveryAttempts: uint32(reader.number(4)),
		},
	}
	if magic == dltReplayTraceOrigin {
		trace.OriginalEvidence.Origin = &DltOrigin{
			SourceID:  readDltText(&reader, 1024, false),
			ClusterID: readDltText(&reader, 1024, false),
		}
	}
	length := reader.number(4)
	if reader.failed || length > MaxDltEvidenceHeaderBytes {
		return DltReplayTrace{}, ErrDltEvidence
	}
	if length > 0 {
		previous, err := DecodeTransferTrace(reader.take(int(length)))
		if err != nil {
			return DltReplayTrace{}, ErrDltEvidence
		}
		trace.OriginalTransfer = &previous
	}
	trace.EventID = hex.EncodeToString(reader.take(sha256.Size))
	trace.ReplayCount = uint8(reader.number(1))
	trace.Destination = readTransferResource(&reader)
	if reader.failed || len(reader.remaining) != 0 {
		return DltReplayTrace{}, ErrDltEvidence
	}
	canonical, err := trace.Encode()
	if err != nil || !bytes.Equal(encoded, canonical) {
		return DltReplayTrace{}, ErrDltEvidence
	}
	return trace, nil
}

// dltSourceResource 业务作用：以实际死信物理坐标和冻结代次绑定回投与隔离记录。
// 参数说明：
// - record：本次读取计划提供的原始物理证据。
// 返回：首次或当前隔离事件使用的物理资源，最终归档前复验字段。
func (p DltReplayPlan) dltSourceResource(record ReplayRecord) TransferResource {
	return TransferResource{
		ClusterID:  record.ClusterID,
		Topic:      record.Topic,
		Generation: p.Replay.TopicGenerations[record.Topic],
	}
}

// dltEventID 业务作用：为未沿用 Transfer 身份的真实死信坐标计算稳定事件标识。
// 参数说明：
// - resource：实际死信 Kafka 资源。
// - partition：该资源内首次记录的分区。
// - offset：首次已观察的原始位点。
// 返回：与其他端一致的小写 SHA-256，目标位点和任务名不改变它。
func dltEventID(resource TransferResource, partition int32, offset int64) string {
	digest := transferEventDigest(resource, partition, offset)
	return hex.EncodeToString(digest[:])
}

// appendDltCoordinates 业务作用：共同编码回投和隔离证据中的实际来源坐标与时间。
// 参数说明：
// - payload：正在构造的规范正文。
// - origin：已验证的物理资源。
// - partition：来源分区。
// - offset：实际来源位点。
// - timestamp：原始 Kafka 毫秒时间。
// 返回：追加上述原始坐标后的缓冲。
func appendDltCoordinates(payload []byte, origin TransferResource, partition int32, offset, timestamp int64) []byte {
	payload = appendTransferResource(payload, origin)
	payload = binary.BigEndian.AppendUint32(payload, uint32(partition))
	payload = binary.BigEndian.AppendUint64(payload, uint64(offset))
	return binary.BigEndian.AppendUint64(payload, uint64(timestamp))
}

// readDltText 业务作用：按有界 UTF-8 原文恢复死信计划及来源文本，不以替代字符改写语义。
// 参数说明：
// - reader：已限制归档范围的游标。
// - limit：字段允许的最大 UTF-8 字节数。
// - allowEmpty：合同是否允许该字段为空。
// 返回：有效正文字符串，不合法或截断时锁存读取失败。
func readDltText(reader *replayArchiveReader, limit int, allowEmpty bool) string {
	size := int(reader.number(2))
	if size > limit || size == 0 && !allowEmpty {
		reader.failed = true
		return ""
	}
	value := reader.take(size)
	if !utf8.Valid(value) {
		reader.failed = true
		return ""
	}
	return string(value)
}

// appendDltTraceHeader 业务作用：保存原有业务头的顺序及 null/空值，同时发布唯一审计证据。
// 参数说明：
// - headers：实际输入的有序消息头。
// - name：要加入的规范证据字段名。
// - encoded：有界证据正文。
// - removed：按处理合同已纳入新证据的旧活动头。
// 返回：可独立发送的有界头集合，超限时不交付结果。
func appendDltTraceHeader(headers []Header, name string, encoded []byte, removed ...string) ([]Header, error) {
	out := make([]Header, 0, len(headers)+1)
	for _, header := range headers {
		if slices.ContainsFunc(removed, func(field string) bool {
			return equalASCIIFold(header.Name, field)
		}) {
			continue
		}
		out = append(out, Header{
			Name:  header.Name,
			Value: slices.Clone(header.Value),
		})
	}
	out = append(out, Header{
		Name:  name,
		Value: encoded,
	})
	if !validEvidenceHeaders(out) {
		return nil, ErrDltEvidence
	}
	return out, nil
}
