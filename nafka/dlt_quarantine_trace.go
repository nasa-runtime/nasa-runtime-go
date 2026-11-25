package nafka

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
)

const (
	// DltQuarantineHeader 标明实际来源已被隔离，后续不能作为普通回投输入。
	DltQuarantineHeader     = "x-nasa-dlt-replay-failure"
	dltQuarantineTraceMagic = "NSKDQH01"
)

// DltQuarantineReason 限定允许进入原文隔离的确定性失败。
type DltQuarantineReason uint8

const (
	DltQuarantineMissingEvidence DltQuarantineReason = iota
	DltQuarantineInvalidEvidence
	DltQuarantineReplayLimit
)

// DltQuarantineTrace 保存入口实际死信坐标、稳定事件标识和已确认的隔离原因。
type DltQuarantineTrace struct {
	Origin    TransferResource
	Partition int32
	Offset    int64
	Timestamp int64
	Reason    DltQuarantineReason
	EventID   string
}

// Validate 业务作用：核对隔离记录的实际来源、确定失败和共同事件身份。
// 参数说明: 无。
// 返回：物理来源、原因码和原始事件 ID 全部有效时成功。
func (t DltQuarantineTrace) Validate() error {
	if !t.Origin.valid() || t.Partition < 0 || t.Offset < 0 || t.Timestamp < -1 || t.Reason > DltQuarantineReplayLimit ||
		t.EventID != dltEventID(t.Origin, t.Partition, t.Offset) {
		return ErrDltEvidence
	}
	return nil
}

// ReadDltQuarantineTrace 业务作用：读取已隔离事件的实际来源，防止既有标记被替换或伪作其它失败。
// 参数说明：
// - headers：完整原始 Kafka 头。
// 返回：没有隔离头时返回 nil；重复、大小写别名、不完整或超限时拒绝。
func ReadDltQuarantineTrace(headers []Header) (*DltQuarantineTrace, error) {
	values, err := dltHeaderValues(headers, DltQuarantineHeader)
	if err != nil || len(values) == 0 {
		return nil, err
	}
	trace, err := DecodeDltQuarantineTrace(values[DltQuarantineHeader])
	if err != nil {
		return nil, err
	}
	return &trace, nil
}

// QuarantineHeaders 业务作用：为实际冻结死信的确定性输入失败构造待隔离的完整消息头。
// 参数说明：
// - record：读取范围内的原始死信，保持所有业务与无效证据头。
// - reason：允许隔离的确定性失败类别。
// 返回：含唯一标记的新原文头集合。缺少批准隔离分区或已带隔离标记时拒绝。
func (p DltReplayPlan) QuarantineHeaders(record ReplayRecord, reason DltQuarantineReason) ([]Header, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if p.InvalidPolicy.Quarantine == nil {
		return nil, ErrDltReplayContract
	}
	if err := p.validateDltInput(record); err != nil {
		return nil, err
	}
	return p.quarantineDltHeaders(record, reason)
}

// quarantineDltHeaders 业务作用：从当前实际 Kafka 坐标生成唯一隔离标记，并保留原始无效证据供处置。
// 参数说明：
// - record：已由冻结回投任务读到的实际消息。
// - reason：只允许明确的证据失败或耗尽回投次数。
// 返回：未改变其他字段的有界头。任何已有隔离标记都不能被覆盖。
func (p DltReplayPlan) quarantineDltHeaders(record ReplayRecord, reason DltQuarantineReason) ([]Header, error) {
	values, err := dltHeaderValues(record.Headers, DltQuarantineHeader)
	if err != nil || len(values) != 0 {
		// 已隔离消息必须得到显式处置，重写标记会掩盖原失败并形成自动循环。
		return nil, ErrDltEvidence
	}
	origin := p.dltSourceResource(record)
	trace := DltQuarantineTrace{
		Origin:    origin,
		Partition: record.Partition,
		Offset:    record.Offset,
		Timestamp: replayTimestampMillis(record.CommittedRecord),
		Reason:    reason,
		EventID:   dltEventID(origin, record.Partition, record.Offset),
	}
	encoded, err := trace.Encode()
	if err != nil {
		return nil, err
	}
	return appendDltTraceHeader(record.Headers, DltQuarantineHeader, encoded)
}

// Encode 业务作用：归档需要隔离的实际事件坐标和确定失败。
// 参数说明: 无。
// 返回：NSKDQH01 正文及完整性摘要，非法来源或原因不生成证据。
func (t DltQuarantineTrace) Encode() ([]byte, error) {
	if err := t.Validate(); err != nil {
		return nil, err
	}
	payload := appendDltCoordinates([]byte(dltQuarantineTraceMagic), t.Origin, t.Partition, t.Offset, t.Timestamp)
	payload = append(payload, byte(t.Reason))
	payload, _ = hex.AppendDecode(payload, []byte(t.EventID))
	digest := sha256.Sum256(payload)
	return append(payload, digest[:]...), nil
}

// DecodeDltQuarantineTrace 业务作用：完整复验隔离证据，区分真正记录与残缺或篡改字段。
// 参数说明：
// - encoded：原始 Kafka 隔离头值。
// 返回：合法隔离事实。损坏、超限、非规范或尾随内容均拒绝。
func DecodeDltQuarantineTrace(encoded []byte) (DltQuarantineTrace, error) {
	payload := replayArchivePayload(encoded, dltQuarantineTraceMagic, MaxDltEvidenceHeaderBytes)
	if payload == nil {
		return DltQuarantineTrace{}, ErrDltEvidence
	}
	reader := replayArchiveReader{remaining: payload}
	trace := DltQuarantineTrace{
		Origin:    readTransferResource(&reader),
		Partition: int32(reader.number(4)),
		Offset:    int64(reader.number(8)),
		Timestamp: int64(reader.number(8)),
		Reason:    DltQuarantineReason(reader.number(1)),
		EventID:   hex.EncodeToString(reader.take(sha256.Size)),
	}
	if reader.failed || len(reader.remaining) != 0 {
		return DltQuarantineTrace{}, ErrDltEvidence
	}
	canonical, err := trace.Encode()
	if err != nil || !bytes.Equal(encoded, canonical) {
		return DltQuarantineTrace{}, ErrDltEvidence
	}
	return trace, nil
}
