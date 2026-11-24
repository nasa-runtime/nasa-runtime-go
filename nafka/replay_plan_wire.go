package nafka

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
)

// ErrReplayPlanCorrupt 表示归档不满足共同校验和或规范编码。
var ErrReplayPlanCorrupt = errors.New("Kafka replay plan archive is corrupt")

// MaxReplayPlanBytes 限制回放计划归档的编码和解析容量。
const MaxReplayPlanBytes = 8 << 20

// Encode 业务作用：生成可由各端验证和互换的完整冻结回放计划归档。
// 参数说明: 无。
// 返回：NSKRPL01 规范正文与 32 字节 SHA-256 封套，非法可变计划不允许归档。
func (p ReplayPlan) Encode() ([]byte, error) {
	payload, err := p.payload()
	if err != nil {
		return nil, err
	}
	checksum := sha256.Sum256(payload)
	return append(payload, checksum[:]...), nil
}

// Fingerprint 业务作用：绑定持久恢复和当前计划的完整业务合同。
// 参数说明: 无。
// 返回：NSKRPL01 正文的 SHA-256 小写十六进制摘要，计划非法时返回错误。
func (p ReplayPlan) Fingerprint() (string, error) {
	payload, err := p.payload()
	if err != nil {
		return "", err
	}
	checksum := sha256.Sum256(payload)
	return hex.EncodeToString(checksum[:]), nil
}

// payload 业务作用：用统一长度前缀、排序和整数宽度表示不变的回放身份和范围。
// 参数说明: 无。
// 返回：经过业务验证且有界的规范正文，不包含 checkpoint 的运行进度。
func (p ReplayPlan) payload() ([]byte, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	payload := []byte("NSKRPL01")
	for _, value := range [...]string{p.TaskID, p.SourceID, p.ClusterID, p.PipelineFingerprint} {
		payload = appendReplayText(payload, value)
	}
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(p.TopicGenerations)))
	for _, topic := range slices.Sorted(maps.Keys(p.TopicGenerations)) {
		payload = appendReplayText(payload, topic)
		payload = appendReplayText(payload, p.TopicGenerations[topic])
	}
	payload = binary.BigEndian.AppendUint64(payload, p.Limits.RecordsPerSecond)
	payload = binary.BigEndian.AppendUint64(payload, p.Limits.BytesPerSecond)
	payload = binary.BigEndian.AppendUint32(payload, p.Limits.MaxInFlightRecords)
	payload = binary.BigEndian.AppendUint64(payload, p.Limits.MaxInFlightBytes)
	payload = binary.BigEndian.AppendUint32(payload, p.Limits.Concurrency)
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(p.Ranges)))
	for _, position := range p.Ranges {
		payload = appendReplayRange(payload, position)
	}
	if len(payload)+sha256.Size > MaxReplayPlanBytes {
		return nil, ErrReplayConfig
	}
	return payload, nil
}

// appendReplayText 业务作用：为规范回放文本增加不歧义的大端长度字段。
// 参数说明：
// - payload：正在构造的规范正文。
// - value：已复验字节范围的文本。
// 返回：追加完整文本表示后的缓冲。
func appendReplayText(payload []byte, value string) []byte {
	payload = binary.BigEndian.AppendUint16(payload, uint16(len(value)))
	return append(payload, value...)
}

// appendReplayRange 业务作用：按共同顺序编码计划及 checkpoint 中唯一分区的固定范围。
// 参数说明：
// - payload：正在构造的规范正文。
// - position：已通过业务校验的冻结位置。
// 返回：增加主题、分区和起止偏移后的缓冲。
func appendReplayRange(payload []byte, position ReplayPosition) []byte {
	payload = appendReplayText(payload, position.Topic)
	payload = binary.BigEndian.AppendUint32(payload, uint32(position.Partition))
	payload = binary.BigEndian.AppendUint64(payload, uint64(position.StartOffset))
	return binary.BigEndian.AppendUint64(payload, uint64(position.EndOffset))
}

// DecodeReplayPlan 业务作用：从不可信归档恢复同一冻结计划，禁止改变合同后继续使用原进度。
// 参数说明：
// - archive：一次完整读取的有界回放计划归档。
// 返回：独立的规范计划。校验和、字段或排序无法证实时不返回局部计划。
func DecodeReplayPlan(archive []byte) (ReplayPlan, error) {
	payload := replayArchivePayload(archive, "NSKRPL01", MaxReplayPlanBytes)
	if payload == nil {
		return ReplayPlan{}, ErrReplayPlanCorrupt
	}
	reader := replayArchiveReader{remaining: payload}
	plan := ReplayPlan{
		TaskID:              reader.text(128),
		SourceID:            reader.text(128),
		ClusterID:           reader.text(1024),
		PipelineFingerprint: reader.text(64),
	}
	topicCount := reader.count()
	if reader.failed {
		return ReplayPlan{}, ErrReplayPlanCorrupt
	}
	plan.TopicGenerations = make(map[string]string, topicCount)
	for range topicCount {
		topic, generation := reader.text(249), reader.text(1024)
		if _, exists := plan.TopicGenerations[topic]; exists || reader.failed {
			return ReplayPlan{}, ErrReplayPlanCorrupt
		}
		plan.TopicGenerations[topic] = generation
	}
	plan.Limits = ReplayLimits{
		RecordsPerSecond:   reader.number(8),
		BytesPerSecond:     reader.number(8),
		MaxInFlightRecords: uint32(reader.number(4)),
		MaxInFlightBytes:   reader.number(8),
		Concurrency:        uint32(reader.number(4)),
	}
	rangeCount := reader.count()
	if reader.failed {
		return ReplayPlan{}, ErrReplayPlanCorrupt
	}
	plan.Ranges = make([]ReplayPosition, 0, rangeCount)
	for range rangeCount {
		position := reader.position()
		if reader.failed {
			return ReplayPlan{}, ErrReplayPlanCorrupt
		}
		plan.Ranges = append(plan.Ranges, position)
	}
	// 校验和正确仍可能包含另一种排列，复编码确保归档只有一个共同表示。
	canonical, err := plan.Encode()
	if err != nil || len(reader.remaining) != 0 || !bytes.Equal(canonical, archive) {
		return ReplayPlan{}, ErrReplayPlanCorrupt
	}
	return plan, nil
}

// replayArchivePayload 业务作用：在展开不可信字段前核对已知回放归档的类型、边界和完整性。
// 参数说明：
// - archive：带格式签名与 SHA-256 的完整归档。
// - magic：调用者要求的固定格式签名。
// - maximum：所选格式可接受的最多字节数。
// 返回：校验通过且去除签名和校验和的字段区，失败时返回 nil。
func replayArchivePayload(archive []byte, magic string, maximum int) []byte {
	if len(archive) < len(magic)+sha256.Size || len(archive) > maximum {
		return nil
	}
	payload := archive[:len(archive)-sha256.Size]
	checksum := sha256.Sum256(payload)
	if !bytes.Equal(archive[len(payload):], checksum[:]) || string(payload[:len(magic)]) != magic {
		return nil
	}
	return payload[len(magic):]
}

type replayArchiveReader struct {
	remaining []byte
	failed    bool
}

// take 业务作用：只读取规范计划正文中完整存在的有界字段。
// 参数说明：
// - size：字段长度的已验证上限内的实际字节数。
// 返回：当前位置的字段切片；截断后保持失败状态。
func (r *replayArchiveReader) take(size int) []byte {
	if r.failed || size > len(r.remaining) {
		r.failed = true
		return nil
	}
	field := r.remaining[:size]
	r.remaining = r.remaining[size:]
	return field
}

// number 业务作用：解读各端共同的大端无符号位模式。
// 参数说明：
// - size：字段约定的固定字节宽度。
// 返回：完整数值，字段不完整时由读取失败状态阻止恢复。
func (r *replayArchiveReader) number(size int) uint64 {
	var value uint64
	for _, b := range r.take(size) {
		value = value<<8 | uint64(b)
	}
	return value
}

// text 业务作用：在解析前就限制回放标识的编码及长度。
// 参数说明：
// - limit：该标识的共同字节上限。
// 返回：合法可见 ASCII 字符串，非法字段会锁存归档失败。
func (r *replayArchiveReader) text(limit int) string {
	return r.textField(limit, false)
}

// textField 业务作用：按归档字段合同读取受限的可见 ASCII，部分字节表示可明确声明为空。
// 参数说明：
// - limit：该字段的最大字节数。
// - allowEmpty：共同格式是否为此字段保留空值。
// 返回：完整字符串。非法长度、编码或截断会锁存归档失败。
func (r *replayArchiveReader) textField(limit int, allowEmpty bool) string {
	length := int(r.number(2))
	if length == 0 && allowEmpty {
		return ""
	}
	if length == 0 || length > limit {
		r.failed = true
		return ""
	}
	value := string(r.take(length))
	if !replayToken(value, limit) {
		r.failed = true
	}
	return value
}

// count 业务作用：在分配归档集合前核对业务范围个数。
// 参数说明: 无。
// 返回：不超过回放分区容量的正个数，异常声明会锁存归档失败。
func (r *replayArchiveReader) count() int {
	value := r.number(4)
	if value < 1 || value > maxReplayPartitions {
		r.failed = true
		return 0
	}
	return int(value)
}

// position 业务作用：解读回放计划和 checkpoint 共用的固定分区范围。
// 参数说明: 无。
// 返回：原始分区及起止位置，下一位置暂取起点。截断由归档读取状态记录。
func (r *replayArchiveReader) position() ReplayPosition {
	coordinate := ConsumerPartition{
		Topic:     r.text(249),
		Partition: int32(r.number(4)),
	}
	start, end := int64(r.number(8)), int64(r.number(8))
	return ReplayPosition{
		ConsumerPartition: coordinate,
		StartOffset:       start,
		EndOffset:         end,
		NextOffset:        start,
	}
}
