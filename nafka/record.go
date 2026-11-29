package nafka

import (
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	DefaultEvent = "DEFAULT"
	HeaderEvent  = "X-Nasa-Event"
)

// Header 保留单个 Kafka 头部的原字段名、空值及任意二进制内容。
type Header struct {
	Name  string
	Value []byte
}

// Record 是发布方的原始 Kafka 记录。nil 载荷写为 Kafka null，显式空字节保持零长度。
type Record struct {
	Topic     string
	Event     string
	Key       []byte
	Value     []byte
	Headers   []Header
	Partition *int32    // 空值使用同一 Kafka key 分区器。
	Timestamp time.Time // 零值使用客户端当前时刻。
}

// inspectRecord 业务作用：在占用投递额度及复制 payload 前检查真实主题、事件、分区与头部边界。
// 参数说明：
// - record：业务原始声明。
// - protocolMode：已经验证的内部 ProtocolBytes 模式名。
// - limit：当前来源的单条消息数据上限。
// 返回：线路事件和实际需要的 key/value/头部字节数，声明不合法或数据无法准入时拒绝。
func inspectRecord(record Record, protocolMode string, limit int) (string, int, error) {
	if !kafkaIdentity(record.Topic, 249) || len(record.Headers) > 128 ||
		record.Partition != nil && *record.Partition < 0 ||
		!record.Timestamp.IsZero() && record.Timestamp.Before(time.Unix(0, 0)) {
		return "", 0, ErrRecord
	}
	event := record.Event
	if event == "" {
		event = DefaultEvent
	}
	headerSize := len(HeaderEvent)
	if protocolMode != "" {
		headerSize += len(HeaderPayloadCodec) + len(CodecProtocolBytes) + len(HeaderPayloadMode) + len(protocolMode)
	}
	if len(event) > limit-headerSize {
		return "", 0, ErrCapacity
	}
	if !validEvent(event) {
		return "", 0, ErrRecord
	}
	total := headerSize + len(event)
	for _, data := range [][]byte{record.Key, record.Value} {
		if len(data) > limit-total {
			return "", 0, ErrCapacity
		}
		total += len(data)
	}
	for _, header := range record.Headers {
		if len(header.Name) == 0 || len(header.Name) > 256 || !utf8.ValidString(header.Name) ||
			strings.ContainsRune(header.Name, 0) || reservedHeader(header.Name) {
			return "", 0, ErrRecord
		}
		if len(header.Name) > limit-total || len(header.Value) > limit-total-len(header.Name) {
			return "", 0, ErrCapacity
		}
		total += len(header.Name) + len(header.Value)
	}
	return event, total, nil
}

// validEvent 业务作用：统一发布与路由声明的事件边界，避免无效文本形成另一条事件身份。
// 参数说明：
// - event：事件原文，默认值由调用方处理。
// 返回：事件是非空白的有效 UTF-8 时为 true；其字节占用由记录额度约束。
func validEvent(event string) bool {
	return utf8.ValidString(event) && !blankEvent(event)
}

// freezeRecord 业务作用：将已经取得真实队列额度的记录转换到 SDK，保留 null 与空字节的线路区别。
// 参数说明：
// - record：已验证的原始记录声明。
// - event：经共同规则验证的实际线路事件。
// - protocolMode：内部验证过的 ProtocolBytes 声明，空值保持无编码头。
// - trace：当前发布的固定框架追踪头，空值不写入。
// 返回：SDK 专属的物理记录，调用方稍后的修改不会影响 Kafka 内容。
func freezeRecord(record Record, event, protocolMode, trace string) *kgo.Record {
	headerCount := len(record.Headers) + 1
	if protocolMode != "" {
		headerCount += 2
	}
	if trace != "" {
		headerCount++
	}
	headers := make([]kgo.RecordHeader, 0, headerCount)
	for _, header := range record.Headers {
		headers = append(headers, kgo.RecordHeader{
			Key:   header.Name,
			Value: slices.Clone(header.Value),
		})
	}
	if trace != "" {
		// 由当前发布身份生成唯一框架值，不使用业务头冒用父链路。
		headers = append(headers, kgo.RecordHeader{
			Key:   HeaderTraceparent,
			Value: []byte(trace),
		})
	}
	headers = append(headers, kgo.RecordHeader{
		Key:   HeaderEvent,
		Value: []byte(event),
	})
	if protocolMode != "" {
		headers = append(headers, kgo.RecordHeader{
			Key:   HeaderPayloadCodec,
			Value: []byte(CodecProtocolBytes),
		}, kgo.RecordHeader{
			Key:   HeaderPayloadMode,
			Value: []byte(protocolMode),
		})
	}
	partition := int32(-1)
	if record.Partition != nil {
		partition = *record.Partition
	}
	return &kgo.Record{
		Topic:     record.Topic,
		Key:       slices.Clone(record.Key),
		Value:     slices.Clone(record.Value),
		Headers:   headers,
		Partition: partition,
		Timestamp: record.Timestamp,
	}
}

// freezeRawKafkaRecord 业务作用：在持有生产额度后将原文和已验证的框架证据交给 Kafka。
// 参数说明：
// - target：已核验实际身份的目标主题。
// - partition：固定物理分区；-1 交由 Kafka key 分区规则处理。
// - original：仍由本次处理持有的来源原文。
// - headers：包含新框架证据的完整有序头部。
// 返回：原生生产记录，独立保留空字节、null、重复业务头及原时间戳。
func freezeRawKafkaRecord(target string, partition int32, original *CommittedRecord, headers []Header) *kgo.Record {
	wire := make([]kgo.RecordHeader, 0, len(headers))
	for _, header := range headers {
		wire = append(wire, kgo.RecordHeader{
			Key:   header.Name,
			Value: slices.Clone(header.Value),
		})
	}
	return &kgo.Record{
		Topic:     target,
		Key:       slices.Clone(original.Key),
		Value:     slices.Clone(original.Value),
		Headers:   wire,
		Timestamp: original.Timestamp,
		Partition: partition,
	}
}

// kafkaIdentity 业务作用：限制需要透传到 Kafka 的稳定 topic 及本地客户端名称。
// 参数说明：
// - value：原始名称。
// - limit：该用途的字节上界。
// 返回：符合 Kafka 普通名称字符集的原名时为 true。
func kafkaIdentity(value string, limit int) bool {
	if value == "" || len(value) > limit || value == "." || value == ".." {
		return false
	}
	for _, ch := range value {
		if (ch < 'a' || ch > 'z') && (ch < 'A' || ch > 'Z') && (ch < '0' || ch > '9') && ch != '.' && ch != '_' && ch != '-' {
			return false
		}
	}
	return true
}

// blankEvent 业务作用：使用 Kafka 跨语言发布约定检查空白事件，保留不可断行空格等有效标识。
// 参数说明：
// - value：业务事件原文。
// 返回：为空串或完全由共同空白字符组成时为 true。
func blankEvent(value string) bool {
	for _, ch := range value {
		if !(ch >= '\t' && ch <= '\r' || ch >= 0x1c && ch <= 0x20 || ch == 0x1680 ||
			ch >= 0x2000 && ch <= 0x2006 || ch >= 0x2008 && ch <= 0x200a ||
			ch == 0x2028 || ch == 0x2029 || ch == 0x205f || ch == 0x3000) {
			return false
		}
	}
	return true
}

// reservedHeader 业务作用：保护框架事件、编解码和来源证据字段，防止业务原文冒用这些身份。
// 参数说明：
// - name：业务 Kafka 头部名称。
// 返回：框架保留的名称时为 true。
func reservedHeader(name string) bool {
	switch strings.ToLower(name) {
	case "x-nasa-event", "x-nasa-payload-codec", "x-nasa-payload-mode", "x-nasa-passthrough",
		HeaderTraceparent, "x-nasa-delivery-attempt", "x-nasa-dlt-origin-topic", "x-nasa-dlt-origin-partition",
		"x-nasa-dlt-origin-offset", "x-nasa-dlt-origin-source", "x-nasa-dlt-origin-cluster",
		"x-nasa-dlt-reason", "x-nasa-dlt-delivery-attempts", "x-nasa-dlt-origin-group",
		TransferHeader, DltReplayHeader, DltQuarantineHeader:
		return true
	default:
		return false
	}
}
