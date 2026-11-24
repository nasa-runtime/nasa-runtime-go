package nafka

import (
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	HeaderDeliveryAttempt     = "X-Nasa-Delivery-Attempt"
	HeaderDeadLetterTopic     = "X-Nasa-DLT-Origin-Topic"
	HeaderDeadLetterPartition = "X-Nasa-DLT-Origin-Partition"
	HeaderDeadLetterOffset    = "X-Nasa-DLT-Origin-Offset"
	HeaderDeadLetterReason    = "X-Nasa-DLT-Reason"
	HeaderDeadLetterAttempts  = "X-Nasa-DLT-Delivery-Attempts"
	HeaderDeadLetterGroup     = "X-Nasa-Dlt-Origin-Group"
	HeaderDeadLetterSource    = "X-Nasa-DLT-Origin-Source"
	HeaderDeadLetterCluster   = "X-Nasa-DLT-Origin-Cluster"
)

// canRetain 业务作用：在向应用交付前确认原记录可在证据预算内继续由组持有。
// 参数说明：
// - size：拟交付原记录的完整计费字节数。
// 返回：无需保留证据或实际剩余额度足够时为 true。
func (s *consumerState) canRetain(size int) bool {
	return s.deadLetter == nil || size <= s.deadLetter.limit-s.retained
}

// retainEvidence 业务作用：把消费者私有原文移交给处理凭据，并将独立副本交给业务。
// 参数说明：
// - delivered：即将交付的原消息。
// - receipt：从当前分配获得的真实处理凭据。
// - size：已预留的源证据额度。
// 返回：无返回值。业务随后修改字节不会影响未来死信证据。
func (s *consumerState) retainEvidence(delivered *ConsumerRecord, receipt *processingReceipt, size int) {
	if s.deadLetter == nil {
		return
	}
	original := delivered.CommittedRecord
	receipt.raw = &original
	receipt.rawSize = size
	s.retained += size
	delivered.Key = slices.Clone(original.Key)
	delivered.Value = slices.Clone(original.Value)
	delivered.Headers = slices.Clone(original.Headers)
	for i := range delivered.Headers {
		delivered.Headers[i].Value = slices.Clone(original.Headers[i].Value)
	}
}

// releaseEvidence 业务作用：只在不再负有死信责任时释放该条原文和对应容量。
// 参数说明：
// - receipt：已确认或旧分配的处理凭据。
// 返回：无返回值。正在交付死信的原文保留给物理回执路径。
func (s *consumerState) releaseEvidence(receipt *processingReceipt) {
	if receipt.raw != nil && !receipt.deadLetter {
		s.retained -= receipt.rawSize
		receipt.raw = nil
		receipt.rawSize = 0
	}
}

// releaseRetiredEvidence 业务作用：撤销交付代次时归还尚未进入实际死信的原文，保持已发起的物理责任。
// 参数说明: 无。
// 返回：无返回值。正在执行的死信原文在真实退出后单独归还。
func (s *consumerState) releaseRetiredEvidence() {
	for _, progress := range s.progress {
		for _, receipt := range progress.pending {
			s.releaseEvidence(receipt)
		}
	}
}

// prepareDeadLetter 业务作用：从框架原文重建共同死信来源证据，清除消息中可能冒充真实来源的字段。
// 参数说明：
// - original：组独占的原 Kafka 原文和位置。
// - source：当前真实来源名称。
// - cluster：经 Kafka Metadata 复验的物理集群 ID。
// - group：当前实际消费组名称。
// - reason：原处理结果的安全分类。
// - limit：实际生产 lane 的单记录容量。
// 返回：完整有序头及生产字节数；证据超额或头名无有效表示时拒绝。
func prepareDeadLetter(original *processingReceipt, source, cluster, group string, reason DeadLetterReason, limit int) ([]Header, int, error) {
	evidence := []Header{
		{Name: HeaderDeliveryAttempt, Value: []byte("1")},
		{Name: HeaderDeadLetterTopic, Value: []byte(original.partition.Topic)},
		{Name: HeaderDeadLetterPartition, Value: strconv.AppendInt(nil, int64(original.partition.Partition), 10)},
		{Name: HeaderDeadLetterOffset, Value: strconv.AppendInt(nil, original.offset, 10)},
		{Name: HeaderDeadLetterReason, Value: []byte(reason)},
		{Name: HeaderDeadLetterAttempts, Value: []byte("1")},
		{Name: HeaderDeadLetterGroup, Value: []byte(group)},
		{Name: HeaderDeadLetterSource, Value: []byte(source)},
		{Name: HeaderDeadLetterCluster, Value: []byte(cluster)},
	}
	headers := make([]Header, 0, min(256, len(original.raw.Headers)+len(evidence)))
	for _, header := range original.raw.Headers {
		if slices.ContainsFunc(evidence, func(entry Header) bool {
			return equalASCIIFold(header.Name, entry.Name)
		}) {
			continue
		}
		if header.Name == "" || !utf8.ValidString(header.Name) || strings.ContainsRune(header.Name, 0) {
			return nil, 0, ErrRecord
		}
		headers = append(headers, header)
	}
	headers = append(headers, evidence...)
	if len(headers) > 256 {
		return nil, 0, ErrCapacity
	}
	headerBytes := 0
	for _, header := range headers {
		if len(header.Name) > 65536-headerBytes || len(header.Value) > 65536-headerBytes-len(header.Name) {
			return nil, 0, ErrCapacity
		}
		headerBytes += len(header.Name) + len(header.Value)
	}
	size := headerBytes + len(original.raw.Key) + len(original.raw.Value)
	if size > limit {
		return nil, 0, ErrCapacity
	}
	return headers, size, nil
}

// freezeDeadLetterRecord 业务作用：在持有生产额度后向 Kafka 提供完整原文和框架证据的新副本。
// 参数说明：
// - target：经保留策略及物理身份复验的唯一死信主题。
// - original：仍由当前消费组持有的冻结原文。
// - headers：已经剔除旧证明并加入可信来源的头部。
// 返回：原生生产记录，保留空字节、null、重复业务头及原时间戳。
func freezeDeadLetterRecord(target string, original *CommittedRecord, headers []Header) *kgo.Record {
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
		Partition: -1,
	}
}
