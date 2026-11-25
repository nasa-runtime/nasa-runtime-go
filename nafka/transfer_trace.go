package nafka

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
)

const (
	// TransferHeader 是原文路径及来源坐标的保留 Kafka 头。
	TransferHeader = "x-nasa-transfer"
	// MaxTransferHeaderBytes 是单个路径证据及全部消息头使用的共同字节上限。
	MaxTransferHeaderBytes = maxEvidenceHeaderBytes
	transferTraceMagic     = "NSKTRH01"
	maxEvidenceHeaderBytes = 64 << 10
	maxEvidenceHeaders     = 256
)

var (
	ErrTransferHeader = errors.New("Kafka transfer trace or headers are invalid")
	ErrTransferLoop   = errors.New("Kafka transfer path already includes the destination resource")
	ErrTransferHops   = errors.New("Kafka transfer hop limit is reached")
)

// TransferResource 表示可区分同名主题重建的物理资源。
type TransferResource struct {
	ClusterID  string
	Topic      string
	Generation string
}

// TransferTrace 保存稳定的原始事件及到达当前资源的完整有序路径。
type TransferTrace struct {
	Origin    TransferResource
	Partition int32
	Offset    int64
	Timestamp int64 // Kafka 毫秒时间，缺失时为 -1。
	EventID   string
	Path      []TransferResource
}

// ReadTransferTrace 业务作用：读取框架证据得到原始事件身份，禁止多个头竞争同一路径声明。
// 参数说明：
// - headers：保留原顺序、重复项与 null 的 Kafka 消息头。
// 返回：普通消息返回 nil；重复、大小写变体、null 或非法证据返回错误。摘要只校验完整性。
func ReadTransferTrace(headers []Header) (*TransferTrace, error) {
	var wire []byte
	for _, header := range headers {
		if !isTransferHeader(header.Name) {
			continue
		}
		if wire != nil || header.Name != TransferHeader || header.Value == nil {
			return nil, ErrTransferHeader
		}
		wire = header.Value
	}
	if wire == nil {
		return nil, nil
	}
	trace, err := DecodeTransferTrace(wire)
	if err != nil {
		return nil, err
	}
	return &trace, nil
}

// ForwardHeaders 业务作用：按已批准路由在真实来源头部追加下一物理节点，保留原始来源事件。
// 参数说明：
// - record：本次处理的来源物理坐标与有序原文头部。
// - destination：由冻结路由批准的唯一目标分区。
// 返回：拥有独立字节的头。合同、当前路径、环路、跳数或头预算不符合条件时拒绝。
func (p TransferPlan) ForwardHeaders(record ReplayRecord, destination ConsumerPartition) ([]Header, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	index, found := slices.BinarySearchFunc(p.Routes, record.ConsumerPartition, func(route TransferRoute, position ConsumerPartition) int {
		return compareKafkaPartition(route.Source, position)
	})
	if !found || destination != p.Routes[index].Destination || record.ClusterID != p.Replay.ClusterID {
		return nil, ErrTransferContract
	}
	frozen := p.Replay.Ranges[index]
	if record.Offset < frozen.StartOffset || record.Offset >= frozen.EndOffset {
		return nil, ErrTransferContract
	}
	return p.forwardHeaders(record, destination)
}

// forwardHeaders 业务作用：在有效的冻结路由上保护链路来源与目标的物理身份。
// 参数说明：
// - record：即将转发的实际来源记录。
// - destination：由计划选出的固定目标分区。
// 返回：保留业务头完整语义的新集合。任何证据或开销违规拒绝副作用。
func (p TransferPlan) forwardHeaders(record ReplayRecord, destination ConsumerPartition) ([]Header, error) {
	if !validEvidenceHeaders(record.Headers) {
		return nil, ErrTransferHeader
	}
	current := TransferResource{
		ClusterID:  record.ClusterID,
		Topic:      record.Topic,
		Generation: p.Replay.TopicGenerations[record.Topic],
	}
	target := TransferResource{
		ClusterID:  p.Target.ClusterID,
		Topic:      destination.Topic,
		Generation: p.Target.TopicGenerations[destination.Topic],
	}
	trace, err := ReadTransferTrace(record.Headers)
	if err != nil {
		return nil, err
	}
	if trace == nil {
		digest := transferEventDigest(current, record.Partition, record.Offset)
		trace = &TransferTrace{
			Origin:    current,
			Partition: record.Partition,
			Offset:    record.Offset,
			Timestamp: replayTimestampMillis(record.CommittedRecord),
			EventID:   hex.EncodeToString(digest[:]),
			Path:      []TransferResource{current},
		}
	} else if trace.Path[len(trace.Path)-1] != current {
		// 从其他资源复制的旧头无法证明它已经到达当前真实资源。
		return nil, ErrTransferHeader
	}
	if slices.Contains(trace.Path, target) {
		return nil, ErrTransferLoop
	}
	if len(trace.Path) > int(p.MaxHops) {
		return nil, ErrTransferHops
	}
	trace.Path = append(trace.Path, target)
	encoded, err := trace.Encode()
	if err != nil {
		return nil, err
	}
	outgoing := make([]Header, 0, len(record.Headers)+1)
	for _, header := range record.Headers {
		if !isTransferHeader(header.Name) {
			outgoing = append(outgoing, Header{
				Name:  header.Name,
				Value: slices.Clone(header.Value),
			})
		}
	}
	outgoing = append(outgoing, Header{
		Name:  TransferHeader,
		Value: encoded,
	})
	if !validEvidenceHeaders(outgoing) {
		return nil, ErrTransferHeader
	}
	return outgoing, nil
}

// replayTimestampMillis 业务作用：使用共同证据表示保留 Kafka 的原时间与缺失语义。
// 参数说明：
// - record：实际持有的来源原文。
// 返回：原始 Kafka 毫秒时间，缺失时为 -1。
func replayTimestampMillis(record CommittedRecord) int64 {
	if record.Timestamp.IsZero() {
		return -1
	}
	return record.Timestamp.UnixMilli()
}

// Encode 业务作用：持久化原始物理身份、事件坐标和完整路径的共同证据。
// 参数说明: 无。
// 返回：NSKTRH01 正文与 SHA-256 尾部。歧义、重复路径及不完整证据均拒绝。
func (t TransferTrace) Encode() ([]byte, error) {
	if !t.Origin.valid() || t.Partition < 0 || t.Offset < 0 || t.Timestamp < -1 ||
		len(t.Path) < 2 || len(t.Path) > 17 || t.Path[0] != t.Origin {
		return nil, ErrTransferHeader
	}
	eventID := transferEventDigest(t.Origin, t.Partition, t.Offset)
	if t.EventID != hex.EncodeToString(eventID[:]) {
		return nil, ErrTransferHeader
	}
	payload := appendTransferResource([]byte(transferTraceMagic), t.Origin)
	payload = binary.BigEndian.AppendUint32(payload, uint32(t.Partition))
	payload = binary.BigEndian.AppendUint64(payload, uint64(t.Offset))
	payload = binary.BigEndian.AppendUint64(payload, uint64(t.Timestamp))
	payload = append(payload, eventID[:]...)
	payload = append(payload, byte(len(t.Path)))
	seen := make(map[TransferResource]struct{}, len(t.Path))
	for _, resource := range t.Path {
		if _, repeated := seen[resource]; repeated || !resource.valid() {
			return nil, ErrTransferHeader
		}
		seen[resource] = struct{}{}
		payload = appendTransferResource(payload, resource)
	}
	if len(payload)+sha256.Size > MaxTransferHeaderBytes {
		return nil, ErrTransferHeader
	}
	digest := sha256.Sum256(payload)
	return append(payload, digest[:]...), nil
}

// DecodeTransferTrace 业务作用：把受限证据恢复为来源坐标和完整有序路径。
// 参数说明：
// - encoded：传输中的原始转发证据。
// 返回：严格复核事件 ID、路径和归档后才返回结构。头部不提供身份认证。
func DecodeTransferTrace(encoded []byte) (TransferTrace, error) {
	fields := replayArchivePayload(encoded, transferTraceMagic, MaxTransferHeaderBytes)
	if fields == nil {
		return TransferTrace{}, ErrTransferHeader
	}
	reader := replayArchiveReader{remaining: fields}
	trace := TransferTrace{
		Origin:    readTransferResource(&reader),
		Partition: int32(reader.number(4)),
		Offset:    int64(reader.number(8)),
		Timestamp: int64(reader.number(8)),
		EventID:   hex.EncodeToString(reader.take(sha256.Size)),
	}
	count := int(reader.number(1))
	if reader.failed || count < 2 || count > 17 {
		return TransferTrace{}, ErrTransferHeader
	}
	trace.Path = make([]TransferResource, count)
	for index := range trace.Path {
		trace.Path[index] = readTransferResource(&reader)
	}
	if reader.failed || len(reader.remaining) != 0 {
		return TransferTrace{}, ErrTransferHeader
	}
	canonical, err := trace.Encode()
	if err != nil || !bytes.Equal(encoded, canonical) {
		return TransferTrace{}, ErrTransferHeader
	}
	return trace, nil
}

// valid 业务作用：限定来源或经过资源的三个稳定身份字段。
// 参数说明: 无。
// 返回：集群、主题和资源代次均可规范编码时为 true。
func (r TransferResource) valid() bool {
	return replayToken(r.ClusterID, 1024) && kafkaIdentity(r.Topic, 249) && replayToken(r.Generation, 1024)
}

// isTransferHeader 业务作用：识别可能与唯一保留头冲突的 ASCII 大小写形式。
// 参数说明：
// - name：Kafka 消息头名称。
// 返回：与共同保留名忽略 ASCII 大小写匹配时为 true。
func isTransferHeader(name string) bool {
	return equalASCIIFold(name, TransferHeader)
}

// validEvidenceHeaders 业务作用：统一限制带框架证据的完整 Kafka 头集合，防止证据膨胀影响正常处理。
// 参数说明：
// - headers：包含重复项和空值的原顺序头集合。
// 返回：至多 256 项且名称和值不超过共同字节预算时为 true。
func validEvidenceHeaders(headers []Header) bool {
	if len(headers) > maxEvidenceHeaders {
		return false
	}
	remaining := maxEvidenceHeaderBytes
	for _, header := range headers {
		if len(header.Name) > remaining || len(header.Value) > remaining-len(header.Name) {
			return false
		}
		remaining -= len(header.Name) + len(header.Value)
	}
	return true
}

// transferEventDigest 业务作用：固定原始物理坐标的跨任务事件身份，便于目标业务幂等处理。
// 参数说明：
// - origin：消息首次转发之前的物理资源。
// - partition：原始物理分区。
// - offset：该分区上的原始位置。
// 返回：不包含任务名、时间或目的位点的确定性 SHA-256。
func transferEventDigest(origin TransferResource, partition int32, offset int64) [sha256.Size]byte {
	payload := appendTransferResource([]byte("NSKTID01"), origin)
	payload = binary.BigEndian.AppendUint32(payload, uint32(partition))
	payload = binary.BigEndian.AppendUint64(payload, uint64(offset))
	return sha256.Sum256(payload)
}

// appendTransferResource 业务作用：以固定顺序编码真实资源，保持代次和同名主题可区分。
// 参数说明：
// - payload：正在构造的证据正文。
// - resource：已校验的物理资源。
// 返回：追加集群、主题和资源代次的缓冲。
func appendTransferResource(payload []byte, resource TransferResource) []byte {
	for _, field := range [...]string{resource.ClusterID, resource.Topic, resource.Generation} {
		payload = appendReplayText(payload, field)
	}
	return payload
}

// readTransferResource 业务作用：恢复路径上的完整物理节点。
// 参数说明：
// - reader：路径证据的有界游标。
// 返回：完整物理节点。截断会锁存失败，身份语义在采用路径前统一验证。
func readTransferResource(reader *replayArchiveReader) TransferResource {
	return TransferResource{
		ClusterID:  reader.text(1024),
		Topic:      reader.text(249),
		Generation: reader.text(1024),
	}
}
