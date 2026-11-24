package nafka

import (
	"context"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const maxCommittedPageBytes = 64 << 20

var (
	ErrReadIdentity = errors.New("Kafka committed read identity does not match")
	ErrDataGap      = errors.New("Kafka committed read starts before retained data")
	ErrEndRegressed = errors.New("Kafka committed read end is no longer stable")
)

// CommittedRead 固定单分区已提交读取的物理身份、范围和每页额度。
type CommittedRead struct {
	ClusterID      string
	TopicID        [16]byte
	Topic          string
	Partition      int32
	PartitionCount int32
	StartOffset    *int64
	EndOffset      *int64
	MaxRecords     int
	MaxBytes       int
	Timeout        time.Duration
}

// CommittedRecord 交付已提交原始记录的 Kafka 位置与拥有型内容。
type CommittedRecord struct {
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
	Headers   []Header
}

// CommittedPage 交付固定结束位置、继续位置和已提交原始记录。
// 只有 NextOffset 等于 EndOffset 时此范围完成。
type CommittedPage struct {
	PartitionObservation
	EndOffset  int64
	NextOffset int64
	Records    []CommittedRecord
}

// ReadCommittedPage 业务作用：在同一物理 Kafka 主题的固定 LSO 范围内读取一页已提交原文。
// 参数说明：
// - ctx：上层等待预算；与 plan.Timeout 取较早的截止时刻。
// - plan：物理主题身份、可继续的位点范围与本页额度；偏移指针在调用时保持稳定。
// 返回：完整页面及真实继续位置，来源或边界失效时不交付部分页面；不参与消费组。
func (s *Source) ReadCommittedPage(ctx context.Context, plan CommittedRead) (CommittedPage, error) {
	if !plan.valid() {
		return CommittedPage{}, ErrConfig
	}
	lease, err := s.acquireObservation(ctx, plan.Topic, plan.Partition)
	if err != nil {
		return CommittedPage{}, err
	}
	defer lease.release()
	ctx, cancel := context.WithTimeout(ctx, plan.Timeout)
	defer cancel()
	result, err := readCommittedPage(ctx, lease.client, plan)
	if err := lease.checkOutcome(ctx, err); err != nil {
		return CommittedPage{}, err
	}
	return result, nil
}

// ReadCommittedPage 业务作用：在业务已绑定的 Kafka 来源执行固定物理分区的只读分页。
// 参数说明：
// - ctx：上层调用的等待范围。
// - plan：固定身份、位置和容量的页面请求。
// 返回：该来源的真实已提交页面或分类错误。
func (h *SourceHandle) ReadCommittedPage(ctx context.Context, plan CommittedRead) (CommittedPage, error) {
	if h == nil {
		return CommittedPage{}, ErrClosed
	}
	return h.source.ReadCommittedPage(ctx, plan)
}

// valid 业务作用：在占用网络及内存前确认物理身份、页范围和请求预算完整。
// 参数说明: 无。
// 返回：允许进入 Kafka 观测时为 true。
func (p CommittedRead) valid() bool {
	return p.ClusterID != "" && len(p.ClusterID) <= 1024 && utf8.ValidString(p.ClusterID) &&
		p.TopicID != [16]byte{} && kafkaIdentity(p.Topic, 249) &&
		p.PartitionCount >= 1 && p.PartitionCount <= 4096 && p.Partition >= 0 && p.Partition < p.PartitionCount &&
		(p.StartOffset == nil || *p.StartOffset >= 0) && (p.EndOffset == nil || *p.EndOffset >= 0) &&
		(p.StartOffset == nil || p.EndOffset == nil || *p.StartOffset <= *p.EndOffset) &&
		p.MaxRecords >= 1 && p.MaxRecords <= 4096 && p.MaxBytes >= 1 && p.MaxBytes <= maxCommittedPageBytes &&
		p.Timeout > 0 && p.Timeout <= 5*time.Minute
}

// readCommittedPage 业务作用：在冻结分区范围内获取真实 Fetch 游标，并在交付前复验物理身份和保留边界。
// 参数说明：
// - ctx：整个只读页面请求的共同截止范围。
// - client：固定来源的只读 Kafka 客户端。
// - plan：已经完成局部校验的身份及页范围。
// 返回：可安全继续的真实页面；夹在两次观测之间的证据不一致时返回错误。
func readCommittedPage(ctx context.Context, client *kgo.Client, plan CommittedRead) (CommittedPage, error) {
	before, err := inspectPartition(ctx, client, plan.Topic, plan.Partition)
	if err != nil {
		return CommittedPage{}, err
	}
	if err := plan.checkIdentity(before.bounds); err != nil {
		return CommittedPage{}, err
	}
	start, end := before.bounds.BeginningOffset, before.bounds.StableEndOffset
	if plan.StartOffset != nil {
		start = *plan.StartOffset
	}
	if plan.EndOffset != nil {
		end = *plan.EndOffset
	}
	if start < before.bounds.BeginningOffset {
		return CommittedPage{}, ErrDataGap
	}
	if start > end || end > before.bounds.StableEndOffset {
		return CommittedPage{}, ErrEndRegressed
	}
	page := CommittedPage{
		PartitionObservation: before.bounds,
		EndOffset:            end,
		NextOffset:           start,
	}
	if start == end {
		return page, nil
	}
	if err := fetchCommittedPage(ctx, client, before, plan, &page); err != nil {
		return CommittedPage{}, err
	}
	after, err := inspectPartition(ctx, client, plan.Topic, plan.Partition)
	if err != nil {
		return CommittedPage{}, err
	}
	if err := plan.checkIdentity(after.bounds); err != nil {
		return CommittedPage{}, err
	}
	if before.leader != after.leader {
		return CommittedPage{}, ErrTopologyChanged
	}
	// 读取成功仍可能与保留清理或日志截断竞争，全部页面须服从最后一次权威范围。
	if after.bounds.BeginningOffset > start {
		return CommittedPage{}, ErrDataGap
	}
	if after.bounds.StableEndOffset < end {
		return CommittedPage{}, ErrEndRegressed
	}
	return page, nil
}

// checkIdentity 业务作用：保证这次物理观察与调用方冻结的集群、主题代次及分区数吻合。
// 参数说明：
// - observed：真实 Kafka 当前返回的分区证据。
// 返回：物理身份和分区数均有效时成功，其余返回具体归因。
func (p CommittedRead) checkIdentity(observed PartitionObservation) error {
	if observed.ClusterID != p.ClusterID || observed.TopicID != p.TopicID {
		return ErrReadIdentity
	}
	if observed.PartitionCount != p.PartitionCount {
		return ErrTopologyChanged
	}
	return nil
}

// fetchCommittedPage 业务作用：按实际消费游标读取原文，不用分区高水位推断缺口处的处理进度。
// 参数说明：
// - ctx：本页余下的截止范围。
// - client：同来源的 Kafka 客户端。
// - before：读取前已确认的分区身份和 leader。
// - plan：本页的记录数和字节容量。
// - page：已确定起止位置的私有页面。
// 返回：只更新本页实际消耗的范围，遇到出界、关闭或单条超限时返回错误。
func fetchCommittedPage(ctx context.Context, client *kgo.Client, before partitionEvidence, plan CommittedRead, page *CommittedPage) error {
	bytesLeft := plan.MaxBytes
	decompressor := pageDecompressor{snappy: kgo.DefaultDecompressor()}
	for page.NextOffset < page.EndOffset {
		fetch, err := requestCommittedFetch(ctx, client, before, page.NextOffset, plan.MaxBytes)
		if err != nil {
			return err
		}
		if fetch.LogStartOffset > page.NextOffset {
			return ErrDataGap
		}
		if fetch.LastStableOffset < page.EndOffset {
			return ErrEndRegressed
		}
		partition, next := kgo.ProcessFetchPartition(kgo.ProcessFetchPartitionOpts{
			Offset:         page.NextOffset,
			IsolationLevel: kgo.ReadCommitted(),
			Topic:          plan.Topic,
			Partition:      plan.Partition,
		}, fetch, decompressor, nil)
		if partition.Err != nil || next < page.NextOffset {
			if errors.Is(partition.Err, ErrCapacity) {
				return ErrCapacity
			}
			return ErrObservation
		}
		for _, record := range partition.Records {
			if record.Offset < page.NextOffset || record.Offset >= next {
				return ErrObservation
			}
			if record.Offset >= page.EndOffset {
				page.NextOffset = page.EndOffset
				return nil
			}
			size, err := committedRecordSize(record, plan.MaxBytes)
			if err != nil {
				return err
			}
			if size > bytesLeft {
				// 保留尚未纳入页面的首条记录位置，下一页可从同一记录继续。
				page.NextOffset = record.Offset
				return nil
			}
			bytesLeft -= size
			page.Records = append(page.Records, ownCommittedRecord(record))
			page.NextOffset = record.Offset + 1
			if len(page.Records) == plan.MaxRecords || page.NextOffset == page.EndOffset {
				return nil
			}
		}
		// 完整批次的 SDK 游标也包含中止事务、控制标记和压缩后的空洞。
		page.NextOffset = min(next, page.EndOffset)
	}
	return nil
}

// requestCommittedFetch 业务作用：按真实 TopicID 和 leader 代次向已观察的分区请求 read_committed Fetch。
// 参数说明：
// - ctx：当前页剩余时间。
// - client：已经获取该主题 Metadata 的固定来源。
// - evidence：读取前的精确物理分区及 leader。
// - offset：准备继续读取的实际游标。
// - pageBytes：当前页面的字节额度，用于选择分批请求大小。
// 返回：唯一预期分区的真实 Fetch 帧；请求无法验证代次或位置时返回错误。
func requestCommittedFetch(ctx context.Context, client *kgo.Client, evidence partitionEvidence, offset int64, pageBytes int) (*kmsg.FetchResponseTopicPartition, error) {
	request := kmsg.NewPtrFetchRequest()
	request.MaxWaitMillis = 200
	request.MinBytes = 1
	request.MaxBytes = int32(max(64<<10, min(1<<20, pageBytes)))
	request.IsolationLevel = 1
	coordinate := kmsg.NewFetchRequestTopicPartition()
	coordinate.Partition = evidence.bounds.Partition
	coordinate.CurrentLeaderEpoch = evidence.leader.epoch
	coordinate.FetchOffset = offset
	coordinate.PartitionMaxBytes = request.MaxBytes
	request.Topics = []kmsg.FetchRequestTopic{{
		Topic:      evidence.bounds.Topic,
		TopicID:    evidence.bounds.TopicID,
		Partitions: []kmsg.FetchRequestTopicPartition{coordinate},
	}}
	value, err := client.Broker(int(evidence.leader.leader)).Request(ctx, request)
	response, ok := value.(*kmsg.FetchResponse)
	if err != nil || !ok || response.Version < 13 || response.ErrorCode != 0 || len(response.Topics) != 1 {
		return nil, ErrObservation
	}
	topic := response.Topics[0]
	if topic.TopicID != evidence.bounds.TopicID || len(topic.Partitions) != 1 {
		return nil, ErrReadIdentity
	}
	fetch := &topic.Partitions[0]
	switch kerr.ErrorForCode(fetch.ErrorCode) {
	case nil:
		if fetch.Partition == coordinate.Partition && fetch.LogStartOffset >= 0 &&
			fetch.LastStableOffset >= fetch.LogStartOffset && fetch.LastStableOffset <= fetch.HighWatermark {
			return fetch, nil
		}
	case kerr.UnknownTopicID:
		return nil, ErrReadIdentity
	case kerr.FencedLeaderEpoch, kerr.UnknownLeaderEpoch, kerr.NotLeaderForPartition:
		return nil, ErrTopologyChanged
	case kerr.OffsetOutOfRange:
		if fetch.LogStartOffset > offset {
			return nil, ErrDataGap
		}
	}
	return nil, ErrObservation
}

// committedRecordSize 业务作用：计算页面持有一条原文的真实额度，避免超限后复制数据或头部。
// 参数说明：
// - record：Kafka 返回的单条非控制记录。
// - limit：一页可承担的最大单记录字节数。
// 返回：含固定开销、头、key 和 value 的额度，超限时返回 ErrCapacity。
func committedRecordSize(record *kgo.Record, limit int) (int, error) {
	size := 64 + len(record.Key) + len(record.Value)
	if size > limit || len(record.Headers) > 256 {
		return 0, ErrCapacity
	}
	for _, header := range record.Headers {
		if len(header.Key) > limit-size || len(header.Value) > limit-size-len(header.Key) {
			return 0, ErrCapacity
		}
		size += len(header.Key) + len(header.Value)
	}
	return size, nil
}

// ownCommittedRecord 业务作用：从原生 Fetch 帧中分离已纳入页面的原文和坐标。
// 参数说明：
// - record：已经进入页面预算的 Kafka 记录。
// 返回：保留有序重复头、null 和空值的独立记录。
func ownCommittedRecord(record *kgo.Record) CommittedRecord {
	headers := make([]Header, 0, len(record.Headers))
	for _, header := range record.Headers {
		headers = append(headers, Header{
			Name:  header.Key,
			Value: slices.Clone(header.Value),
		})
	}
	return CommittedRecord{
		Offset:    record.Offset,
		Timestamp: record.Timestamp,
		Key:       slices.Clone(record.Key),
		Value:     slices.Clone(record.Value),
		Headers:   headers,
	}
}

// cloneCommittedRecord 业务作用：把私有原文复制给可修改输入的业务处理路径。
// 参数说明：
// - original：仍由当前读者独占的原始记录。
// 返回：字段、顺序和空值语义一致，且可独立修改的记录。
func cloneCommittedRecord(original CommittedRecord) CommittedRecord {
	original.Key = slices.Clone(original.Key)
	original.Value = slices.Clone(original.Value)
	original.Headers = slices.Clone(original.Headers)
	for i := range original.Headers {
		original.Headers[i].Value = slices.Clone(original.Headers[i].Value)
	}
	return original
}
