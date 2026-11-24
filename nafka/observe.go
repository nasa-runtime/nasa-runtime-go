package nafka

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var (
	ErrObservation     = errors.New("Kafka partition observation failed")
	ErrObservationBusy = errors.New("Kafka source already has an active observation")
	ErrTopologyChanged = errors.New("Kafka topic topology changed during observation")
)

// PartitionObservation 是同一 Kafka 集群中指定主题代次的完整只读范围。
type PartitionObservation struct {
	ClusterID       string
	TopicID         [16]byte
	Topic           string
	Partition       int32
	PartitionCount  int32
	BeginningOffset int64
	StableEndOffset int64
}

type partitionIdentity struct {
	leader int32
	epoch  int32
}

type topicIdentity struct {
	cluster    string
	topicID    [16]byte
	partitions []partitionIdentity
}

type sourceObservation struct {
	mu     sync.Mutex
	done   chan struct{}
	client *kgo.Client
}

// ObservePartition 业务作用：从当前固定来源读已提交范围，并复验原物理主题和分区代次。
// 参数说明：
// - ctx：包括所有网络往返的同一等待范围。
// - topic：该来源显式配置的已有主题。
// - partition：主题内的确切非负分区。
// 返回：实际 ClusterID、TopicID、保留起点和已提交 LSO。证据不完整、代次变化或关闭时不返回局部范围。
func (s *Source) ObservePartition(ctx context.Context, topic string, partition int32) (PartitionObservation, error) {
	if s == nil || s.state == nil {
		return PartitionObservation{}, ErrClosed
	}
	if ctx == nil {
		return PartitionObservation{}, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return PartitionObservation{}, err
	}
	state := s.state
	lane := state.lanes[DefaultLane].state
	if _, ok := lane.topics[topic]; !ok || partition < 0 || partition >= 4096 {
		return PartitionObservation{}, ErrRecord
	}
	observer := &state.observation
	observer.mu.Lock()
	if state.admission.Load() {
		observer.mu.Unlock()
		return PartitionObservation{}, ErrClosed
	}
	if observer.done != nil {
		observer.mu.Unlock()
		return PartitionObservation{}, ErrObservationBusy
	}
	// 同一来源只允许一个实时观测占用其 Kafka 客户端；关闭时等待查询实际归还。
	client := observer.client
	if client == nil {
		networkTimeout := min(10*time.Second, lane.config.RequestTimeout)
		var err error
		client, err = kgo.NewClient(
			kgo.ClientID("nasa-"+state.name+"-observation"),
			kgo.SeedBrokers(lane.config.Brokers...),
			kgo.DialTimeout(networkTimeout),
			kgo.RequestTimeoutOverhead(networkTimeout),
		)
		if err != nil {
			observer.mu.Unlock()
			return PartitionObservation{}, ErrObservation
		}
		observer.client = client
	}
	done := make(chan struct{})
	observer.done = done
	observer.mu.Unlock()
	defer func() {
		observer.mu.Lock()
		close(done)
		observer.done = nil
		observer.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(ctx, min(lane.config.RequestTimeout, 5*time.Minute))
	defer cancel()
	result, err := inspectPartition(ctx, client, topic, partition)
	if state.admission.Load() {
		return PartitionObservation{}, ErrClosed
	}
	if ctx.Err() != nil {
		return PartitionObservation{}, ctx.Err()
	}
	return result, err
}

// close 业务作用：在来源关闭准入后释放独立观测连接，并等待正在执行的查询交还实际责任。
// 参数说明: 无。
// 返回：无返回值。调用结束后来源不会保留观测客户端或正在执行的观测请求。
func (o *sourceObservation) close() {
	o.mu.Lock()
	client, done := o.client, o.done
	o.client = nil
	o.mu.Unlock()
	// 先关闭原连接以终止已经发出的只读请求，再等待其结果路径结束。
	if client != nil {
		client.Close()
	}
	if done != nil {
		<-done
	}
}

// ObservePartition 业务作用：在已绑定的 Kafka 来源读取指定分区的实际已提交范围。
// 参数说明：
// - ctx：本次共同观测范围。
// - topic：来源中明确允许的主题。
// - partition：该主题的指定分区。
// 返回：原来源的完整已提交范围或分类错误。
func (h *SourceHandle) ObservePartition(ctx context.Context, topic string, partition int32) (PartitionObservation, error) {
	if h == nil {
		return PartitionObservation{}, ErrClosed
	}
	return h.source.ObservePartition(ctx, topic, partition)
}

// inspectPartition 业务作用：用两份实际 Metadata 夹住位点查询，避免将不同代次的证据合为一个范围。
// 参数说明：
// - ctx：全部原生请求共用的截止范围。
// - client：已经绑定到明确来源的 Kafka 客户端。
// - topic：唯一观察的主题。
// - partition：唯一观察的分区。
// 返回：完整且在查询前后相容的分区证据，其余情况返回错误。
func inspectPartition(ctx context.Context, client *kgo.Client, topic string, partition int32) (PartitionObservation, error) {
	before, err := readTopicIdentity(ctx, client, topic)
	if err != nil {
		return PartitionObservation{}, err
	}
	if partition >= int32(len(before.partitions)) {
		return PartitionObservation{}, ErrRecord
	}
	epoch := before.partitions[partition].epoch
	begin, err := readCommittedOffset(ctx, client, topic, partition, epoch, -2)
	if err != nil {
		return PartitionObservation{}, err
	}
	end, err := readCommittedOffset(ctx, client, topic, partition, epoch, -1)
	if err != nil {
		return PartitionObservation{}, err
	}
	after, err := readTopicIdentity(ctx, client, topic)
	if err != nil {
		return PartitionObservation{}, err
	}
	// 名称相同无法证明主题未删除重建，分区位置也不能跨 leader 代次拼接。
	if before.cluster != after.cluster || before.topicID != after.topicID ||
		!slices.Equal(before.partitions, after.partitions) || begin > end {
		return PartitionObservation{}, ErrTopologyChanged
	}
	return PartitionObservation{
		ClusterID:       before.cluster,
		TopicID:         before.topicID,
		Topic:           topic,
		Partition:       partition,
		PartitionCount:  int32(len(before.partitions)),
		BeginningOffset: begin,
		StableEndOffset: end,
	}, nil
}

// readTopicIdentity 业务作用：获取精确主题的真实物理代次和完整连续分区身份。
// 参数说明：
// - ctx：本次剩余网络等待范围。
// - client：固定来源的 Kafka 客户端。
// - topic：精确主题名。
// 返回：完整主题和分区证据，旧协议未提供身份、重复分区或不完整拓扑时返回 ErrObservation。
func readTopicIdentity(ctx context.Context, client *kgo.Client, topic string) (topicIdentity, error) {
	request := kmsg.NewPtrMetadataRequest()
	request.AllowAutoTopicCreation = false
	request.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	response, err := request.RequestWith(ctx, client)
	if err != nil || response.ClusterID == nil || *response.ClusterID == "" ||
		len(*response.ClusterID) > 1024 || !utf8.ValidString(*response.ClusterID) || len(response.Topics) != 1 {
		return topicIdentity{}, ErrObservation
	}
	item := response.Topics[0]
	if item.Topic == nil || *item.Topic != topic || item.ErrorCode != 0 || item.TopicID == [16]byte{} ||
		len(item.Partitions) == 0 || len(item.Partitions) > 4096 {
		return topicIdentity{}, ErrObservation
	}
	partitions := make([]partitionIdentity, len(item.Partitions))
	seen := make([]bool, len(partitions))
	for _, partition := range item.Partitions {
		if partition.ErrorCode != 0 || partition.Partition < 0 || partition.Partition >= int32(len(partitions)) ||
			partition.Leader < 0 || partition.LeaderEpoch < 0 || seen[partition.Partition] {
			return topicIdentity{}, ErrObservation
		}
		seen[partition.Partition] = true
		partitions[partition.Partition] = partitionIdentity{
			leader: partition.Leader,
			epoch:  partition.LeaderEpoch,
		}
	}
	return topicIdentity{
		cluster:    *response.ClusterID,
		topicID:    item.TopicID,
		partitions: partitions,
	}, nil
}

// readCommittedOffset 业务作用：请求指定 leader 代次的只读位置，避免把未提交事务之后的高水位当成 LSO。
// 参数说明：
// - ctx：本次剩余网络等待范围。
// - client：固定来源的 Kafka 客户端。
// - topic：已由 Metadata 确认的主题。
// - partition：期望分区。
// - epoch：观测到的 leader epoch。
// - timestamp：Kafka ListOffsets 的最早或最新选择器。
// 返回：该分区的单个非负位置；错位、错误或缺少 read_committed 支持时拒绝。
func readCommittedOffset(ctx context.Context, client *kgo.Client, topic string, partition, epoch int32, timestamp int64) (int64, error) {
	request := kmsg.NewPtrListOffsetsRequest()
	request.IsolationLevel = 1
	coordinate := kmsg.NewListOffsetsRequestTopicPartition()
	coordinate.Partition = partition
	coordinate.CurrentLeaderEpoch = epoch
	coordinate.Timestamp = timestamp
	request.Topics = []kmsg.ListOffsetsRequestTopic{{
		Topic:      topic,
		Partitions: []kmsg.ListOffsetsRequestTopicPartition{coordinate},
	}}
	response, err := request.RequestWith(ctx, client)
	if err != nil || response.Version < 4 || len(response.Topics) != 1 {
		return 0, ErrObservation
	}
	item := response.Topics[0]
	if item.Topic != topic || len(item.Partitions) != 1 {
		return 0, ErrObservation
	}
	observed := item.Partitions[0]
	if observed.Partition != partition || observed.ErrorCode != 0 || observed.Offset < 0 {
		return 0, ErrObservation
	}
	return observed.Offset, nil
}
