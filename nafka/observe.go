package nafka

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kerr"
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
	mu          sync.Mutex
	done        chan struct{}
	client      *kgo.Client
	writeActive bool
}

type observationLease struct {
	source         *sourceState
	observer       *sourceObservation
	client         *kgo.Client
	done           chan struct{}
	requestTimeout time.Duration
}

type partitionEvidence struct {
	bounds PartitionObservation
	leader partitionIdentity
}

// ObservePartition 业务作用：从当前固定来源读已提交范围，并复验原物理主题和分区代次。
// 参数说明：
// - ctx：包括所有网络往返的同一等待范围。
// - topic：该来源显式配置的已有主题。
// - partition：主题内的确切非负分区。
// 返回：实际 ClusterID、TopicID、保留起点和已提交 LSO。证据不完整、代次变化或关闭时不返回局部范围。
func (s *Source) ObservePartition(ctx context.Context, topic string, partition int32) (PartitionObservation, error) {
	lease, err := s.acquireObservation(ctx, topic, partition)
	if err != nil {
		return PartitionObservation{}, err
	}
	defer lease.release()
	ctx, cancel := context.WithTimeout(ctx, min(lease.requestTimeout, 5*time.Minute))
	defer cancel()
	result, err := inspectPartition(ctx, lease.client, topic, partition)
	if err := lease.checkOutcome(ctx, err); err != nil {
		return PartitionObservation{}, err
	}
	return result.bounds, nil
}

// acquireObservation 业务作用：在同一来源范围内预留一次只读 Kafka 查询或分页责任。
// 参数说明：
// - ctx：取得查询资格前的取消范围。
// - topic：来源配置明确允许的主题。
// - partition：候选分区编号，持有资格后查询实际拓扑。
// 返回：原来源的独立观测客户端及必须归还的资格，关闭、超额或源范围错配时拒绝。
func (s *Source) acquireObservation(ctx context.Context, topic string, partition int32) (observationLease, error) {
	if s == nil || s.state == nil {
		return observationLease{}, ErrClosed
	}
	if ctx == nil {
		return observationLease{}, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return observationLease{}, err
	}
	state := s.state
	lane := state.lanes[DefaultLane].state
	if _, ok := lane.topics[topic]; !ok || partition < 0 || partition >= 4096 {
		return observationLease{}, ErrRecord
	}
	return state.observation.acquire(state, "observation", false)
}

// acquire 业务作用：为来源中的一个管理或观测用途保留独立连接和一次实际执行责任。
// 参数说明：
// - state：已经装配的来源和共同准入。
// - purpose：连接的固定用途名称。
// - write：接管后需真实排干的管理写入，不能在关闭时中止响应等待。
// 返回：排干前可归还的实际资格；关闭、已有同用途工作或无法构造时拒绝。
func (o *sourceObservation) acquire(state *sourceState, purpose string, write bool) (observationLease, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if state.admission.Load() {
		return observationLease{}, ErrClosed
	}
	if o.done != nil {
		return observationLease{}, ErrObservationBusy
	}
	// 各用途保留自己的连接和资格，关闭前复验共同准入，避免终态重新打开客户端。
	lane := state.lanes[DefaultLane].state
	client := o.client
	if client == nil {
		networkTimeout := min(10*time.Second, lane.config.RequestTimeout)
		options := []kgo.Opt{
			kgo.ClientID("nasa-" + state.name + "-" + purpose),
			kgo.DialTimeout(networkTimeout),
			kgo.RequestTimeoutOverhead(networkTimeout),
			kgo.BrokerMaxReadBytes(72 << 20),
		}
		if purpose == "admin" {
			// 旧 controller 或网络断开都不能授权库内重发一次可能已生效的管理请求。
			options = append(options, kgo.RequestRetries(0))
		}
		var err error
		client, err = newKafkaClient(lane.config, options...)
		if err != nil {
			return observationLease{}, ErrObservation
		}
		o.client = client
	}
	done := make(chan struct{})
	o.done = done
	o.writeActive = write
	return observationLease{
		source:         state,
		observer:       o,
		client:         client,
		done:           done,
		requestTimeout: lane.config.RequestTimeout,
	}, nil
}

// release 业务作用：在原生请求和结果处理均已结束后归还本次连接责任。
// 参数说明: 无。
// 返回：无返回值。允许下一次观测取得额度，或者让正在关闭的来源完成。
func (l observationLease) release() {
	o := l.observer
	o.mu.Lock()
	close(l.done)
	o.done = nil
	o.writeActive = false
	o.mu.Unlock()
}

// checkOutcome 业务作用：在对外发布只读结果前复验来源是否仍开放并且本次预算有效。
// 参数说明：
// - ctx：当前只读操作的共同截止范围。
// - result：查询得到的分类错误。
// 返回：优先报告来源关闭和等待结束，其余情况返回原结果。
func (l observationLease) checkOutcome(ctx context.Context, result error) error {
	if l.source.admission.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return result
}

// ProbeMetadata 业务作用：用来源独立的只读健康连接验证真实 broker 或指定业务主题，不占业务查询及管理额度。
// 参数说明：
// - ctx：本次探测的共同取消和截止范围。
// - topic：冻结声明允许的确切主题；空值仅探测集群元数据。
// 返回：实际集群可达或明确主题至少有一个分区时成功。探测不创建主题，源关闭时不能交付成功证据。
func (h *SourceHandle) ProbeMetadata(ctx context.Context, topic string) error {
	if h == nil || h.source == nil || h.source.state == nil {
		return ErrClosed
	}
	if ctx == nil {
		return ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	state := h.source.state
	if _, allowed := state.lanes[DefaultLane].state.topics[topic]; topic != "" && !allowed {
		return ErrConfig
	}
	lease, err := state.health.acquire(state, "health", false)
	if err != nil {
		return err
	}
	defer lease.release()
	ctx, cancel := context.WithTimeout(ctx, min(lease.requestTimeout, 5*time.Minute))
	defer cancel()
	if topic == "" {
		_, err = requestAdminMetadata(ctx, lease.client, []kmsg.MetadataRequestTopic{})
		return lease.checkOutcome(ctx, err)
	}
	_, err = describeAdminTopic(ctx, lease.client, topic, false)
	return lease.checkOutcome(ctx, err)
}

// close 业务作用：在来源关闭准入后释放连接并等待活动退出，已接管的管理写入保留确认机会。
// 参数说明: 无。
// 返回：无返回值。调用结束后来源不会保留客户端或活动管理、观测请求。
func (o *sourceObservation) close() {
	o.mu.Lock()
	client, done, write := o.client, o.done, o.writeActive
	o.client = nil
	o.mu.Unlock()
	if write {
		// 可能已经改变 broker 状态，保留原连接直至收到确认或原生预算耗尽。
		<-done
		done = nil
	}
	// 只读查询没有外部写入，关闭连接终止原生等待后再加入其结果路径。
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
func inspectPartition(ctx context.Context, client *kgo.Client, topic string, partition int32) (partitionEvidence, error) {
	before, err := readTopicIdentity(ctx, client, topic)
	if err != nil {
		return partitionEvidence{}, err
	}
	if partition >= int32(len(before.partitions)) {
		return partitionEvidence{}, ErrRecord
	}
	epoch := before.partitions[partition].epoch
	begin, err := readCommittedOffset(ctx, client, topic, partition, epoch, -2)
	if err != nil {
		return partitionEvidence{}, err
	}
	end, err := readCommittedOffset(ctx, client, topic, partition, epoch, -1)
	if err != nil {
		return partitionEvidence{}, err
	}
	after, err := readTopicIdentity(ctx, client, topic)
	if err != nil {
		return partitionEvidence{}, err
	}
	// 名称相同无法证明主题未删除重建，分区位置也不能跨 leader 代次拼接。
	if before.cluster != after.cluster || before.topicID != after.topicID ||
		!slices.Equal(before.partitions, after.partitions) || begin > end {
		return partitionEvidence{}, ErrTopologyChanged
	}
	return partitionEvidence{
		bounds: PartitionObservation{
			ClusterID:       before.cluster,
			TopicID:         before.topicID,
			Topic:           topic,
			Partition:       partition,
			PartitionCount:  int32(len(before.partitions)),
			BeginningOffset: begin,
			StableEndOffset: end,
		},
		leader: before.partitions[partition],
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
	if item.Topic == nil || *item.Topic != topic || item.ErrorCode != 0 {
		return topicIdentity{}, ErrObservation
	}
	return buildTopicIdentity(*response.ClusterID, item)
}

// buildTopicIdentity 业务作用：将 broker 的同一主题响应固定为完整拓扑和可复验的物理身份。
// 参数说明：
// - cluster：已经核实的原 broker 集群标识。
// - item：已经核对名称和资源级返回码的单主题元数据。
// 返回：按分区号索引的实际身份与 leader 代次。缺项或越界均拒绝。
func buildTopicIdentity(cluster string, item kmsg.MetadataResponseTopic) (topicIdentity, error) {
	if item.TopicID == [16]byte{} || len(item.Partitions) == 0 || len(item.Partitions) > 4096 {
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
		cluster:    cluster,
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
	return readKafkaOffset(ctx, client, topic, partition, epoch, timestamp, 1, false)
}

// readKafkaOffset 业务作用：向实际 leader 请求固定分区代次的物理或已提交位置。
// 参数说明：
// - ctx：同源请求共用的实际预算。
// - client：固定来源的原生 Kafka 客户端。
// - topic：已核实的确切主题名。
// - partition：目标分区。
// - epoch：查询必须适用的实际 leader epoch。
// - timestamp：最早、最新或非负时间戳选择器。
// - isolation：请求物理高水位或已提交数据边界。
// - allowMissing：时间戳没有命中时是否允许实际 offset -1。
// 返回：单个经身份、协议和错误码核对的位置。没有得到确定响应时返回分类错误。
func readKafkaOffset(ctx context.Context, client *kgo.Client, topic string, partition, epoch int32,
	timestamp int64, isolation int8, allowMissing bool) (int64, error) {
	offset, err := queryKafkaOffset(ctx, client, topic, partition, epoch, timestamp, isolation, allowMissing)
	if err != nil {
		return 0, ErrObservation
	}
	return offset, nil
}

// queryKafkaOffset 业务作用：读取同一物理分区的位置并保留原生失败原因，供只读报告区分缺失和网络故障。
// 参数说明：
// - ctx：Kafka 请求的共同预算。
// - client：所属来源的真实 Kafka 客户端。
// - topic：已核对的实际主题。
// - partition：待查询分区。
// - epoch：请求必须匹配的 leader 代次。
// - timestamp：最早、最新或实际时间戳选择器。
// - isolation：普通末尾或事务可见性。
// - allowMissing：是否允许 broker 以 -1 明示没有匹配位置。
// 返回：经协议和请求身份核对的位点，或保留原生原因的失败。
func queryKafkaOffset(ctx context.Context, client *kgo.Client, topic string, partition, epoch int32,
	timestamp int64, isolation int8, allowMissing bool) (int64, error) {
	request := kmsg.NewPtrListOffsetsRequest()
	request.IsolationLevel = isolation
	coordinate := kmsg.NewListOffsetsRequestTopicPartition()
	coordinate.Partition = partition
	coordinate.CurrentLeaderEpoch = epoch
	coordinate.Timestamp = timestamp
	request.Topics = []kmsg.ListOffsetsRequestTopic{{
		Topic:      topic,
		Partitions: []kmsg.ListOffsetsRequestTopicPartition{coordinate},
	}}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return 0, err
	}
	if response == nil || response.Version < 4 || len(response.Topics) != 1 {
		return 0, ErrObservation
	}
	item := response.Topics[0]
	if item.Topic != topic || len(item.Partitions) != 1 {
		return 0, ErrObservation
	}
	observed := item.Partitions[0]
	if observed.Partition != partition {
		return 0, ErrObservation
	}
	if err := kerr.ErrorForCode(observed.ErrorCode); err != nil {
		return 0, err
	}
	if observed.Offset < 0 && (!allowMissing || observed.Offset != -1) {
		return 0, ErrObservation
	}
	return observed.Offset, nil
}
