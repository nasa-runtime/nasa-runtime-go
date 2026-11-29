package nafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"nasa/natelemetry"
)

var (
	ErrConfig          = errors.New("Kafka producer configuration is invalid")
	ErrRecord          = errors.New("Kafka record is invalid or outside the configured topics")
	ErrCapacity        = errors.New("Kafka producer capacity is exhausted")
	ErrClosed          = errors.New("Kafka producer is closing or closed")
	ErrDeliveryUnknown = errors.New("Kafka delivery is unconfirmed")
)

// ProducerConfig 确定单个 Kafka 来源的物理端点、写入范围和有界队列。
type ProducerConfig struct {
	Name            string
	Brokers         []string
	Topics          []string
	MaxRecords      int
	MaxBytes        int
	MaxRecordBytes  int
	RequestTimeout  time.Duration
	DeliveryTimeout time.Duration
	Compression     string
	TLS             *KafkaTLS
	SASL            *KafkaSASL
}

// Delivery 记录 Kafka broker 已确认的主题、分区和实际 offset。
type Delivery struct {
	Topic     string
	Partition int32
	Offset    int64
}

// Receipt 可由多个调用方重复等待同一条已接管记录的最终结果。
type Receipt struct {
	state *deliveryState
}

type deliveryState struct {
	done   chan struct{}
	result Delivery
	err    error
}

// ProducerSnapshot 反映同一来源的实际持有额度、交付与关闭状态。
type ProducerSnapshot struct {
	Name           string
	Lane           string
	Compression    string
	PendingRecords int
	PendingBytes   int
	Confirmed      uint64
	Unconfirmed    uint64
	Closing        bool
	Closed         bool
}

// Producer 拥有一个有界 Kafka 写入客户端的接管与关闭责任。值副本共享同一来源。
type Producer struct {
	state *producerState
}

type producerState struct {
	client        *kgo.Client
	config        ProducerConfig
	topics        map[string]struct{}
	sourceClosing *sourceAdmission

	mu      sync.Mutex
	status  ProducerSnapshot
	pending map[*deliveryState]struct{}
	metrics producerMetricCounts
	drained chan struct{}
	done    chan struct{}
}

// NewProducer 业务作用：在显式 broker 和主题范围内建立有界的幂等 Kafka 生产来源。
// 参数说明：
// - config：来源名称、bootstrap broker、允许主题、队列上限和超时。
// 返回：独立写入客户端，配置非法时返回 ErrConfig；Kafka 确认由每条记录的 Receipt 提供。
func NewProducer(config ProducerConfig) (*Producer, error) {
	config, topics, err := producerConfig(config)
	if err != nil {
		return nil, err
	}
	return newProducer(config, topics, DefaultLane, nil)
}

// newProducer 业务作用：为已固定的来源及 lane 建立独立 Kafka 客户端和投递队列。
// 参数说明：
// - config：已校验的有效生产配置。
// - topics：全来源共享的只读主题索引。
// - lane：物理生产通道名称。
// - sourceClosing：所属来源的共同停止准入信号；独立生产方为空。
// 返回：该 lane 的物理客户端，SDK 无法构造时返回 ErrConfig。
func newProducer(config ProducerConfig, topics map[string]struct{}, lane string, sourceClosing *sourceAdmission) (*Producer, error) {
	compression, err := producerCompression(config.Compression)
	if err != nil {
		return nil, err
	}
	networkTimeout := min(10*time.Second, config.RequestTimeout)
	client, err := newKafkaClient(config,
		kgo.ClientID("nasa-"+config.Name+"-"+lane),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kafkaPartitioner{fallback: kgo.StickyKeyPartitioner(nil)}),
		kgo.ProducerBatchCompression(compression),
		kgo.ProducerBatchMaxBytes(int32(config.MaxRecordBytes+4096)),
		kgo.ProducerLinger(5*time.Millisecond),
		// 回调归还框架额度后，SDK 才释放同一条记录的内部计数。给这个单回调交接留一份内部额度。
		kgo.MaxBufferedRecords(config.MaxRecords+1),
		kgo.MaxBufferedBytes(config.MaxBytes+config.MaxRecordBytes),
		kgo.DialTimeout(networkTimeout),
		kgo.RequestTimeoutOverhead(networkTimeout),
		kgo.ProduceRequestTimeout(config.RequestTimeout),
		kgo.RecordRetries(3),
		kgo.UnknownTopicRetries(3),
		kgo.RetryBackoffFn(kafkaRetryBackoff),
		// 客户端可以结束失去回执的在途尝试；业务收据明确保留未知结果，避免把超时当作安全重发的依据。
		kgo.AllowIdempotentProduceCancellation(),
	)
	if err != nil {
		return nil, ErrConfig
	}
	return &Producer{
		state: &producerState{
			client:        client,
			config:        config,
			topics:        topics,
			sourceClosing: sourceClosing,
			status: ProducerSnapshot{
				Name:        config.Name,
				Lane:        lane,
				Compression: config.Compression,
			},
			pending: make(map[*deliveryState]struct{}),
			drained: make(chan struct{}),
			done:    make(chan struct{}),
		},
	}, nil
}

// Submit 业务作用：按固定主题和真实队列额度接管单条 Kafka 记录，交付可独立于调用方继续。
// 参数说明：
// - ctx：仅控制当前准入，接管后取消不会撤回记录。
// - record：业务原始记录；调用方在本方法返回前须保持声明和字节稳定。
// 返回：接管时返回可重复等待的 Receipt；准入失败时没有记录进入 Kafka 客户端。
func (p *Producer) Submit(ctx context.Context, record Record) (*Receipt, error) {
	return p.submit(ctx, record, "")
}

// submit 业务作用：共用原始及类型化记录的接管门禁、安全线路头和物理投递责任。
// 参数说明：
// - ctx：本次记录准入范围。
// - record：已经得到原始 Kafka 正文的记录。
// - protocolMode：内部验证过的 ProtocolBytes 模式名；没有协议声明时为空。
// 返回：真实接管后的收据或准入错误；拒绝不会进入 Kafka 队列。
func (p *Producer) submit(ctx context.Context, record Record, protocolMode string) (*Receipt, error) {
	if p == nil || p.state == nil {
		return nil, ErrClosed
	}
	if ctx == nil {
		return nil, ErrConfig
	}
	s := p.state
	if _, ok := s.topics[record.Topic]; !ok {
		return nil, ErrRecord
	}
	parent, _ := natelemetry.FromContext(ctx)
	traceBytes := producerTraceBytes(parent)
	event, size, err := inspectRecord(record, protocolMode, s.config.MaxRecordBytes-traceBytes)
	if err != nil {
		return nil, err
	}
	header, span := producerTrace(ctx, parent)
	receipt, err := s.enqueuePrepared(ctx, size+traceBytes, func() *kgo.Record {
		return freezeRecord(record, event, protocolMode, header)
	}, span)
	if err != nil && span != nil {
		span.Finish(0)
	}
	return receipt, err
}

// enqueuePrepared 业务作用：让正常记录及经框架授权的原文共同使用精确的物理投递额度和实际接管期限。
// 参数说明：
// - ctx：本次准入范围。
// - size：已验证的线路头和正文占用。
// - freeze：只有实际接管后才复制成原生记录的操作。
// - span：与实际发布线路身份一致的可选记录凭证，经证据授权的原文转送使用 nil。
// 返回：已接管的收据或未写入客户端时的准入错误。
func (s *producerState) enqueuePrepared(ctx context.Context, size int, freeze func() *kgo.Record, span *natelemetry.Span) (*Receipt, error) {
	// 先一次性保留记录和数据额度，再复制调用方持有的内容；与开始关闭共享同一个准入门禁。
	var delivery *deliveryState
	var err error
	s.mu.Lock()
	switch {
	case s.status.Closing || s.sourceClosing != nil && s.sourceClosing.Load():
		err = ErrClosed
	case ctx.Err() != nil:
		err = ctx.Err()
	case size > s.config.MaxBytes-s.status.PendingBytes:
		incrementKafkaMetric(&s.metrics.rejected[producerRejectBytes])
		err = ErrCapacity
	case len(s.pending) >= s.config.MaxRecords:
		incrementKafkaMetric(&s.metrics.rejected[producerRejectRecords])
		err = ErrCapacity
	default:
		// 收据在接管时即进入账本，屏障可捕获仍在复制数据的记录。
		delivery = &deliveryState{done: make(chan struct{})}
		s.pending[delivery] = struct{}{}
		s.status.PendingBytes += size
	}
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}

	// 交付期限从实际接管开始；Kafka 记录中的历史事件时间必须原样发送，不能用来计算本次交付预算。
	accepted, cancel := context.WithTimeout(context.Background(), s.config.DeliveryTimeout)
	wire := freeze()
	topic := wire.Topic
	s.client.TryProduce(accepted, wire, func(delivered *kgo.Record, err error) {
		cancel()
		if span != nil {
			// 投递跨度跟随原物理回执，等待取消不能提前结束或重放 Kafka 发布。
			span.Finish(0)
		}
		s.finish(delivery, size, topic, delivered, err)
	})
	return &Receipt{state: delivery}, nil
}

// finish 业务作用：只在物理投递回调到达后记录结果，并释放关闭和后续准入需要的额度。
// 参数说明：
// - delivery：本条记录的独立收据状态。
// - size：本次真实占用的数据字节数。
// - topic：原准入的固定主题，用于复验确认坐标并归属指标。
// - record：Kafka 客户端填回的记录与分区坐标。
// - err：客户端报告的投递结果。
// 返回：无返回值。发布不可变收据，必要时通知关闭流程全部在途记录已经结束。
func (s *producerState) finish(delivery *deliveryState, size int, topic string, record *kgo.Record, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	counts := s.metrics.byTopic[topic]
	switch {
	case err == nil && record != nil && record.Topic == topic && record.Partition >= 0 && record.Offset >= 0:
		delivery.result = Delivery{
			Topic:     record.Topic,
			Partition: record.Partition,
			Offset:    record.Offset,
		}
		s.status.Confirmed++
		incrementKafkaMetric(&counts.confirmed)
	case errors.Is(err, kgo.ErrMaxBuffered):
		delivery.err = ErrCapacity
		s.status.Unconfirmed++
		incrementKafkaMetric(&s.metrics.rejected[producerRejectNative])
	default:
		// SDK 错误不证明所有先前请求都未写入，不能据此生成成功坐标或安全重试信号。
		delivery.err = ErrDeliveryUnknown
		s.status.Unconfirmed++
		incrementKafkaMetric(&counts.unconfirmed)
		incrementKafkaMetric(&s.metrics.unknown)
	}
	if counts != (producerTopicCounts{}) {
		if s.metrics.byTopic == nil {
			s.metrics.byTopic = make(map[string]producerTopicCounts)
		}
		s.metrics.byTopic[topic] = counts
	}
	delete(s.pending, delivery)
	s.status.PendingBytes -= size
	close(delivery.done)
	if s.status.Closing && len(s.pending) == 0 {
		close(s.drained)
	}
}

// Wait 业务作用：等待本条记录已经取得 Kafka 确认或已结束且没有可验证回执。
// 参数说明：
// - ctx：本次调用的等待范围，取消不改变后续等待可以读到的最终结果。
// 返回：确认时返回 broker 坐标；本次等待结束时返回上下文错误，实际无回执时返回 ErrDeliveryUnknown。
func (r *Receipt) Wait(ctx context.Context) (Delivery, error) {
	if r == nil || r.state == nil {
		return Delivery{}, ErrRecord
	}
	if err := waitDone(ctx, r.state.done); err != nil {
		return Delivery{}, err
	}
	return r.state.result, r.state.err
}

// Snapshot 业务作用：读取同一来源的队列和关闭状态，用于判断记录是否仍由运行时负责。
// 参数说明: 无。
// 返回：当前状态快照；空客户端返回零值。
func (p *Producer) Snapshot() ProducerSnapshot {
	if p == nil || p.state == nil {
		return ProducerSnapshot{}
	}
	s := p.state
	s.mu.Lock()
	defer s.mu.Unlock()
	status := s.status
	status.PendingRecords = len(s.pending)
	status.Closing = status.Closing || s.sourceClosing != nil && s.sourceClosing.Load()
	return status
}

// Close 业务作用：关闭准入，等待所有已接管记录回调和客户端的实际连接关闭。
// 参数说明：
// - ctx：本次关闭等待的时间范围，取消后仍可以调用 Close 继续等待同一次关闭。
// 返回：实际关闭后返回 nil；等待提前结束时返回上下文错误，已接管记录继续由原客户端处理。
func (p *Producer) Close(ctx context.Context) error {
	if p == nil || p.state == nil {
		return ErrClosed
	}
	if ctx == nil {
		return ErrConfig
	}
	s := p.state
	s.startClose()
	return waitDone(ctx, s.done)
}

// startClose 业务作用：关闭此物理客户端的准入，启动一次保留原投递责任的排干。
// 参数说明: 无。
// 返回：无返回值。所有关闭入口共同等待此客户端的同一次关闭。
func (s *producerState) startClose() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.status.Closing {
		// 先关闭准入，再等待真实回调归还额度；释放连接前不会撤销已经接管的记录。
		s.status.Closing = true
		if len(s.pending) == 0 {
			close(s.drained)
		}
		go s.closeClient()
	}
}

// closeClient 业务作用：在投递回调全部结束后释放物理 Kafka 客户端并发布关闭状态。
// 参数说明: 无。
// 返回：无返回值。底层连接关闭后通知全部关闭等待者。
func (s *producerState) closeClient() {
	<-s.drained
	s.client.Close()
	s.mu.Lock()
	s.status.Closed = true
	close(s.done)
	s.mu.Unlock()
}

// waitDone 业务作用：在单次等待预算内观察共享生命周期，优先读取已经发生的真实结束。
// 参数说明：
// - ctx：当前等待方的取消和超时范围。
// - done：真实结束后才会关闭的信号。
// 返回：已结束时返回 nil；否则返回本次上下文的错误。
func waitDone(ctx context.Context, done <-chan struct{}) error {
	if ctx == nil {
		return ErrConfig
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		select {
		case <-done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// producerConfig 业务作用：规范单个来源的默认值并冻结客户端实际可达的初始地址与可写主题。
// 参数说明：
// - config：调用方给出的来源范围和资源约束。
// 返回：校验后的配置和主题索引；无效字段以 ErrConfig 报告，诊断不包含连接凭据。
func producerConfig(config ProducerConfig) (ProducerConfig, map[string]struct{}, error) {
	if config.Name == "" {
		config.Name = "default"
	}
	if config.MaxRecords == 0 {
		config.MaxRecords = 10000
	}
	if config.MaxBytes == 0 {
		config.MaxBytes = 64 << 20
	}
	if config.MaxRecordBytes == 0 {
		config.MaxRecordBytes = min(995000, config.MaxBytes)
	}
	if config.RequestTimeout == 0 {
		config.RequestTimeout = 30 * time.Second
	}
	if config.DeliveryTimeout == 0 {
		config.DeliveryTimeout = 120 * time.Second
	}
	if config.Compression == "" {
		config.Compression = "none"
	}
	if !kafkaIdentity(config.Name, 64) || len(config.Brokers) == 0 || len(config.Brokers) > 128 ||
		len(config.Topics) == 0 || len(config.Topics) > 1024 {
		return ProducerConfig{}, nil, ErrConfig
	}
	if err := producerLimits(config); err != nil {
		return ProducerConfig{}, nil, err
	}
	if config.TLS != nil {
		if config.TLS.config == nil {
			return ProducerConfig{}, nil, ErrConfig
		}
		// 冻结调用方的句柄值，后续重赋句柄不能让已装配来源的延迟连接改变安全模式。
		frozen := *config.TLS
		config.TLS = &frozen
	}
	if config.SASL != nil {
		if config.SASL.mechanism == nil || config.TLS == nil && !config.SASL.allowPlaintext {
			// 默认要求发送凭据前建立已验证的 TLS，只有显式选择才允许明文认证。
			return ProducerConfig{}, nil, ErrConfig
		}
		frozen := *config.SASL
		config.SASL = &frozen
	}
	brokers := make([]string, 0, len(config.Brokers))
	seen := make(map[string]struct{}, len(config.Brokers))
	for _, addr := range config.Brokers {
		host, port, err := net.SplitHostPort(addr)
		number, portErr := strconv.ParseUint(port, 10, 16)
		if err != nil || portErr != nil || number == 0 || !kafkaBrokerHost(host) {
			return ProducerConfig{}, nil, fmt.Errorf("%w: broker address", ErrConfig)
		}
		addr = net.JoinHostPort(strings.ToLower(host), strconv.FormatUint(number, 10))
		if _, duplicate := seen[addr]; duplicate {
			return ProducerConfig{}, nil, fmt.Errorf("%w: duplicate broker", ErrConfig)
		}
		seen[addr] = struct{}{}
		brokers = append(brokers, addr)
	}
	topics := make(map[string]struct{}, len(config.Topics))
	for _, topic := range config.Topics {
		if !kafkaIdentity(topic, 249) {
			return ProducerConfig{}, nil, fmt.Errorf("%w: topic", ErrConfig)
		}
		if _, duplicate := topics[topic]; duplicate {
			return ProducerConfig{}, nil, fmt.Errorf("%w: duplicate topic", ErrConfig)
		}
		topics[topic] = struct{}{}
	}
	config.Brokers = brokers
	config.Topics = nil
	return config, topics, nil
}

// producerLimits 业务作用：核对独立 lane 的队列、压缩和 Kafka 原生投递时限能同时生效。
// 参数说明：
// - config：合并默认值或命名覆盖后的有效生产配置。
// 返回：业务和 SDK 上下界有效时返回 nil，否则拒绝此来源配置。
func producerLimits(config ProducerConfig) error {
	if config.MaxRecords < 1 || config.MaxRecords > 65536 ||
		config.MaxBytes < 1 || config.MaxBytes > 1<<30 ||
		config.MaxRecordBytes < len(HeaderEvent)+len(DefaultEvent) ||
		config.MaxRecordBytes > min(config.MaxBytes, 64<<20) ||
		config.RequestTimeout < 100*time.Millisecond ||
		config.DeliveryTimeout < time.Second || config.DeliveryTimeout > 24*time.Hour ||
		config.DeliveryTimeout-config.RequestTimeout < 5*time.Millisecond {
		return ErrConfig
	}
	_, err := producerCompression(config.Compression)
	return err
}

// producerCompression 业务作用：将明确配置的 Kafka 压缩算法映射到生产客户端。
// 参数说明：
// - name：当前 lane 的规范压缩算法名称。
// 返回：Kafka 线路编码；未知名称拒绝，避免静默切换压缩行为。
func producerCompression(name string) (kgo.CompressionCodec, error) {
	switch name {
	case "none":
		return kgo.NoCompression(), nil
	case "gzip":
		return kgo.GzipCompression(), nil
	case "snappy":
		return kgo.SnappyCompression(), nil
	case "lz4":
		return kgo.Lz4Compression(), nil
	case "zstd":
		return kgo.ZstdCompression(), nil
	default:
		return kgo.CompressionCodec{}, fmt.Errorf("%w: compression", ErrConfig)
	}
}

// kafkaBrokerHost 业务作用：限制 bootstrap 地址的 host 语法，避免把 URL、用户信息或通配地址当成 broker。
// 参数说明：
// - host：从 TCP host:port 拆出的主机。
// 返回：为具体 IP 或有效 DNS 主机名时返回 true。
func kafkaBrokerHost(host string) bool {
	if address, err := netip.ParseAddr(host); err == nil {
		return !address.IsUnspecified() && address.Zone() == ""
	}
	name := strings.TrimSuffix(host, ".")
	if len(name) == 0 || len(name) > 253 {
		return false
	}
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, ch := range label {
			if (ch < '0' || ch > '9') && (ch < 'a' || ch > 'z') && (ch < 'A' || ch > 'Z') && ch != '-' {
				return false
			}
		}
	}
	return true
}

// kafkaRetryBackoff 业务作用：在原客户端内为重试和元数据刷新保留固定间隔，避免连续请求失效 broker。
// 参数说明：
// - attempt：客户端的尝试序号，此配置对每次尝试使用同一间隔。
// 返回：等待 100 毫秒后才可继续重试。
func kafkaRetryBackoff(attempt int) time.Duration {
	return 100 * time.Millisecond
}
