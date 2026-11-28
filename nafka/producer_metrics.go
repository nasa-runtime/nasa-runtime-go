package nafka

import (
	"context"
	"maps"
	"math"

	metrics "nasa/nametrics-core"
)

const (
	producerInFlightMetric    = "producer_lane_in_flight"
	producerUtilizationMetric = "producer_lane_queue_utilization"
	producerRejectedMetric    = "publish_admission_rejected_total"
	producerConfirmedMetric   = "published_total"
	producerFailedMetric      = "publish_failed_total"
	producerUnknownMetric     = "publish_delivery_unknown_total"
)

const (
	producerRejectRecords = iota
	producerRejectBytes
	producerRejectNative
	producerRejectCount
)

var producerRejectLabels = [producerRejectCount]string{"message_capacity", "byte_capacity", "native_capacity"}

type producerTopicCounts struct {
	confirmed   uint64
	unconfirmed uint64
}

type producerMetricCounts struct {
	byTopic  map[string]producerTopicCounts
	rejected [producerRejectCount]uint64
	unknown  uint64
}

// ProducerMetricsReader 通过固定来源和通道身份读取物理生产责任及投递计数。
type ProducerMetricsReader struct {
	states  []*producerState
	catalog *metrics.Catalog
}

// NewProducerMetricsReader 业务作用：将多个已知生产通道装配到同一个指标目录，并拒绝来源与通道标签碰撞。
// 参数说明：
// - lanes：需要采集的固定物理通道，调用方继续持有它们的生命周期。
// 返回：只读指标源。无效通道、身份重复或目录容量不足时不发布部分目录。
func NewProducerMetricsReader(lanes ...*ProducerLane) (*ProducerMetricsReader, error) {
	if len(lanes) == 0 {
		return nil, metrics.ErrInvalid
	}
	if len(lanes) > metrics.MaxMetricSeries/(producerRejectCount+5) {
		return nil, metrics.ErrCapacity
	}
	states := make([]*producerState, 0, len(lanes))
	identities := make(map[[2]string]struct{}, len(lanes))
	laneValues := make([][]string, 0, len(lanes))
	reasonValues := make([][]string, 0, len(lanes)*producerRejectCount)
	var topicValues [][]string
	for _, lane := range lanes {
		if lane == nil || lane.producer == nil || lane.producer.state == nil {
			return nil, metrics.ErrInvalid
		}
		state := lane.producer.state
		source, name := state.config.Name, state.status.Lane
		key := [2]string{source, name}
		if _, exists := identities[key]; exists {
			return nil, metrics.ErrConflict
		}
		identities[key] = struct{}{}
		if 2*(len(topicValues)+len(state.topics))+(producerRejectCount+3)*len(lanes) > metrics.MaxMetricSeries {
			return nil, metrics.ErrCapacity
		}
		states = append(states, state)
		laneValues = append(laneValues, []string{source, name})
		for _, reason := range producerRejectLabels {
			reasonValues = append(reasonValues, []string{source, name, reason})
		}
		for topic := range state.topics {
			topicValues = append(topicValues, []string{source, name, topic})
		}
	}
	catalog, err := newProducerMetricsCatalog(laneValues, reasonValues, topicValues)
	if err != nil {
		return nil, err
	}
	return &ProducerMetricsReader{
		states:  states,
		catalog: catalog,
	}, nil
}

// MetricsReader 业务作用：让独立 Producer 以同一物理通道合同导出指标。
// 参数说明: 无。
// 返回：绑定原生产者的只读指标源，空句柄返回无效指标源错误。
func (p *Producer) MetricsReader() (*ProducerMetricsReader, error) {
	return NewProducerMetricsReader(&ProducerLane{producer: p})
}

// Catalog 业务作用：提供启动期已经冻结的指标族及允许标签组合。
// 参数说明: 无。
// 返回：同一指标目录的独立句柄，未构造的读者返回无效指标源错误。
func (r *ProducerMetricsReader) Catalog() (*metrics.Catalog, error) {
	if r == nil || r.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	catalog := *r.catalog
	return &catalog, nil
}

// Snapshot 业务作用：采集各原生通道当前仍持有的投递责任和累计终态，供统一监控出口观察。
// 参数说明：
// - ctx：本次采集的共同取消范围。
// - limits：完整结果允许的标签字节额度。
// 返回：每条通道内部一致的快照。采集不请求 Kafka，预算不足或取消不交付部分结果。
func (r *ProducerMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if ctx == nil || r == nil || r.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	var samples []metrics.Sample
	for _, state := range r.states {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		samples = state.appendProducerMetrics(samples)
	}
	return r.catalog.FreezeSnapshot(ctx, samples, limits)
}

// newProducerMetricsCatalog 业务作用：冻结发布观测的固定名称、含义和标签定义。
// 参数说明：
// - lanes：所有登记的来源及通道标签组合。
// - reasons：每条通道可用的固定容量拒绝原因。
// - topics：所有批准发布主题与所属通道的确切组合。
// 返回：统一有限目录，无法容纳全部声明时返回错误。
func newProducerMetricsCatalog(lanes, reasons, topics [][]string) (*metrics.Catalog, error) {
	laneLabels := []string{"source", "lane"}
	reasonLabels := []string{"source", "lane", "reason"}
	topicLabels := []string{"source", "lane", "topic"}
	shapes := []struct {
		descriptor metrics.Descriptor
		values     [][]string
	}{
		{
			descriptor: metrics.Descriptor{
				Name:       producerInFlightMetric,
				Kind:       metrics.Gauge,
				Help:       "生产通道尚未释放的投递与回执责任数。",
				LabelNames: laneLabels,
			},
			values: lanes,
		},
		{
			descriptor: metrics.Descriptor{
				Name:       producerUtilizationMetric,
				Kind:       metrics.Gauge,
				Help:       "生产通道当前记录额度的占用百分比。",
				Unit:       "percent",
				LabelNames: laneLabels,
			},
			values: lanes,
		},
		{
			descriptor: metrics.Descriptor{
				Name:       producerRejectedMetric,
				Kind:       metrics.Counter,
				Help:       "因本地或原生缓冲额度被拒绝的发布次数。",
				LabelNames: reasonLabels,
			},
			values: reasons,
		},
		{
			descriptor: metrics.Descriptor{
				Name:       producerConfirmedMetric,
				Kind:       metrics.Counter,
				Help:       "取得 Kafka 实际投递确认的记录总数。",
				LabelNames: topicLabels,
			},
			values: topics,
		},
		{
			descriptor: metrics.Descriptor{
				Name:       producerFailedMetric,
				Kind:       metrics.Counter,
				Help:       "投递终结却未取得 Kafka 确认的记录总数。",
				LabelNames: topicLabels,
			},
			values: topics,
		},
		{
			descriptor: metrics.Descriptor{
				Name:       producerUnknownMetric,
				Kind:       metrics.Counter,
				Help:       "物理投递结束但远端结果仍未知的记录总数。",
				LabelNames: laneLabels,
			},
			values: lanes,
		},
	}
	families := make([]metrics.FamilyConfig, 0, len(shapes))
	for _, shape := range shapes {
		domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
			LabelNames: shape.descriptor.LabelNames,
			Values:     shape.values,
			Limits:     metrics.DefaultLabelDomainLimits(),
		})
		if err != nil {
			return nil, err
		}
		families = append(families, metrics.FamilyConfig{
			Descriptor:   shape.descriptor,
			MaxLabelSets: uint64(len(shape.values)),
			Domain:       domain,
		})
	}
	return metrics.NewCatalog(families, metrics.DefaultLimits())
}

// appendProducerMetrics 业务作用：在原生产账本的同一次观察下读取该通道的占用和已终结回执。
// 参数说明：
// - samples：接收本通道完整样本的聚合切片。
// 返回：带通道稳定身份的计量序列。采集过程不会等待外部请求或修改原投递责任。
func (s *producerState) appendProducerMetrics(samples []metrics.Sample) []metrics.Sample {
	s.mu.Lock()
	pending, counts := len(s.pending), s.metrics
	counts.byTopic = maps.Clone(counts.byTopic)
	s.mu.Unlock()
	base := []metrics.Label{
		{
			Name:  "source",
			Value: s.config.Name,
		},
		{
			Name:  "lane",
			Value: s.status.Lane,
		},
	}
	samples = append(samples,
		metrics.Sample{
			Name:   producerInFlightMetric,
			Kind:   metrics.Gauge,
			Labels: base,
			Gauge:  float64(pending),
		},
		metrics.Sample{
			Name:   producerUtilizationMetric,
			Kind:   metrics.Gauge,
			Labels: base,
			Gauge:  float64(100 * pending / s.config.MaxRecords),
		},
	)
	samples = appendProducerCounter(samples, producerUnknownMetric, base, counts.unknown)
	for index, count := range counts.rejected {
		labels := append(base, metrics.Label{
			Name:  "reason",
			Value: producerRejectLabels[index],
		})
		samples = appendProducerCounter(samples, producerRejectedMetric, labels, count)
	}
	for topic, count := range counts.byTopic {
		labels := append(base, metrics.Label{
			Name:  "topic",
			Value: topic,
		})
		samples = appendProducerCounter(samples, producerConfirmedMetric, labels, count.confirmed)
		samples = appendProducerCounter(samples, producerFailedMetric, labels, count.unconfirmed)
	}
	return samples
}

// appendProducerCounter 业务作用：只为已发生的有界业务事实发布累计值，保持完整的整数精度。
// 参数说明：
// - samples：接收样本的聚合切片。
// - name：冻结目录中的计数器名称。
// - labels：对应族的实际有限标签组合。
// - count：此标签的实际累计次数。
// 返回：零值保持原切片，非零值追加一个独立采样记录。
func appendProducerCounter(samples []metrics.Sample, name string, labels []metrics.Label, count uint64) []metrics.Sample {
	if count == 0 {
		return samples
	}
	return append(samples, metrics.Sample{
		Name:    name,
		Kind:    metrics.Counter,
		Labels:  labels,
		Counter: count,
	})
}

// incrementProducerMetric 业务作用：累计单次生产结果，在长时间运行中保留指标的单调性。
// 参数说明：
// - count：原通道锁保护的累加槽。
// 返回：无返回值，达到计数上限后保持原值。
func incrementProducerMetric(count *uint64) {
	*count += min(1, math.MaxUint64-*count)
}
