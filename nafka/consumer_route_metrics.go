package nafka

import (
	"context"
	"errors"
	"math"

	metrics "nasa/nametrics-core"
)

const (
	consumerConsumedMetric          = "consumed_total"
	consumerManualAckMetric         = "manual_acked_total"
	consumerManualGapMetric         = "manual_ack_missing_total"
	consumerAfterGapMetric          = "manual_ack_after_gap_total"
	consumerHandlerDeferredMetric   = "handler_deferred_total"
	consumerHandlerDeadLetterMetric = "handler_dead_letter_total"
	consumerHandlerFailedMetric     = "handler_failed_total"
	consumerRetriedMetric           = "retried_total"
)

type consumerRouteMetrics struct {
	consumed     uint64
	manualPrefix uint64
	manualGap    uint64
	manualAfter  uint64
	deferred     uint64
	deadLetter   uint64
	failed       uint64
}

// ConsumerRouteMetricsReader 按冻结的消费路由导出实际回调后形成的安全前缀与手动确认事实。
type ConsumerRouteMetricsReader struct {
	groups  []*consumerState
	catalog *metrics.Catalog
	series  int
}

// NewConsumerRouteMetricsReader 业务作用：为明确选择的原 Kafka 组冻结可观察的业务路由及手动确认指标。
// 参数说明：
// - groups：需要导出回调确认的原组，至少有一个组配置了业务路由。
// 返回：对应原物理来源及组身份的独立读者；重复、重名的不同来源及指标预算超额时拒绝。
func NewConsumerRouteMetricsReader(groups ...*ConsumerGroup) (*ConsumerRouteMetricsReader, error) {
	if len(groups) == 0 {
		return nil, metrics.ErrInvalid
	}
	if len(groups) > metrics.MaxMetricSeries {
		return nil, metrics.ErrCapacity
	}
	reader := &ConsumerRouteMetricsReader{
		groups: make([]*consumerState, 0, len(groups)),
	}
	seen := make(map[[2]string]struct{}, len(groups))
	sources := make(map[string]*sourceState)
	var routes, manual, retryTopics [][]string
	for _, group := range groups {
		if group == nil || group.state == nil {
			return nil, metrics.ErrInvalid
		}
		state := group.state
		source, id := state.source.name, state.config.Group
		identity := [2]string{source, id}
		if _, exists := seen[identity]; exists || sources[source] != nil && sources[source] != state.source {
			// 不同原来源不得借相同标签合并，避免把两组物理回调统计为同一组。
			return nil, metrics.ErrConflict
		}
		seen[identity] = struct{}{}
		sources[source] = state.source
		reader.groups = append(reader.groups, state)
		topics := make(map[string]struct{})
		for key, route := range state.routes {
			values := []string{source, id, key.topic + "/" + key.event}
			routes = append(routes, values)
			if route.ackMode == ConsumerAckManual {
				manual = append(manual, values)
			}
			if _, exists := topics[key.topic]; !exists && state.retry.MaxAttempts != 0 {
				topics[key.topic] = struct{}{}
				retryTopics = append(retryTopics, []string{source, id, key.topic})
			}
			if 4*len(routes)+3*len(manual)+len(retryTopics) > metrics.MaxMetricSeries {
				return nil, metrics.ErrCapacity
			}
		}
	}
	catalog, err := newConsumerRouteMetricsCatalog(routes, manual, retryTopics)
	if err != nil {
		return nil, err
	}
	reader.catalog = catalog
	reader.series = 4*len(routes) + 3*len(manual) + len(retryTopics)
	return reader, nil
}

// Catalog 业务作用：交付登记时已经冻结的路由指标目录。
// 参数说明: 无。
// 返回：可用于导出器注册的目录句柄，空读者返回无效错误。
func (r *ConsumerRouteMetricsReader) Catalog() (*metrics.Catalog, error) {
	if r == nil || r.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	catalog := *r.catalog
	return &catalog, nil
}

// Snapshot 业务作用：读取既有回调已经形成的确认事实，保留物理 Kafka 提交的独立语义。
// 参数说明：
// - ctx：本次采集的取消范围。
// - limits：采集的快照样本及标签额度。
// 返回：符合固定路由域的只读指标快照；取消或超额时拒绝局部输出。
func (r *ConsumerRouteMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if r == nil || r.catalog == nil || ctx == nil {
		return nil, metrics.ErrInvalid
	}
	samples := make([]metrics.Sample, 0, r.series)
	for _, group := range r.groups {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		samples = group.appendConsumerRouteMetrics(samples)
	}
	return r.catalog.FreezeSnapshot(ctx, samples, limits)
}

// newConsumerRouteMetricsCatalog 业务作用：按冻结路由约束所有标签，普通成功和手动确认各使用其实际适用范围。
// 参数说明：
// - routes：全部原业务路由的来源、组及固定消费身份。
// - manual：实际允许手动确认的路由组合。
// - retryTopics：启用了重试且存在实际路由的主题组合。
// 返回：独立有界目录，空的全部路由或预算错误时拒绝。
func newConsumerRouteMetricsCatalog(routes, manual, retryTopics [][]string) (*metrics.Catalog, error) {
	names := []string{"source", "group", "consumer_id"}
	domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		LabelNames: names,
		Values:     routes,
		Limits:     metrics.DefaultLabelDomainLimits(),
	})
	if err != nil {
		return nil, err
	}
	families := make([]metrics.FamilyConfig, 0, 8)
	for _, descriptor := range []metrics.Descriptor{
		{
			Name:       consumerConsumedMetric,
			Kind:       metrics.Counter,
			Help:       "成功回调内实际取得本地确认的连续前缀记录数。",
			LabelNames: names,
		},
		{
			Name:       consumerHandlerDeferredMetric,
			Kind:       metrics.Counter,
			Help:       "在有效分配下结束且请求控制态延期的业务回调次数。",
			LabelNames: names,
		},
		{
			Name:       consumerHandlerDeadLetterMetric,
			Kind:       metrics.Counter,
			Help:       "在有效分配下结束且主动请求死信处置的业务回调次数。",
			LabelNames: names,
		},
		{
			Name:       consumerHandlerFailedMetric,
			Kind:       metrics.Counter,
			Help:       "在有效分配下结束并返回普通业务失败的回调次数。",
			LabelNames: names,
		},
	} {
		families = append(families, metrics.FamilyConfig{
			Descriptor:   descriptor,
			MaxLabelSets: uint64(len(routes)),
			Domain:       domain,
		})
	}
	if len(manual) != 0 {
		manualDomain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
			LabelNames: names,
			Values:     manual,
			Limits:     metrics.DefaultLabelDomainLimits(),
		})
		if err != nil {
			return nil, err
		}
		for _, descriptor := range []metrics.Descriptor{
			{
				Name:       consumerManualAckMetric,
				Kind:       metrics.Counter,
				Help:       "成功回调中有效的手动确认连续前缀记录数。",
				LabelNames: names,
			},
			{
				Name:       consumerManualGapMetric,
				Kind:       metrics.Counter,
				Help:       "成功回调因手动确认缺口而仍需处置的记录数。",
				LabelNames: names,
			},
			{
				Name:       consumerAfterGapMetric,
				Kind:       metrics.Counter,
				Help:       "成功回调在首个确认缺口之后提供的有效临时标记数。",
				LabelNames: names,
			},
		} {
			families = append(families, metrics.FamilyConfig{
				Descriptor:   descriptor,
				MaxLabelSets: uint64(len(manual)),
				Domain:       manualDomain,
			})
		}
	}
	if len(retryTopics) != 0 {
		names := []string{"source", "group", "topic"}
		retryDomain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
			LabelNames: names,
			Values:     retryTopics,
			Limits:     metrics.DefaultLabelDomainLimits(),
		})
		if err != nil {
			return nil, err
		}
		families = append(families, metrics.FamilyConfig{
			Descriptor: metrics.Descriptor{
				Name:       consumerRetriedMetric,
				Kind:       metrics.Counter,
				Help:       "保持原分配时已安排重试的原输入记录数。",
				LabelNames: names,
			},
			MaxLabelSets: uint64(len(retryTopics)),
			Domain:       retryDomain,
		})
	}
	return metrics.NewCatalog(families, metrics.DefaultLimits())
}

// recordConsumerRouteMetrics 业务作用：在持有组锁时累计已复验的业务确认与手动标记事实。
// 参数说明：
// - route：本次回调实际命中的冻结路由。
// - prefix：本次进入本地安全前缀的记录数。
// - missing：成功回调在首个缺口之后仍未确认的记录数。
// - afterGap：成功回调在缺口之后临时确认的记录数。
// 返回：无返回值。计数达到上限后保持单调，未授权或失败的回调由调用方提前排除。
func (s *consumerState) recordConsumerRouteMetrics(route ConsumerRoute, prefix, missing, afterGap int) {
	if s.routeMetrics == nil {
		s.routeMetrics = make(map[consumerRouteKey]consumerRouteMetrics)
	}
	counts := s.routeMetrics[route.key]
	counts.consumed += min(uint64(prefix), math.MaxUint64-counts.consumed)
	if route.ackMode == ConsumerAckManual {
		counts.manualPrefix += min(uint64(prefix), math.MaxUint64-counts.manualPrefix)
		counts.manualGap += min(uint64(missing), math.MaxUint64-counts.manualGap)
		counts.manualAfter += min(uint64(afterGap), math.MaxUint64-counts.manualAfter)
	}
	s.routeMetrics[route.key] = counts
}

// recordConsumerHandlerOutcome 业务作用：按原分配核实业务回调的失败、延期、主动死信请求或单条手动缺口。
// 参数说明：
// - ctx：本次回调允许确认的执行范围。
// - record：当前路由仍持有的原记录。
// - route：本次实际回调的冻结路由。
// - outcome：执行路径已脱敏的回调或输入结果。
// 返回：有效回调事实已观察或无需额外计数。原权限或期限结束时返回相应分类。
func (s *consumerState) recordConsumerHandlerOutcome(ctx context.Context, record ConsumerRecord, route ConsumerRoute, outcome error) error {
	if outcome == nil || errors.Is(outcome, ErrPayloadFormat) || errors.Is(outcome, ErrPayloadDecoding) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := s.checkAcknowledgement(record, true); err != nil {
		return err
	}
	counts := s.routeMetrics[route.key]
	switch {
	case errors.Is(outcome, ErrConsumerAckMissing):
		incrementKafkaMetric(&counts.manualGap)
	case errors.Is(outcome, ErrConsumerDeferred):
		incrementKafkaMetric(&counts.deferred)
	case errors.Is(outcome, ErrConsumerRequestDeadLetter):
		incrementKafkaMetric(&counts.deadLetter)
	case errors.Is(outcome, ErrConsumerHandler):
		incrementKafkaMetric(&counts.failed)
	default:
		return nil
	}
	if s.routeMetrics == nil {
		s.routeMetrics = make(map[consumerRouteKey]consumerRouteMetrics)
	}
	s.routeMetrics[route.key] = counts
	return nil
}

// completeConsumerBatchHandler 业务作用：仅在原分配还拥有整次回调时发布确认前缀及对应计数。
// 参数说明：
// - ctx：本次回调与分区共同允许的期限。
// - records：本次实际结束的原输入。
// - route：本次命中的冻结路由。
// - prefix：具有有效临时确认的连续记录数。
// - afterGap：首个缺口之后的临时确认数。
// 返回：本地确认和指标在同一组锁内完成。任一权威失效时保留当前位点及计数。
func (s *consumerState) completeConsumerBatchHandler(ctx context.Context, records []ConsumerRecord, route ConsumerRoute, prefix, afterGap int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := s.checkAcknowledgement(records[0], true); err != nil {
		return err
	}
	if prefix != 0 {
		if err := s.acknowledgeBatchLocked(records[:prefix], true); err != nil {
			return err
		}
	}
	s.recordConsumerRouteMetrics(route, prefix, len(records)-prefix, afterGap)
	return nil
}

// appendConsumerRouteMetrics 业务作用：在原组锁内读取已经登记的实际路由计数。
// 参数说明：
// - samples：目标聚合采样切片。
// 返回：来源、组和路由身份固定的非零计数，不读取 Kafka 或触发回调。
func (s *consumerState) appendConsumerRouteMetrics(samples []metrics.Sample) []metrics.Sample {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, counts := range s.routeMetrics {
		labels := []metrics.Label{
			{
				Name:  "source",
				Value: s.source.name,
			},
			{
				Name:  "group",
				Value: s.config.Group,
			},
			{
				Name:  "consumer_id",
				Value: key.topic + "/" + key.event,
			},
		}
		samples = appendKafkaCounter(samples, consumerConsumedMetric, labels, counts.consumed)
		samples = appendKafkaCounter(samples, consumerManualAckMetric, labels, counts.manualPrefix)
		samples = appendKafkaCounter(samples, consumerManualGapMetric, labels, counts.manualGap)
		samples = appendKafkaCounter(samples, consumerAfterGapMetric, labels, counts.manualAfter)
		samples = appendKafkaCounter(samples, consumerHandlerDeferredMetric, labels, counts.deferred)
		samples = appendKafkaCounter(samples, consumerHandlerDeadLetterMetric, labels, counts.deadLetter)
		samples = appendKafkaCounter(samples, consumerHandlerFailedMetric, labels, counts.failed)
	}
	for topic, count := range s.retryMetrics {
		labels := []metrics.Label{
			{
				Name:  "source",
				Value: s.source.name,
			},
			{
				Name:  "group",
				Value: s.config.Group,
			},
			{
				Name:  "topic",
				Value: topic,
			},
		}
		samples = appendKafkaCounter(samples, consumerRetriedMetric, labels, count)
	}
	return samples
}
