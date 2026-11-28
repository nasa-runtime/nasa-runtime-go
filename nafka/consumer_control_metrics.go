package nafka

import (
	"context"

	metrics "nasa/nametrics-core"
)

const consumerControlTargetMetric = "control_target_total"

// ConsumerControlMetricsReader 导出原组已经交付的逐分区控制结论。
type ConsumerControlMetricsReader struct {
	groups  []*consumerState
	catalog *metrics.Catalog
}

// NewConsumerControlMetricsReader 业务作用：为明确选择的实际 Kafka 组冻结控制报告的来源、组和结局标签。
// 参数说明：
// - groups：需要观察其控制报告的原逻辑组。
// 返回：固定指标域的只读入口。组重复、来源身份冲突或超过预算时拒绝。
func NewConsumerControlMetricsReader(groups ...*ConsumerGroup) (*ConsumerControlMetricsReader, error) {
	outcomes := []ConsumerControlOutcome{
		ConsumerControlApplied,
		ConsumerControlNotApplied,
		ConsumerControlUnknown,
		ConsumerControlOwnerChanged,
	}
	if len(groups) == 0 {
		return nil, metrics.ErrInvalid
	}
	if len(groups) > metrics.MaxMetricSeries/len(outcomes) {
		return nil, metrics.ErrCapacity
	}
	reader := &ConsumerControlMetricsReader{
		groups: make([]*consumerState, 0, len(groups)),
	}
	sources := make(map[string]*sourceState)
	labels := []string{"source", "group", "outcome"}
	values := make([][]string, 0, len(groups)*len(outcomes))
	for _, group := range groups {
		if group == nil || group.state == nil {
			return nil, metrics.ErrInvalid
		}
		state := group.state
		source := state.source.name
		if existing := sources[source]; existing != nil && existing != state.source {
			// 结局的来源标签必须仅指向同一原实例，不能合并同名的物理来源。
			return nil, metrics.ErrConflict
		}
		sources[source] = state.source
		for _, outcome := range outcomes {
			values = append(values, []string{source, state.config.Group, string(outcome)})
		}
		reader.groups = append(reader.groups, state)
	}
	domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		LabelNames: labels,
		Values:     values,
		Limits:     metrics.DefaultLabelDomainLimits(),
	})
	if err != nil {
		return nil, err
	}
	reader.catalog, err = metrics.NewCatalog([]metrics.FamilyConfig{
		{
			Descriptor: metrics.Descriptor{
				Name:       consumerControlTargetMetric,
				Kind:       metrics.Counter,
				Help:       "已经形成逐分区控制报告的各类目标结论数。",
				LabelNames: labels,
			},
			MaxLabelSets: uint64(len(values)),
			Domain:       domain,
		},
	}, metrics.DefaultLimits())
	if err != nil {
		return nil, err
	}
	return reader, nil
}

// Catalog 业务作用：交付构造时已经冻结的控制结局指标域。
// 参数说明: 无。
// 返回：独立目录句柄；未构造的读者返回无效配置。
func (r *ConsumerControlMetricsReader) Catalog() (*metrics.Catalog, error) {
	if r == nil || r.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	catalog := *r.catalog
	return &catalog, nil
}

// Snapshot 业务作用：读取原组已经生成的实际控制结论，不接管 Kafka 控制或原源关闭。
// 参数说明：
// - ctx：本次快照的取消范围。
// - limits：快照允许输出的样本数量与标签额度。
// 返回：独立只读样本，取消或超额时不提供局部结果。
func (r *ConsumerControlMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if r == nil || r.catalog == nil || ctx == nil {
		return nil, metrics.ErrInvalid
	}
	var samples []metrics.Sample
	for _, group := range r.groups {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		samples = group.appendConsumerControlMetrics(samples)
	}
	return r.catalog.FreezeSnapshot(ctx, samples, limits)
}

// recordConsumerControlReport 业务作用：只累计准备交付给调用方的最终逐目标结论。
// 参数说明：
// - report：原组已生成且不会再改变的单次控制报告。
// 返回：无返回值。按实际目标计量一次，报告整体拒绝时不会进入此路径。
func (s *consumerState) recordConsumerControlReport(report ConsumerControlReport) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.controlMetrics == nil {
		s.controlMetrics = make(map[ConsumerControlOutcome]uint64)
	}
	for _, outcome := range report.Outcomes {
		current := s.controlMetrics[outcome]
		incrementKafkaMetric(&current)
		s.controlMetrics[outcome] = current
	}
}

// appendConsumerControlMetrics 业务作用：按同一原组快照所持有的控制报告结论生成指标样本。
// 参数说明：
// - samples：接收只读样本的聚合切片。
// 返回：附加此组实际出现的有限结论标签，不触发控制或查询网络。
func (s *consumerState) appendConsumerControlMetrics(samples []metrics.Sample) []metrics.Sample {
	s.mu.Lock()
	defer s.mu.Unlock()
	for outcome, count := range s.controlMetrics {
		samples = appendKafkaCounter(samples, consumerControlTargetMetric, []metrics.Label{
			{
				Name:  "source",
				Value: s.source.name,
			},
			{
				Name:  "group",
				Value: s.config.Group,
			},
			{
				Name:  "outcome",
				Value: string(outcome),
			},
		}, count)
	}
	return samples
}
