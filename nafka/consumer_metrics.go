package nafka

import (
	"context"

	metrics "nasa/nametrics-core"
)

const (
	consumerReadyMetric           = "group_ready"
	consumerAssignedMetric        = "assigned_partitions"
	consumerPausedMetric          = "paused_partitions"
	consumerActiveHandlersMetric  = "active_handlers"
	consumerActiveDeadTasksMetric = "dlt_active_tasks"
	consumerCommitAttemptedMetric = "commit_attempted_total"
	consumerCommitSucceededMetric = "commit_succeeded_total"
	consumerCommitFailedMetric    = "commit_failed_total"
	consumerSessionsMetric        = "owner_session_started_total"
	consumerRestartsMetric        = "owner_session_restarted_total"
	consumerReadyWaitsMetric      = "group_ready_total"
	consumerReadyTimeoutMetric    = "group_ready_timeout_total"
	consumerReadyWaitMillisMetric = "group_ready_wait_millis"
	consumerTraceInvalidMetric    = "trace_invalid_total"
	consumerGroupMetricCount      = 14
)

type consumerCommitMetrics struct {
	attempted uint64
	succeeded uint64
	failed    uint64
}

type consumerLifecycleMetrics struct {
	sessions        uint64
	restarts        uint64
	readyWaits      uint64
	readyTimeouts   uint64
	lastReadyMillis int64
}

// ConsumerMetricsReader 为已指定的 Kafka 消费组及其来源提供固定指标目录。
type ConsumerMetricsReader struct {
	groups  []*consumerState
	sources []*sourceState
	catalog *metrics.Catalog
}

// NewConsumerMetricsReader 业务作用：将明确选择的组及它们的物理来源绑定到统一的只读指标源。
// 参数说明：
// - groups：需要导出就绪、分配、暂停、回调责任和组提交结局的原 Kafka 组。
// 返回：绑定唯一来源与组身份的读者；空输入、重名的不同来源或目录超额均拒绝。
func NewConsumerMetricsReader(groups ...*ConsumerGroup) (*ConsumerMetricsReader, error) {
	if len(groups) == 0 {
		return nil, metrics.ErrInvalid
	}
	if len(groups) > metrics.MaxMetricSeries/consumerGroupMetricCount {
		return nil, metrics.ErrCapacity
	}
	reader := &ConsumerMetricsReader{
		groups: make([]*consumerState, 0, len(groups)),
	}
	identities := make(map[[2]string]struct{}, len(groups))
	sources := make(map[string]*sourceState)
	groupValues := make([][]string, 0, len(groups))
	var sourceValues [][]string
	for _, group := range groups {
		if group == nil || group.state == nil {
			return nil, metrics.ErrInvalid
		}
		state := group.state
		name, id := state.source.name, state.config.Group
		identity := [2]string{name, id}
		if _, exists := identities[identity]; exists {
			return nil, metrics.ErrConflict
		}
		identities[identity] = struct{}{}
		source := sources[name]
		if source != nil && source != state.source {
			// 来源级任务数属于同一个物理来源，同名的其它来源不能叠加到此标签。
			return nil, metrics.ErrConflict
		}
		if source == nil {
			sources[name] = state.source
			reader.sources = append(reader.sources, state.source)
			sourceValues = append(sourceValues, []string{name})
		}
		reader.groups = append(reader.groups, state)
		groupValues = append(groupValues, []string{name, id})
	}
	if consumerGroupMetricCount*len(groups)+len(sources) > metrics.MaxMetricSeries {
		return nil, metrics.ErrCapacity
	}
	catalog, err := newConsumerMetricsCatalog(groupValues, sourceValues)
	if err != nil {
		return nil, err
	}
	reader.catalog = catalog
	return reader, nil
}

// Catalog 业务作用：提供构造时已经冻结的消费指标名及有界标签域。
// 参数说明: 无。
// 返回：供统一导出器登记的独立目录句柄，空读者返回无效指标源错误。
func (r *ConsumerMetricsReader) Catalog() (*metrics.Catalog, error) {
	if r == nil || r.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	catalog := *r.catalog
	return &catalog, nil
}

// Snapshot 业务作用：采集消费组原分配、暂停和实际责任及提交结局，并按来源计算死信任务。
// 参数说明：
// - ctx：本次采集的共同取消范围。
// - limits：输出快照的样本与标签额度。
// 返回：无 broker I/O 的只读快照。各组内部状态一致，取消或超过额度时不交付部分结果。
func (r *ConsumerMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if ctx == nil || r == nil || r.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	samples := make([]metrics.Sample, 0, consumerGroupMetricCount*len(r.groups)+len(r.sources))
	for _, group := range r.groups {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		samples = group.appendConsumerMetrics(samples)
	}
	for _, source := range r.sources {
		dlt, err := source.countActiveConsumerDeadLetters(ctx)
		if err != nil {
			return nil, err
		}
		samples = append(samples, metrics.Sample{
			Name: consumerActiveDeadTasksMetric,
			Kind: metrics.Gauge,
			Labels: []metrics.Label{
				{
					Name:  "source",
					Value: source.name,
				},
			},
			Gauge: float64(dlt),
		})
	}
	return r.catalog.FreezeSnapshot(ctx, samples, limits)
}

// newConsumerMetricsCatalog 业务作用：为每个消费仪表冻结所需的实际组或来源标签。
// 参数说明：
// - groups：原有来源及组身份组合。
// - sources：独立物理来源标签。
// 返回：完整固定目录，缺失、冲突或超过标签预算时拒绝。
func newConsumerMetricsCatalog(groups, sources [][]string) (*metrics.Catalog, error) {
	groupLabels := []string{"source", "group"}
	sourceLabels := []string{"source"}
	groupDomain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		LabelNames: groupLabels,
		Values:     groups,
		Limits:     metrics.DefaultLabelDomainLimits(),
	})
	if err != nil {
		return nil, err
	}
	sourceDomain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		LabelNames: sourceLabels,
		Values:     sources,
		Limits:     metrics.DefaultLabelDomainLimits(),
	})
	if err != nil {
		return nil, err
	}
	descriptors := []metrics.Descriptor{
		{
			Name:       consumerReadyMetric,
			Kind:       metrics.Gauge,
			Help:       "消费组当前具备有效分配权威且满足默认就绪要求。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerAssignedMetric,
			Kind:       metrics.Gauge,
			Help:       "消费组当前拥有的实际分区数。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerPausedMetric,
			Kind:       metrics.Gauge,
			Help:       "消费组当前至少存在一种拉取暂停原因的分区数。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerActiveHandlersMetric,
			Kind:       metrics.Gauge,
			Help:       "消费组尚未真实退出的业务回调数，包含旧分配。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerCommitAttemptedMetric,
			Kind:       metrics.Counter,
			Help:       "通过成员及分区权威门禁的原生组位点提交尝试数。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerCommitSucceededMetric,
			Kind:       metrics.Counter,
			Help:       "已取得 Kafka 对应确认的实际组位点提交数。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerCommitFailedMetric,
			Kind:       metrics.Counter,
			Help:       "已尝试提交但结束时没有取得实际确认的次数，包含未知结果。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerSessionsMetric,
			Kind:       metrics.Counter,
			Help:       "交给消费组实际轮询的原生会话总数。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerRestartsMetric,
			Kind:       metrics.Counter,
			Help:       "初次启动后交给原消费组的原生会话数。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerReadyWaitsMetric,
			Kind:       metrics.Counter,
			Help:       "明确等待消费组就绪并成功的次数。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerReadyTimeoutMetric,
			Kind:       metrics.Counter,
			Help:       "明确等待消费组就绪且调用期限耗尽的次数。",
			LabelNames: groupLabels,
		},
		{
			Name:       consumerReadyWaitMillisMetric,
			Kind:       metrics.Gauge,
			Help:       "最近一次成功等待实际消费组就绪的毫秒数。",
			Unit:       "milliseconds",
			LabelNames: groupLabels,
		},
	}
	families := make([]metrics.FamilyConfig, 0, len(descriptors)+2)
	for _, descriptor := range descriptors {
		families = append(families, metrics.FamilyConfig{
			Descriptor:   descriptor,
			MaxLabelSets: uint64(len(groups)),
			Domain:       groupDomain,
		})
	}
	families = append(families, metrics.FamilyConfig{
		Descriptor: metrics.Descriptor{
			Name:       consumerActiveDeadTasksMetric,
			Kind:       metrics.Gauge,
			Help:       "来源尚未结束的消费死信任务数，包含旧分配。",
			LabelNames: sourceLabels,
		},
		MaxLabelSets: uint64(len(sources)),
		Domain:       sourceDomain,
	})
	traceLabels := []string{"source", "group", "reason"}
	traceValues := make([][]string, 0, len(groups)*2)
	for _, group := range groups {
		traceValues = append(traceValues,
			[]string{group[0], group[1], "duplicate"},
			[]string{group[0], group[1], "malformed"},
		)
	}
	traceDomain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		LabelNames: traceLabels,
		Values:     traceValues,
		Limits:     metrics.DefaultLabelDomainLimits(),
	})
	if err != nil {
		return nil, err
	}
	families = append(families, metrics.FamilyConfig{
		Descriptor: metrics.Descriptor{
			Name:       consumerTraceInvalidMetric,
			Kind:       metrics.Counter,
			Help:       "已准入的消费尝试中，原文追踪头重复或非法的次数。",
			LabelNames: traceLabels,
		},
		MaxLabelSets: uint64(len(traceValues)),
		Domain:       traceDomain,
	})
	return metrics.NewCatalog(families, metrics.DefaultLimits())
}

// appendConsumerMetrics 业务作用：在同一次组锁观察下采集消费责任、组提交及会话生命周期。
// 参数说明：
// - samples：目标指标聚合切片。
// 返回：同一 Kafka 组的有界序列。已退役的分区不计入分配及暂停，实际未退出回调仍计量。
func (s *consumerState) appendConsumerMetrics(samples []metrics.Sample) []metrics.Sample {
	s.mu.Lock()
	health := s.snapshotLocked()
	commits := s.commitMetrics
	lifecycle := s.lifecycleMetrics
	trace := s.traceMetrics
	var ready, paused int
	if s.readinessReason(health, ConsumerReadyRequirement{}) == ConsumerReadySatisfied {
		ready = 1
	}
	if len(health.Partitions) != 0 {
		for partition := range s.consumerFetchPausesLocked() {
			if _, remains := s.partitions[partition]; remains {
				paused++
			}
		}
	}
	s.mu.Unlock()
	labels := []metrics.Label{
		{
			Name:  "source",
			Value: s.source.name,
		},
		{
			Name:  "group",
			Value: s.config.Group,
		},
	}
	samples = append(samples,
		metrics.Sample{
			Name:   consumerReadyMetric,
			Kind:   metrics.Gauge,
			Labels: labels,
			Gauge:  float64(ready),
		},
		metrics.Sample{
			Name:   consumerAssignedMetric,
			Kind:   metrics.Gauge,
			Labels: labels,
			Gauge:  float64(len(health.Partitions)),
		},
		metrics.Sample{
			Name:   consumerPausedMetric,
			Kind:   metrics.Gauge,
			Labels: labels,
			Gauge:  float64(paused),
		},
		metrics.Sample{
			Name:   consumerActiveHandlersMetric,
			Kind:   metrics.Gauge,
			Labels: labels,
			Gauge:  float64(health.Handling),
		},
	)
	samples = appendKafkaCounter(samples, consumerCommitAttemptedMetric, labels, commits.attempted)
	samples = appendKafkaCounter(samples, consumerCommitSucceededMetric, labels, commits.succeeded)
	samples = appendKafkaCounter(samples, consumerCommitFailedMetric, labels, commits.failed)
	samples = appendKafkaCounter(samples, consumerSessionsMetric, labels, lifecycle.sessions)
	samples = appendKafkaCounter(samples, consumerRestartsMetric, labels, lifecycle.restarts)
	samples = appendKafkaCounter(samples, consumerReadyWaitsMetric, labels, lifecycle.readyWaits)
	samples = appendKafkaCounter(samples, consumerReadyTimeoutMetric, labels, lifecycle.readyTimeouts)
	for _, invalid := range []struct {
		reason string
		count  uint64
	}{
		{
			reason: "duplicate",
			count:  trace.duplicate,
		},
		{
			reason: "malformed",
			count:  trace.malformed,
		},
	} {
		if invalid.count == 0 {
			continue
		}
		traceLabels := append(labels[:len(labels):len(labels)], metrics.Label{
			Name:  "reason",
			Value: invalid.reason,
		})
		samples = appendKafkaCounter(samples, consumerTraceInvalidMetric, traceLabels, invalid.count)
	}
	if lifecycle.readyWaits != 0 {
		samples = append(samples, metrics.Sample{
			Name:   consumerReadyWaitMillisMetric,
			Kind:   metrics.Gauge,
			Labels: labels,
			Gauge:  float64(lifecycle.lastReadyMillis),
		})
	}
	return samples
}

// countActiveConsumerDeadLetters 业务作用：按整个物理来源清点仍存在的独立消费死信任务。
// 参数说明：
// - ctx：采集和本地计数的共同期限。
// 返回：包括仍在排干的原 owner 的实际任务数，从不读取或等待远端回执。
func (s *sourceState) countActiveConsumerDeadLetters(ctx context.Context) (int, error) {
	s.consumerMu.Lock()
	groups := make([]*consumerState, 0, len(s.consumers))
	for _, group := range s.consumers {
		groups = append(groups, group)
	}
	s.consumerMu.Unlock()
	count := 0
	for _, group := range groups {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		group.mu.Lock()
		if group.deadLetterJob != nil {
			count++
		}
		group.mu.Unlock()
	}
	return count, nil
}
