package nanotify_core

import (
	"context"
	"time"

	metrics "nasa/nametrics-core"
)

type QueueMetricsConfig struct {
	CatalogLimits metrics.Limits
	DomainLimits  metrics.LabelDomainLimits
}

// QueueMetricsSource 只读取原队列及投递观察值，不拥有生产、消费或业务客户端关闭权。
type QueueMetricsSource struct {
	state *queueMetricsState
}

type queueMetricsState struct {
	queue   *queueState
	catalog metrics.Catalog
}

// DefaultQueueMetricsConfig 业务作用：为单个原通知队列的完整固定指标目录设置有限预算，不安装出口。
// 参数说明: 无。
// 返回：中立默认目录及标签域预算，不创建轮询、worker或监听器。
func DefaultQueueMetricsConfig() QueueMetricsConfig {
	return QueueMetricsConfig{
		CatalogLimits: metrics.DefaultLimits(),
		DomainLimits:  metrics.DefaultLabelDomainLimits(),
	}
}

// MetricsSource 业务作用：从原生产端冻结同一队列的六族完整指标Reader，避免另建计数或按请求扩张渠道。
// 参数说明：
// - config：完整目录及标签域预算；每渠道222条展开序列，另有两个队列gauge。
// 返回：可直接交Collector的原队列Reader；零生产端、无效预算或不足以表达完整目录时整体拒绝，不采样或调用业务实现。
func (p NotificationProducer) MetricsSource(config QueueMetricsConfig) (*QueueMetricsSource, error) {
	if p.state == nil {
		return nil, ErrInvalid
	}
	if _, err := metrics.NewCatalog(nil, config.CatalogLimits); err != nil {
		return nil, err
	}
	if config.DomainLimits.MaxCombinations < 1 || config.DomainLimits.MaxCombinations > metrics.MaxMetricSeries || config.DomainLimits.MaxLabelBytes < 1 || config.DomainLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	// 接受、全部丢弃与最终投递结果及完整直方图必须一起发布，不能靠省略零值缩减预算。
	if len(p.state.providers)*(3+9+30+10*(len(deliveryLatencyBounds)+3))+2 > config.CatalogLimits.MaxSeries {
		return nil, metrics.ErrCapacity
	}
	facts := QueueSnapshot{
		Capacity:  len(p.state.ring),
		Providers: make([]ProviderQueueSnapshot, len(p.state.providers)),
	}
	for index := range p.state.providers {
		facts.Providers[index].ID = p.state.providers[index].ID
	}
	domains := make(map[string][][]string, 6)
	for _, sample := range notificationMetricSamples(facts) {
		values := make([]string, len(sample.Labels))
		for index, label := range sample.Labels {
			values[index] = label.Value
		}
		domains[sample.Name] = append(domains[sample.Name], values)
	}
	families := make([]metrics.FamilyConfig, 0, 6)
	for _, descriptor := range notificationMetricDescriptors() {
		values := domains[descriptor.Name]
		domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
			LabelNames: descriptor.LabelNames,
			Values:     values,
			Limits:     config.DomainLimits,
		})
		if err != nil {
			return nil, err
		}
		families = append(families, metrics.FamilyConfig{
			Descriptor:   descriptor,
			MaxLabelSets: uint64(len(values)),
			Domain:       domain,
		})
	}
	catalog, err := metrics.NewCatalog(families, config.CatalogLimits)
	if err != nil {
		return nil, err
	}
	return &QueueMetricsSource{state: &queueMetricsState{
		queue:   p.state,
		catalog: *catalog,
	}}, nil
}

// notificationMetricDescriptors 业务作用：交付通知队列和最终投递的固定六族，不引入通知ID、SQL、任务或错误正文标签。
// 参数说明: 无。
// 返回：独立中立描述符，耗时单位秒且固定十五个有限桶。
func notificationMetricDescriptors() []metrics.Descriptor {
	return []metrics.Descriptor{
		{
			Name: "nanotify_enqueued_total",
			Help: "进入通知队列的离散事件累计数。",
			Kind: metrics.Counter,
			LabelNames: []string{
				"provider",
				"event",
			},
		},
		{
			Name: "nanotify_dropped_total",
			Help: "因队列或停机门禁丢弃的通知累计数。",
			Kind: metrics.Counter,
			LabelNames: []string{
				"provider",
				"event",
				"reason",
			},
		},
		{
			Name: "nanotify_deliveries_total",
			Help: "以最终结果分类的通知投递累计数。",
			Kind: metrics.Counter,
			LabelNames: []string{
				"provider",
				"event",
				"outcome",
			},
		},
		{
			Name: "nanotify_delivery_duration_seconds",
			Help: "包含有限重试和等待的通知投递时长。",
			Unit: "seconds",
			Kind: metrics.Histogram,
			LabelNames: []string{
				"provider",
				"outcome",
			},
			HistogramBounds: notificationLatencySeconds(),
		},
		{
			Name: "nanotify_queue_depth",
			Help: "等待 worker 领取的通知数量。",
			Kind: metrics.Gauge,
		},
		{
			Name: "nanotify_queue_capacity",
			Help: "当前进程通知队列的固定容量。",
			Kind: metrics.Gauge,
		},
	}
}

// notificationLatencySeconds 业务作用：将固定投递时长边界转换为中立指标秒值，避免出口另定义分布。
// 参数说明: 无。
// 返回：十五个独立升序有限秒边界，不共享可变切片。
func notificationLatencySeconds() []float64 {
	result := make([]float64, len(deliveryLatencyBounds))
	for index, bound := range deliveryLatencyBounds {
		result[index] = bound.Seconds()
	}
	return result
}

// notificationMetricSamples 业务作用：把原队列同次完整快照转换为全部固定零值和非零指标，热路径不分配标签。
// 参数说明：
// - facts：原队列控制锁内取得的独立完整统计，容量和深度已经由有界环约束。
// 返回：每渠道52个结构样本及两个队列gauge，counter完整uint64、桶非累积；Open只保留在原观察快照，不新增协议维度。
func notificationMetricSamples(facts QueueSnapshot) []metrics.Sample {
	result := make([]metrics.Sample, 0, len(facts.Providers)*52+2)
	for _, provider := range facts.Providers {
		for event := EventSlowSQL; event <= EventAcquireTimeout; event++ {
			base := []metrics.Label{
				{
					Name:  "provider",
					Value: provider.ID,
				},
				{
					Name:  "event",
					Value: event.String(),
				},
			}
			result = append(result, metrics.Sample{
				Name:      "nanotify_enqueued_total",
				Kind:      metrics.Counter,
				Labels:    base,
				Counter:   provider.Enqueued[event],
				Saturated: facts.Saturated,
			})
			for reason := DropQueueFull; reason <= DropShutdownTimeout; reason++ {
				result = append(result, metrics.Sample{
					Name: "nanotify_dropped_total",
					Kind: metrics.Counter,
					Labels: append(append([]metrics.Label(nil), base...), metrics.Label{
						Name:  "reason",
						Value: reason.String(),
					}),
					Counter:   provider.Dropped[event][reason],
					Saturated: facts.Saturated,
				})
			}
			for outcome := DeliveryAccepted; outcome <= DeliveryShutdown; outcome++ {
				result = append(result, metrics.Sample{
					Name: "nanotify_deliveries_total",
					Kind: metrics.Counter,
					Labels: append(append([]metrics.Label(nil), base...), metrics.Label{
						Name:  "outcome",
						Value: outcome.String(),
					}),
					Counter:   provider.Deliveries[event][outcome-1],
					Saturated: facts.Saturated,
				})
			}
		}
		for outcome := DeliveryAccepted; outcome <= DeliveryShutdown; outcome++ {
			duration := provider.Durations[outcome-1]
			result = append(result, metrics.Sample{
				Name: "nanotify_delivery_duration_seconds",
				Kind: metrics.Histogram,
				Labels: []metrics.Label{
					{
						Name:  "provider",
						Value: provider.ID,
					},
					{
						Name:  "outcome",
						Value: outcome.String(),
					},
				},
				Histogram: &metrics.HistogramValue{
					Bounds:    notificationLatencySeconds(),
					Buckets:   append([]uint64(nil), duration.Buckets[:]...),
					Sum:       float64(duration.Nanoseconds) / float64(time.Second),
					Count:     duration.Count,
					Saturated: duration.Saturated,
				},
				Saturated: duration.Saturated,
			})
		}
	}
	for index, value := range []int{
		facts.Depth,
		facts.Capacity,
	} {
		result = append(result, metrics.Sample{
			Name: []string{
				"nanotify_queue_depth",
				"nanotify_queue_capacity",
			}[index],
			Kind:  metrics.Gauge,
			Gauge: float64(value),
		})
	}
	return result
}

// Catalog 业务作用：交付原通知目录的独立公开句柄，供统一出口审查固定身份和完整预算。
// 参数说明: 无。
// 返回：同一原目录的值句柄，公开重赋不改绑Reader；零值拒绝，不读取观察值。
func (s *QueueMetricsSource) Catalog() (*metrics.Catalog, error) {
	if s == nil || s.state == nil {
		return nil, ErrInvalid
	}
	catalog := s.state.catalog
	return &catalog, nil
}

// Snapshot 业务作用：在本次采集预算内读取原队列并完整冻结中立快照，不调用业务实现或输出日志。
// 参数说明：
// - ctx：本次本地复制、转换及审计的原预算，取消不交付部分指标。
// - limits：整批固定标签值的完整复制预算，不通过截断降低占用。
// 返回：单次原队列自洽统计的独立快照；关闭后仍可读取，不取得生产、接收、投递或关闭权。
func (s *QueueMetricsSource) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if ctx == nil || s == nil || s.state == nil {
		return nil, ErrInvalid
	}
	state := s.state
	if limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	facts, err := (NotificationProducer{state: state.queue}).Snapshot()
	if err != nil {
		return nil, err
	}
	return state.catalog.FreezeSnapshot(ctx, notificationMetricSamples(facts), limits)
}

// String 业务作用：格式化通知Reader时隐藏原队列与内部目录引用。
// 参数说明: 无。
// 返回：固定类型标识，不读取通知或业务材料。
func (s QueueMetricsSource) String() string {
	return "nanotify_core.QueueMetricsSource"
}

// GoString 业务作用：详细格式化也保持队列与内部统计句柄私有。
// 参数说明: 无。
// 返回：与普通格式化相同的固定标识。
func (s QueueMetricsSource) GoString() string {
	return s.String()
}
