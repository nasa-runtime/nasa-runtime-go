package namapper_core

import "time"

type MapperMetricKind string

const (
	MapperMetricCounter       MapperMetricKind = "counter"
	MapperMetricGauge         MapperMetricKind = "gauge"
	MapperMetricHistogramKind MapperMetricKind = "histogram"
)

type MapperMetricLabel struct {
	Name  string
	Value string
}

type MapperMetricHistogram struct {
	BoundsSeconds []float64
	Buckets       []uint64
	SumSeconds    float64
	Count         uint64
	Saturated     bool
}

type MapperMetricSample struct {
	Name      string
	Kind      MapperMetricKind
	Labels    []MapperMetricLabel
	Value     uint64
	Histogram *MapperMetricHistogram
	Saturated bool
}

type MapperMetricDescriptor struct {
	Name          string
	Kind          MapperMetricKind
	Help          string
	Unit          string
	LabelNames    []string
	BoundsSeconds []float64
}

// mapperMetricDescriptors 业务作用：以固定合同描述逻辑调用、数据库和同步结果流，避免出口自行发明名称或单位。
// 参数说明: 无。
// 返回：十二个共同指标及两个同步流处理时长指标的独立描述，桶为非累计存储的有限上界。
func mapperMetricDescriptors() []MapperMetricDescriptor {
	type definition struct {
		name   string
		kind   MapperMetricKind
		help   string
		extra  string
		stream bool
		life   bool
	}
	definitions := []definition{
		{
			"namapper_method_calls_total",
			MapperMetricCounter,
			"Mapper逻辑调用完成量。",
			"path,outcome",
			false,
			false,
		},
		{
			"namapper_method_duration_seconds",
			MapperMetricHistogramKind,
			"Mapper逻辑调用客户端时长。",
			"status",
			false,
			false,
		},
		{
			"namapper_method_in_flight",
			MapperMetricGauge,
			"尚未完成的逻辑调用。",
			"",
			false,
			false,
		},
		{
			"namapper_db_client_operations_total",
			MapperMetricCounter,
			"数据库客户端尝试完成量。",
			"outcome",
			false,
			false,
		},
		{
			"namapper_db_client_duration_seconds",
			MapperMetricHistogramKind,
			"数据库客户端执行时长，流排除同步消费者。",
			"status",
			false,
			false,
		},
		{
			"namapper_db_client_in_flight",
			MapperMetricGauge,
			"尚未完成的数据库客户端尝试。",
			"",
			false,
			false,
		},
		{
			"namapper_rows_total",
			MapperMetricCounter,
			"交付行或协议确认影响量。",
			"kind",
			false,
			false,
		},
		{
			"namapper_slow_operations_total",
			MapperMetricCounter,
			"达到冻结慢阈值的客户端执行。",
			"",
			false,
			false,
		},
		{
			"namapper_streams_total",
			MapperMetricCounter,
			"同步结果流终止量。",
			"outcome",
			true,
			false,
		},
		{
			"namapper_stream_time_to_first_row_seconds",
			MapperMetricHistogramKind,
			"实际流执行开始到首行交付的时长。",
			"",
			true,
			false,
		},
		{
			"namapper_stream_lifetime_seconds",
			MapperMetricHistogramKind,
			"实际流执行到真实收尾的占用时长。",
			"status",
			true,
			true,
		},
		{
			"namapper_stream_open",
			MapperMetricGauge,
			"尚未退出的同步结果流。",
			"",
			true,
			false,
		},
		{
			"namapper_stream_active_duration_seconds",
			MapperMetricHistogramKind,
			"同步流排除消费者处理后的执行占用。",
			"status",
			true,
			false,
		},
		{
			"namapper_stream_consumer_duration_seconds",
			MapperMetricHistogramKind,
			"同步流消费者及其defer处理时长。",
			"status",
			true,
			false,
		},
	}
	result := make([]MapperMetricDescriptor, 0, len(definitions))
	for _, item := range definitions {
		labels := []string{
			"method",
			"driver",
			"datasource",
		}
		if !item.stream {
			labels = append(labels, "operation")
		}
		switch item.extra {
		case "path,outcome":
			labels = append(labels, "path", "outcome")
		case "":
		default:
			labels = append(labels, item.extra)
		}
		descriptor := MapperMetricDescriptor{
			Name:       item.name,
			Kind:       item.kind,
			Help:       item.help,
			LabelNames: labels,
		}
		if item.kind == MapperMetricHistogramKind {
			descriptor.Unit = "seconds"
			bounds := mapperCallLatencyBounds[:]
			if item.life {
				bounds = mapperStreamLifetimeBounds[:]
			}
			descriptor.BoundsSeconds = mapperMetricBounds(bounds)
		}
		result = append(result, descriptor)
	}
	return result
}

// mapperMetricBounds 业务作用：把固定非累计直方图的有限上界转换为出口使用的秒单位，不在热路径更改分桶。
// 参数说明：
// - bounds：本包固定的延迟或生命周期上界。
// 返回：独立秒值列表，末尾无限桶由对应Buckets额外一项表示。
func mapperMetricBounds(bounds []time.Duration) []float64 {
	result := make([]float64, len(bounds))
	for i, bound := range bounds {
		result[i] = bound.Seconds()
	}
	return result
}

// mapperMetricLabels 业务作用：为样本复制固定标签，防止返回值改写同批或后续样本。
// 参数说明：
// - base：原静态方法标签，不含SQL或任意错误。
// - extra：固定状态、路径或结果分类。
// 返回：独立标签列表，不按请求扩张标签名。
func mapperMetricLabels(base []MapperMetricLabel, extra ...MapperMetricLabel) []MapperMetricLabel {
	labels := make([]MapperMetricLabel, len(base)+len(extra))
	copy(labels, base)
	copy(labels[len(base):], extra)
	return labels
}

// appendMapperMetric 业务作用：追加一个保持完整uint64的固定计数或在途值，不经浮点数中转。
// 参数说明：
// - samples：本轮已预留的有限样本。
// - name：本包固定指标名称。
// - kind：固定counter或gauge类型。
// - labels：原方法固定标签。
// - value：原观察域累计量或当前在途。
// - saturated：原方法已有累计超量证据。
// - extra：固定分类标签。
// 返回：追加后的列表，标签独立，不执行出口I/O。
func appendMapperMetric(samples []MapperMetricSample, name string, kind MapperMetricKind, labels []MapperMetricLabel, value uint64, saturated bool, extra ...MapperMetricLabel) []MapperMetricSample {
	return append(samples, MapperMetricSample{
		Name:      name,
		Kind:      kind,
		Labels:    mapperMetricLabels(labels, extra...),
		Value:     value,
		Saturated: saturated,
	})
}

// appendMapperHistogram 业务作用：复制真实固定桶与累计量为统一秒单位样本，不重建或估计已经丢失的分布。
// 参数说明：
// - samples：本轮有限样本列表。
// - name：固定时长指标名称。
// - labels：原静态方法标签。
// - duration：同一观察域内自洽的时长事实。
// - bounds：与该事实对应的固定有限上界。
// - extra：固定状态标签。
// 返回：追加后的列表，桶保持非累计；纳秒总量转换成float64秒，原精确量仍由原快照提供。
func appendMapperHistogram(samples []MapperMetricSample, name string, labels []MapperMetricLabel, duration MapperCallDuration, bounds []time.Duration, extra ...MapperMetricLabel) []MapperMetricSample {
	buckets := make([]uint64, len(bounds)+1)
	copy(buckets, duration.Buckets[:len(buckets)])
	return append(samples, MapperMetricSample{
		Name:   name,
		Kind:   MapperMetricHistogramKind,
		Labels: mapperMetricLabels(labels, extra...),
		Histogram: &MapperMetricHistogram{
			BoundsSeconds: mapperMetricBounds(bounds),
			Buckets:       buckets,
			SumSeconds:    float64(duration.Nanoseconds) / float64(time.Second),
			Count:         duration.Count,
			Saturated:     duration.Saturated,
		},
		Saturated: duration.Saturated,
	})
}
