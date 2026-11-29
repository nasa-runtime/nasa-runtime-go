package natelemetry

import (
	"math"

	"google.golang.org/protobuf/encoding/protowire"
	metrics "nasa/nametrics-core"
)

// encodeOTLPMetricProtobuf 业务作用：用固定 OTLP 字段号编码原目录下的完整计数、gauge 与直方图样本。
// 参数说明：
// - resource：启动时冻结的同一应用资源属性。
// - families：不可变快照派生的同代定义及样本。
// - times：累积指标起点和本次实际采样纳秒。
// 返回：完整 ExportMetricsServiceRequest。原分桶为非累积计数，与 OTLP 显式桶直接对应。
func encodeOTLPMetricProtobuf(resource []SpanAttribute, families []metrics.MetricFamilySnapshot, times OTLPMetricTimes) []byte {
	scope := appendOTLPBytes(nil, 1, []byte("nasa"))
	scopeMetrics := appendOTLPBytes(nil, 1, scope)
	for _, family := range families {
		descriptor := family.Descriptor
		metric := appendOTLPBytes(nil, 1, []byte(descriptor.Name))
		metric = appendOTLPBytes(metric, 2, []byte(descriptor.Help))
		if descriptor.Unit != "" {
			metric = appendOTLPBytes(metric, 3, []byte(descriptor.Unit))
		}
		var points []byte
		for _, sample := range family.Samples {
			points = appendOTLPBytes(points, 1, otlpProtobufMetricPoint(sample, descriptor, times))
		}
		switch descriptor.Kind {
		case metrics.Counter:
			points = appendOTLPVarint(points, 2, otlpCumulativeTemporality)
			points = appendOTLPVarint(points, 3, 1)
			metric = appendOTLPBytes(metric, 7, points)
		case metrics.Gauge:
			metric = appendOTLPBytes(metric, 5, points)
		case metrics.Histogram:
			points = appendOTLPVarint(points, 2, otlpCumulativeTemporality)
			metric = appendOTLPBytes(metric, 9, points)
		}
		scopeMetrics = appendOTLPBytes(scopeMetrics, 2, metric)
	}
	resourceMetrics := appendOTLPBytes(nil, 1, otlpProtobufResource(resource))
	resourceMetrics = appendOTLPBytes(resourceMetrics, 2, scopeMetrics)
	return appendOTLPBytes(nil, 1, resourceMetrics)
}

// otlpProtobufMetricPoint 业务作用：以原数据类型编码一条完整 OTLP 数据点及其有序标签。
// 参数说明：
// - sample：已验证与原定义一致的样本。
// - descriptor：与样本来自同一目录的定义和显式分桶。
// - times：该快照的统一起点和采样时刻。
// 返回：独立点消息。超过有符号整数范围的 counter 使用 as_double，保留计数为非负值。
func otlpProtobufMetricPoint(sample metrics.Sample, descriptor metrics.Descriptor, times OTLPMetricTimes) []byte {
	var point []byte
	if descriptor.Kind != metrics.Gauge {
		point = appendOTLPFixed64(point, 2, times.StartUnixNano)
	}
	point = appendOTLPFixed64(point, 3, times.TimeUnixNano)
	labelField := protowire.Number(7)
	switch descriptor.Kind {
	case metrics.Counter:
		if sample.Counter <= math.MaxInt64 {
			point = appendOTLPFixed64(point, 6, sample.Counter)
		} else {
			// 较大的非负 counter 不能转成有符号整数，否则会向 Collector 报告负数。
			point = appendOTLPFixed64(point, 4, math.Float64bits(float64(sample.Counter)))
		}
	case metrics.Gauge:
		point = appendOTLPFixed64(point, 4, math.Float64bits(sample.Gauge))
	case metrics.Histogram:
		histogram := sample.Histogram
		point = appendOTLPFixed64(point, 4, histogram.Count)
		point = appendOTLPFixed64(point, 5, math.Float64bits(histogram.Sum))
		counts := make([]byte, 0, len(histogram.Buckets)*8)
		for _, count := range histogram.Buckets {
			counts = protowire.AppendFixed64(counts, count)
		}
		bounds := make([]byte, 0, len(descriptor.HistogramBounds)*8)
		for _, bound := range descriptor.HistogramBounds {
			bounds = protowire.AppendFixed64(bounds, math.Float64bits(bound))
		}
		point = appendOTLPBytes(point, 6, counts)
		point = appendOTLPBytes(point, 7, bounds)
		labelField = 9
	}
	for _, label := range sample.Labels {
		attribute := SpanAttribute{
			Key:   label.Name,
			Value: label.Value,
		}
		point = appendOTLPBytes(point, labelField, otlpProtobufAttribute(attribute))
	}
	return point
}

// appendOTLPFixed64 业务作用：按 OTLP 字段约定写入精确的无符号时间、整数或 IEEE 浮点位模式。
// 参数说明：
// - payload：当前编码消息的独占缓冲。
// - field：该字段的固定 protobuf 编号。
// - value：完整 64 位值。
// 返回：附带标签和八个字节的消息缓冲。
func appendOTLPFixed64(payload []byte, field protowire.Number, value uint64) []byte {
	return protowire.AppendFixed64(protowire.AppendTag(payload, field, protowire.Fixed64Type), value)
}

// appendOTLPVarint 业务作用：追加 OTLP 固定枚举、布尔或其它小整数的标签和值。
// 参数说明：
// - payload：当前编码消息的独占缓冲。
// - field：该字段的固定 protobuf 编号。
// - value：协议声明的完整值。
// 返回：附加最短 varint 形式的字段内容。
func appendOTLPVarint(payload []byte, field protowire.Number, value uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(payload, field, protowire.VarintType), value)
}
