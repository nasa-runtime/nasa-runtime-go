package natelemetry

import (
	"encoding/json"
	"math"
	"strconv"

	metrics "nasa/nametrics-core"
)

const otlpCumulativeTemporality = 2

type otlpJSONNumberPoint struct {
	Attributes []otlpJSONAttribute `json:"attributes"`
	Start      string              `json:"startTimeUnixNano,omitempty"`
	Time       string              `json:"timeUnixNano"`
	AsInt      string              `json:"asInt,omitempty"`
	AsDouble   any                 `json:"asDouble,omitempty"`
}

type otlpJSONHistogramPoint struct {
	Attributes []otlpJSONAttribute `json:"attributes"`
	Start      string              `json:"startTimeUnixNano"`
	Time       string              `json:"timeUnixNano"`
	Count      string              `json:"count"`
	Sum        any                 `json:"sum"`
	Buckets    []string            `json:"bucketCounts"`
	Bounds     []float64           `json:"explicitBounds"`
}

type otlpJSONMetricData[T any] struct {
	Points      []T  `json:"dataPoints"`
	Temporality int  `json:"aggregationTemporality,omitempty"`
	Monotonic   bool `json:"isMonotonic,omitempty"`
}

type otlpJSONMetric struct {
	Name        string                                      `json:"name"`
	Description string                                      `json:"description"`
	Unit        string                                      `json:"unit"`
	Gauge       *otlpJSONMetricData[otlpJSONNumberPoint]    `json:"gauge,omitempty"`
	Sum         *otlpJSONMetricData[otlpJSONNumberPoint]    `json:"sum,omitempty"`
	Histogram   *otlpJSONMetricData[otlpJSONHistogramPoint] `json:"histogram,omitempty"`
}

type otlpJSONScopeMetrics struct {
	Scope   otlpJSONScope    `json:"scope"`
	Metrics []otlpJSONMetric `json:"metrics"`
}

type otlpJSONResourceMetrics struct {
	Resource     otlpJSONResource       `json:"resource"`
	ScopeMetrics []otlpJSONScopeMetrics `json:"scopeMetrics"`
}

type otlpJSONMetricsRequest struct {
	Resources []otlpJSONResourceMetrics `json:"resourceMetrics"`
}

// encodeOTLPMetricJSON 业务作用：把同代目录、样本及资源身份编码成完整 OTLP/HTTP 指标请求。
// 参数说明：
// - resource：启动固定的同应用资源属性。
// - families：唯一冻结快照派生的实际指标族。
// - times：累计起点和快照的真实采样时刻。
// 返回：完整的计算结果，保留样本标签及目录定义。64 位时间和整数按 OTLP JSON 使用字符串。
func encodeOTLPMetricJSON(resource []SpanAttribute, families []metrics.MetricFamilySnapshot, times OTLPMetricTimes) ([]byte, error) {
	start := strconv.FormatUint(times.StartUnixNano, 10)
	sampled := strconv.FormatUint(times.TimeUnixNano, 10)
	encoded := make([]otlpJSONMetric, len(families))
	for index, family := range families {
		descriptor := family.Descriptor
		metric := otlpJSONMetric{
			Name:        descriptor.Name,
			Description: descriptor.Help,
			Unit:        descriptor.Unit,
		}
		switch descriptor.Kind {
		case metrics.Counter:
			points := make([]otlpJSONNumberPoint, len(family.Samples))
			for position, sample := range family.Samples {
				point := otlpJSONNumberPoint{
					Attributes: otlpJSONMetricAttributes(sample.Labels),
					Start:      start,
					Time:       sampled,
				}
				if sample.Counter <= math.MaxInt64 {
					point.AsInt = strconv.FormatUint(sample.Counter, 10)
				} else {
					// OTLP asInt 是有符号值，超过边界时用浮点数避免计数翻转为负值。
					point.AsDouble = float64(sample.Counter)
				}
				points[position] = point
			}
			metric.Sum = &otlpJSONMetricData[otlpJSONNumberPoint]{
				Points:      points,
				Temporality: otlpCumulativeTemporality,
				Monotonic:   true,
			}
		case metrics.Gauge:
			points := make([]otlpJSONNumberPoint, len(family.Samples))
			for position, sample := range family.Samples {
				points[position] = otlpJSONNumberPoint{
					Attributes: otlpJSONMetricAttributes(sample.Labels),
					Time:       sampled,
					AsDouble:   otlpJSONDouble(sample.Gauge),
				}
			}
			metric.Gauge = &otlpJSONMetricData[otlpJSONNumberPoint]{Points: points}
		case metrics.Histogram:
			points := make([]otlpJSONHistogramPoint, len(family.Samples))
			for position, sample := range family.Samples {
				histogram := sample.Histogram
				counts := make([]string, len(histogram.Buckets))
				for bucket, count := range histogram.Buckets {
					counts[bucket] = strconv.FormatUint(count, 10)
				}
				points[position] = otlpJSONHistogramPoint{
					Attributes: otlpJSONMetricAttributes(sample.Labels),
					Start:      start,
					Time:       sampled,
					Count:      strconv.FormatUint(histogram.Count, 10),
					Sum:        otlpJSONDouble(histogram.Sum),
					Buckets:    counts,
					Bounds:     descriptor.HistogramBounds,
				}
			}
			metric.Histogram = &otlpJSONMetricData[otlpJSONHistogramPoint]{
				Points:      points,
				Temporality: otlpCumulativeTemporality,
			}
		}
		encoded[index] = metric
	}
	scope := otlpJSONScopeMetrics{
		Scope:   otlpJSONScope{Name: "nasa"},
		Metrics: encoded,
	}
	group := otlpJSONResourceMetrics{
		Resource:     otlpJSONResource{Attributes: otlpJSONAttributes(resource)},
		ScopeMetrics: []otlpJSONScopeMetrics{scope},
	}
	return json.Marshal(otlpJSONMetricsRequest{Resources: []otlpJSONResourceMetrics{group}})
}

// otlpJSONMetricAttributes 业务作用：把不可变快照的有序标签转换为 OTLP 数据点的字符串属性。
// 参数说明：
// - labels：已经通过原目录标签语义校验的键值对。
// 返回：保持原顺序的独立属性数组，空标签输出空数组。
func otlpJSONMetricAttributes(labels []metrics.Label) []otlpJSONAttribute {
	result := make([]otlpJSONAttribute, len(labels))
	for index, label := range labels {
		result[index] = otlpJSONAttribute{
			Key:   label.Name,
			Value: otlpJSONValue{String: label.Value},
		}
	}
	return result
}

// otlpJSONDouble 业务作用：在 OTLP JSON 中保留实际 IEEE 浮点量的类别。
// 参数说明：
// - value：原 gauge 或 histogram sum 数值。
// 返回：有限值输出为 JSON 数字，其它值按协议输出为 NaN 或正负 Infinity 字符串。
func otlpJSONDouble(value float64) any {
	switch {
	case math.IsNaN(value):
		return "NaN"
	case math.IsInf(value, 1):
		return "Infinity"
	case math.IsInf(value, -1):
		return "-Infinity"
	default:
		return value
	}
}
