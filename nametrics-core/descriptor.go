package nametrics_core

import (
	"math"
	"slices"
	"strings"
	"unicode/utf8"
)

type Kind string

const (
	Counter   Kind = "counter"
	Gauge     Kind = "gauge"
	Histogram Kind = "histogram"
)

const (
	MaxMetricNameBytes = 128
	MaxHelpBytes       = 1024
	MaxUnitBytes       = 32
	MaxLabelNames      = 32
	MaxLabelNameBytes  = 64
	MaxHistogramBounds = 64
)

type Descriptor struct {
	Name            string
	Help            string
	Unit            string
	Kind            Kind
	LabelNames      []string
	HistogramBounds []float64
}

type FamilyConfig struct {
	Descriptor   Descriptor
	MaxLabelSets uint64
	Domain       *LabelDomain
	// ReservedLabelBytes 为运行期逐步出现且有限的标签组合预留生命周期字节数，与显式 Domain 互斥。
	ReservedLabelBytes int
}

// validDescriptor 业务作用：把固定指标语义限制在可安全合并的名称、标签与有限有序分桶内。
// 参数说明：
// - descriptor：尚未取得目录资格的候选指标定义。
// 返回：形状和资源上限均有效时true；不修改候选或保留外部切片。
func validDescriptor(descriptor Descriptor) bool {
	if !validName(descriptor.Name, MaxMetricNameBytes, true) || len(descriptor.Help) == 0 || len(descriptor.Help) > MaxHelpBytes || !utf8.ValidString(descriptor.Help) || strings.ContainsAny(descriptor.Help, "\r\n\x00") || len(descriptor.Unit) > MaxUnitBytes || !utf8.ValidString(descriptor.Unit) || strings.ContainsAny(descriptor.Unit, "\r\n\x00") || len(descriptor.LabelNames) > MaxLabelNames {
		return false
	}
	for i, label := range descriptor.LabelNames {
		if label == "le" || !validName(label, MaxLabelNameBytes, false) || slices.Contains(descriptor.LabelNames[:i], label) {
			return false
		}
	}
	switch descriptor.Kind {
	case Counter, Gauge:
		return len(descriptor.HistogramBounds) == 0
	case Histogram:
		if len(descriptor.HistogramBounds) < 1 || len(descriptor.HistogramBounds) > MaxHistogramBounds {
			return false
		}
		for i, bound := range descriptor.HistogramBounds {
			if math.IsNaN(bound) || math.IsInf(bound, 0) || i > 0 && bound <= descriptor.HistogramBounds[i-1] {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// validName 业务作用：固定指标和标签名称的ASCII字符域，阻止文本分隔符进入协议标识。
// 参数说明：
// - name：候选名称。
// - maxBytes：该类名称的字节上限。
// - colon：指标名允许冒号，标签名不允许。
// 返回：首字符为字母、下划线或允许的冒号，后续额外允许数字时true。
func validName(name string, maxBytes int, colon bool) bool {
	if len(name) == 0 || len(name) > maxBytes {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || colon && c == ':' || i > 0 && c >= '0' && c <= '9' {
			continue
		}
		return false
	}
	return true
}

// copyDescriptor 业务作用：把公开定义复制为独立所有权，防止外部切片改动重写已审计语义。
// 参数说明：
// - descriptor：已通过资源上限的定义或目录内定义。
// 返回：名称、说明、单位、标签和桶均独立的副本。
func copyDescriptor(descriptor Descriptor) Descriptor {
	copy := Descriptor{
		Name:            strings.Clone(descriptor.Name),
		Help:            strings.Clone(descriptor.Help),
		Unit:            strings.Clone(descriptor.Unit),
		Kind:            Kind(strings.Clone(string(descriptor.Kind))),
		LabelNames:      make([]string, len(descriptor.LabelNames)),
		HistogramBounds: slices.Clone(descriptor.HistogramBounds),
	}
	for i, name := range descriptor.LabelNames {
		copy.LabelNames[i] = strings.Clone(name)
	}
	return copy
}

// sameDescriptor 业务作用：判定重复声明是否具有完全一致的业务语义，保留标签顺序意义。
// 参数说明：
// - left：目录中已审计的定义。
// - right：同名候选定义。
// 返回：名称、说明、单位、类型、有序标签和分桶全部相同时true。
func sameDescriptor(left, right Descriptor) bool {
	return left.Name == right.Name && left.Help == right.Help && left.Unit == right.Unit && left.Kind == right.Kind && slices.Equal(left.LabelNames, right.LabelNames) && slices.Equal(left.HistogramBounds, right.HistogramBounds)
}
