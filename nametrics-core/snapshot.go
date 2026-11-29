package nametrics_core

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const MaxLabelValueBytes = 4096
const MaxSnapshotLabelBytes = 16 * 1024 * 1024

var ErrSampleInvalid = errors.New("nametrics-core: invalid metric sample")

type Label struct {
	Name  string
	Value string
}

type HistogramValue struct {
	Bounds    []float64
	Buckets   []uint64
	Sum       float64
	Count     uint64
	Saturated bool
}

type Sample struct {
	Name      string
	Kind      Kind
	Labels    []Label
	Counter   uint64
	Gauge     float64
	Histogram *HistogramValue
	Saturated bool
}

type SnapshotLimits struct {
	MaxLabelBytes int
}

type Snapshot struct {
	state *snapshotState
}

type snapshotState struct {
	catalog    *catalogState
	samples    []Sample
	series     int
	labelBytes int
}

type sampleKey struct {
	family int
	labels string
}

// DefaultSnapshotLimits 业务作用：为一批中立样本的标签值复制提供独立的累计字节预算。
// 参数说明: 无。
// 返回：最多1MiB标签值的配置；每个值仍分别受4096字节硬上限约束。
func DefaultSnapshotLimits() SnapshotLimits {
	return SnapshotLimits{MaxLabelBytes: 1024 * 1024}
}

// FreezeSnapshot 业务作用：按原冻结目录验证整批样本的类型、标签、分桶和实际序列占用，再发布独立只读快照。
// 参数说明：
// - ctx：覆盖校验和复制的取消预算，取消不交付部分样本。
// - samples：本次采集得到的完整候选，可省略尚无样本的族；同族组合不得重复或超出其原固定域。
// - limits：整批标签值的累计字节预算，必须为1至16MiB，不代表进程内存上限。
// 返回：持有原目录的独立快照；形状错误、超预算或取消均返回nil，不调用采集器或执行I/O。
func (c *Catalog) FreezeSnapshot(ctx context.Context, samples []Sample, limits SnapshotLimits) (*Snapshot, error) {
	if ctx == nil || c == nil || c.state == nil || limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > MaxSnapshotLabelBytes {
		return nil, ErrInvalid
	}
	// 取消检查属于宿主代码，先固定原目录身份，避免公共句柄重新赋值改变已开始的审计。
	catalog := c.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(samples) > catalog.series {
		return nil, ErrCapacity
	}
	state := &snapshotState{
		catalog: catalog,
		samples: make([]Sample, 0, len(samples)),
	}
	counts := make([]uint64, len(catalog.families))
	seen := make(map[sampleKey]struct{}, len(samples))
	var reservations []labelReservation
	for _, sample := range samples {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(sample.Name) > MaxMetricNameBytes {
			return nil, ErrSampleInvalid
		}
		index, found := catalog.lookup[sample.Name]
		if !found {
			return nil, ErrSampleInvalid
		}
		family := catalog.families[index]
		descriptor := family.descriptor
		if !validSampleValue(sample, descriptor) || len(sample.Labels) != len(descriptor.LabelNames) {
			return nil, ErrSampleInvalid
		}
		labelBytes := 0
		for i, label := range sample.Labels {
			if label.Name != descriptor.LabelNames[i] || len(label.Value) > MaxLabelValueBytes || !utf8.ValidString(label.Value) {
				return nil, ErrSampleInvalid
			}
			if len(label.Value) > limits.MaxLabelBytes-state.labelBytes {
				return nil, ErrCapacity
			}
			state.labelBytes += len(label.Value)
			labelBytes += len(label.Value)
		}
		key := sampleKey{
			family: index,
			labels: labelKey(sample.Labels),
		}
		if family.domain != nil {
			if _, allowed := family.domain.values[key.labels]; !allowed {
				// 单批容量仍有空余也不能接纳原固定域之外的值，防止逐次替换标签积累无界序列。
				return nil, ErrSampleInvalid
			}
		}
		if _, duplicate := seen[key]; duplicate {
			return nil, ErrSampleInvalid
		}
		if counts[index] >= family.labelSets {
			// 每族组合上限已参与原目录预算，不能用其它族的空余预算扩大该族的动态维度。
			return nil, ErrCapacity
		}
		counts[index]++
		seen[key] = struct{}{}
		if family.reservedBytes != 0 {
			reservations = append(reservations, labelReservation{
				key:   key,
				bytes: labelBytes,
			})
		}
		state.series += family.series / int(family.labelSets)
		state.samples = append(state.samples, copySample(sample, descriptor))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 整个样本合同通过后才接纳新标签，以免损坏或超额快照消耗原目录的生命周期预算。
	if len(reservations) != 0 {
		if err := catalog.reserveLabels(ctx, reservations); err != nil {
			return nil, err
		}
	}
	return &Snapshot{state: state}, nil
}

// validSampleValue 业务作用：核实样本值只能使用目录指定类型，直方图保留非累计桶与饱和总次数的一致性。
// 参数说明：
// - sample：候选样本，未使用的值字段必须保持零值。
// - descriptor：原目录中同名的已审计定义。
// 返回：类型与完整值形状相符时true；浮点gauge和sum保留IEEE数值，不隐式改成整数。
func validSampleValue(sample Sample, descriptor Descriptor) bool {
	if sample.Kind != descriptor.Kind {
		return false
	}
	switch sample.Kind {
	case Counter:
		return sample.Gauge == 0 && sample.Histogram == nil
	case Gauge:
		return sample.Counter == 0 && sample.Histogram == nil
	case Histogram:
		histogram := sample.Histogram
		if sample.Counter != 0 || sample.Gauge != 0 || histogram == nil || !slices.Equal(histogram.Bounds, descriptor.HistogramBounds) || len(histogram.Buckets) != len(descriptor.HistogramBounds)+1 {
			return false
		}
		total := uint64(0)
		for _, amount := range histogram.Buckets {
			if amount > math.MaxUint64-total {
				total = math.MaxUint64
			} else {
				total += amount
			}
		}
		return total == histogram.Count
	default:
		return false
	}
}

// labelKey 业务作用：为已校验的有序标签值生成无歧义组合身份，防止分隔符拼接产生去重碰撞。
// 参数说明：
// - labels：名称和顺序已经匹配同一族的标签列表。
// 返回：逐值长度前缀与原UTF-8正文组成的键，仅用于本次有界批次。
func labelKey(labels []Label) string {
	var key strings.Builder
	for _, label := range labels {
		key.WriteString(strconv.Itoa(len(label.Value)))
		key.WriteByte(':')
		key.WriteString(label.Value)
	}
	return key.String()
}

// copySample 业务作用：以原目录语义复制值和标签，隔离采集方及快照调用方对切片的后续改动。
// 参数说明：
// - sample：已通过形状和容量审计的样本。
// - descriptor：原目录内相同族的定义。
// 返回：名称与类型来自原目录、标签值与直方图数组独立持有的样本。
func copySample(sample Sample, descriptor Descriptor) Sample {
	result := Sample{
		Name:      descriptor.Name,
		Kind:      descriptor.Kind,
		Labels:    make([]Label, len(sample.Labels)),
		Counter:   sample.Counter,
		Gauge:     sample.Gauge,
		Saturated: sample.Saturated,
	}
	for i, label := range sample.Labels {
		result.Labels[i] = Label{
			Name:  descriptor.LabelNames[i],
			Value: strings.Clone(label.Value),
		}
	}
	if sample.Histogram != nil {
		histogram := sample.Histogram
		result.Histogram = &HistogramValue{
			Bounds:    slices.Clone(descriptor.HistogramBounds),
			Buckets:   slices.Clone(histogram.Buckets),
			Sum:       histogram.Sum,
			Count:     histogram.Count,
			Saturated: histogram.Saturated,
		}
	}
	return result
}

// Samples 业务作用：交付已审计快照的独立样本值，不重新调用采集器或信任当前公开目录句柄。
// 参数说明: 无。
// 返回：保持输入顺序的独立样本列表；零值快照返回ErrInvalid。
func (s *Snapshot) Samples() ([]Sample, error) {
	if s == nil || s.state == nil {
		return nil, ErrInvalid
	}
	state := s.state
	result := make([]Sample, len(state.samples))
	for i, sample := range state.samples {
		index := state.catalog.lookup[sample.Name]
		result[i] = copySample(sample, state.catalog.families[index].descriptor)
	}
	return result, nil
}

// Series 业务作用：读取本次实际样本展开后的完整序列占用，区别于原目录最坏预算。
// 参数说明: 无。
// 返回：标量和直方图桶、sum、count的总量；零值快照返回ErrInvalid。
func (s *Snapshot) Series() (int, error) {
	if s == nil || s.state == nil {
		return 0, ErrInvalid
	}
	return s.state.series, nil
}

// LabelBytes 业务作用：读取本次审计实际计入预算的标签值UTF-8总字节数。
// 参数说明: 无。
// 返回：包含每个样本重复值在内的累计字节数；零值快照返回ErrInvalid。
func (s *Snapshot) LabelBytes() (int, error) {
	if s == nil || s.state == nil {
		return 0, ErrInvalid
	}
	return s.state.labelBytes, nil
}

// String 业务作用：快照默认诊断不展开业务标签和值。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s Snapshot) String() string {
	return "nametrics_core.Snapshot"
}

// GoString 业务作用：详细格式化同样保持样本内容私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s Snapshot) GoString() string {
	return s.String()
}
