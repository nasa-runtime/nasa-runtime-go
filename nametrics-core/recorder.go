package nametrics_core

import (
	"context"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

type Recorder struct {
	state *recorderState
}

type Instrument struct {
	cell *recorderCell
}

type recorderState struct {
	catalog    *Catalog
	cells      []*recorderCell
	lookup     map[sampleKey]*recorderCell
	labelBytes int
}

type recorderCell struct {
	mu         sync.Mutex
	descriptor Descriptor
	labels     []Label
	counter    uint64
	gauge      float64
	buckets    []uint64
	sum        float64
	count      uint64
	saturated  bool
}

// NewRecorder 业务作用：按原固定域预分配全部指标单元，使业务写入不创建动态标签或扩张序列容量。
// 参数说明：
// - catalog：全部族必须绑定固定Domain的原目录；空目录合法。
// - limits：完整固定标签值的累计字节预算，必须为1字节至16MiB。
// 返回：独立记录器；原目录或域无效、完整标签预算不足整体拒绝，不启动采集器或后台任务。
func NewRecorder(catalog *Catalog, limits SnapshotLimits) (*Recorder, error) {
	if catalog == nil || catalog.state == nil || limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > MaxSnapshotLabelBytes {
		return nil, ErrInvalid
	}
	original := catalog.state
	labelBytes, count := 0, 0
	for _, family := range original.families {
		if family.domain == nil {
			return nil, ErrInvalid
		}
		if family.domain.labelBytes > limits.MaxLabelBytes-labelBytes {
			// 必须先容纳完整固定域，不能延后到业务写入时才发现有些合法组合没有单元。
			return nil, ErrCapacity
		}
		labelBytes += family.domain.labelBytes
		count += int(family.labelSets)
	}
	state := &recorderState{
		catalog:    &Catalog{state: original},
		cells:      make([]*recorderCell, 0, count),
		lookup:     make(map[sampleKey]*recorderCell, count),
		labelBytes: labelBytes,
	}
	for index, family := range original.families {
		keys := make([]string, 0, len(family.domain.values))
		for key := range family.domain.values {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			labels, err := labelsFromDomainKey(family.domain.names, key)
			if err != nil {
				return nil, err
			}
			cell := &recorderCell{
				descriptor: family.descriptor,
				labels:     labels,
			}
			if family.descriptor.Kind == Histogram {
				cell.buckets = make([]uint64, len(family.descriptor.HistogramBounds)+1)
			}
			state.cells = append(state.cells, cell)
			state.lookup[sampleKey{
				family: index,
				labels: key,
			}] = cell
		}
	}
	return &Recorder{state: state}, nil
}

// labelsFromDomainKey 业务作用：从已审计固定域的长度前缀键恢复有序标签，供单元预分配或固定身份变换使用。
// 参数说明：
// - names：原固定域的名称顺序。
// - key：只由本包固定域构造的完整组合键。
// 返回：合法内部键对应的标签列表；内部形状不完整时返回ErrInvalid，不发布部分记录器。
func labelsFromDomainKey(names []string, key string) ([]Label, error) {
	result := make([]Label, len(names))
	for i, name := range names {
		length, rest, found := strings.Cut(key, ":")
		if !found || len(length) == 0 || len(length) > 4 {
			return nil, ErrInvalid
		}
		size, err := strconv.Atoi(length)
		if err != nil || size < 0 || size > MaxLabelValueBytes || size > len(rest) {
			return nil, ErrInvalid
		}
		result[i] = Label{
			Name:  name,
			Value: rest[:size],
		}
		key = rest[size:]
	}
	if key != "" {
		return nil, ErrInvalid
	}
	return result, nil
}

// Catalog 业务作用：交付原记录目录的独立公开句柄，供宿主绑定族或登记快照合并资格。
// 参数说明: 无。
// 返回：原目录身份的副本；零值记录器返回ErrInvalid，重赋句柄不改变已有单元。
func (r *Recorder) Catalog() (*Catalog, error) {
	if r == nil || r.state == nil {
		return nil, ErrInvalid
	}
	catalog := *r.state.catalog
	return &catalog, nil
}

// Bind 业务作用：用原族资格和固定标签组合取得预分配单元，避免请求在写入时注册新维度。
// 参数说明：
// - family：必须属于本记录器原目录的族资格，同名新目录不能替代。
// - labels：与该族名称顺序一致的合法UTF-8值，必须属于原固定域。
// 返回：固定单元资格；零值或非原目录返回ErrInvalid，标签不符返回ErrSampleInvalid，不创建新单元。
func (r *Recorder) Bind(family Family, labels []Label) (Instrument, error) {
	if r == nil || r.state == nil {
		return Instrument{}, ErrInvalid
	}
	state := r.state
	if family.state != state.catalog.state || family.index < 0 || family.index >= len(family.state.families) {
		return Instrument{}, ErrInvalid
	}
	descriptor := family.state.families[family.index].descriptor
	if len(labels) != len(descriptor.LabelNames) {
		return Instrument{}, ErrSampleInvalid
	}
	for i, label := range labels {
		if label.Name != descriptor.LabelNames[i] || len(label.Value) > MaxLabelValueBytes || !utf8.ValidString(label.Value) {
			return Instrument{}, ErrSampleInvalid
		}
	}
	cell, found := state.lookup[sampleKey{
		family: family.index,
		labels: labelKey(labels),
	}]
	if !found {
		return Instrument{}, ErrSampleInvalid
	}
	return Instrument{cell: cell}, nil
}

// Add 业务作用：为固定counter累计非负业务增量，长期溢出时保留最大值和饱和事实。
// 参数说明：
// - delta：本次确认的uint64增量。
// 返回：成功时更新原单元；零值资格返回ErrInvalid，类型不符返回ErrSampleInvalid，不改变其它单元。
func (i Instrument) Add(delta uint64) error {
	if i.cell == nil {
		return ErrInvalid
	}
	cell := i.cell
	if cell.descriptor.Kind != Counter {
		return ErrSampleInvalid
	}
	cell.mu.Lock()
	defer cell.mu.Unlock()
	if delta > math.MaxUint64-cell.counter {
		cell.counter = math.MaxUint64
		cell.saturated = true
	} else {
		cell.counter += delta
	}
	return nil
}

// Set 业务作用：发布固定gauge的当前浮点值，保留负数和IEEE非有限值的原数值语义。
// 参数说明：
// - value：本次业务当前值，包括NaN及正负无限值。
// 返回：成功时覆盖原单元；零值资格或错误类型拒绝，不创建标签或执行I/O。
func (i Instrument) Set(value float64) error {
	if i.cell == nil {
		return ErrInvalid
	}
	cell := i.cell
	if cell.descriptor.Kind != Gauge {
		return ErrSampleInvalid
	}
	cell.mu.Lock()
	cell.gauge = value
	cell.mu.Unlock()
	return nil
}

// Observe 业务作用：把固定直方图观测计入首个匹配上界或无限桶，同步发布总量和次数。
// 参数说明：
// - value：使用该族Unit的观测值；NaN进入无限桶并保留IEEE总量。
// 返回：成功时原子更新本单元的非累计桶、浮点sum与饱和count；零值或错误类型拒绝。
func (i Instrument) Observe(value float64) error {
	if i.cell == nil {
		return ErrInvalid
	}
	cell := i.cell
	if cell.descriptor.Kind != Histogram {
		return ErrSampleInvalid
	}
	index := len(cell.descriptor.HistogramBounds)
	for j, bound := range cell.descriptor.HistogramBounds {
		if value <= bound {
			index = j
			break
		}
	}
	cell.mu.Lock()
	defer cell.mu.Unlock()
	if cell.buckets[index] == math.MaxUint64 {
		cell.saturated = true
	} else {
		cell.buckets[index]++
	}
	if cell.count == math.MaxUint64 {
		cell.saturated = true
	} else {
		cell.count++
	}
	cell.sum += value
	return nil
}

// Snapshot 业务作用：读取全部固定单元并通过原目录冻结为独立快照，不让业务写入暴露半个直方图。
// 参数说明：
// - ctx：覆盖逐单元读取和最终校验的取消预算，不交付部分快照。
// - limits：本次完整标签字节预算，可小于构造预算但不能截断固定域。
// 返回：每个单元内部自洽的原目录快照，跨单元不承诺同一时刻；取消或超限返回nil，不执行I/O。
func (r *Recorder) Snapshot(ctx context.Context, limits SnapshotLimits) (*Snapshot, error) {
	if ctx == nil || r == nil || r.state == nil || limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > MaxSnapshotLabelBytes {
		return nil, ErrInvalid
	}
	state := r.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if state.labelBytes > limits.MaxLabelBytes {
		return nil, ErrCapacity
	}
	samples := make([]Sample, 0, len(state.cells))
	for _, cell := range state.cells {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		samples = append(samples, snapshotRecorderCell(cell))
	}
	return state.catalog.FreezeSnapshot(ctx, samples, limits)
}

// snapshotRecorderCell 业务作用：在同一个单元锁内复制值和桶，确保count与非累计桶饱和和一致。
// 参数说明：
// - cell：已预分配且标签不可变的原单元。
// 返回：只读候选值；标签由后续原目录冻结独立复制，锁内不调用宿主代码。
func snapshotRecorderCell(cell *recorderCell) Sample {
	cell.mu.Lock()
	defer cell.mu.Unlock()
	sample := Sample{
		Name:      cell.descriptor.Name,
		Kind:      cell.descriptor.Kind,
		Labels:    cell.labels,
		Saturated: cell.saturated,
	}
	switch cell.descriptor.Kind {
	case Counter:
		sample.Counter = cell.counter
	case Gauge:
		sample.Gauge = cell.gauge
	case Histogram:
		sample.Histogram = &HistogramValue{
			Bounds:    cell.descriptor.HistogramBounds,
			Buckets:   slices.Clone(cell.buckets),
			Sum:       cell.sum,
			Count:     cell.count,
			Saturated: cell.saturated,
		}
	}
	return sample
}

// String 业务作用：记录器默认诊断不展开指标、标签或当前值。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r Recorder) String() string {
	return "nametrics_core.Recorder"
}

// GoString 业务作用：详细格式化同样保留原记录身份私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r Recorder) GoString() string {
	return r.String()
}

// String 业务作用：单元资格默认诊断不展开业务标签和可变值。
// 参数说明: 无。
// 返回：固定类型摘要。
func (i Instrument) String() string {
	return "nametrics_core.Instrument"
}

// GoString 业务作用：详细格式化同样不泄露原单元内容。
// 参数说明: 无。
// 返回：固定类型摘要。
func (i Instrument) GoString() string {
	return i.String()
}
