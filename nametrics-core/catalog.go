package nametrics_core

import (
	"errors"
	"slices"
	"strings"
)

const MaxFamilies = 4096
const MaxMetricSeries = 100000

var ErrInvalid = errors.New("nametrics-core: invalid catalog declaration")
var ErrConflict = errors.New("nametrics-core: conflicting metric declaration")
var ErrCapacity = errors.New("nametrics-core: catalog capacity exceeded")
var ErrNotFound = errors.New("nametrics-core: metric family not found")

type Limits struct {
	MaxFamilies int
	MaxSeries   int
}

type Catalog struct {
	state *catalogState
}

type Family struct {
	state *catalogState
	index int
}

type catalogState struct {
	families []frozenFamily
	lookup   map[string]int
	series   int
	reserved *catalogLabelReservations
}

type frozenFamily struct {
	descriptor    Descriptor
	labelSets     uint64
	series        int
	domain        *labelDomainState
	reservedBytes int
}

// DefaultLimits 业务作用：为启动期固定指标目录提供有限的族数量和展开时间序列预算。
// 参数说明: 无。
// 返回：最多4096个输入声明、100000条展开序列的独立配置。
func DefaultLimits() Limits {
	return Limits{
		MaxFamilies: MaxFamilies,
		MaxSeries:   MaxMetricSeries,
	}
}

// NewCatalog 业务作用：整批审计中立指标语义、文本名称和最坏序列预算，再发布不可变目录。
// 参数说明：
// - families：固定族及其完整标签组合上限；运行期组合须明确预留字节，重复项须定义、容量和标签权限完全相同。
// - limits：正数且不超过默认硬上限，输入声明数量也受MaxFamilies约束。
// 返回：按名称有序的原目录；无效声明、语义或展开名称冲突、容量不足时返回nil，不交付部分目录。
func NewCatalog(families []FamilyConfig, limits Limits) (*Catalog, error) {
	if limits.MaxFamilies < 1 || limits.MaxFamilies > MaxFamilies || limits.MaxSeries < 1 || limits.MaxSeries > MaxMetricSeries {
		return nil, ErrInvalid
	}
	if len(families) > limits.MaxFamilies {
		return nil, ErrCapacity
	}
	state := &catalogState{lookup: make(map[string]int, len(families))}
	names := make(map[string]struct{}, len(families))
	for _, family := range families {
		descriptor := family.Descriptor
		if !validDescriptor(descriptor) || family.MaxLabelSets == 0 || family.ReservedLabelBytes < 0 ||
			family.ReservedLabelBytes > MaxSnapshotLabelBytes || family.ReservedLabelBytes != 0 && family.Domain != nil {
			return nil, ErrInvalid
		}
		var domain *labelDomainState
		if family.Domain != nil {
			domain = family.Domain.state
			if domain == nil || !slices.Equal(domain.names, descriptor.LabelNames) || uint64(len(domain.values)) != family.MaxLabelSets {
				// 固定域必须完整对应原定义和预算，不能以同名标签或少报组合数绕过跨采集约束。
				return nil, ErrInvalid
			}
		}
		if descriptor.Name == "nametrics_samples_rejected_total" {
			// 进程诊断名称不能被业务定义占用，否则后续出口无法解释采样拒绝的原始事实。
			return nil, ErrConflict
		}
		if index, found := state.lookup[descriptor.Name]; found {
			existing := state.families[index]
			if existing.labelSets != family.MaxLabelSets || existing.domain != domain || existing.reservedBytes != family.ReservedLabelBytes ||
				!sameDescriptor(existing.descriptor, descriptor) {
				return nil, ErrConflict
			}
			continue
		}
		cost := 1
		if descriptor.Kind == Histogram {
			cost = len(descriptor.HistogramBounds) + 3
		}
		if family.MaxLabelSets > uint64((limits.MaxSeries-state.series)/cost) {
			// 先除后乘避免标签组合数溢出；预算不足不能通过截断标签域来发布不完整合同。
			return nil, ErrCapacity
		}
		published := []string{descriptor.Name}
		if descriptor.Kind == Histogram {
			published = append(published, descriptor.Name+"_bucket", descriptor.Name+"_sum", descriptor.Name+"_count")
		}
		for _, name := range published {
			if _, found := names[name]; found {
				// 一个文本序列名只能归属一个族，防止标量覆盖直方图展开后的桶或汇总行。
				return nil, ErrConflict
			}
		}
		for _, name := range published {
			names[strings.Clone(name)] = struct{}{}
		}
		series := int(family.MaxLabelSets) * cost
		state.lookup[strings.Clone(descriptor.Name)] = len(state.families)
		state.families = append(state.families, frozenFamily{
			descriptor:    copyDescriptor(descriptor),
			labelSets:     family.MaxLabelSets,
			series:        series,
			domain:        domain,
			reservedBytes: family.ReservedLabelBytes,
		})
		state.series += series
	}
	slices.SortFunc(state.families, func(left, right frozenFamily) int {
		return strings.Compare(left.descriptor.Name, right.descriptor.Name)
	})
	for i, family := range state.families {
		state.lookup[family.descriptor.Name] = i
		if family.reservedBytes != 0 && state.reserved == nil {
			state.reserved = &catalogLabelReservations{
				families: make(map[int]*labelReservationState),
			}
		}
	}
	return &Catalog{state: state}, nil
}

// Descriptors 业务作用：交付目录中已审计且按名称稳定排序的完整指标语义。
// 参数说明: 无。
// 返回：独立定义列表；零值目录返回ErrInvalid，调用者改动不影响原目录或其它句柄。
func (c *Catalog) Descriptors() ([]Descriptor, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	result := make([]Descriptor, len(c.state.families))
	for i, family := range c.state.families {
		result[i] = copyDescriptor(family.descriptor)
	}
	return result, nil
}

// Lookup 业务作用：按原样名称取得仅属于该冻结目录的族资格。
// 参数说明：
// - name：完整指标族名称，不裁剪、不折叠大小写。
// 返回：存在时返回固定族句柄；非法目录返回ErrInvalid，未知名称返回ErrNotFound。
func (c *Catalog) Lookup(name string) (Family, error) {
	if c == nil || c.state == nil {
		return Family{}, ErrInvalid
	}
	index, found := c.state.lookup[name]
	if !found {
		return Family{}, ErrNotFound
	}
	return Family{
		state: c.state,
		index: index,
	}, nil
}

// WorstCaseSeries 业务作用：交付固定标签域与直方图展开共同占用的完整时间序列上界。
// 参数说明: 无。
// 返回：包含所有有限桶、+Inf、sum和count的总量；空目录为0，零值目录返回ErrInvalid。
func (c *Catalog) WorstCaseSeries() (int, error) {
	if c == nil || c.state == nil {
		return 0, ErrInvalid
	}
	return c.state.series, nil
}

// Descriptor 业务作用：从原族资格读取独立的静态指标语义，不反向信任公开描述值。
// 参数说明: 无。
// 返回：独立定义；零值或无效族返回ErrInvalid。
func (f Family) Descriptor() (Descriptor, error) {
	if f.state == nil || f.index < 0 || f.index >= len(f.state.families) {
		return Descriptor{}, ErrInvalid
	}
	return copyDescriptor(f.state.families[f.index].descriptor), nil
}

// MaxLabelSets 业务作用：交付该族已经计入全目录预算的标签组合上限。
// 参数说明: 无。
// 返回：正数固定上限；零值或无效族返回ErrInvalid，不授予动态增加标签的权限。
func (f Family) MaxLabelSets() (uint64, error) {
	if f.state == nil || f.index < 0 || f.index >= len(f.state.families) {
		return 0, ErrInvalid
	}
	return f.state.families[f.index].labelSets, nil
}

// WorstCaseSeries 业务作用：交付原族的标签组合和直方图展开共同占用的预算。
// 参数说明: 无。
// 返回：该族预留的正数序列上界；零值或无效族返回ErrInvalid。
func (f Family) WorstCaseSeries() (int, error) {
	if f.state == nil || f.index < 0 || f.index >= len(f.state.families) {
		return 0, ErrInvalid
	}
	return f.state.families[f.index].series, nil
}

// LabelDomain 业务作用：交付原族绑定的固定标签域身份，供宿主确认跨采集周期的标签约束。
// 参数说明: 无。
// 返回：有固定域时返回独立句柄，未绑定时返回nil且无错误；零值族返回ErrInvalid。
func (f Family) LabelDomain() (*LabelDomain, error) {
	if f.state == nil || f.index < 0 || f.index >= len(f.state.families) {
		return nil, ErrInvalid
	}
	domain := f.state.families[f.index].domain
	if domain == nil {
		return nil, nil
	}
	return &LabelDomain{state: domain}, nil
}

// String 业务作用：目录默认诊断不展开业务名称或标签定义。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Catalog) String() string {
	return "nametrics_core.Catalog"
}

// GoString 业务作用：详细格式化同样不展开目录内容。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Catalog) GoString() string {
	return c.String()
}

// String 业务作用：族资格默认诊断不泄露原目录或业务语义。
// 参数说明: 无。
// 返回：固定类型摘要。
func (f Family) String() string {
	return "nametrics_core.Family"
}

// GoString 业务作用：详细格式化同样保留族资格私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (f Family) GoString() string {
	return f.String()
}
