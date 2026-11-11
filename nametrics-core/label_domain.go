package nametrics_core

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

type LabelDomainLimits struct {
	MaxCombinations int
	MaxLabelBytes   int
}

type LabelDomainConfig struct {
	LabelNames []string
	Values     [][]string
	Limits     LabelDomainLimits
}

type LabelDomain struct {
	state *labelDomainState
}

type labelDomainState struct {
	names      []string
	values     map[string]struct{}
	labelBytes int
}

// DefaultLabelDomainLimits 业务作用：为启动期固定标签组合枚举预设有限的数量和累计值字节预算。
// 参数说明: 无。
// 返回：最多100000个组合与1MiB标签值的独立配置。
func DefaultLabelDomainLimits() LabelDomainLimits {
	return LabelDomainLimits{
		MaxCombinations: MaxMetricSeries,
		MaxLabelBytes:   1024 * 1024,
	}
}

// NewLabelDomain 业务作用：冻结显式枚举的标签组合，使跨次采集只能使用同一有限值域。
// 参数说明：
// - config：有序合法标签名和至少一个同长度值组合；组合数与累计字节预算均为正，分别最多100000与16MiB。
// 返回：独立固定域；无效形状、重复组合或预算不足整体拒绝，不从后续样本学习新值。
func NewLabelDomain(config LabelDomainConfig) (*LabelDomain, error) {
	if config.Limits.MaxCombinations < 1 || config.Limits.MaxCombinations > MaxMetricSeries || config.Limits.MaxLabelBytes < 1 || config.Limits.MaxLabelBytes > MaxSnapshotLabelBytes || len(config.LabelNames) > MaxLabelNames || len(config.Values) == 0 {
		return nil, ErrInvalid
	}
	if len(config.Values) > config.Limits.MaxCombinations {
		return nil, ErrCapacity
	}
	for i, name := range config.LabelNames {
		if name == "le" || !validName(name, MaxLabelNameBytes, false) {
			return nil, ErrInvalid
		}
		for _, prior := range config.LabelNames[:i] {
			if name == prior {
				return nil, ErrInvalid
			}
		}
	}
	state := &labelDomainState{
		names:  make([]string, len(config.LabelNames)),
		values: make(map[string]struct{}, len(config.Values)),
	}
	for i, name := range config.LabelNames {
		state.names[i] = strings.Clone(name)
	}
	for _, values := range config.Values {
		if len(values) != len(state.names) {
			return nil, ErrInvalid
		}
		for _, value := range values {
			if len(value) > MaxLabelValueBytes || !utf8.ValidString(value) {
				return nil, ErrInvalid
			}
			if len(value) > config.Limits.MaxLabelBytes-state.labelBytes {
				return nil, ErrCapacity
			}
			state.labelBytes += len(value)
		}
		key := domainKey(values)
		if _, duplicate := state.values[key]; duplicate {
			return nil, ErrConflict
		}
		state.values[key] = struct{}{}
	}
	return &LabelDomain{state: state}, nil
}

// domainKey 业务作用：以与样本审计相同的长度前缀格式冻结一个合法标签值组合。
// 参数说明：
// - values：已核实名称数量、UTF-8和资源上限的有序值列表。
// 返回：持有独立字节的无歧义组合键，不保留输入值的外部存储。
func domainKey(values []string) string {
	var key strings.Builder
	for _, value := range values {
		key.WriteString(strconv.Itoa(len(value)))
		key.WriteByte(':')
		key.WriteString(value)
	}
	return key.String()
}

// Contains 业务作用：只查询完整标签组合的原域成员资格，不接纳或记录新身份。
// 参数说明：
// - labels：必须具有相同名称、顺序和数量的有界UTF-8值。
// 返回：形状正确时交付域内与否；无效标签返回ErrSampleInvalid，零值域返回ErrInvalid。
func (d *LabelDomain) Contains(labels []Label) (bool, error) {
	if d == nil || d.state == nil {
		return false, ErrInvalid
	}
	state := d.state
	if len(labels) != len(state.names) {
		return false, ErrSampleInvalid
	}
	for i, label := range labels {
		if label.Name != state.names[i] || len(label.Value) > MaxLabelValueBytes || !utf8.ValidString(label.Value) {
			return false, ErrSampleInvalid
		}
	}
	_, found := state.values[labelKey(labels)]
	return found, nil
}

// Combinations 业务作用：交付已冻结且可用于目录预算审计的精确标签组合数。
// 参数说明: 无。
// 返回：固定正数组合数；零值域返回ErrInvalid，不随采集次数增加。
func (d *LabelDomain) Combinations() (int, error) {
	if d == nil || d.state == nil {
		return 0, ErrInvalid
	}
	return len(d.state.values), nil
}

// LabelBytes 业务作用：交付固定域构造时实际计入预算的全部值字节数。
// 参数说明: 无。
// 返回：UTF-8累计字节，重复出现在不同组合中的值分别计费；零值域返回ErrInvalid。
func (d *LabelDomain) LabelBytes() (int, error) {
	if d == nil || d.state == nil {
		return 0, ErrInvalid
	}
	return d.state.labelBytes, nil
}

// String 业务作用：固定域默认诊断不展开业务标签或许可值。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d LabelDomain) String() string {
	return "nametrics_core.LabelDomain"
}

// GoString 业务作用：详细格式化同样保留固定值域私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d LabelDomain) GoString() string {
	return d.String()
}
