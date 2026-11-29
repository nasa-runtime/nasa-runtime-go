package nametrics_core

import "context"

// MetricFamilySnapshot 保存同一快照下实际出现的样本和它们所属的唯一指标定义。
type MetricFamilySnapshot struct {
	Descriptor Descriptor
	Samples    []Sample
}

// SampleCount 业务作用：统计快照中实际结构化数据点，供批次交付计数使用。
// 参数说明: 无。
// 返回：原样本数量。一个直方图作为一个数据点，零值快照返回 ErrInvalid。
func (s *Snapshot) SampleCount() (int, error) {
	if s == nil || s.state == nil {
		return 0, ErrInvalid
	}
	return len(s.state.samples), nil
}

// Families 业务作用：给结构化指标出口交付同一已验证快照中的描述符和样本，避免从另一代目录配对。
// 参数说明：
// - ctx：复制已知数据及发布完整结果的共同取消范围。
// 返回：按名称排序的实际指标族。族内保留原样本顺序，返回值独立。无样本的定义不输出。
func (s *Snapshot) Families(ctx context.Context) ([]MetricFamilySnapshot, error) {
	if ctx == nil || s == nil || s.state == nil {
		return nil, ErrInvalid
	}
	state := s.state
	groups := make([][]Sample, len(state.catalog.families))
	for _, sample := range state.samples {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		index := state.catalog.lookup[sample.Name]
		groups[index] = append(groups[index], copySample(sample, state.catalog.families[index].descriptor))
	}
	result := make([]MetricFamilySnapshot, 0, min(len(state.samples), len(groups)))
	for index, samples := range groups {
		if len(samples) == 0 {
			continue
		}
		result = append(result, MetricFamilySnapshot{
			Descriptor: copyDescriptor(state.catalog.families[index].descriptor),
			Samples:    samples,
		})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
