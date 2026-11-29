package nametrics_core

import (
	"context"
	"slices"
)

const MaxGroupCatalogs = 256

type GroupLimits struct {
	MaxCatalogs   int
	CatalogLimits Limits
	DomainLimits  LabelDomainLimits
}

type Group struct {
	state *groupState
}

type groupState struct {
	catalog *Catalog
	sources map[*catalogState]int
	order   []*catalogState
}

// DefaultGroupLimits 业务作用：为多个固定目录的原子合并提供有限的来源、序列和标签域预算。
// 参数说明: 无。
// 返回：最多64个目录、中立默认序列预算与每族默认固定域预算，不创建采集器或后台任务。
func DefaultGroupLimits() GroupLimits {
	return GroupLimits{
		MaxCatalogs:   64,
		CatalogLimits: DefaultLimits(),
		DomainLimits:  DefaultLabelDomainLimits(),
	}
}

// NewGroup 业务作用：冻结原目录集合并审计完整公共命名空间，使多组件快照可在无歧义的合同内合并。
// 参数说明：
// - catalogs：每个原目录至多出现一次；同名族仅在定义相同且固定域互不相交时合并，预留族须独占名称。
// - limits：正数目录数量上限，最多256；目录与每族域预算分别完整生效。
// 返回：独立合并组；目录无效、来源或标签重叠、语义冲突、容量不足均整体拒绝，不借用SQL或调用采集方。
func NewGroup(catalogs []*Catalog, limits GroupLimits) (*Group, error) {
	if limits.MaxCatalogs < 1 || limits.MaxCatalogs > MaxGroupCatalogs || limits.DomainLimits.MaxCombinations < 1 || limits.DomainLimits.MaxCombinations > MaxMetricSeries || limits.DomainLimits.MaxLabelBytes < 1 || limits.DomainLimits.MaxLabelBytes > MaxSnapshotLabelBytes {
		return nil, ErrInvalid
	}
	catalog, err := NewCatalog(nil, limits.CatalogLimits)
	if err != nil {
		return nil, err
	}
	if len(catalogs) > limits.MaxCatalogs {
		return nil, ErrCapacity
	}
	state := &groupState{
		catalog: catalog,
		sources: make(map[*catalogState]int, len(catalogs)),
		order:   make([]*catalogState, 0, len(catalogs)),
	}
	totalSeries := 0
	families := make([]FamilyConfig, 0)
	indices := make(map[string]int)
	for _, original := range catalogs {
		if original == nil || original.state == nil {
			return nil, ErrInvalid
		}
		source := original.state
		if _, duplicate := state.sources[source]; duplicate {
			return nil, ErrConflict
		}
		if source.series > limits.CatalogLimits.MaxSeries-totalSeries {
			// 所有原目录的完整序列责任都必须计入，不能只按当前非零样本腾挪来源容量。
			return nil, ErrCapacity
		}
		totalSeries += source.series
		state.sources[source] = len(state.order)
		state.order = append(state.order, source)
		for _, family := range source.families {
			index, found := indices[family.descriptor.Name]
			if !found {
				if len(families) >= limits.CatalogLimits.MaxFamilies {
					return nil, ErrCapacity
				}
				config := FamilyConfig{
					Descriptor:         family.descriptor,
					MaxLabelSets:       family.labelSets,
					ReservedLabelBytes: family.reservedBytes,
				}
				if family.reservedBytes != 0 && (family.labelSets > uint64(limits.DomainLimits.MaxCombinations) ||
					family.reservedBytes > limits.DomainLimits.MaxLabelBytes) {
					return nil, ErrCapacity
				}
				if family.domain != nil {
					if len(family.domain.values) > limits.DomainLimits.MaxCombinations || family.domain.labelBytes > limits.DomainLimits.MaxLabelBytes {
						return nil, ErrCapacity
					}
					// 合并候选必须拥有新成员表，后续接纳其它目录时不能扩大原来源的许可域。
					domain := &labelDomainState{
						names:      slices.Clone(family.domain.names),
						values:     make(map[string]struct{}, len(family.domain.values)),
						labelBytes: family.domain.labelBytes,
					}
					for key := range family.domain.values {
						domain.values[key] = struct{}{}
					}
					config.Domain = &LabelDomain{state: domain}
				}
				indices[family.descriptor.Name] = len(families)
				families = append(families, config)
				continue
			}
			config := &families[index]
			if !sameDescriptor(config.Descriptor, family.descriptor) || config.Domain == nil || family.domain == nil {
				// 没有共同语义和封闭域就无法证明两个来源没有同一条时间序列，不能猜测求和或覆盖。
				return nil, ErrConflict
			}
			domain := config.Domain.state
			if len(family.domain.values) > limits.DomainLimits.MaxCombinations-len(domain.values) || family.domain.labelBytes > limits.DomainLimits.MaxLabelBytes-domain.labelBytes {
				return nil, ErrCapacity
			}
			for key := range family.domain.values {
				if _, overlap := domain.values[key]; overlap {
					// 同一族和标签组合只能有一份来源事实，拒绝重复责任，避免无声明地双计或取最后值。
					return nil, ErrConflict
				}
				domain.values[key] = struct{}{}
			}
			domain.labelBytes += family.domain.labelBytes
			config.MaxLabelSets += family.labelSets
		}
	}
	if len(families) > 0 {
		catalog, err = NewCatalog(families, limits.CatalogLimits)
		if err != nil {
			return nil, err
		}
		state.catalog = catalog
	}
	return &Group{state: state}, nil
}

// Catalog 业务作用：交付已合并目录的独立公开句柄，保留组内部的原合同绑定。
// 参数说明: 无。
// 返回：含合并标签域及完整最坏预算的目录；零值组返回ErrInvalid，重赋返回句柄不改变合并资格。
func (g *Group) Catalog() (*Catalog, error) {
	if g == nil || g.state == nil {
		return nil, ErrInvalid
	}
	catalog := *g.state.catalog
	return &catalog, nil
}

// CatalogCount 业务作用：交付本组已冻结且必须参与每次合并的原目录数量。
// 参数说明: 无。
// 返回：包含空目录在内的来源数量；零值组返回ErrInvalid。
func (g *Group) CatalogCount() (int, error) {
	if g == nil || g.state == nil {
		return 0, ErrInvalid
	}
	return len(g.state.order), nil
}

// Merge 业务作用：只合并每个原目录各一份已冻结快照，再按合并域和总标签字节预算整批复验。
// 参数说明：
// - ctx：覆盖身份校验后的组合与复验预算，取消不交付部分来源。
// - snapshots：须覆盖全部原目录，顺序任意；同名新目录没有原身份资格。
// - limits：合并后全体样本的累计标签值预算，不按来源分别放宽。
// 返回：独立合并快照，顺序按原目录登记顺序及各自样本顺序；无效、重复或非原目录、缺失来源、超限或取消整体拒绝。
func (g *Group) Merge(ctx context.Context, snapshots []*Snapshot, limits SnapshotLimits) (*Snapshot, error) {
	if ctx == nil || g == nil || g.state == nil || limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > MaxSnapshotLabelBytes {
		return nil, ErrInvalid
	}
	state := g.state
	if len(snapshots) != len(state.order) {
		return nil, ErrInvalid
	}
	slots := make([]*snapshotState, len(state.order))
	for _, snapshot := range snapshots {
		if snapshot == nil || snapshot.state == nil {
			return nil, ErrInvalid
		}
		original := snapshot.state
		index, found := state.sources[original.catalog]
		if !found {
			// 目录名称与内容相同不能替代原来源证据，否则替换快照即可绕过登记的固定域。
			return nil, ErrInvalid
		}
		if slots[index] != nil {
			return nil, ErrConflict
		}
		slots[index] = original
	}
	// 取消检查可执行宿主代码，先捕获全部原快照；公开组或输入句柄随后置零不改变本次责任集合。
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	totalSamples, labelBytes := 0, 0
	for _, snapshot := range slots {
		if snapshot.labelBytes > limits.MaxLabelBytes-labelBytes {
			return nil, ErrCapacity
		}
		labelBytes += snapshot.labelBytes
		totalSamples += len(snapshot.samples)
	}
	samples := make([]Sample, 0, totalSamples)
	for _, snapshot := range slots {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		samples = append(samples, snapshot.samples...)
	}
	return state.catalog.FreezeSnapshot(ctx, samples, limits)
}

// String 业务作用：组默认诊断不展开来源目录、标签或样本。
// 参数说明: 无。
// 返回：固定类型摘要。
func (g Group) String() string {
	return "nametrics_core.Group"
}

// GoString 业务作用：详细格式化同样保持来源身份私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (g Group) GoString() string {
	return g.String()
}
