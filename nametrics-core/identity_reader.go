package nametrics_core

import (
	"context"
	"slices"
	"strings"
)

type IdentityReaderConfig struct {
	Reader        Reader
	Identity      *Identity
	ProcessID     string
	CatalogLimits Limits
	DomainLimits  LabelDomainLimits
}

type IdentityReader struct {
	state *identityReaderState
}

type identityReaderState struct {
	reader   Reader
	identity *identityState
	original *catalogState
	catalog  *Catalog
}

// DefaultIdentityReaderConfig 业务作用：为固定部署身份投影提供独立的完整目录和标签域预算。
// 参数说明: 无。
// 返回：默认中立目录及每族固定域预算；读者和身份须由宿主显式注入。
func DefaultIdentityReaderConfig() IdentityReaderConfig {
	return IdentityReaderConfig{
		CatalogLimits: DefaultLimits(),
		DomainLimits:  DefaultLabelDomainLimits(),
	}
}

// NewIdentityReader 业务作用：在采集前审计部署标签冲突，并为固定或预留域建立只追加原身份的目标目录。
// 参数说明：
// - config：原有界域读者、已冻结身份、可选进程身份及变换后的目录和每族域预算。
// 返回：实现Reader的独立投影；冲突或超限整体拒绝，不覆盖来源标签、不调用数据采集或关闭读者。
func NewIdentityReader(config IdentityReaderConfig) (*IdentityReader, error) {
	if config.Reader == nil || config.Identity == nil || config.Identity.state == nil || config.DomainLimits.MaxCombinations < 1 || config.DomainLimits.MaxCombinations > MaxMetricSeries || config.DomainLimits.MaxLabelBytes < 1 || config.DomainLimits.MaxLabelBytes > MaxSnapshotLabelBytes {
		return nil, ErrInvalid
	}
	catalog, err := NewCatalog(nil, config.CatalogLimits)
	if err != nil {
		return nil, err
	}
	// 元数据回调可以重赋公开身份句柄，先保留原固定值，避免构造中途切换部署归属。
	identity := config.Identity.state
	if config.ProcessID != "" {
		if !validIdentityValue(config.ProcessID, 128) {
			return nil, ErrInvalid
		}
		// 跨出口共享同一个来源标记，避免两个进程使用相同部署身份时写入同一时间序列。
		labels := slices.Clone(identity.labels)
		labels = append(labels, Label{
			Name:  "napp_process_id",
			Value: strings.Clone(config.ProcessID),
		})
		identity = &identityState{
			labels: labels,
			bytes:  identity.bytes + len(config.ProcessID),
		}
	}
	original, err := config.Reader.Catalog()
	if err != nil {
		return nil, err
	}
	if original == nil || original.state == nil {
		return nil, ErrInvalid
	}
	source := original.state
	if source.series > config.CatalogLimits.MaxSeries || len(source.families) > config.CatalogLimits.MaxFamilies {
		return nil, ErrCapacity
	}
	families := make([]FamilyConfig, 0, len(source.families))
	for _, family := range source.families {
		if family.domain == nil && family.reservedBytes == 0 {
			return nil, ErrInvalid
		}
		descriptor := copyDescriptor(family.descriptor)
		if len(descriptor.LabelNames)+len(identity.labels) > MaxLabelNames {
			return nil, ErrCapacity
		}
		for _, label := range identity.labels {
			if slices.Contains(descriptor.LabelNames, label.Name) {
				// 即使当前值相同也不能覆盖身份标签，避免来源与部署出口同时宣称同一维度的权威。
				return nil, ErrConflict
			}
			descriptor.LabelNames = append(descriptor.LabelNames, label.Name)
		}
		if family.reservedBytes != 0 {
			if family.labelSets > uint64(config.DomainLimits.MaxCombinations) || family.reservedBytes > config.DomainLimits.MaxLabelBytes ||
				family.labelSets > uint64((config.DomainLimits.MaxLabelBytes-family.reservedBytes)/identity.bytes) {
				return nil, ErrCapacity
			}
			// 每个可能出现的组合都要携带固定身份，启动时预留完整变换成本，不能等真实标签出现后再扩大容量。
			families = append(families, FamilyConfig{
				Descriptor:         descriptor,
				MaxLabelSets:       family.labelSets,
				ReservedLabelBytes: family.reservedBytes + int(family.labelSets)*identity.bytes,
			})
			continue
		}
		if len(family.domain.values) > config.DomainLimits.MaxCombinations || family.domain.labelBytes > config.DomainLimits.MaxLabelBytes || family.labelSets > uint64((config.DomainLimits.MaxLabelBytes-family.domain.labelBytes)/identity.bytes) {
			// 固定身份会在每个组合中实际占用字节，必须在展开前满足完整变换后的域预算。
			return nil, ErrCapacity
		}
		values := make([][]string, 0, len(family.domain.values))
		for key := range family.domain.values {
			labels, err := labelsFromDomainKey(family.domain.names, key)
			if err != nil {
				return nil, err
			}
			tuple := make([]string, 0, len(labels)+len(identity.labels))
			for _, label := range labels {
				tuple = append(tuple, label.Value)
			}
			for _, label := range identity.labels {
				tuple = append(tuple, label.Value)
			}
			values = append(values, tuple)
		}
		domain, err := NewLabelDomain(LabelDomainConfig{
			LabelNames: descriptor.LabelNames,
			Values:     values,
			Limits:     config.DomainLimits,
		})
		if err != nil {
			return nil, err
		}
		families = append(families, FamilyConfig{
			Descriptor:   descriptor,
			MaxLabelSets: family.labelSets,
			Domain:       domain,
		})
	}
	if len(families) > 0 {
		catalog, err = NewCatalog(families, config.CatalogLimits)
		if err != nil {
			return nil, err
		}
	}
	return &IdentityReader{state: &identityReaderState{
		reader:   config.Reader,
		identity: identity,
		original: source,
		catalog:  catalog,
	}}, nil
}

// Catalog 业务作用：交付包含固定部署标签和变换后许可域的独立原目录句柄。
// 参数说明: 无。
// 返回：目标目录资格；零值读者返回ErrInvalid，不重新调用来源元数据。
func (r *IdentityReader) Catalog() (*Catalog, error) {
	if r == nil || r.state == nil {
		return nil, ErrInvalid
	}
	catalog := *r.state.catalog
	return &catalog, nil
}

// Snapshot 业务作用：读取原来源快照并只追加固定部署身份，再按目标目录整批审计后交付。
// 参数说明：
// - ctx：原读取、投影与审计预算，取消不交付部分来源或标签。
// - limits：追加身份后全体样本的累计标签字节预算。
// 返回：独立目标快照；原来源错误原样返回，同名新目录、超限或取消拒绝，不推断或覆盖已有标签。
func (r *IdentityReader) Snapshot(ctx context.Context, limits SnapshotLimits) (*Snapshot, error) {
	if ctx == nil || r == nil || r.state == nil || limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > MaxSnapshotLabelBytes {
		return nil, ErrInvalid
	}
	state := r.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snapshot, err := state.reader.Snapshot(ctx, limits)
	if err != nil {
		return nil, err
	}
	if snapshot == nil || snapshot.state == nil || snapshot.state.catalog != state.original {
		return nil, ErrInvalid
	}
	source := snapshot.state
	samples := make([]Sample, 0, len(source.samples))
	for _, sample := range source.samples {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		labels := make([]Label, 0, len(sample.Labels)+len(state.identity.labels))
		labels = append(labels, sample.Labels...)
		labels = append(labels, state.identity.labels...)
		sample.Labels = labels
		samples = append(samples, sample)
	}
	return state.catalog.FreezeSnapshot(ctx, samples, limits)
}

// String 业务作用：身份读者默认诊断不展开来源或固定部署值。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r IdentityReader) String() string {
	return "nametrics_core.IdentityReader"
}

// GoString 业务作用：详细格式化同样保持来源和部署身份私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r IdentityReader) GoString() string {
	return r.String()
}
