package namapper_core

import (
	"context"
	"errors"

	metrics "nasa/nametrics-core"
)

var ErrMapperMetricPrecision = errors.New("namapper-core: metric gauge exceeds exact integer range")

type MapperMetricsBridgeConfig struct {
	CatalogLimits metrics.Limits
	DomainLimits  metrics.LabelDomainLimits
}

type MapperMetricsBridge struct {
	state *mapperMetricsBridgeState
}

type mapperMetricsBridgeState struct {
	source       *mapperMetricsSourceState
	cacheSource  *mapperCacheMetricsSourceState
	callSource   *mapperCallMetricsSourceState
	streamSource *mapperStreamMetricsSourceState
	catalog      *metrics.Catalog
}

// DefaultMapperMetricsBridgeConfig 业务作用：为显式接入中立目录设置有限的序列与固定标签域预算。
// 参数说明: 无。
// 返回：中立目录最多100000序列，每族域最多100000组合及1MiB标签值的独立配置。
func DefaultMapperMetricsBridgeConfig() MapperMetricsBridgeConfig {
	return MapperMetricsBridgeConfig{
		CatalogLimits: metrics.DefaultLimits(),
		DomainLimits:  metrics.DefaultLabelDomainLimits(),
	}
}

// Neutral 业务作用：从原静态方法与固定状态矩阵建立中立指标目录和许可标签域，不从采集值推导新身份。
// 参数说明：
// - config：整目录序列与每族固定域预算；中立目录上限可以小于原Mapper源，预算不足整体拒绝。
// 返回：持有原观察源及独立中立目录的显式桥；只注册有静态方法参与的族，空源得到空目录，不执行SQL或创建采集任务。
func (s *MapperMetricsSource) Neutral(config MapperMetricsBridgeConfig) (*MapperMetricsBridge, error) {
	if s == nil || s.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	state := s.state
	catalog, err := metrics.NewCatalog(nil, config.CatalogLimits)
	if err != nil {
		return nil, err
	}
	if config.DomainLimits.MaxCombinations < 1 || config.DomainLimits.MaxCombinations > metrics.MaxMetricSeries || config.DomainLimits.MaxLabelBytes < 1 || config.DomainLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	if state.series > config.CatalogLimits.MaxSeries {
		// 必须完整保留原方法与全部终态，不以缩减标签域或遗漏族来满足较小的出口容量。
		return nil, metrics.ErrCapacity
	}
	domains := make(map[string][][]string)
	for _, index := range state.methods {
		method := state.catalog.methods[index]
		static := appendMapperMethodMetrics(nil, method, MapperCallSnapshot{}, MapperDatabaseSnapshot{}, MapperStreamSnapshot{}, state.recordRows)
		for _, sample := range static {
			values := make([]string, len(sample.Labels))
			for i, label := range sample.Labels {
				values[i] = label.Value
			}
			domains[sample.Name] = append(domains[sample.Name], values)
		}
	}
	families := make([]metrics.FamilyConfig, 0, 14)
	for _, descriptor := range mapperMetricDescriptors() {
		values := domains[descriptor.Name]
		if len(values) == 0 {
			continue
		}
		domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
			LabelNames: descriptor.LabelNames,
			Values:     values,
			Limits:     config.DomainLimits,
		})
		if err != nil {
			return nil, err
		}
		families = append(families, metrics.FamilyConfig{
			Descriptor: metrics.Descriptor{
				Name:            descriptor.Name,
				Help:            descriptor.Help,
				Unit:            descriptor.Unit,
				Kind:            metrics.Kind(descriptor.Kind),
				LabelNames:      descriptor.LabelNames,
				HistogramBounds: descriptor.BoundsSeconds,
			},
			MaxLabelSets: uint64(len(values)),
			Domain:       domain,
		})
	}
	if len(families) > 0 {
		catalog, err = metrics.NewCatalog(families, config.CatalogLimits)
		if err != nil {
			return nil, err
		}
	}
	return &MapperMetricsBridge{state: &mapperMetricsBridgeState{
		source:  state,
		catalog: catalog,
	}}, nil
}

// Catalog 业务作用：交付原中立目录的独立公开句柄，供宿主审查合同而不重绑桥内部资格。
// 参数说明: 无。
// 返回：保留全部固定域的目录；零值桥拒绝，调用者重赋返回句柄不改变后续采集。
func (b *MapperMetricsBridge) Catalog() (*metrics.Catalog, error) {
	if b == nil || b.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	catalog := *b.state.catalog
	return &catalog, nil
}

// Snapshot 业务作用：读取原Mapper观察域并转换成受固定域审计的中立快照，保留计数与直方图事实。
// 参数说明：
// - ctx：本次读取、转换与审计的取消预算，不交付半份样本。
// - limits：中立快照累计标签值预算，独立于原源的序列和文本预算。
// 返回：独立中立快照；gauge不大于2^53时精确转为float64，更大时返回ErrMapperMetricPrecision，不舍入或执行SQL。
func (b *MapperMetricsBridge) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if ctx == nil || b == nil || b.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	if limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	state := b.state
	// 同一桥只允许一个原观察域，不能混合逻辑、完整执行、流与缓存身份来拼装未经共同授权的快照。
	domains := 0
	if state.source != nil {
		domains++
	}
	if state.cacheSource != nil {
		domains++
	}
	if state.callSource != nil {
		domains++
	}
	if state.streamSource != nil {
		domains++
	}
	if domains != 1 {
		return nil, ErrMapperMetricsInvalid
	}
	var samples []MapperMetricSample
	var err error
	if state.cacheSource != nil {
		samples, err = (&MapperCacheMetricsSource{state: state.cacheSource}).Snapshot(ctx)
	} else if state.callSource != nil {
		samples, err = (&MapperCallMetricsSource{state: state.callSource}).Snapshot(ctx)
	} else if state.streamSource != nil {
		samples, err = (&MapperStreamMetricsSource{state: state.streamSource}).Snapshot(ctx)
	} else {
		samples, err = (&MapperMetricsSource{state: state.source}).Snapshot(ctx)
	}
	if err != nil {
		return nil, err
	}
	converted := make([]metrics.Sample, 0, len(samples))
	for _, sample := range samples {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value := metrics.Sample{
			Name:      sample.Name,
			Kind:      metrics.Kind(sample.Kind),
			Labels:    make([]metrics.Label, len(sample.Labels)),
			Saturated: sample.Saturated,
		}
		for i, label := range sample.Labels {
			value.Labels[i] = metrics.Label{
				Name:  label.Name,
				Value: label.Value,
			}
		}
		switch sample.Kind {
		case MapperMetricCounter:
			value.Counter = sample.Value
		case MapperMetricGauge:
			if sample.Value > 1<<53 {
				// 中立gauge使用浮点数，拒绝超出统一精确整数范围的值，不能让饱和在途数被静默舍入。
				return nil, ErrMapperMetricPrecision
			}
			value.Gauge = float64(sample.Value)
		case MapperMetricHistogramKind:
			histogram := sample.Histogram
			value.Histogram = &metrics.HistogramValue{
				Bounds:    histogram.BoundsSeconds,
				Buckets:   histogram.Buckets,
				Sum:       histogram.SumSeconds,
				Count:     histogram.Count,
				Saturated: histogram.Saturated,
			}
		}
		converted = append(converted, value)
	}
	return state.catalog.FreezeSnapshot(ctx, converted, limits)
}

// String 业务作用：桥默认诊断不展开原方法、来源和固定标签值。
// 参数说明: 无。
// 返回：固定类型摘要。
func (b MapperMetricsBridge) String() string {
	return "namapper_core.MapperMetricsBridge"
}

// GoString 业务作用：详细格式化同样保持原观察身份私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (b MapperMetricsBridge) GoString() string {
	return b.String()
}
