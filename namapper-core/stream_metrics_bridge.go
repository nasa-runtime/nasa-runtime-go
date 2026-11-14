package namapper_core

import metrics "nasa/nametrics-core"

// Neutral 业务作用：为原同步流观察建立中立目录与完整静态标签许可，不以采集值或其它观察域推导指标能力。
// 参数说明：
// - config：中立目录序列与每族固定标签域预算，均须覆盖完整原方法集合。
// 返回：原流源的只读桥；空源交付空目录，任何预算不足整体拒绝，不创建SQL资源、采集任务或HTTP路由。
func (s *MapperStreamMetricsSource) Neutral(config MapperMetricsBridgeConfig) (*MapperMetricsBridge, error) {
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
		// 方法与完整状态矩阵共同构成指标合同，不能通过隐藏零值族或缩减许可标签满足小预算。
		return nil, metrics.ErrCapacity
	}
	domains := make(map[string][][]string)
	for _, method := range state.catalog.methods {
		if method.Operation != "stream" {
			continue
		}
		// 标签只来自冻结方法及固定枚举；零值结构用于列举许可形状，不构成实际执行事件。
		for _, sample := range appendMapperStreamOnlyMetrics(nil, method, MapperStreamSnapshot{}) {
			values := make([]string, len(sample.Labels))
			for index, label := range sample.Labels {
				values[index] = label.Value
			}
			domains[sample.Name] = append(domains[sample.Name], values)
		}
	}
	descriptors := mapperStreamMetricDescriptors()
	families := make([]metrics.FamilyConfig, 0, len(descriptors))
	for _, descriptor := range descriptors {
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
		streamSource: state,
		catalog:      catalog,
	}}, nil
}
