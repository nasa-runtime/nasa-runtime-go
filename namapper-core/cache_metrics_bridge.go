package namapper_core

import metrics "nasa/nametrics-core"

// Neutral 业务作用：将原缓存统计域显式绑定到中立指标目录，按完整静态方法与固定事件预留全部许可标签。
// 参数说明：
// - config：原中立目录及每族固定标签域的独立预算，不以缩减方法或事件满足较小容量。
// 返回：只读桥，保留原uint64 counter和饱和gauge；空源交付空目录，不安装全局指标或创建采集任务。
func (s *MapperCacheMetricsSource) Neutral(config MapperMetricsBridgeConfig) (*MapperMetricsBridge, error) {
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
		// 每方法的全部事件和饱和事实必须共同满足预算，不能以隐藏零值系列换取安装成功。
		return nil, metrics.ErrCapacity
	}
	domains := make(map[string][][]string)
	for _, method := range state.reader.catalog.methods {
		// 固定域只来自原声明，构造不读取实时计数或以一次采样的值决定后续可见标签。
		for _, sample := range appendMapperCacheMethodMetrics(nil, method, MapperCacheEventSnapshot{}) {
			values := make([]string, len(sample.Labels))
			for index, label := range sample.Labels {
				values[index] = label.Value
			}
			domains[sample.Name] = append(domains[sample.Name], values)
		}
	}
	frozen := MapperCacheMetricsSource{state: state}
	descriptors, err := frozen.Descriptors()
	if err != nil {
		return nil, err
	}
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
				Name:       descriptor.Name,
				Help:       descriptor.Help,
				Unit:       descriptor.Unit,
				Kind:       metrics.Kind(descriptor.Kind),
				LabelNames: descriptor.LabelNames,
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
		cacheSource: state,
		catalog:     catalog,
	}}, nil
}
