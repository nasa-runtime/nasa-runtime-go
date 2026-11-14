package namapper_core

import "context"

type MapperCallMetricsConfig struct {
	Catalog *MapperMethodCatalog
	Calls   *MapperCallObserver
	Limits  MapperMetricsLimits
}

type MapperCallMetricsSource struct {
	state *mapperCallMetricsSourceState
}

type mapperCallMetricsSourceState struct {
	catalog *mapperMethodCatalogState
	calls   *mapperCallObserverState
	series  int
}

// NewMapperCallMetricsSource 业务作用：仅绑定原逻辑调用事实并预留完整静态序列预算，不以零数据库或流观察代替未提供的能力。
// 参数说明：
// - config：同一原目录的Catalog与Calls，MaxSeries为1至MaxMapperMetricSeries。
// 返回：独立只读逻辑指标源；身份或整目录预算不符拒绝，不连接数据库、不创建采集任务或安装出口。
func NewMapperCallMetricsSource(config MapperCallMetricsConfig) (*MapperCallMetricsSource, error) {
	if config.Catalog == nil || config.Catalog.state == nil || config.Calls == nil || config.Calls.state == nil || config.Limits.MaxSeries < 1 || config.Limits.MaxSeries > MaxMapperMetricSeries {
		return nil, ErrMapperMetricsInvalid
	}
	catalog, calls := config.Catalog.state, config.Calls.state
	if calls.catalog != catalog || len(calls.cells) != len(catalog.methods) {
		return nil, ErrMapperMetricsInvalid
	}
	// 每方法包含十五种路径终态、三个完整直方图及一个在途gauge，不能仅按结构样本数审核展开容量。
	series := len(catalog.methods) * (15 + 3*(len(mapperCallLatencyBounds)+3) + 1)
	if series > config.Limits.MaxSeries {
		return nil, ErrMapperMetricsCapacity
	}
	return &MapperCallMetricsSource{state: &mapperCallMetricsSourceState{
		catalog: catalog,
		calls:   calls,
		series:  series,
	}}, nil
}

// WorstCaseSeries 业务作用：交付完整原目录的逻辑指标展开上界，供宿主预算整个采集出口。
// 参数说明: 无。
// 返回：含零值路径终态、有限及无限桶、sum/count和在途gauge的固定上界；零值源拒绝。
func (s *MapperCallMetricsSource) WorstCaseSeries() (int, error) {
	if s == nil || s.state == nil {
		return 0, ErrMapperMetricsInvalid
	}
	return s.state.series, nil
}

// Descriptors 业务作用：只描述已经绑定的三种逻辑调用族，不发布未观察的物理数据库、行数、慢执行或流指标。
// 参数说明: 无。
// 返回：独立名称、类型、标签与固定秒分桶，不含SQL、参数或宿主错误。
func (s *MapperCallMetricsSource) Descriptors() ([]MapperMetricDescriptor, error) {
	if s == nil || s.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	return mapperCallMetricDescriptors(), nil
}

// Snapshot 业务作用：复制原逻辑观察域并转换为有界结构样本，保持在途与真实同步终态的原含义。
// 参数说明：
// - ctx：纯读取与转换的取消预算，不执行SQL或改变业务资格。
// 返回：每方法十九个独立样本，方法内部自洽、跨方法非原子；取消或无效输入不交付部分列表。
func (s *MapperCallMetricsSource) Snapshot(ctx context.Context) ([]MapperMetricSample, error) {
	if ctx == nil || s == nil || s.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	state := s.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	calls, err := (&MapperCallObserver{state: state.calls}).Snapshot()
	if err != nil {
		return nil, err
	}
	samples := make([]MapperMetricSample, 0, len(state.catalog.methods)*19)
	for index, method := range state.catalog.methods {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		samples = appendMapperCallMetrics(samples, method, calls[index])
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return samples[:len(samples):len(samples)], nil
}

// mapperCallMetricDescriptors 业务作用：从共同指标合同选择逻辑调用三族，保持名称、标签、单位及分桶一致。
// 参数说明: 无。
// 返回：逻辑调用完成量、耗时与在途的独立描述，不依赖其它观察域的存在。
func mapperCallMetricDescriptors() []MapperMetricDescriptor {
	result := make([]MapperMetricDescriptor, 0, 3)
	for _, descriptor := range mapperMetricDescriptors() {
		switch descriptor.Name {
		case "namapper_method_calls_total", "namapper_method_duration_seconds", "namapper_method_in_flight":
			result = append(result, descriptor)
		}
	}
	return result[:len(result):len(result)]
}

// appendMapperCallMetrics 业务作用：只把原逻辑快照投影到共同调用合同，不补造数据库或流执行事实。
// 参数说明：
// - samples：本轮已经按整目录核定容量的输出列表。
// - method：原受信静态方法描述，仅取固定标签，不输出SQL模板。
// - calls：原方法独立逻辑调用快照。
// 返回：追加十五个完成量、三个直方图及一个在途gauge的列表，不执行I/O或创建动态标签。
func appendMapperCallMetrics(samples []MapperMetricSample, method MapperMethodConfig, calls MapperCallSnapshot) []MapperMetricSample {
	base := []MapperMetricLabel{
		{
			Name:  "method",
			Value: method.Method,
		},
		{
			Name:  "driver",
			Value: method.Driver,
		},
		{
			Name:  "datasource",
			Value: method.Datasource,
		},
		{
			Name:  "operation",
			Value: method.Operation,
		},
	}
	for path := MapperCallCache; path <= MapperCallPreExecution; path++ {
		for outcome := MapperCallOK; outcome <= MapperCallPanic; outcome++ {
			samples = appendMapperMetric(samples, "namapper_method_calls_total", MapperMetricCounter, base, calls.Completed[path-1][outcome-1], calls.Saturated,
				MapperMetricLabel{
					Name:  "path",
					Value: path.String(),
				},
				MapperMetricLabel{
					Name:  "outcome",
					Value: outcome.String(),
				},
			)
		}
	}
	for index, status := range [...]string{"success", "failure", "cancelled"} {
		samples = appendMapperHistogram(samples, "namapper_method_duration_seconds", base, calls.Durations[index], mapperCallLatencyBounds[:], MapperMetricLabel{
			Name:  "status",
			Value: status,
		})
	}
	return appendMapperMetric(samples, "namapper_method_in_flight", MapperMetricGauge, base, calls.Open, calls.Saturated)
}

// String 业务作用：默认逻辑指标源展示不展开静态目录或观察材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MapperCallMetricsSource) String() string {
	return "namapper_core.MapperCallMetricsSource"
}

// GoString 业务作用：详细逻辑指标格式化保持原绑定私有。
// 参数说明: 无。
// 返回：固定摘要。
func (s MapperCallMetricsSource) GoString() string {
	return s.String()
}
