package namapper_core

import "context"

type MapperStreamMetricsConfig struct {
	Catalog *MapperMethodCatalog
	Streams *MapperStreamObserver
	Limits  MapperMetricsLimits
}

type MapperStreamMetricsSource struct {
	state *mapperStreamMetricsSourceState
}

type mapperStreamMetricsSourceState struct {
	catalog *mapperMethodCatalogState
	streams *mapperStreamObserverState
	series  int
	methods int
}

// NewMapperStreamMetricsSource 业务作用：仅绑定原同步流事实，完整预留流终态、首行、时长、部分行及慢执行的展开容量。
// 参数说明：
// - config：同一原目录的Catalog与Streams，MaxSeries为1至MaxMapperMetricSeries；只选择Operation为stream的方法。
// 返回：独立只读流指标源，身份或整份容量不符拒绝，不创建数据库、逻辑调用观察或采集任务。
func NewMapperStreamMetricsSource(config MapperStreamMetricsConfig) (*MapperStreamMetricsSource, error) {
	if config.Catalog == nil || config.Catalog.state == nil || config.Streams == nil || config.Streams.state == nil || config.Limits.MaxSeries < 1 || config.Limits.MaxSeries > MaxMapperMetricSeries {
		return nil, ErrMapperMetricsInvalid
	}
	catalog, streams := config.Catalog.state, config.Streams.state
	if streams.catalog != catalog || len(streams.cells) != len(catalog.methods) {
		// 同名目录没有原观察身份，不能把其它实例的流历史绑定到本目录。
		return nil, ErrMapperMetricsInvalid
	}
	methods := 0
	for _, method := range catalog.methods {
		if method.Operation == "stream" {
			methods++
		}
	}
	series := methods * (MapperStreamOutcomeCount + 3*(len(mapperStreamLifetimeBounds)+3) + 7*(len(mapperCallLatencyBounds)+3) + 3)
	if series > config.Limits.MaxSeries {
		// 部分方法或零终态同样属于静态合同，不能通过遗漏来满足较小容量。
		return nil, ErrMapperMetricsCapacity
	}
	return &MapperStreamMetricsSource{state: &mapperStreamMetricsSourceState{
		catalog: catalog,
		streams: streams,
		series:  series,
		methods: methods,
	}}, nil
}

// WorstCaseSeries 业务作用：交付原目录stream方法的完整展开上界，用于宿主规划整份出口容量。
// 参数说明: 无。
// 返回：包含全部零终态、有限及无限桶、sum/count、在途、行数及慢计数的固定上界；零值源拒绝。
func (s *MapperStreamMetricsSource) WorstCaseSeries() (int, error) {
	if s == nil || s.state == nil {
		return 0, ErrMapperMetricsInvalid
	}
	return s.state.series, nil
}

// Descriptors 业务作用：只描述原流观察支持的八个指标族，不推导逻辑调用或数据库尝试能力。
// 参数说明: 无。
// 返回：固定名称、类型、标签及秒分桶的独立列表，不包含SQL、参数或错误正文。
func (s *MapperStreamMetricsSource) Descriptors() ([]MapperMetricDescriptor, error) {
	if s == nil || s.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	return mapperStreamMetricDescriptors(), nil
}

// Snapshot 业务作用：从原流观察转换部分行与真实收尾样本，不以取消或外层逻辑终态代替流事实。
// 参数说明：
// - ctx：纯读取及转换预算，不取得SQL权限或改变流状态。
// 返回：每个stream方法十八个独立样本，方法内部自洽、跨方法非原子；取消或无效输入不交付前缀。
func (s *MapperStreamMetricsSource) Snapshot(ctx context.Context) ([]MapperMetricSample, error) {
	if ctx == nil || s == nil || s.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	state := s.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	streams, err := (&MapperStreamObserver{state: state.streams}).Snapshot()
	if err != nil {
		return nil, err
	}
	samples := make([]MapperMetricSample, 0, state.methods*18)
	for index, method := range state.catalog.methods {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if method.Operation == "stream" {
			samples = appendMapperStreamOnlyMetrics(samples, method, streams[index])
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return samples[:len(samples):len(samples)], nil
}

// mapperStreamMetricDescriptors 业务作用：选择共同指标合同中的流、返回行及慢执行族，使独立源与完整源使用相同单位和分桶。
// 参数说明: 无。
// 返回：八个固定描述的独立列表，普通query方法不贡献样本。
func mapperStreamMetricDescriptors() []MapperMetricDescriptor {
	result := make([]MapperMetricDescriptor, 0, 8)
	for _, descriptor := range mapperMetricDescriptors() {
		switch descriptor.Name {
		case "namapper_rows_total", "namapper_slow_operations_total", "namapper_streams_total", "namapper_stream_time_to_first_row_seconds", "namapper_stream_lifetime_seconds", "namapper_stream_open", "namapper_stream_active_duration_seconds", "namapper_stream_consumer_duration_seconds":
			result = append(result, descriptor)
		}
	}
	return result[:len(result):len(result)]
}

// appendMapperStreamOnlyMetrics 业务作用：把原流快照映射为独立指标合同，保留后续失败前已交付的行及排除消费者的慢判定。
// 参数说明：
// - samples：本轮已经核定完整容量的输出列表。
// - method：原目录stream方法的固定标签，不输出SQL模板。
// - streams：同一原方法的独立流事实。
// 返回：追加十八个样本，不创建数据库或逻辑调用占位，不执行I/O。
func appendMapperStreamOnlyMetrics(samples []MapperMetricSample, method MapperMethodConfig, streams MapperStreamSnapshot) []MapperMetricSample {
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
	samples = appendMapperMetric(samples, "namapper_rows_total", MapperMetricCounter, base, streams.Rows, streams.Saturated, MapperMetricLabel{
		Name:  "kind",
		Value: "returned",
	})
	samples = appendMapperMetric(samples, "namapper_slow_operations_total", MapperMetricCounter, base, streams.Slow, streams.Saturated)
	return appendMapperStreamMetrics(samples, base[:3], streams)
}

// String 业务作用：默认流指标源展示不展开原方法、SQL或观察历史。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MapperStreamMetricsSource) String() string {
	return "namapper_core.MapperStreamMetricsSource"
}

// GoString 业务作用：详细流指标展示保持原观察绑定私有。
// 参数说明: 无。
// 返回：固定摘要。
func (s MapperStreamMetricsSource) GoString() string {
	return s.String()
}
