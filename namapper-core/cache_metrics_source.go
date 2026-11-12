package namapper_core

import (
	"context"
	"log/slog"
)

type MapperCacheMetricsConfig struct {
	Reader *MapperCacheEventReader
	Limits MapperMetricsLimits
}

// MapperCacheMetricsSource只读取原固定缓存事件，不取得统计写入、SQL、缓存操作或关闭资格。
type MapperCacheMetricsSource struct {
	state *mapperCacheMetricsSourceState
}

type mapperCacheMetricsSourceState struct {
	reader *mapperCacheObserverState
	series int
}

// NewMapperCacheMetricsSource 业务作用：固定原只读缓存统计域，并在交付前核对完整方法与十二类事件的系列容量。
// 参数说明：
// - config：有效Reader及1至MaxMapperMetricSeries的MaxSeries预算，包含每方法十二个counter和一个饱和gauge。
// 返回：独立只读指标源，空目录合法；容量不足整体拒绝，不丢弃方法、执行SQL或安装全局出口。
func NewMapperCacheMetricsSource(config MapperCacheMetricsConfig) (*MapperCacheMetricsSource, error) {
	if config.Reader == nil || config.Reader.state == nil || config.Limits.MaxSeries < 1 || config.Limits.MaxSeries > MaxMapperMetricSeries {
		return nil, ErrMapperMetricsInvalid
	}
	reader := config.Reader.state
	if reader.catalog == nil || len(reader.cells) != len(reader.catalog.methods) {
		return nil, ErrMapperMetricsInvalid
	}
	series := len(reader.cells) * (MapperCacheEventCount + 1)
	if series > config.Limits.MaxSeries {
		// 完整目录是一次交付合同，不能通过遗漏零值事件或静默跳过方法满足较小的预算。
		return nil, ErrMapperMetricsCapacity
	}
	return &MapperCacheMetricsSource{state: &mapperCacheMetricsSourceState{
		reader: reader,
		series: series,
	}}, nil
}

// WorstCaseSeries 业务作用：交付已审计的完整缓存事件系列数，供宿主规划独立出口容量。
// 参数说明: 无。
// 返回：每方法十三条固定系列的总数；零值指标源拒绝，不因运行期命中或错误增加标签。
func (s *MapperCacheMetricsSource) WorstCaseSeries() (int, error) {
	if s == nil || s.state == nil {
		return 0, ErrMapperMetricsInvalid
	}
	return s.state.series, nil
}

// Descriptors 业务作用：交付缓存事件counter与饱和gauge的固定名称和标签，不从请求推导指标维度。
// 参数说明: 无。
// 返回：两族独立描述；不包含SQL、namespace、字段、凭据或错误，零值源拒绝。
func (s *MapperCacheMetricsSource) Descriptors() ([]MapperMetricDescriptor, error) {
	if s == nil || s.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	return []MapperMetricDescriptor{
		{
			Name:       "namapper_cache_events_total",
			Kind:       MapperMetricCounter,
			Help:       "固定方法的缓存事件累计，事件可以共存。",
			LabelNames: []string{"method", "driver", "datasource", "operation", "event"},
		},
		{
			Name:       "namapper_cache_events_saturated",
			Kind:       MapperMetricGauge,
			Help:       "原方法的缓存事件累计是否已经饱和。",
			LabelNames: []string{"method", "driver", "datasource", "operation"},
		},
	}, nil
}

// Snapshot 业务作用：将原统计域转换成完整有界缓存指标，保持实际事件与逻辑调用、数据库尝试的区别。
// 参数说明：
// - ctx：纯读取与转换预算，取消不交付半份样本，不执行外部I/O。
// 返回：完整独立样本与原uint64计数；每方法内部自洽、跨方法非原子，不因公开句柄重赋改变原绑定。
func (s *MapperCacheMetricsSource) Snapshot(ctx context.Context) ([]MapperMetricSample, error) {
	if ctx == nil || s == nil || s.state == nil {
		return nil, ErrMapperMetricsInvalid
	}
	// 原统计域先于宿主context回调固定，取消检查不能将本次采集切换到另一个同名目录。
	state := s.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	facts, err := (&MapperCacheEventReader{state: state.reader}).Snapshot()
	if err != nil {
		return nil, err
	}
	result := make([]MapperMetricSample, 0, state.series)
	for index, method := range state.reader.catalog.methods {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result = appendMapperCacheMethodMetrics(result, method, facts[index])
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result[:len(result):len(result)], nil
}

// String 业务作用：默认诊断不展开缓存统计的原目录或内部引用。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MapperCacheMetricsSource) String() string {
	return "namapper_core.MapperCacheMetricsSource"
}

// GoString 业务作用：详细格式化同样保持原统计域与静态SQL私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MapperCacheMetricsSource) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构化日志不遍历指标源中的静态目录和计数域。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MapperCacheMetricsSource) LogValue() slog.Value {
	return slog.StringValue(s.String())
}

// appendMapperCacheMethodMetrics 业务作用：以原静态方法和固定事件生成完整样本，让可见标签域不依赖当前计数。
// 参数说明：
// - samples：已按整份目录预留容量的样本列表。
// - method：原目录的固定描述，只用方法、驱动、来源及操作标签。
// - fact：原方法的缓存事件快照；全零也交付全部固定系列。
// 返回：追加十三个独立样本，不读取SQL或任意缓存字段。
func appendMapperCacheMethodMetrics(samples []MapperMetricSample, method MapperMethodConfig, fact MapperCacheEventSnapshot) []MapperMetricSample {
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
	for event := MapperCacheEventBypass; event <= MapperCacheEventPutError; event++ {
		samples = appendMapperMetric(samples, "namapper_cache_events_total", MapperMetricCounter, base, fact.Events[event-1], fact.Saturated, MapperMetricLabel{
			Name:  "event",
			Value: event.String(),
		})
	}
	var saturated uint64
	if fact.Saturated {
		saturated = 1
	}
	samples = appendMapperMetric(samples, "namapper_cache_events_saturated", MapperMetricGauge, base, saturated, fact.Saturated)
	return samples
}
