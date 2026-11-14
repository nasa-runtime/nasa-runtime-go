package namappersqlite

import (
	"context"
	"errors"
	"log/slog"

	core "nasa/namapper-core"
	metrics "nasa/nametrics-core"
	sqlite "nasa/natx-sqlite"
)

var ErrNativeMetricPrecision = errors.New("namapper-sqlite: native gauge exceeds exact integer range")

type NativeMetricsConfig struct {
	CatalogLimits metrics.Limits
	DomainLimits  metrics.LabelDomainLimits
}

type NativeMetricsSource struct {
	state *nativeMetricsState
}

type nativeMetricsState struct {
	catalog metrics.Catalog
	methods []nativeMetricsMethod
}

type nativeMetricsMethod struct {
	description core.MapperMethodConfig
	reader      sqlite.StatementReader
}

// DefaultNativeMetricsConfig 业务作用：为整份原生方法目录设置独立的序列和固定标签域预算。
// 参数说明: 无。
// 返回：目录最多100000展开序列，每族最多100000组合和1MiB标签值；不安装采集任务或创建SQL资源。
func DefaultNativeMetricsConfig() NativeMetricsConfig {
	return NativeMetricsConfig{
		CatalogLimits: metrics.DefaultLimits(),
		DomainLimits:  metrics.DefaultLabelDomainLimits(),
	}
}

// NativeMetrics 业务作用：把原client各方法的原生窗口历史绑定为固定域中立指标源，不混入逻辑调用或未提供的流指标。
// 参数说明：
// - config：整目录序列、族数量与每族标签域的完整正预算，不能通过省略零值样本满足不足预算。
// 返回：只读原生指标源；每方法八族、十三结构样本和六十四展开序列，空目录合法，不取得Source权限。
func (c *Client) NativeMetrics(config NativeMetricsConfig) (*NativeMetricsSource, error) {
	reader, err := c.NativeReader()
	if err != nil {
		return nil, err
	}
	catalog, err := metrics.NewCatalog(nil, config.CatalogLimits)
	if err != nil {
		return nil, err
	}
	if config.DomainLimits.MaxCombinations < 1 || config.DomainLimits.MaxCombinations > metrics.MaxMetricSeries || config.DomainLimits.MaxLabelBytes < 1 || config.DomainLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	if len(reader.state.methods) > config.CatalogLimits.MaxSeries/64 {
		// 完整原目录与固定终态共同定义出口，不能以缺失方法、零值族或直方图桶缩减预算。
		return nil, metrics.ErrCapacity
	}
	state := &nativeMetricsState{
		methods: make([]nativeMetricsMethod, len(reader.state.methods)),
	}
	domains := make(map[string][][]string)
	for index, method := range reader.state.methods {
		description, err := method.method.Description()
		if err != nil {
			return nil, err
		}
		// 指标标签只保存受信身份，模板正文不进入采集状态或目录。
		description.SQLTemplate = ""
		state.methods[index] = nativeMetricsMethod{
			description: description,
			reader:      method.reader,
		}
		for _, sample := range nativeMetricSamples(description, sqlite.StatementStatistics{}) {
			values := make([]string, len(sample.Labels))
			for index, label := range sample.Labels {
				values[index] = label.Value
			}
			domains[sample.Name] = append(domains[sample.Name], values)
		}
	}
	families := make([]metrics.FamilyConfig, 0, 8)
	for _, descriptor := range nativeMetricDescriptors() {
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
			Descriptor:   descriptor,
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
	state.catalog = *catalog
	return &NativeMetricsSource{state: state}, nil
}

// Catalog 业务作用：交付原生指标完整固定合同的独立公开句柄，不改绑原采集状态。
// 参数说明: 无。
// 返回：带固定标签域、分桶和完整序列预算的目录；零值源拒绝，公开目录重赋值不影响后续采集。
func (s *NativeMetricsSource) Catalog() (*metrics.Catalog, error) {
	if s == nil || s.state == nil {
		return nil, ErrInvalid
	}
	catalog := s.state.catalog
	return &catalog, nil
}

// Snapshot 业务作用：读取原固定Native历史并发布整份中立快照，原生成功不提升为方法交付或事务提交证明。
// 参数说明：
// - ctx：本次纯读取与校验的取消预算，不能重绑已捕获的原指标源。
// - limits：整份样本累计标签值字节预算，独立于目录和文本预算。
// 返回：独立完整快照，各方法内部自洽、跨方法非原子；取消、容量、读取或gauge精度不足均返回nil，不交付前缀。
func (s *NativeMetricsSource) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if s == nil || s.state == nil || ctx == nil {
		return nil, ErrInvalid
	}
	if limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	state := s.state
	samples := make([]metrics.Sample, 0, len(state.methods)*13)
	for _, method := range state.methods {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		statistics, err := method.reader.Snapshot()
		if err != nil {
			return nil, err
		}
		if statistics.Open > 1<<53 {
			// 中立gauge使用float64，超出统一精确整数范围必须拒绝整份快照，不能静默舍入原生在途。
			return nil, ErrNativeMetricPrecision
		}
		samples = append(samples, nativeMetricSamples(method.description, statistics)...)
	}
	return state.catalog.FreezeSnapshot(ctx, samples, limits)
}

// Prometheus 业务作用：通过同一中立快照与公共编码器交付有界原生指标文本，不安装HTTP或后台采集。
// 参数说明：
// - ctx：读取、完整快照校验和文本编码共用的取消预算。
// - snapshotLimits：完整样本累计标签值预算。
// - textLimits：独立文本字节预算，容量不足不交付部分族或前缀。
// 返回：完整Prometheus文本；计数保留uint64，失败返回nil，内容不含SQL、参数、路径或宿主错误。
func (s *NativeMetricsSource) Prometheus(ctx context.Context, snapshotLimits metrics.SnapshotLimits, textLimits metrics.PrometheusLimits) ([]byte, error) {
	snapshot, err := s.Snapshot(ctx, snapshotLimits)
	if err != nil {
		return nil, err
	}
	return snapshot.Prometheus(ctx, textLimits)
}

// nativeMetricDescriptors 业务作用：声明原生短窗口专用固定指标族，不借用完整驱动或逻辑方法的耗时语义。
// 参数说明: 无。
// 返回：八族独立定义，三状态直方图使用原Native固定有限上界，标签只来自受信目录和固定枚举。
func nativeMetricDescriptors() []metrics.Descriptor {
	labels := []string{"method", "driver", "datasource", "operation"}
	descriptors := []metrics.Descriptor{{
		Name:       "namapper_sqlite_native_statements_total",
		Help:       "SQLite native statement windows completed by fixed outcome.",
		Unit:       "statements",
		Kind:       metrics.Counter,
		LabelNames: append(append([]string(nil), labels...), "outcome"),
	}, {
		Name:            "namapper_sqlite_native_duration_seconds",
		Help:            "SQLite native prepare through cleanup duration, excluding outer mapping and logs.",
		Unit:            "seconds",
		Kind:            metrics.Histogram,
		LabelNames:      append(append([]string(nil), labels...), "status"),
		HistogramBounds: nativeMetricBounds(),
	}, {
		Name:       "namapper_sqlite_native_in_flight",
		Help:       "SQLite native statement windows currently in flight.",
		Unit:       "statements",
		Kind:       metrics.Gauge,
		LabelNames: labels,
	}}
	for _, item := range [...]struct {
		name string
		help string
	}{
		{
			name: "rows",
			help: "Rows fully returned by successful native windows, independent of mapper delivery.",
		},
		{
			name: "direct_changes",
			help: "Direct changes from successful native windows, independent of transaction commit.",
		},
		{
			name: "total_changes",
			help: "Total changes from successful native windows, including triggers and cascades.",
		},
		{
			name: "skipped",
			help: "Native windows skipped by observation capacity without suppressing business execution.",
		},
		{
			name: "slow",
			help: "Completed native windows at or above the frozen method threshold, independent of delivery or commit.",
		},
	} {
		descriptors = append(descriptors, metrics.Descriptor{
			Name:       "namapper_sqlite_native_" + item.name + "_total",
			Help:       item.help,
			Kind:       metrics.Counter,
			LabelNames: append([]string(nil), labels...),
		})
	}
	return descriptors
}

// nativeMetricBounds 业务作用：把原Native固定纳秒上界转换为中立秒单位，不接受动态桶配置。
// 参数说明: 无。
// 返回：独立升序有限秒上界，最后无限桶由直方图样本保留。
func nativeMetricBounds() []float64 {
	values := sqlite.StatementLatencyBounds()
	result := make([]float64, len(values))
	for index, value := range values {
		result[index] = value.Seconds()
	}
	return result
}

// nativeMetricSamples 业务作用：按静态方法生成完整原生样本形状及当前事实，保留完整整数与非累计桶。
// 参数说明：
// - method：已冻结且不含模板正文的受信方法标签。
// - stats：同一原生方法单元的内部自洽快照；构造目录时零值仅用于枚举形状，不记录事件。
// 返回：十三个独立样本候选，gauge由调用方先核对统一精确整数范围，再由原目录审计完整域与容量。
func nativeMetricSamples(method core.MapperMethodConfig, stats sqlite.StatementStatistics) []metrics.Sample {
	labels := []metrics.Label{{
		Name:  "method",
		Value: method.Method,
	}, {
		Name:  "driver",
		Value: method.Driver,
	}, {
		Name:  "datasource",
		Value: method.Datasource,
	}, {
		Name:  "operation",
		Value: method.Operation,
	}}
	samples := make([]metrics.Sample, 0, 13)
	for index, outcome := range [...]string{"ok", "error", "cancelled", "panic"} {
		extra := metrics.Label{
			Name:  "outcome",
			Value: outcome,
		}
		samples = append(samples, metrics.Sample{
			Name:      "namapper_sqlite_native_statements_total",
			Kind:      metrics.Counter,
			Labels:    append(append([]metrics.Label(nil), labels...), extra),
			Counter:   stats.Completed[index],
			Saturated: stats.Saturated,
		})
	}
	for index, status := range [...]string{"success", "failure", "cancelled"} {
		duration := stats.Durations[index]
		extra := metrics.Label{
			Name:  "status",
			Value: status,
		}
		samples = append(samples, metrics.Sample{
			Name:   "namapper_sqlite_native_duration_seconds",
			Kind:   metrics.Histogram,
			Labels: append(append([]metrics.Label(nil), labels...), extra),
			Histogram: &metrics.HistogramValue{
				Bounds:    nativeMetricBounds(),
				Buckets:   append([]uint64(nil), duration.Buckets[:]...),
				Count:     duration.Count,
				Sum:       float64(duration.Nanoseconds) / 1e9,
				Saturated: duration.Saturated,
			},
			Saturated: duration.Saturated,
		})
	}
	samples = append(samples, metrics.Sample{
		Name:   "namapper_sqlite_native_in_flight",
		Kind:   metrics.Gauge,
		Labels: append([]metrics.Label(nil), labels...),
		Gauge:  float64(stats.Open),
	})
	for _, item := range [...]struct {
		name      string
		value     uint64
		saturated bool
	}{
		{
			name:      "rows",
			value:     stats.Rows,
			saturated: stats.Saturated,
		},
		{
			name:      "direct_changes",
			value:     stats.DirectChanges,
			saturated: stats.Saturated,
		},
		{
			name:      "total_changes",
			value:     stats.TotalChanges,
			saturated: stats.Saturated,
		},
		{
			name:      "skipped",
			value:     stats.Skipped,
			saturated: stats.SkippedSaturated,
		},
		{
			name:      "slow",
			value:     stats.Slow,
			saturated: stats.Saturated,
		},
	} {
		samples = append(samples, metrics.Sample{
			Name:      "namapper_sqlite_native_" + item.name + "_total",
			Kind:      metrics.Counter,
			Labels:    append([]metrics.Label(nil), labels...),
			Counter:   item.value,
			Saturated: item.saturated,
		})
	}
	return samples
}

// String 业务作用：默认原生指标源展示不展开受信标签或采集历史。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s NativeMetricsSource) String() string {
	return "namappersqlite.NativeMetricsSource"
}

// GoString 业务作用：详细格式化同样保持原观察与目录材料私有。
// 参数说明: 无。
// 返回：固定摘要。
func (s NativeMetricsSource) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构化日志不自动读取指标样本或展开目录标签。
// 参数说明: 无。
// 返回：固定摘要。
func (s NativeMetricsSource) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
