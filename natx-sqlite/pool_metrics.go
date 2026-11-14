package natxsqlite

import (
	"context"
	"errors"
	"log/slog"

	metrics "nasa/nametrics-core"
)

const MaxConnectionPoolMetricSources = 64

var ErrConnectionPoolMetricsInvalid = errors.New("natx-sqlite: invalid connection pool metrics source")
var ErrConnectionPoolMetricsPrecision = errors.New("natx-sqlite: connection pool gauge exceeds exact integer range")

type ConnectionPoolMetricsConfig struct {
	Sources       []DataSource
	CatalogLimits metrics.Limits
	DomainLimits  metrics.LabelDomainLimits
}

type ConnectionPoolMetricsSource struct {
	state *connectionPoolMetricsState
}

type connectionPoolMetricsState struct {
	sources []connectionPoolMetricSource
	catalog metrics.Catalog
}

type connectionPoolMetricSource struct {
	source  *dataSourceState
	name    string
	driver  string
	maximum int
}

// DefaultConnectionPoolMetricsConfig 业务作用：为只读原池诊断设置固定来源与标签预算，不创建轮询或连接。
// 参数说明: 无。
// 返回：来源空目录及中立默认目录和域预算，宿主显式提供实际原Source。
func DefaultConnectionPoolMetricsConfig() ConnectionPoolMetricsConfig {
	return ConnectionPoolMetricsConfig{
		CatalogLimits: metrics.DefaultLimits(),
		DomainLimits:  metrics.DefaultLabelDomainLimits(),
	}
}

// NewConnectionPoolMetricsSource 业务作用：冻结宿主原来源的原SQLite物理池，只在采集时读取当前责任，不把业务容量当作池上限。
// 参数说明：
// - config：最多64个真实已准备DataSource值，driver固定sqlite，关闭后仍可观察原历史，完整目录与标签域预算必须有效。
// 返回：原池诊断Reader；空目录合法，零来源、标签碰撞或完整预算不足整体拒绝，不探测数据库、取得关闭权或建立采样任务。
func NewConnectionPoolMetricsSource(config ConnectionPoolMetricsConfig) (*ConnectionPoolMetricsSource, error) {
	if len(config.Sources) > MaxConnectionPoolMetricSources {
		return nil, ErrConnectionPoolMetricsInvalid
	}
	initial, err := metrics.NewCatalog(nil, config.CatalogLimits)
	if err != nil {
		return nil, err
	}
	if config.DomainLimits.MaxCombinations < 1 || config.DomainLimits.MaxCombinations > metrics.MaxMetricSeries || config.DomainLimits.MaxLabelBytes < 1 || config.DomainLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	state := &connectionPoolMetricsState{
		sources: make([]connectionPoolMetricSource, 0, len(config.Sources)),
		catalog: *initial,
	}
	seen := make(map[[2]string]struct{}, len(config.Sources))
	for _, source := range config.Sources {
		if source.state == nil || source.state.identity.OwnerID == 0 {
			return nil, ErrConnectionPoolMetricsInvalid
		}
		identity := source.state.identity
		driver := "sqlite"
		source.state.mu.Lock()
		prepared, maximum := source.state.prepared, source.state.options.MaxConnections
		source.state.mu.Unlock()
		if !prepared || maximum < 1 || maximum > MaxNativeConnections {
			return nil, ErrConnectionPoolMetricsInvalid
		}
		key := [2]string{
			driver,
			identity.Name,
		}
		// 固定协议没有进程代际标签，重复名称不能把不同来源或两次声明暗中合并成一份池状态。
		if _, exists := seen[key]; exists {
			return nil, ErrConnectionPoolMetricsInvalid
		}
		seen[key] = struct{}{}
		state.sources = append(state.sources, connectionPoolMetricSource{
			source:  source.state,
			name:    identity.Name,
			driver:  driver,
			maximum: maximum,
		})
	}
	if len(state.sources) == 0 {
		return &ConnectionPoolMetricsSource{state: state}, nil
	}
	if len(state.sources)*4 > config.CatalogLimits.MaxSeries {
		// 每池三个状态与原固定物理配置上限必须一起交付，不能省略零值以满足较小预算。
		return nil, metrics.ErrCapacity
	}
	connections, maximum := make([][]string, 0, len(state.sources)*3), make([][]string, 0, len(state.sources))
	for _, source := range state.sources {
		for _, value := range []string{
			"total",
			"idle",
			"in_use",
		} {
			connections = append(connections, []string{
				source.name,
				source.driver,
				value,
			})
		}
		maximum = append(maximum, []string{
			source.name,
			source.driver,
		})
	}
	families := make([]metrics.FamilyConfig, 0, 2)
	for index, descriptor := range connectionPoolMetricDescriptors() {
		values := connections
		if index == 1 {
			values = maximum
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
	catalog, err := metrics.NewCatalog(families, config.CatalogLimits)
	if err != nil {
		return nil, err
	}
	state.catalog = *catalog
	return &ConnectionPoolMetricsSource{state: state}, nil
}

// connectionPoolMetricDescriptors 业务作用：以固定total、idle、in_use及上限描述原物理池状态，不引入请求或错误维度。
// 参数说明: 无。
// 返回：两个独立gauge族描述，不包含等待结果、Source容量或未实现的连接诊断。
func connectionPoolMetricDescriptors() []metrics.Descriptor {
	return []metrics.Descriptor{
		{
			Name: "natx_pool_connections",
			Help: "原SQL连接池的近似当前规模。",
			Kind: metrics.Gauge,
			LabelNames: []string{
				"datasource",
				"driver",
				"state",
			},
		},
		{
			Name: "natx_pool_max_connections",
			Help: "原SQL连接池配置上限，零表示不设上限。",
			Kind: metrics.Gauge,
			LabelNames: []string{
				"datasource",
				"driver",
			},
		},
	}
}

// connectionPoolMetricSamples 业务作用：把一次原物理池快照转换成四个固定gauge，保留非空闲责任与实际配置上限。
// 参数说明：
// - source：构造时已经冻结的实际原池及固定指标身份。
// - stats：同一次原DataSource.Snapshot的Physical和可借用Idle，上限来自原固定MaxConnections。
// 返回：四个独立样本；total小于idle时in_use保持零，负值或超出统一精确整数范围整体拒绝，不舍入。
func connectionPoolMetricSamples(source connectionPoolMetricSource, stats DataSourceSnapshot) ([]metrics.Sample, error) {
	used := stats.Physical - stats.Idle
	if used < 0 {
		used = 0
	}
	base := []metrics.Label{
		{
			Name:  "datasource",
			Value: source.name,
		},
		{
			Name:  "driver",
			Value: source.driver,
		},
	}
	result := make([]metrics.Sample, 0, 4)
	for index, value := range []int{
		stats.Physical,
		stats.Idle,
		used,
		source.maximum,
	} {
		if value < 0 || uint64(value) > 1<<53 {
			// 指标gauge使用浮点，不能把不完整或超精确范围的规模静默转为另一个业务数量。
			return nil, ErrConnectionPoolMetricsPrecision
		}
		sample := metrics.Sample{
			Name:   "natx_pool_connections",
			Kind:   metrics.Gauge,
			Labels: append([]metrics.Label(nil), base...),
			Gauge:  float64(value),
		}
		if index < 3 {
			sample.Labels = append(sample.Labels, metrics.Label{
				Name: "state",
				Value: []string{
					"total",
					"idle",
					"in_use",
				}[index],
			})
		} else {
			sample.Name = "natx_pool_max_connections"
		}
		result = append(result, sample)
	}
	return result, nil
}

// Catalog 业务作用：交付冻结原池目录的独立公开句柄，供统一出口审计固定身份和预算。
// 参数说明: 无。
// 返回：原中立目录的值句柄，修改公开变量不改绑Reader；零值拒绝，不读取池统计。
func (s *ConnectionPoolMetricsSource) Catalog() (*metrics.Catalog, error) {
	if s == nil || s.state == nil {
		return nil, ErrConnectionPoolMetricsInvalid
	}
	catalog := s.state.catalog
	return &catalog, nil
}

// Snapshot 业务作用：在采集方原预算内读取真实原SQLite池状态并交付完整中立快照，不访问数据库网络。
// 参数说明：
// - ctx：本次本地读取、转换及审计的原预算，取消不交付部分池。
// - limits：本批固定标签值的完整复制预算，不通过截断降低占用。
// 返回：原目录的独立快照，单池来自一次原池状态读取、跨池不承诺同时；Source关闭以真实物理退出为准，Reader不取得活动/文件引用或关闭权。
func (s *ConnectionPoolMetricsSource) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if ctx == nil || s == nil || s.state == nil {
		return nil, ErrConnectionPoolMetricsInvalid
	}
	state := s.state
	if limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result := make([]metrics.Sample, 0, len(state.sources)*4)
	for _, source := range state.sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		fact, err := (&DataSource{state: source.source}).Snapshot()
		if err != nil {
			return nil, err
		}
		samples, err := connectionPoolMetricSamples(source, fact)
		if err != nil {
			return nil, err
		}
		result = append(result, samples...)
	}
	return state.catalog.FreezeSnapshot(ctx, result, limits)
}

// String 业务作用：格式化池诊断Reader时隐藏来源目录及内部池引用。
// 参数说明: 无。
// 返回：固定类型标识，不读取池或业务材料。
func (s ConnectionPoolMetricsSource) String() string {
	return "natxsqlite.ConnectionPoolMetricsSource"
}

// GoString 业务作用：详细格式化也保持原来源与池句柄私有。
// 参数说明: 无。
// 返回：与普通格式化相同的固定类型标识。
func (s ConnectionPoolMetricsSource) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构化日志保持原池目录和来源引用私有，不在观察输出时获取资源权限。
// 参数说明: 无。
// 返回：固定类型摘要，不采样池、不展开路径或内部状态。
func (s ConnectionPoolMetricsSource) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
