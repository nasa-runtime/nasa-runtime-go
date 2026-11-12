package natx

import (
	"context"

	metrics "nasa/nametrics-core"
)

type ConnectionRejectionMetricsConfig struct {
	Observers     []*ConnectionWaitObserver
	CatalogLimits metrics.Limits
	DomainLimits  metrics.LabelDomainLimits
}

// ConnectionRejectionMetricsSource 仅投影原观察域的固定拒绝族，可与等待或池诊断Reader显式组合。
type ConnectionRejectionMetricsSource struct {
	state *connectionRejectionMetricsState
}

type connectionRejectionMetricsState struct {
	sources []connectionWaitMetricSource
	catalog metrics.Catalog
}

// DefaultConnectionRejectionMetricsConfig 业务作用：为固定来源拒绝族提供完整目录和标签预算，不从请求登记来源。
// 参数说明: 无。
// 返回：默认预算及空观察目录，调用方显式提供最多64个原观察域，不安装指标出口或控制门禁。
func DefaultConnectionRejectionMetricsConfig() ConnectionRejectionMetricsConfig {
	return ConnectionRejectionMetricsConfig{
		CatalogLimits: metrics.DefaultLimits(),
		DomainLimits:  metrics.DefaultLabelDomainLimits(),
	}
}

// NewConnectionRejectionMetricsSource 业务作用：冻结原来源的七原因拒绝目录，使执行前拒绝可独立接入中立Collector。
// 参数说明：
// - config：最多64个原观察域，实际MySQL或pq/pgx来源；目录和域预算必须完整容纳所有零值系列。
// 返回：固定Reader；来源无效、同协议标签碰撞或预算不足时整体拒绝，不合并独立来源、不创建未知请求标签或执行拒绝逻辑。
func NewConnectionRejectionMetricsSource(config ConnectionRejectionMetricsConfig) (*ConnectionRejectionMetricsSource, error) {
	if len(config.Observers) > MaxConnectionWaitMetricSources {
		return nil, ErrConnectionRejectionInvalid
	}
	empty, err := metrics.NewCatalog(nil, config.CatalogLimits)
	if err != nil {
		return nil, err
	}
	if config.DomainLimits.MaxCombinations < 1 || config.DomainLimits.MaxCombinations > metrics.MaxMetricSeries || config.DomainLimits.MaxLabelBytes < 1 || config.DomainLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	state := &connectionRejectionMetricsState{
		sources: make([]connectionWaitMetricSource, 0, len(config.Observers)),
		catalog: *empty,
	}
	seen := make(map[[2]string]bool, len(config.Observers))
	values := make([][]string, 0, len(config.Observers)*ConnectionRejectionCount)
	for _, observer := range config.Observers {
		if observer == nil || observer.state == nil || observer.state.source == nil || observer.state.source.identity.Generation == 0 {
			return nil, ErrConnectionRejectionInvalid
		}
		identity := observer.state.source.identity
		driver, valid := connectionMetricDriver(identity.Driver)
		key := [2]string{
			driver,
			identity.Name,
		}
		if !valid || seen[key] {
			// 标签中不含进程代际或观察域身份，碰撞时不能把两组独立责任暗中合并。
			return nil, ErrConnectionRejectionInvalid
		}
		seen[key] = true
		state.sources = append(state.sources, connectionWaitMetricSource{
			observer: observer.state,
			name:     identity.Name,
			driver:   driver,
		})
		for reason := ConnectionRejectionTxRequired; reason <= ConnectionRejectionTxConnectionBusy; reason++ {
			values = append(values, []string{
				identity.Name,
				driver,
				reason.String(),
			})
		}
	}
	if len(state.sources) == 0 {
		return &ConnectionRejectionMetricsSource{state: state}, nil
	}
	descriptor := metrics.Descriptor{
		Name:       "natx_connection_rejections_total",
		Help:       "SQL执行前固定门禁的拒绝量。",
		Kind:       metrics.Counter,
		LabelNames: []string{"datasource", "driver", "reason"},
	}
	domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		LabelNames: descriptor.LabelNames,
		Values:     values,
		Limits:     config.DomainLimits,
	})
	if err != nil {
		return nil, err
	}
	catalog, err := metrics.NewCatalog([]metrics.FamilyConfig{{
		Descriptor:   descriptor,
		MaxLabelSets: uint64(len(values)),
		Domain:       domain,
	}}, config.CatalogLimits)
	if err != nil {
		return nil, err
	}
	state.catalog = *catalog
	return &ConnectionRejectionMetricsSource{state: state}, nil
}

// Catalog 业务作用：交付原拒绝族目录，供Collector审查固定系列预算及合并同代指标身份。
// 参数说明: 无。
// 返回：独立目录值句柄，零Reader拒绝，公开句柄重赋不改变本Reader或统计域。
func (s *ConnectionRejectionMetricsSource) Catalog() (*metrics.Catalog, error) {
	if s == nil || s.state == nil {
		return nil, ErrConnectionRejectionInvalid
	}
	catalog := s.state.catalog
	return &catalog, nil
}

// Snapshot 业务作用：从冻结原观察目录复制七原因计数并交付中立快照，不在业务拒绝路径分配指标。
// 参数说明：
// - ctx：本次读取与整批冻结的原预算，取消不交付部分值。
// - limits：完整快照标签与系列预算，不通过截断满足较小预算。
// 返回：包含全部零值及饱和事实的独立快照，counter保留uint64；单元内自洽，不访问数据库、控制业务或调用错误方法。
func (s *ConnectionRejectionMetricsSource) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if s == nil || s.state == nil || ctx == nil {
		return nil, ErrConnectionRejectionInvalid
	}
	state := s.state
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	samples := make([]metrics.Sample, 0, len(state.sources)*ConnectionRejectionCount)
	for _, source := range state.sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		facts, err := (&ConnectionWaitObserver{state: source.observer}).Rejections()
		if err != nil {
			return nil, err
		}
		for _, fact := range facts {
			samples = append(samples, metrics.Sample{
				Name: "natx_connection_rejections_total",
				Kind: metrics.Counter,
				Labels: []metrics.Label{
					{
						Name:  "datasource",
						Value: source.name,
					},
					{
						Name:  "driver",
						Value: source.driver,
					},
					{
						Name:  "reason",
						Value: fact.Reason.String(),
					},
				},
				Counter:   fact.Rejected,
				Saturated: fact.Saturated,
			})
		}
	}
	return state.catalog.FreezeSnapshot(ctx, samples, limits)
}

// String 业务作用：避免普通格式化展开拒绝来源目录或统计状态。
// 参数说明: 无。
// 返回：固定Reader类型名。
func (s ConnectionRejectionMetricsSource) String() string {
	return "natx.ConnectionRejectionMetricsSource"
}

// GoString 业务作用：详细格式化保持拒绝指标目录私有。
// 参数说明: 无。
// 返回：固定类型名，不读取计数或标签。
func (s ConnectionRejectionMetricsSource) GoString() string {
	return s.String()
}
