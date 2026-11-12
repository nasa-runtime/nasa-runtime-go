package natx

import (
	"context"
	"errors"
	"time"

	metrics "nasa/nametrics-core"
)

const MaxConnectionWaitMetricSources = 64

var ErrConnectionWaitMetricsInvalid = errors.New("natx: invalid connection wait metrics source")
var ErrConnectionWaitMetricsPrecision = errors.New("natx: connection wait gauge exceeds exact integer range")

type ConnectionWaitMetricsConfig struct {
	Observers     []*ConnectionWaitObserver
	CatalogLimits metrics.Limits
	DomainLimits  metrics.LabelDomainLimits
}

type ConnectionWaitMetricsSource struct {
	state *connectionWaitMetricsState
}

type connectionWaitMetricsState struct {
	sources []connectionWaitMetricSource
	catalog metrics.Catalog
}

type connectionWaitMetricSource struct {
	observer *connectionWaitObserverState
	name     string
	driver   string
}

// DefaultConnectionWaitMetricsConfig 业务作用：为显式固定等待观察目录设置完整序列与标签域预算，不从请求扩展目录。
// 参数说明: 无。
// 返回：采用中立指标默认目录及域预算的独立配置，Observers为空，不登记全局来源或启动采集。
func DefaultConnectionWaitMetricsConfig() ConnectionWaitMetricsConfig {
	return ConnectionWaitMetricsConfig{
		CatalogLimits: metrics.DefaultLimits(),
		DomainLimits:  metrics.DefaultLabelDomainLimits(),
	}
}

// NewConnectionWaitMetricsSource 业务作用：冻结原观察域及完整等待指标身份，按全部固定结果和直方图展开审计容量。
// 参数说明：
// - config：最多64个原观察域，MySQL及pq/pgx来源受支持；目录与域预算均须有效，空目录合法。
// 返回：可直接交给中立Collector的固定Reader，不读取数据库；同driver和datasource标签碰撞、零域或完整预算不足整体拒绝，不合并独立来源或丢弃系列。
func NewConnectionWaitMetricsSource(config ConnectionWaitMetricsConfig) (*ConnectionWaitMetricsSource, error) {
	if len(config.Observers) > MaxConnectionWaitMetricSources {
		return nil, ErrConnectionWaitMetricsInvalid
	}
	initial, err := metrics.NewCatalog(nil, config.CatalogLimits)
	if err != nil {
		return nil, err
	}
	if config.DomainLimits.MaxCombinations < 1 || config.DomainLimits.MaxCombinations > metrics.MaxMetricSeries || config.DomainLimits.MaxLabelBytes < 1 || config.DomainLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	state := &connectionWaitMetricsState{
		sources: make([]connectionWaitMetricSource, 0, len(config.Observers)),
		catalog: *initial,
	}
	seen := make(map[[2]string]struct{}, len(config.Observers))
	for _, observer := range config.Observers {
		if observer == nil || observer.state == nil || observer.state.source == nil || observer.state.source.identity.Generation == 0 {
			return nil, ErrConnectionWaitMetricsInvalid
		}
		identity := observer.state.source.identity
		driver, valid := connectionMetricDriver(identity.Driver)
		if !valid {
			return nil, ErrConnectionWaitMetricsInvalid
		}
		key := [2]string{
			driver,
			identity.Name,
		}
		// 固定协议标签没有进程代际，碰撞必须拒绝，不能把两个原责任或独立观察域的事实暗中合并。
		if _, exists := seen[key]; exists {
			return nil, ErrConnectionWaitMetricsInvalid
		}
		seen[key] = struct{}{}
		state.sources = append(state.sources, connectionWaitMetricSource{
			observer: observer.state,
			name:     identity.Name,
			driver:   driver,
		})
	}
	if len(state.sources) == 0 {
		return &ConnectionWaitMetricsSource{state: state}, nil
	}
	// 五单元各含六counter、三组完整histogram及一个gauge，不以遗漏零值或结果满足更小预算。
	if len(state.sources)*5*(6+3*(len(connectionWaitLatencyBounds)+3)+1) > config.CatalogLimits.MaxSeries {
		return nil, metrics.ErrCapacity
	}
	domains := make(map[string][][]string, 6)
	for _, source := range state.sources {
		samples, err := connectionWaitMetricSamples(source, make([]ConnectionWaitSnapshot, 5))
		if err != nil {
			return nil, err
		}
		for _, sample := range samples {
			values := make([]string, len(sample.Labels))
			for index, label := range sample.Labels {
				values[index] = label.Value
			}
			domains[sample.Name] = append(domains[sample.Name], values)
		}
	}
	families := make([]metrics.FamilyConfig, 0, 6)
	for _, descriptor := range connectionWaitMetricDescriptors() {
		values := domains[descriptor.Name]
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
	return &ConnectionWaitMetricsSource{state: state}, nil
}

// connectionMetricDriver 业务作用：将实际受支持SQL驱动投影到指标与通知共享的固定观测后端，不从来源名、DSN或请求猜测驱动。
// 参数说明：
// - description：原Source构造时读取的实际驱动类型描述。
// 返回：MySQL或PostgreSQL后端标签及true，其它驱动拒绝，不授予SQL或来源资格。
func connectionMetricDriver(description string) (string, bool) {
	switch description {
	case "github.com/go-sql-driver/mysql.MySQLDriver":
		return "mysql", true
	case "github.com/lib/pq.Driver", "github.com/jackc/pgx/v5/stdlib.Driver":
		return "postgresql", true
	default:
		return "", false
	}
}

// connectionWaitMetricDescriptors 业务作用：描述取池与事务槽六个固定族，避免请求、任务或错误扩张指标名称与标签。
// 参数说明: 无。
// 返回：独立中立描述符，耗时使用固定秒桶，拒绝与池诊断由各自独立Reader提供，不在本目录中。
func connectionWaitMetricDescriptors() []metrics.Descriptor {
	result := make([]metrics.Descriptor, 0, 6)
	for _, prefix := range []string{
		"natx_connection_acquire",
		"natx_transaction_slot_wait",
	} {
		labels := []string{
			"datasource",
			"driver",
		}
		if prefix == "natx_connection_acquire" {
			labels = append(labels, "purpose")
		}
		for _, kind := range []metrics.Kind{
			metrics.Counter,
			metrics.Histogram,
			metrics.Gauge,
		} {
			descriptor := metrics.Descriptor{
				Kind:       kind,
				LabelNames: append([]string(nil), labels...),
			}
			switch kind {
			case metrics.Counter:
				descriptor.Name = prefix + "s_total"
				descriptor.Help = "实际连接等待的固定终态完成量。"
				descriptor.LabelNames = append(descriptor.LabelNames, "outcome")
			case metrics.Histogram:
				descriptor.Name = prefix + "_duration_seconds"
				descriptor.Help = "实际连接等待时长，不含后续SQL与日志。"
				descriptor.Unit = "seconds"
				descriptor.LabelNames = append(descriptor.LabelNames, "status")
				descriptor.HistogramBounds = make([]float64, len(connectionWaitLatencyBounds))
				for index, bound := range connectionWaitLatencyBounds {
					descriptor.HistogramBounds[index] = bound.Seconds()
				}
			case metrics.Gauge:
				descriptor.Name = prefix + "_in_flight"
				descriptor.Help = "尚未发布终态的实际连接等待。"
			}
			result = append(result, descriptor)
		}
	}
	return result
}

// connectionWaitMetricSamples 业务作用：从一份原来源固定快照复制全部零值和非零等待样本，不在完成路径分配指标。
// 参数说明：
// - source：构造时冻结的原来源标签及观察域。
// - facts：原观察域按固定顺序交付的五个独立单元。
// 返回：五十个中立样本，counter保持uint64、桶非累积；gauge超出统一精确整数范围时整体拒绝，不静默舍入。
func connectionWaitMetricSamples(source connectionWaitMetricSource, facts []ConnectionWaitSnapshot) ([]metrics.Sample, error) {
	result := make([]metrics.Sample, 0, 50)
	for index, fact := range facts {
		prefix := "natx_connection_acquire"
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
		if index == 4 {
			prefix = "natx_transaction_slot_wait"
		} else {
			base = append(base, metrics.Label{
				Name:  "purpose",
				Value: ConnectionPurpose(index + 1).String(),
			})
		}
		for outcome := ConnectionAcquireOK; outcome <= ConnectionAcquireOther; outcome++ {
			result = append(result, metrics.Sample{
				Name: prefix + "s_total",
				Kind: metrics.Counter,
				Labels: append(append([]metrics.Label(nil), base...), metrics.Label{
					Name:  "outcome",
					Value: outcome.String(),
				}),
				Counter:   fact.Completed[outcome-1],
				Saturated: fact.Saturated,
			})
		}
		for status, label := range []string{
			"success",
			"failure",
			"cancelled",
		} {
			duration := fact.Durations[status]
			bounds := make([]float64, len(connectionWaitLatencyBounds))
			for index, bound := range connectionWaitLatencyBounds {
				bounds[index] = bound.Seconds()
			}
			result = append(result, metrics.Sample{
				Name: prefix + "_duration_seconds",
				Kind: metrics.Histogram,
				Labels: append(append([]metrics.Label(nil), base...), metrics.Label{
					Name:  "status",
					Value: label,
				}),
				Histogram: &metrics.HistogramValue{
					Bounds:    bounds,
					Buckets:   append([]uint64(nil), duration.Buckets[:]...),
					Sum:       float64(duration.Nanoseconds) / float64(time.Second),
					Count:     duration.Count,
					Saturated: duration.Saturated,
				},
				Saturated: duration.Saturated,
			})
		}
		if fact.Open > 1<<53 {
			// 中立gauge使用浮点，超过统一精确整数范围不能把仍在途数量舍入为相邻值。
			return nil, ErrConnectionWaitMetricsPrecision
		}
		result = append(result, metrics.Sample{
			Name:      prefix + "_in_flight",
			Kind:      metrics.Gauge,
			Labels:    append([]metrics.Label(nil), base...),
			Gauge:     float64(fact.Open),
			Saturated: fact.Saturated,
		})
	}
	return result, nil
}

// Catalog 业务作用：交付固定等待指标目录的独立句柄，供Collector或HTTP出口审查原身份。
// 参数说明: 无。
// 返回：同一原目录的值句柄，公开重赋不改变本Reader，零值拒绝，不读取观察值或数据库。
func (s *ConnectionWaitMetricsSource) Catalog() (*metrics.Catalog, error) {
	if s == nil || s.state == nil {
		return nil, ErrConnectionWaitMetricsInvalid
	}
	catalog := s.state.catalog
	return &catalog, nil
}

// Snapshot 业务作用：同步读取冻结原观察目录，完整转换并按固定域冻结中立快照，直接适配Collector。
// 参数说明：
// - ctx：本次纯读取、转换及审计预算，取消不交付部分指标。
// - limits：整批固定标签值预算，不能以截断样本满足较小预算。
// 返回：原目录身份的独立快照，单元内部自洽、跨单元不承诺同时，不执行SQL、调用错误方法或输出日志。
func (s *ConnectionWaitMetricsSource) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if ctx == nil || s == nil || s.state == nil {
		return nil, ErrConnectionWaitMetricsInvalid
	}
	state := s.state
	if limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result := make([]metrics.Sample, 0, len(state.sources)*50)
	for _, source := range state.sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		facts, err := (&ConnectionWaitObserver{state: source.observer}).Snapshot()
		if err != nil {
			return nil, err
		}
		samples, err := connectionWaitMetricSamples(source, facts)
		if err != nil {
			return nil, err
		}
		result = append(result, samples...)
	}
	return state.catalog.FreezeSnapshot(ctx, result, limits)
}

// String 业务作用：格式化等待指标Reader时隐藏来源目录及标签材料。
// 参数说明: 无。
// 返回：固定类型标识，不读取观察值或连接材料。
func (s ConnectionWaitMetricsSource) String() string {
	return "natx.ConnectionWaitMetricsSource"
}

// GoString 业务作用：详细格式化也保持原等待指标目录私有。
// 参数说明: 无。
// 返回：与普通格式化相同的固定类型标识。
func (s ConnectionWaitMetricsSource) GoString() string {
	return s.String()
}
