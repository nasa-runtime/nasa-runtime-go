package nafka

import (
	"context"
	"errors"
	"math"
	"slices"

	metrics "nasa/nametrics-core"
)

const (
	schemaLookupCacheHit = iota
	schemaLookupNegativeCacheHit
	schemaLookupFetched
	schemaLookupFetchedMissing
	schemaLookupFetchFailed
	schemaLookupCancelled
	schemaLookupOutcomeCount
)

const (
	schemaControlCompatibility = iota
	schemaControlRegister
	schemaControlOperationCount
)

const (
	schemaControlSuccess = iota
	schemaControlRejected
	schemaControlTransport
	schemaControlRemoteStatus
	schemaControlInvalidResponse
	schemaControlCancelled
	schemaControlOutcomeCount
)

const (
	schemaLookupsMetric       = "nafka_schema_lookups_total"
	schemaEntriesMetric       = "nafka_schema_cache_entries"
	schemaCapacityMetric      = "nafka_schema_cache_capacity"
	schemaControlMetric       = "nafka_schema_control_requests_total"
	schemaRegistryMetricCount = schemaLookupOutcomeCount + schemaControlOperationCount*schemaControlOutcomeCount + 2
)

var schemaLookupLabels = [schemaLookupOutcomeCount]string{
	schemaLookupCacheHit:         "cache_hit",
	schemaLookupNegativeCacheHit: "negative_cache_hit",
	schemaLookupFetched:          "fetched",
	schemaLookupFetchedMissing:   "fetched_missing",
	schemaLookupFetchFailed:      "fetch_failed",
	schemaLookupCancelled:        "cancelled",
}

var schemaControlLabels = [schemaControlOutcomeCount]string{
	schemaControlSuccess:         "success",
	schemaControlRejected:        "rejected",
	schemaControlTransport:       "transport",
	schemaControlRemoteStatus:    "remote_status",
	schemaControlInvalidResponse: "invalid_response",
	schemaControlCancelled:       "cancelled",
}

var schemaOperationLabels = [schemaControlOperationCount]string{
	schemaControlCompatibility: "compatibility",
	schemaControlRegister:      "register",
}

// SchemaLookupCount 保存一种固定查询结局的累计调用次数。
type SchemaLookupCount struct {
	Outcome string
	Lookups uint64
}

// SchemaControlCount 保存一种控制操作与结局组合的累计调用次数。
type SchemaControlCount struct {
	Operation string
	Outcome   string
	Requests  uint64
}

// SchemaRegistrySnapshot 是客户端的固定结局、正负缓存占用及配置容量。
type SchemaRegistrySnapshot struct {
	Lookups         []SchemaLookupCount
	CachedEntries   uint64
	CacheCapacity   uint64
	ControlRequests []SchemaControlCount
}

type schemaRegistryCounts struct {
	lookups [schemaLookupOutcomeCount]uint64
	control [schemaControlOperationCount][schemaControlOutcomeCount]uint64
}

// MetricsSnapshot 业务作用：读取客户端累计查询、控制操作和缓存事实，缓存占用包括正负条目。
// 参数说明: 无。
// 返回：独立的非零结局、有界缓存占用与容量。读取不清零，关闭后的累计结局仍可读取。
func (r *ConfluentSchemaRegistry) MetricsSnapshot() SchemaRegistrySnapshot {
	counts, entries, capacity := r.schemaMetricValues()
	snapshot := SchemaRegistrySnapshot{
		CachedEntries: entries,
		CacheCapacity: capacity,
	}
	for index, count := range counts.lookups {
		if count != 0 {
			snapshot.Lookups = append(snapshot.Lookups, SchemaLookupCount{
				Outcome: schemaLookupLabels[index],
				Lookups: count,
			})
		}
	}
	for operation, outcomes := range counts.control {
		for outcome, count := range outcomes {
			if count != 0 {
				snapshot.ControlRequests = append(snapshot.ControlRequests, SchemaControlCount{
					Operation: schemaOperationLabels[operation],
					Outcome:   schemaControlLabels[outcome],
					Requests:  count,
				})
			}
		}
	}
	return snapshot
}

// schemaMetricValues 业务作用：从同一客户端读取固定计数与当前占用，避免抓取与轮次发布并发时出现数据竞争。
// 参数说明: 无。
// 返回：独立的累计数组、占用和容量。未构造的客户端返回零值。
func (r *ConfluentSchemaRegistry) schemaMetricValues() (schemaRegistryCounts, uint64, uint64) {
	if r == nil || r.client == nil {
		return schemaRegistryCounts{}, 0, 0
	}
	s := &r.lookups
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.metrics, uint64(len(s.entries)), uint64(s.capacity)
}

// recordSchemaControl 业务作用：归并兼容性或注册的最终返回值，远端正文、状态码及业务身份不进入标签。
// 参数说明：
// - operation：本包固定的控制操作。
// - err：此次调用交付的完整错误。
// 返回：无返回值。一次调用只累计一个结果，远端兼容性为 false 仍表示成功应答。
func (r *ConfluentSchemaRegistry) recordSchemaControl(operation int, err error) {
	if r == nil || r.client == nil {
		return
	}
	var outcome int
	switch {
	case err == nil:
		outcome = schemaControlSuccess
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		outcome = schemaControlCancelled
	case errors.Is(err, ErrSchemaRegistryTransport):
		outcome = schemaControlTransport
	case errors.Is(err, ErrSchemaRegistryStatus):
		outcome = schemaControlRemoteStatus
	case errors.Is(err, ErrSchemaRegistryResponse), errors.Is(err, ErrSchemaRegistrySize), errors.Is(err, ErrSchemaID):
		outcome = schemaControlInvalidResponse
	default:
		outcome = schemaControlRejected
	}
	s := &r.lookups
	s.mu.Lock()
	count := &s.metrics.control[operation][outcome]
	*count = addSchemaCount(*count, 1)
	s.mu.Unlock()
}

// addSchemaCount 业务作用：累加单客户端或聚合计数时维持累计指标单调。
// 参数说明：
// - total：已有累计值。
// - amount：本次需要保留的新累计量。
// 返回：累加的精确值，超过 uint64 范围时保持最大值。
func addSchemaCount(total, amount uint64) uint64 {
	return total + min(amount, math.MaxUint64-total)
}

// SchemaRegistryMetricsReader 为多个显式选择的客户端提供一个共享指标目录。
type SchemaRegistryMetricsReader struct {
	clients []*ConfluentSchemaRegistry
	catalog *metrics.Catalog
}

// NewSchemaRegistryMetricsReader 业务作用：将多个 Registry 客户端绑定到同一进程级指标源，避免同名指标重复登记。
// 参数说明：
// - clients：应用持有且互不重复的 Registry 客户端。空列表报告零缓存占用和容量。
// 返回：可交给 nametrics-core 或 nametrics-http 的固定目录读者。无效或重复客户端拒绝，读者不管理客户端启停。
func NewSchemaRegistryMetricsReader(clients ...*ConfluentSchemaRegistry) (*SchemaRegistryMetricsReader, error) {
	seen := make(map[*ConfluentSchemaRegistry]struct{}, len(clients))
	for _, client := range clients {
		if client == nil || client.client == nil {
			return nil, metrics.ErrInvalid
		}
		if _, exists := seen[client]; exists {
			return nil, metrics.ErrConflict
		}
		seen[client] = struct{}{}
	}
	catalog, err := newSchemaMetricsCatalog()
	if err != nil {
		return nil, err
	}
	return &SchemaRegistryMetricsReader{
		clients: slices.Clone(clients),
		catalog: catalog,
	}, nil
}

// Catalog 业务作用：提供指标目录的原身份，用于宿主的指标族与标签域审计。
// 参数说明: 无。
// 返回：固定目录的独立句柄。未构造的指标读者拒绝采集。
func (r *SchemaRegistryMetricsReader) Catalog() (*metrics.Catalog, error) {
	if r == nil || r.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	catalog := *r.catalog
	return &catalog, nil
}

// Snapshot 业务作用：聚合全部原客户端的固定事实，为中立指标抓取交付一份完整快照。
// 参数说明：
// - ctx：本轮只读采集期限。
// - limits：本轮全量标签值预算。
// 返回：非零查询及控制计数、缓存占用和容量。调用不访问 Registry，取消或预算不足不返回部分结果。
func (r *SchemaRegistryMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if ctx == nil || r == nil || r.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	var totals schemaRegistryCounts
	var entries, capacity uint64
	for _, client := range r.clients {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		counts, cached, limit := client.schemaMetricValues()
		entries = addSchemaCount(entries, cached)
		capacity = addSchemaCount(capacity, limit)
		for index, count := range counts.lookups {
			totals.lookups[index] = addSchemaCount(totals.lookups[index], count)
		}
		for operation, outcomes := range counts.control {
			for outcome, count := range outcomes {
				totals.control[operation][outcome] = addSchemaCount(totals.control[operation][outcome], count)
			}
		}
	}
	return r.catalog.FreezeSnapshot(ctx, schemaMetricSamples(totals, entries, capacity), limits)
}

// newSchemaMetricsCatalog 业务作用：冻结和运行期样本共用的完整封闭标签域与指标名。
// 参数说明: 无。
// 返回：固定四族共二十个许可序列，无法形成完整目录时返回错误。
func newSchemaMetricsCatalog() (*metrics.Catalog, error) {
	type metricShape struct {
		descriptor metrics.Descriptor
		values     [][]string
	}
	lookups := make([][]string, 0, len(schemaLookupLabels))
	for _, outcome := range schemaLookupLabels {
		lookups = append(lookups, []string{outcome})
	}
	control := make([][]string, 0, schemaControlOperationCount*schemaControlOutcomeCount)
	for _, operation := range schemaOperationLabels {
		for _, outcome := range schemaControlLabels {
			control = append(control, []string{operation, outcome})
		}
	}
	shapes := []metricShape{
		{
			descriptor: metrics.Descriptor{
				Name:       schemaLookupsMetric,
				Kind:       metrics.Counter,
				Help:       "Schema Registry 按缓存、拉取与取消结局分类的累计查询次数。",
				LabelNames: []string{"outcome"},
			},
			values: lookups,
		},
		{
			descriptor: metrics.Descriptor{
				Name: schemaEntriesMetric,
				Kind: metrics.Gauge,
				Help: "Schema Registry 正负缓存合计占用的条目数。",
			},
			values: [][]string{nil},
		},
		{
			descriptor: metrics.Descriptor{
				Name: schemaCapacityMetric,
				Kind: metrics.Gauge,
				Help: "已登记 Schema Registry 客户端的缓存配置条目上限总和。",
			},
			values: [][]string{nil},
		},
		{
			descriptor: metrics.Descriptor{
				Name:       schemaControlMetric,
				Kind:       metrics.Counter,
				Help:       "Schema Registry 兼容性检查与注册按封闭结局分类的累计请求数。",
				LabelNames: []string{"operation", "outcome"},
			},
			values: control,
		},
	}
	families := make([]metrics.FamilyConfig, 0, len(shapes))
	for _, shape := range shapes {
		domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
			LabelNames: shape.descriptor.LabelNames,
			Values:     shape.values,
			Limits:     metrics.DefaultLabelDomainLimits(),
		})
		if err != nil {
			return nil, err
		}
		families = append(families, metrics.FamilyConfig{
			Descriptor:   shape.descriptor,
			MaxLabelSets: uint64(len(shape.values)),
			Domain:       domain,
		})
	}
	return metrics.NewCatalog(families, metrics.DefaultLimits())
}

// schemaMetricSamples 业务作用：按固定目录展开各项 Registry 观测，避免动态 ID、地址或 subject 形成时间序列。
// 参数说明：
// - counts：多个客户端的累计查询和控制事实。
// - entries：缓存总占用。
// - capacity：缓存上限总和。
// 返回：两项容量样本和非零计数，计数保留完整 uint64。
func schemaMetricSamples(counts schemaRegistryCounts, entries, capacity uint64) []metrics.Sample {
	samples := make([]metrics.Sample, 0, schemaRegistryMetricCount)
	samples = append(samples,
		metrics.Sample{
			Name:  schemaEntriesMetric,
			Kind:  metrics.Gauge,
			Gauge: float64(entries),
		},
		metrics.Sample{
			Name:  schemaCapacityMetric,
			Kind:  metrics.Gauge,
			Gauge: float64(capacity),
		},
	)
	for index, count := range counts.lookups {
		if count != 0 {
			samples = append(samples, metrics.Sample{
				Name: schemaLookupsMetric,
				Kind: metrics.Counter,
				Labels: []metrics.Label{{
					Name:  "outcome",
					Value: schemaLookupLabels[index],
				}},
				Counter: count,
			})
		}
	}
	for operation, outcomes := range counts.control {
		for outcome, count := range outcomes {
			if count != 0 {
				samples = append(samples, metrics.Sample{
					Name: schemaControlMetric,
					Kind: metrics.Counter,
					Labels: []metrics.Label{
						{
							Name:  "operation",
							Value: schemaOperationLabels[operation],
						},
						{
							Name:  "outcome",
							Value: schemaControlLabels[outcome],
						},
					},
					Counter: count,
				})
			}
		}
	}
	return samples
}
