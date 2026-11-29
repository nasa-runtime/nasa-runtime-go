package naweb

import (
	"context"
	"maps"
	"slices"
	"sync/atomic"

	metrics "nasa/nametrics-core"
)

const (
	cryptoMetricRouteFamily = iota
	cryptoMetricDirectionFamily
	cryptoMetricReplayFamily
	cryptoMetricDurationFamily
)

var cryptoMetricDescriptors = [...]metrics.Descriptor{
	{
		Name:       cryptoMetricRoutes,
		Kind:       metrics.Counter,
		Help:       "受管密码端点最终请求结果计数。",
		LabelNames: []string{"route_id", "outcome"},
	},
	{
		Name:       cryptoMetricCrypto,
		Kind:       metrics.Counter,
		Help:       "已进入密码处理的请求与响应方向结果计数。",
		LabelNames: []string{"route_id", "protocol", "direction", "outcome"},
	},
	{
		Name:       cryptoMetricReplay,
		Kind:       metrics.Counter,
		Help:       "实际重放存储首次、重复和故障结果计数。",
		LabelNames: []string{"route_id", "outcome"},
	},
	{
		Name:            cryptoMetricDuration,
		Kind:            metrics.Histogram,
		Help:            "受管密码端点各固定阶段的实际经过时间。",
		Unit:            "seconds",
		LabelNames:      []string{"route_id", "protocol", "operation"},
		HistogramBounds: cryptoMetricBounds[:],
	},
}

type cryptoMetricCell struct {
	family    int
	values    []string
	counter   *atomic.Uint64
	histogram *cryptoMetricHistogram
}

// ModernCryptoMetricsReader 按固定路由目录提供密码处理的只读统一指标源。
type ModernCryptoMetricsReader struct {
	catalog *metrics.Catalog
	cells   []cryptoMetricCell
}

// CryptoMetricsReader 为已安装的现代及历史密码端点提供统一指标。
type CryptoMetricsReader = ModernCryptoMetricsReader

// ModernCryptoMetrics 业务作用：只从已安装的现代密码路由选择指标，并固定可导出系列的完整范围。
// 参数说明：
// - routeIDs：可选的原规范 METHOD 和路由模板组合，省略时纳入本 handler 全部现代密码路由。
// 返回：独立只读采集源。未知、重复或导出预算不足时拒绝，不影响路由或业务计数。
func (handler *AuthorizedHandler) ModernCryptoMetrics(routeIDs ...string) (*ModernCryptoMetricsReader, error) {
	return handler.cryptoMetricsReader(false, routeIDs)
}

// CryptoMetrics 从实际安装的密码路由选取统一指标。
//
// 业务作用：按相同的固定目录导出现代和历史协议的授权、执行与时延统计。
// 参数说明:
//   - routeIDs：选择的规范方法和模板，省略时包含全部已安装的密码路由。
//
// 返回：成功返回只读采集源；无效范围、重复标识或目录预算不足时返回错误。
func (handler *AuthorizedHandler) CryptoMetrics(routeIDs ...string) (*CryptoMetricsReader, error) {
	return handler.cryptoMetricsReader(true, routeIDs)
}

// cryptoMetricsReader 固定一次同路由目录的全部采样字段。
//
// 业务作用：让读者在安装时确认有限系列，并保持现代专用入口的协议边界。
// 参数说明:
//   - includeLegacy：是否将历史路由加入可选择的范围。
//   - routeIDs：调用方给出的规范方法与模板列表。
//
// 返回：成功返回完整采样目录及只读采集源，非法路由选择或预算失败时返回错误。
func (handler *AuthorizedHandler) cryptoMetricsReader(includeLegacy bool, routeIDs []string) (*CryptoMetricsReader, error) {
	if handler == nil || handler.state == nil {
		return nil, metrics.ErrInvalid
	}
	routes := handler.state.cryptoMetrics
	if len(routeIDs) > len(routes) {
		return nil, metrics.ErrNotFound
	}
	if len(routeIDs) == 0 {
		routeIDs = slices.Sorted(maps.Keys(routes))
		if !includeLegacy {
			routeIDs = slices.DeleteFunc(routeIDs, func(id string) bool {
				return routes[id].protocol != modernCryptoProtocol
			})
		}
	}
	seen := make(map[string]struct{}, len(routeIDs))
	cells := make([]cryptoMetricCell, 0, len(routeIDs)*20)
	for _, id := range routeIDs {
		if _, exists := seen[id]; exists {
			return nil, metrics.ErrConflict
		}
		seen[id] = struct{}{}
		route := routes[id]
		if route == nil || (!includeLegacy && route.protocol != modernCryptoProtocol) {
			return nil, metrics.ErrNotFound
		}
		cells = appendCryptoMetricCells(cells, id, route)
	}
	families := make([]metrics.FamilyConfig, 0, len(cryptoMetricDescriptors))
	for index, descriptor := range cryptoMetricDescriptors {
		var values [][]string
		for _, cell := range cells {
			if cell.family == index {
				values = append(values, cell.values)
			}
		}
		if len(values) == 0 {
			continue
		}
		limits := metrics.DefaultLabelDomainLimits()
		limits.MaxLabelBytes = metrics.MaxSnapshotLabelBytes
		domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
			LabelNames: descriptor.LabelNames,
			Values:     values,
			Limits:     limits,
		})
		if err != nil {
			return nil, err
		}
		families = append(families, metrics.FamilyConfig{
			Descriptor:   descriptor,
			Domain:       domain,
			MaxLabelSets: uint64(len(values)),
		})
	}
	catalog, err := metrics.NewCatalog(families, metrics.DefaultLimits())
	if err != nil {
		return nil, err
	}
	return &CryptoMetricsReader{
		catalog: catalog,
		cells:   cells,
	}, nil
}

// Catalog 业务作用：交付同一指标源的固定标签和系列目录供统一出口审计。
// 参数说明: 无。
// 返回：独立目录句柄；零值拒绝，重赋句柄不改变原读者。
func (reader *ModernCryptoMetricsReader) Catalog() (*metrics.Catalog, error) {
	if reader == nil || reader.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	catalog := *reader.catalog
	return &catalog, nil
}

// Snapshot 业务作用：采集已有密码端点事实并验证同一目录，只复制固定业务标签。
// 参数说明：
// - ctx：本轮采集预算。
// - limits：统一指标快照的累计标签字节上限。
// 返回：完整样本或整批错误。没有观测的时延阶段省略，不触发任何业务或后端请求。
func (reader *ModernCryptoMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if ctx == nil || reader == nil || reader.catalog == nil {
		return nil, metrics.ErrInvalid
	}
	samples := make([]metrics.Sample, 0, len(reader.cells))
	for _, cell := range reader.cells {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		descriptor := cryptoMetricDescriptors[cell.family]
		value := metrics.Sample{
			Name: descriptor.Name,
			Kind: descriptor.Kind,
		}
		if cell.counter != nil {
			value.Counter = cell.counter.Load()
		} else {
			value.Histogram = cell.histogram.snapshot()
			if value.Histogram == nil {
				continue
			}
		}
		value.Labels = make([]metrics.Label, len(descriptor.LabelNames))
		for index, name := range descriptor.LabelNames {
			value.Labels[index] = metrics.Label{
				Name:  name,
				Value: cell.values[index],
			}
		}
		samples = append(samples, value)
	}
	return reader.catalog.FreezeSnapshot(ctx, samples, limits)
}

// appendCryptoMetricCells 业务作用：从真实路由方向和固定阶段枚举全部允许的指标单元。
// 参数说明：
// - cells：本采集源已登记的有限单元。
// - id：固定方法和路由模板。
// - route：真实路由的累积计数与方向声明。
// 返回：仅扩展该静态路由的样本读者，不从正在执行的请求发现标签。
func appendCryptoMetricCells(cells []cryptoMetricCell, id string, route *cryptoRouteMetrics) []cryptoMetricCell {
	for outcome, label := range cryptoMetricOutcomes {
		cells = append(cells, cryptoMetricCell{
			family:  cryptoMetricRouteFamily,
			values:  []string{id, label},
			counter: &route.results[outcome],
		})
		for direction, name := range cryptoMetricDirections {
			if (direction == 0 && !route.request) || (direction == 1 && !route.response) {
				continue
			}
			cells = append(cells, cryptoMetricCell{
				family:  cryptoMetricDirectionFamily,
				values:  []string{id, route.protocol, name, label},
				counter: &route.crypto[direction][outcome],
			})
		}
	}
	if route.protocol == modernCryptoProtocol {
		// 只有具有重放存储的实际路由能报告其结局，历史信封不分配该系列。
		for outcome, label := range cryptoMetricReplayOutcomes {
			cells = append(cells, cryptoMetricCell{
				family:  cryptoMetricReplayFamily,
				values:  []string{id, label},
				counter: &route.replay[outcome],
			})
		}
	}
	for phase, label := range cryptoMetricPhases {
		stage := cryptoMetricPhase(phase)
		if (stage == cryptoMetricDecrypt && !route.request) || (stage == cryptoMetricEncrypt && !route.response) {
			continue
		}
		cells = append(cells, cryptoMetricCell{
			family:    cryptoMetricDurationFamily,
			values:    []string{id, route.protocol, label},
			histogram: &route.durations[phase],
		})
	}
	return cells
}
