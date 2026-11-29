package napp

import (
	"context"
	"time"

	metrics "nasa/nametrics-core"
	metricHTTP "nasa/nametrics-http"
)

const (
	metricsInstanceInfo = "napp_instance_info"
	metricsHeartbeat    = "napp_observability_heartbeat_unixtime_seconds"
	metricsScrapes      = "napp_observability_scrapes_total"
	metricsRemoteWrites = "napp_observability_remote_write_total"
)

var (
	metricsScrapeHealthOutcomes = []string{"ok", "unauthorized", "busy", "timeout", "failed"}
	metricsRemoteHealthOutcomes = []string{"ok", "failed", "dropped_oldest", "dropped_shutdown"}
)

type metricsExporterHealth struct {
	owner   *metricsExporterOwner
	catalog *metrics.Catalog
}

// newMetricsExporterHealth 业务作用：预留实例身份、心跳和出口计数的固定目录，供外部平台验证来源状态。
// 参数说明：
// - owner：同一配置代拥有抓取处理器和主动推送活动的原应用组件。
// 返回：内部只读来源，目录预算不足时拒绝声明，不读取网络或其它资源。
func newMetricsExporterHealth(owner *metricsExporterOwner) (*metricsExporterHealth, error) {
	var families []metrics.FamilyConfig
	for _, item := range []struct {
		descriptor metrics.Descriptor
		outcomes   []string
	}{
		{
			descriptor: metrics.Descriptor{
				Name: metricsInstanceInfo,
				Help: "进程实例库存。",
				Kind: metrics.Gauge,
			},
		},
		{
			descriptor: metrics.Descriptor{
				Name: metricsHeartbeat,
				Help: "本进程当前观测心跳时间。",
				Unit: "seconds",
				Kind: metrics.Gauge,
			},
		},
		{
			descriptor: metrics.Descriptor{
				Name:       metricsScrapes,
				Help:       "抓取请求的稳定结果计数。",
				Kind:       metrics.Counter,
				LabelNames: []string{"outcome"},
			},
			outcomes: metricsScrapeHealthOutcomes,
		},
		{
			descriptor: metrics.Descriptor{
				Name:       metricsRemoteWrites,
				Help:       "远程写入批次的稳定结果计数。",
				Kind:       metrics.Counter,
				LabelNames: []string{"outcome"},
			},
			outcomes: metricsRemoteHealthOutcomes,
		},
	} {
		values := [][]string{{}}
		if len(item.outcomes) != 0 {
			values = make([][]string, len(item.outcomes))
			for index, outcome := range item.outcomes {
				values[index] = []string{outcome}
			}
		}
		domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
			LabelNames: item.descriptor.LabelNames,
			Values:     values,
			Limits:     metrics.DefaultLabelDomainLimits(),
		})
		if err != nil {
			return nil, err
		}
		families = append(families, metrics.FamilyConfig{
			Descriptor:   item.descriptor,
			MaxLabelSets: uint64(len(values)),
			Domain:       domain,
		})
	}
	catalog, err := metrics.NewCatalog(families, metrics.DefaultLimits())
	if err != nil {
		return nil, err
	}
	return &metricsExporterHealth{
		owner:   owner,
		catalog: catalog,
	}, nil
}

// Catalog 业务作用：交付出口健康指标的固定目录，参与部署身份和主动投递容量审计。
// 参数说明: 无。
// 返回：原目录的独立句柄，不从当前请求或运行状态扩展标签。
func (h *metricsExporterHealth) Catalog() (*metrics.Catalog, error) {
	catalog := *h.catalog
	return &catalog, nil
}

// Snapshot 业务作用：在同一采集点读取实例存在、当前心跳和两条出口的有限累计状态。
// 参数说明：
// - ctx：当前快照与冻结预算。
// - limits：完整标签字节限制。
// 返回：统一原目录的完整样本。任何出口未配置或未启动时，其累计量为零。
func (h *metricsExporterHealth) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	var scrapes metricHTTP.ScrapeOutcomeStats
	if handler := h.owner.handler.Load(); handler != nil {
		snapshot, err := handler.Snapshot()
		if err != nil {
			return nil, err
		}
		scrapes = snapshot.Outcomes
	}
	var writes metricHTTP.RemoteWriteStats
	if run := h.owner.run.Load(); run != nil {
		if active := run.exporter.Load(); active != nil {
			snapshot, err := active.Snapshot()
			if err != nil {
				return nil, err
			}
			writes = snapshot
		}
	}
	samples := []metrics.Sample{
		{
			Name:  metricsInstanceInfo,
			Kind:  metrics.Gauge,
			Gauge: 1,
		},
		{
			Name:  metricsHeartbeat,
			Kind:  metrics.Gauge,
			Gauge: float64(time.Now().UnixMilli()) / 1000,
		},
	}
	samples = appendMetricsOutcomes(samples, metricsScrapes, metricsScrapeHealthOutcomes,
		[]uint64{scrapes.OK, scrapes.Unauthorized, scrapes.Busy, scrapes.Timeout, scrapes.Failed})
	samples = appendMetricsOutcomes(samples, metricsRemoteWrites, metricsRemoteHealthOutcomes,
		[]uint64{writes.Accepted, writes.Failed, writes.Dropped, writes.Discarded})
	return h.catalog.FreezeSnapshot(ctx, samples, limits)
}

// appendMetricsOutcomes 业务作用：按固定出口标签追加累计结果，不允许动态错误内容扩展标签值。
// 参数说明：
// - samples：正在准备的一次完整快照。
// - name：抓取或推送的固定计数器族。
// - outcomes：与原目录完全一致的结果标签。
// - values：各结果对应的累计事实，顺序同固定标签。
// 返回：含当前结果计数的完整样本列表，最终由原目录统一审计。
func appendMetricsOutcomes(samples []metrics.Sample, name string, outcomes []string, values []uint64) []metrics.Sample {
	for index, outcome := range outcomes {
		samples = append(samples, metrics.Sample{
			Name:    name,
			Kind:    metrics.Counter,
			Counter: values[index],
			Labels: []metrics.Label{{
				Name:  "outcome",
				Value: outcome,
			}},
		})
	}
	return samples
}
