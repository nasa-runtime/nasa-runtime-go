package napp

import (
	"context"
	"sync"

	metrics "nasa/nametrics-core"
)

const HTTPServerMetricsResource = "http_server_metrics"

const (
	webRequestsByProtocol = "napp_web_requests_by_protocol_total"
	webHTTP2InFlight      = "napp_web_http2_requests_in_flight"
	webConnectionsAccept  = "napp_web_connections_accepted_total"
	webConnectionsReject  = "napp_web_connections_rejected_total"
	webConnectionsActive  = "napp_web_connections_active"
	webAcceptErrors       = "napp_web_accept_errors_total"
	webConnectionErrors   = "napp_web_connection_errors_total"
)

var httpServerMetricCatalog = sync.OnceValues(newHTTPServerMetricCatalog)

type httpServerMetricsReader struct {
	counters *httpServerCounters
}

// newHTTPServerMetricCatalog 固定监听运输指标的全部标签和序列上限。
//
// 业务作用：所有出口只暴露 HTTP 协议和物理容量原因，避免把请求、地址或运行对象身份写入指标。
// 参数说明: 无。
// 返回：七个指标族的独立固定目录；任一标签或预算不成立时拒绝创建。
func newHTTPServerMetricCatalog() (*metrics.Catalog, error) {
	protocol, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		LabelNames: []string{"protocol"},
		Values:     [][]string{{"http1"}, {"http2"}},
		Limits:     metrics.DefaultLabelDomainLimits(),
	})
	if err != nil {
		return nil, err
	}
	// 无业务标签的族同样有一组固定取值，以便统一出口追加原部署身份。
	unlabelled, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		Values: [][]string{{}},
		Limits: metrics.DefaultLabelDomainLimits(),
	})
	if err != nil {
		return nil, err
	}
	reason, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		LabelNames: []string{"reason"},
		Values:     [][]string{{"capacity"}},
		Limits:     metrics.DefaultLabelDomainLimits(),
	})
	if err != nil {
		return nil, err
	}
	families := []metrics.FamilyConfig{
		{
			Descriptor: metrics.Descriptor{
				Name:       webRequestsByProtocol,
				Help:       "Web 监听按 HTTP 协议统计的实际入站请求累计数。",
				Kind:       metrics.Counter,
				LabelNames: []string{"protocol"},
			},
			Domain:       protocol,
			MaxLabelSets: 2,
		},
		{
			Descriptor: metrics.Descriptor{
				Name:       webConnectionsReject,
				Help:       "Web 监听在协议解析前因容量拒绝的 TCP 连接累计数。",
				Kind:       metrics.Counter,
				LabelNames: []string{"reason"},
			},
			Domain:       reason,
			MaxLabelSets: 1,
		},
	}
	for _, descriptor := range []metrics.Descriptor{
		{
			Name: webHTTP2InFlight,
			Help: "Web 监听当前仍在处理的 HTTP/2 请求数。",
			Kind: metrics.Gauge,
		},
		{
			Name: webConnectionsAccept,
			Help: "Web 监听已经接收的 TCP 连接累计数。",
			Kind: metrics.Counter,
		},
		{
			Name: webConnectionsActive,
			Help: "Web 监听当前管理的实际 TCP 连接数。",
			Kind: metrics.Gauge,
		},
		{
			Name: webAcceptErrors,
			Help: "Web 监听接入错误累计数。",
			Kind: metrics.Counter,
		},
		{
			Name: webConnectionErrors,
			Help: "Web 监听初始协议判定错误累计数。",
			Kind: metrics.Counter,
		},
	} {
		families = append(families, metrics.FamilyConfig{
			Descriptor:   descriptor,
			Domain:       unlabelled,
			MaxLabelSets: 1,
		})
	}
	return metrics.NewCatalog(families, metrics.Limits{MaxFamilies: 7, MaxSeries: 8})
}

// Catalog 交付监听所使用的统一运输指标目录。
//
// 业务作用：入口与尾批使用相同的族、类型和固定标签预算，不能自行改写观察维度。
// 参数说明: 无。
// 返回：只读目录值，固定声明不可用时返回构造错误。
func (reader httpServerMetricsReader) Catalog() (*metrics.Catalog, error) {
	catalog, err := httpServerMetricCatalog()
	if err != nil {
		return nil, err
	}
	view := *catalog
	return &view, nil
}

// Snapshot 读取当前监听的结构化运输指标。
//
// 业务作用：只读取原进程计数，停止后仍可交付同一来源的最终值，采集无需借用监听器或回调业务。
// 参数说明:
//   - ctx：当前采集上下文，取消时不交付部分结果。
//   - limits：统一出口的固定标签预算。
//
// 返回：原监听已沉淀的八条固定序列及零值，声明、预算或取消失败时拒绝。
func (reader httpServerMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	catalog, err := httpServerMetricCatalog()
	if err != nil {
		return nil, err
	}
	if reader.counters == nil {
		return nil, metrics.ErrInvalid
	}
	v := reader.counters.snapshot()
	samples := []metrics.Sample{
		{
			Name:    webRequestsByProtocol,
			Kind:    metrics.Counter,
			Labels:  []metrics.Label{{Name: "protocol", Value: "http1"}},
			Counter: v.RequestsHTTP1,
		},
		{
			Name:    webRequestsByProtocol,
			Kind:    metrics.Counter,
			Labels:  []metrics.Label{{Name: "protocol", Value: "http2"}},
			Counter: v.RequestsHTTP2,
		},
		{
			Name:  webHTTP2InFlight,
			Kind:  metrics.Gauge,
			Gauge: float64(v.HTTP2RequestsInFlight),
		},
		{
			Name:    webConnectionsAccept,
			Kind:    metrics.Counter,
			Counter: v.ConnectionsAccepted,
		},
		{
			Name:    webConnectionsReject,
			Kind:    metrics.Counter,
			Labels:  []metrics.Label{{Name: "reason", Value: "capacity"}},
			Counter: v.ConnectionsRejected,
		},
		{
			Name:  webConnectionsActive,
			Kind:  metrics.Gauge,
			Gauge: float64(v.ConnectionsActive),
		},
		{
			Name:    webAcceptErrors,
			Kind:    metrics.Counter,
			Counter: v.AcceptErrors,
		},
		{
			Name:    webConnectionErrors,
			Kind:    metrics.Counter,
			Counter: v.ConnectionErrors,
		},
	}
	return catalog.FreezeSnapshot(ctx, samples, limits)
}
