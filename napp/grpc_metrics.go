package napp

import (
	"context"
	"slices"

	"nasa/nagrpc"
	metrics "nasa/nametrics-core"
)

const (
	grpcServing                   = "napp_grpc_serving"
	grpcConnectionsActive         = "napp_grpc_connections_active"
	grpcConnectionsAccepted       = "napp_grpc_connections_accepted_total"
	grpcAcceptFailuresTotal       = "napp_grpc_accept_failures_total"
	grpcAcceptConsecutiveFailures = "napp_grpc_accept_consecutive_failures"
	grpcAcceptStallSeconds        = "napp_grpc_accept_stall_seconds"
	grpcTLSCertificateExpiry      = "napp_grpc_tls_certificate_expiry_timestamp_seconds"
	grpcRPCsActive                = "napp_grpc_rpcs_active"
	grpcRPCsStarted               = "napp_grpc_rpcs_started_total"
	grpcRPCsRejected              = "napp_grpc_rpcs_rejected_total"
	grpcRPCsCompleted             = "napp_grpc_rpcs_completed_total"
	maxGRPCMetricSeries           = 20_000
)

type grpcMetricsReader struct {
	owner      *serviceGRPC
	catalog    *metrics.Catalog
	methods    []nagrpc.RPCMethod
	rejections []string
}

// prepareGRPCMetrics 业务作用：从本代已封口的服务目录一次登记受管 gRPC 的统一指标来源。
// 参数说明：
// - ctx：应用当前准备期限。
// - scope：本监听组件所属的应用登记范围。
// 返回：完整目录及序列预算通过后才发布。失败时本监听不会绑定端口。
func (h *serviceGRPC) prepareGRPCMetrics(ctx context.Context, scope *Scope) error {
	methods, err := h.plan.RPCMethods()
	if err != nil {
		return err
	}
	rejections, outcomes := nagrpc.RPCMetricLabelDomains()
	catalog, err := newGRPCMetricCatalog(methods, rejections, outcomes, h.usesTLS)
	if err != nil {
		return err
	}
	scope.gate.mu.RLock()
	defer scope.gate.mu.RUnlock()
	// 必须在原启动资格仍有效时发布全部声明，停止后不能留下一个新来源。
	if scope.gate.closed || ctx.Err() != nil {
		return ErrClosed
	}
	scope.directory.mu.Lock()
	defer scope.directory.mu.Unlock()
	if scope.directory.grpcMetrics != nil {
		return metrics.ErrConflict
	}
	scope.directory.grpcMetrics = &grpcMetricsReader{
		owner:      h,
		catalog:    catalog,
		methods:    methods,
		rejections: rejections,
	}
	return nil
}

// newGRPCMetricCatalog 业务作用：原子预算监听和每个生成方法的全部公开标签组合。
// 参数说明：
// - methods：本代实际注册、按规范路径排序的方法身份。
// - rejections：解码前拒绝的固定值域。
// - outcomes：调用完成的固定值域。
// - tlsEnabled：是否能产生证书真实到期时间。
// 返回：最多 20000 条展开序列的已冻结目录。任何预算或命名冲突都拒绝整批。
func newGRPCMetricCatalog(methods []nagrpc.RPCMethod, rejections, outcomes []string, tlsEnabled bool) (*metrics.Catalog, error) {
	base := []metrics.Descriptor{
		{
			Name: grpcServing,
			Help: "原 gRPC 监听是否处于运行状态。",
			Kind: metrics.Gauge,
		},
		{
			Name: grpcConnectionsActive,
			Help: "当前受管 gRPC 连接数。",
			Kind: metrics.Gauge,
		},
		{
			Name: grpcConnectionsAccepted,
			Help: "原 gRPC 监听累计接纳连接数。",
			Kind: metrics.Counter,
		},
		{
			Name: grpcAcceptFailuresTotal,
			Help: "原 gRPC 监听实际接流错误累计数。",
			Kind: metrics.Counter,
		},
		{
			Name: grpcAcceptConsecutiveFailures,
			Help: "上次成功接流以来的连续失败数。",
			Kind: metrics.Gauge,
		},
		{
			Name: grpcAcceptStallSeconds,
			Help: "当前连续接流停滞持续的秒数。",
			Kind: metrics.Gauge,
		},
	}
	if tlsEnabled {
		base = append(base, metrics.Descriptor{
			Name: grpcTLSCertificateExpiry,
			Help: "原 gRPC 监听当前发布证书链的最早 Unix 到期时间。",
			Kind: metrics.Gauge,
		})
	}
	perMethod := 2 + len(rejections) + len(outcomes)
	if len(methods) == 0 || len(methods) > (maxGRPCMetricSeries-len(base))/perMethod {
		return nil, metrics.ErrCapacity
	}
	domainLimits := metrics.LabelDomainLimits{
		MaxCombinations: maxGRPCMetricSeries,
		MaxLabelBytes:   metrics.MaxSnapshotLabelBytes,
	}
	unlabelled, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		Values: [][]string{{}},
		Limits: domainLimits,
	})
	if err != nil {
		return nil, err
	}
	families := make([]metrics.FamilyConfig, 0, len(base)+4)
	for _, descriptor := range base {
		families = append(families, metrics.FamilyConfig{
			Descriptor:   descriptor,
			Domain:       unlabelled,
			MaxLabelSets: 1,
		})
	}
	labels := []string{"service", "method", "rpc_type"}
	methodValues := make([][]string, 0, len(methods))
	rejectValues := make([][]string, 0, len(methods)*len(rejections))
	completeValues := make([][]string, 0, len(methods)*len(outcomes))
	for _, method := range methods {
		methodValues = append(methodValues, []string{method.Service, method.Method, method.RPCType})
		for _, reason := range rejections {
			rejectValues = append(rejectValues, []string{method.Service, method.Method, method.RPCType, reason})
		}
		for _, outcome := range outcomes {
			completeValues = append(completeValues, []string{method.Service, method.Method, method.RPCType, outcome})
		}
	}
	for _, entry := range []struct {
		name   string
		help   string
		kind   metrics.Kind
		labels []string
		values [][]string
	}{
		{
			name:   grpcRPCsActive,
			help:   "已登记方法当前真实在途的调用数。",
			kind:   metrics.Gauge,
			labels: labels,
			values: methodValues,
		},
		{
			name:   grpcRPCsStarted,
			help:   "已登记方法累计通过解码前准入的调用数。",
			kind:   metrics.Counter,
			labels: labels,
			values: methodValues,
		},
		{
			name:   grpcRPCsRejected,
			help:   "已登记方法按容量、速率和身份分类的解码前拒绝数。",
			kind:   metrics.Counter,
			labels: append(slices.Clone(labels), "reason"),
			values: rejectValues,
		},
		{
			name:   grpcRPCsCompleted,
			help:   "已登记方法按首个调用终态分类的累计完成数。",
			kind:   metrics.Counter,
			labels: append(slices.Clone(labels), "outcome"),
			values: completeValues,
		},
	} {
		domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
			LabelNames: entry.labels,
			Values:     entry.values,
			Limits:     domainLimits,
		})
		if err != nil {
			return nil, err
		}
		families = append(families, metrics.FamilyConfig{
			Descriptor: metrics.Descriptor{
				Name:       entry.name,
				Help:       entry.help,
				Kind:       entry.kind,
				LabelNames: entry.labels,
			},
			Domain:       domain,
			MaxLabelSets: uint64(len(entry.values)),
		})
	}
	return metrics.NewCatalog(families, metrics.Limits{
		MaxFamilies: 11,
		MaxSeries:   maxGRPCMetricSeries,
	})
}

// Catalog 业务作用：交付本代应用预审的原 gRPC 指标目录，统一抓取和推送使用相同声明。
// 参数说明: 无。
// 返回：只读目录的独立句柄。
func (r *grpcMetricsReader) Catalog() (*metrics.Catalog, error) {
	catalog := *r.catalog
	return &catalog, nil
}

// Snapshot 业务作用：读取实际监听器及生成方法的结构化指标，保持已停止监听的最终会计可读。
// 参数说明：
// - ctx：本次统一采集的预算与取消信号。
// - limits：出口冻结的标签字节预算。
// 返回：只使用原目录中存在的样本。未绑定时提供固定零值，采集失败不会交付一部分样本。
func (r *grpcMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	var listener nagrpc.Snapshot
	var views []nagrpc.RPCMethodSnapshot
	if server := r.owner.node.Load(); server != nil {
		var err error
		listener, err = server.Snapshot()
		if err != nil {
			return nil, err
		}
		views, err = server.RPCSnapshot()
		if err != nil {
			return nil, err
		}
	}
	var serving float64
	if listener.Phase == nagrpc.Running {
		serving = 1
	}
	samples := []metrics.Sample{
		{
			Name:  grpcServing,
			Kind:  metrics.Gauge,
			Gauge: serving,
		},
		{
			Name:  grpcConnectionsActive,
			Kind:  metrics.Gauge,
			Gauge: float64(listener.OpenConnections),
		},
		{
			Name:    grpcConnectionsAccepted,
			Kind:    metrics.Counter,
			Counter: listener.ConnectionsAccepted,
		},
		{
			Name:    grpcAcceptFailuresTotal,
			Kind:    metrics.Counter,
			Counter: listener.AcceptFailures,
		},
		{
			Name:  grpcAcceptConsecutiveFailures,
			Kind:  metrics.Gauge,
			Gauge: float64(listener.AcceptFailuresInRow),
		},
		{
			Name:  grpcAcceptStallSeconds,
			Kind:  metrics.Gauge,
			Gauge: listener.AcceptStall.Seconds(),
		},
	}
	if !listener.TLSCertificateExpiry.IsZero() {
		samples = append(samples, metrics.Sample{
			Name:  grpcTLSCertificateExpiry,
			Kind:  metrics.Gauge,
			Gauge: float64(listener.TLSCertificateExpiry.Unix()),
		})
	}
	for index, method := range r.methods {
		var view nagrpc.RPCMethodSnapshot
		if views != nil {
			view = views[index]
		}
		labels := []metrics.Label{
			{
				Name:  "service",
				Value: method.Service,
			},
			{
				Name:  "method",
				Value: method.Method,
			},
			{
				Name:  "rpc_type",
				Value: method.RPCType,
			},
		}
		samples = append(samples,
			metrics.Sample{
				Name:   grpcRPCsActive,
				Kind:   metrics.Gauge,
				Labels: labels,
				Gauge:  float64(view.Active),
			},
			metrics.Sample{
				Name:    grpcRPCsStarted,
				Kind:    metrics.Counter,
				Labels:  labels,
				Counter: view.Started,
			},
		)
		for _, reason := range r.rejections {
			samples = append(samples, metrics.Sample{
				Name: grpcRPCsRejected,
				Kind: metrics.Counter,
				Labels: append(slices.Clone(labels), metrics.Label{
					Name:  "reason",
					Value: reason,
				}),
				Counter: view.Rejected[reason],
			})
		}
		for outcome, count := range view.Completed {
			samples = append(samples, metrics.Sample{
				Name: grpcRPCsCompleted,
				Kind: metrics.Counter,
				Labels: append(slices.Clone(labels), metrics.Label{
					Name:  "outcome",
					Value: outcome,
				}),
				Counter: count,
			})
		}
	}
	return r.catalog.FreezeSnapshot(ctx, samples, limits)
}
