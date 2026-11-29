package napp

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"nasa/natelemetry"
)

// TelemetryInitializer 是应用唯一遥测管道的初始化器身份。
const TelemetryInitializer = "telemetry"

const telemetryRuntimeResource = "runtime"

// TelemetryStartupOptions 声明服务缺省名、本应用的指标来源以及可选原 HTTP 传输。
type TelemetryStartupOptions struct {
	ApplicationName string
	// MetricsOwner 显式选定发布 MetricsResource 的业务组件。
	MetricsOwner string
	Transport    http.RoundTripper
}

// Telemetry 提供本应用的只写跨度记录器与固定统计，生命周期仍由应用监管。
type Telemetry struct {
	span    *natelemetry.SpanExporter
	metrics *telemetryMetricWorker
}

// TelemetrySnapshot 汇总两个独立出口的真实记录。
type TelemetrySnapshot struct {
	Spans   natelemetry.SpanExporterSnapshot
	Metrics TelemetryMetricsSnapshot
}

type applicationTelemetryOwner struct {
	app       *Application
	runtime   Telemetry
	transport *http.Transport
}

// Initializer 业务作用：在 Service 启动装配同代遥测及不影响接流的两类就绪观察。
// 参数说明：
// - options：宿主服务缺省名、原指标资源组件及可选借用传输。
// 返回：当前计划的一次性启用入口。配置关闭时直接返回空操作初始化器。
func (p *TelemetryPlan) Initializer(options TelemetryStartupOptions) (Initializer, error) {
	return p.initializer(options, true)
}

// BatchInitializer 业务作用：为有限工作装配同一采样和交付责任，并在本次工作退出后清理。
// 参数说明：
// - options：宿主服务缺省名、原指标资源组件及可选借用传输。
// 返回：供 Batch 安装的一次性初始化器。
func (p *TelemetryPlan) BatchInitializer(options TelemetryStartupOptions) (Initializer, error) {
	return p.initializer(options, false)
}

// initializer 业务作用：冻结当前启动计划和宿主协议，使每次实际应用启动各自拥有运行资源。
// 参数说明：
// - options：当前应用组装者提供的固定输入。
// - service：是否安装 Service 的非关键就绪贡献项。
// 返回：启动、失败回收及依赖范围已定义的初始化器。
func (p *TelemetryPlan) initializer(options TelemetryStartupOptions, service bool) (Initializer, error) {
	if p == nil || p.snapshot == nil || len(options.ApplicationName) > 128 {
		return Initializer{}, ErrTelemetryPlan
	}
	if p.enabled && p.metricEndpoint != "" && options.MetricsOwner != "" && !validNamedStoreSource(options.MetricsOwner) {
		return Initializer{}, ErrTelemetryPlan
	}
	frozen := *p
	kind := OneShotInitializer
	if service && p.enabled {
		kind = HostedInitializer
	}
	return Initializer{
		Name: TelemetryInitializer,
		Kind: kind,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if !frozen.enabled {
				return nil
			}
			return frozen.install(ctx, scope, options, service)
		},
	}, nil
}

// install 业务作用：只在来源、身份和所有固定回收动作准备充分后发布两类遥测出口。
// 参数说明：
// - ctx：当前应用启动预算。
// - scope：当前初始化器的原资源和清理登记权限。
// - options：宿主确切服务缺省、已有指标来源及传输。
// - service：是否发布 Service 的非关键就绪证据。
// 返回：全部已启用的入口按同代安装时成功。部分启动责任走原生命周期回收。
func (p *TelemetryPlan) install(ctx context.Context, scope *Scope, options TelemetryStartupOptions, service bool) error {
	if ctx == nil || !validResourceScope(scope) {
		return ErrTelemetryPlan
	}
	app := scope.directory.application
	started := time.Now()
	identity, err := p.resource(ctx, options.ApplicationName, app.id, started)
	if err != nil {
		return err
	}
	owner := &applicationTelemetryOwner{app: app}
	// 先把排干及传输退役责任交给本应用。后续来源或就绪登记失败也不能遗留后台出口。
	if err := RegisterInitializerCleanup(scope, "telemetry-exporters", owner.close); err != nil {
		return err
	}
	transport := options.Transport
	if transport == nil && (p.spanEndpoint != "" || p.metricEndpoint != "") {
		owner.transport = newTelemetryTransport()
		transport = owner.transport
	}
	config := natelemetry.OTLPHTTPConfig{
		Endpoint:  p.spanEndpoint,
		Encoding:  p.encoding,
		Resource:  identity,
		Transport: transport,
	}
	sink := telemetryLogSink(identity)
	if p.spanEndpoint != "" {
		sink, err = natelemetry.NewOTLPHTTPSpanSink(config)
		if err != nil {
			return err
		}
	}
	if p.metricEndpoint != "" {
		config.Endpoint = p.metricEndpoint
		owner.runtime.metrics, err = p.prepareMetricWorker(ctx, scope, options.MetricsOwner, config, started, service)
		if err != nil {
			return err
		}
	}
	if service {
		evidence, err := registerTelemetryReadiness(scope, "telemetry:exporter")
		if err != nil {
			return err
		}
		ship := sink
		sink = func(ctx context.Context, batch []natelemetry.SpanRecord) error {
			err := ship(ctx, batch)
			observeTelemetryDelivery(evidence, err)
			return err
		}
	}
	owner.runtime.span, err = natelemetry.StartSpanExporter(natelemetry.SpanExporterConfig{
		QueueCapacity:   int(p.queue),
		RootSampleRatio: p.sampleRatio,
		Sink:            sink,
	})
	if err != nil {
		return err
	}
	if err := RegisterInitializerResource(scope, telemetryRuntimeResource, &owner.runtime); err != nil {
		return err
	}
	if owner.runtime.metrics != nil {
		owner.runtime.metrics.start()
	}
	return nil
}

// newTelemetryTransport 业务作用：确立应用私有的 Collector HTTP 连接池和有限拨号预算。
// 参数说明: 无。
// 返回：尚未拨号的独立传输，实际退出后由应用退役。
func newTelemetryTransport() *http.Transport {
	dialer := net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          8,
		MaxIdleConnsPerHost:   4,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
	}
}

// telemetryLogSink 业务作用：没有 Collector 时以固定服务归属在日志中留下已采样跨度关联信息。
// 参数说明：
// - identity：已冻结的低基数服务和实例归属。
// 返回：同步日志 sink，只记录业务操作名和关联标识。
func telemetryLogSink(identity natelemetry.OTLPResource) natelemetry.SpanSink {
	return func(ctx context.Context, batch []natelemetry.SpanRecord) error {
		for _, record := range batch {
			applicationLogger.DebugContext(ctx, "Telemetry span",
				"trace_id", record.Context.TraceIDHex(), "span_id", record.Context.SpanIDHex(),
				"span_name", record.Name, "service_name", identity.ServiceName, "service_instance_id", identity.ServiceInstanceID)
		}
		return nil
	}
}

// registerTelemetryReadiness 业务作用：为一个独立遥测出口登记不会阻断接流的初始证据。
// 参数说明：
// - scope：当前 Hosted 初始化器的真实登记权限。
// - name：组件固定的贡献者名称。
// 返回：后续可独立降级和恢复的证据，登记失败时不交付部分出口。
func registerTelemetryReadiness(scope *Scope, name string) (ReadinessContributor, error) {
	contributor, err := registerInitializerReadiness(scope, name, validResourceName(name), ReadinessPolicy{
		FailureThreshold:  1,
		RecoveryThreshold: 1,
	})
	if err != nil {
		return ReadinessContributor{}, err
	}
	return contributor, contributor.Observe(DependencyReady, ReadinessHealthy)
}

// observeTelemetryDelivery 业务作用：按这个出口真实的收集或送出回执更新非关键健康证据。
// 参数说明：
// - contributor：本出口独有的就绪证据，Batch 没有该登记。
// - err：当前周期同一个来源或 Collector 的交付结局。
// 返回：失败标为轻度故障，后续成功恢复。组件不会因此关停业务请求。
func observeTelemetryDelivery(contributor ReadinessContributor, err error) {
	if contributor.registry == nil {
		return
	}
	if err != nil {
		_ = contributor.Observe(DependencyDegraded, ReadinessDegraded)
		return
	}
	_ = contributor.Observe(DependencyReady, ReadinessHealthy)
}

// close 业务作用：业务退出后触发两类尾批，并在真实退出之前保留两套出口的共享依赖。
// 参数说明：
// - ctx：本应用统一停机预算。
// 返回：全部回执和退出责任都已结算时成功。等待超时发出取消，原 owner 仍保持实际责任。
func (o *applicationTelemetryOwner) close(ctx context.Context) error {
	span, metric := o.runtime.span, o.runtime.metrics
	if span != nil {
		span.StopAdmission()
	}
	if metric != nil {
		metric.stop()
	}
	var spanErr, metricErr error
	if span != nil {
		spanErr = span.Wait(ctx)
	}
	if metric != nil {
		metricErr = metric.wait(ctx)
	}
	if span != nil && !span.Snapshot().Closed || metric != nil && !metric.snapshot().Closed {
		// 限期只能请求取消，仍持有快照来源或网络资源的回调必须实际退出后才可释放依赖。
		if span != nil {
			span.Abort()
		}
		if metric != nil {
			metric.abort()
		}
		return errors.Join(spanErr, metricErr)
	}
	if o.transport != nil {
		o.transport.CloseIdleConnections()
	}
	for _, terminal := range []error{spanErr, metricErr} {
		if terminal != nil && !errors.Is(o.app.Snapshot().Err, terminal) {
			o.app.observeFailureHistory(o.app.recordFailure(terminal))
		}
	}
	return nil
}

// Telemetry 业务作用：取得本应用已开放的遥测业务句柄，供 Web、客户端和作业继续传播及记录。
// 参数说明: 无。
// 返回：本启动代的只写及观测句柄。未启用、启动中或停止时拒绝。
func (a *Application) Telemetry() (*Telemetry, error) {
	handle, err := lookupReadyInitializerHandle[*Telemetry](a, TelemetryInitializer, telemetryRuntimeResource)
	if err != nil {
		return nil, err
	}
	registered := *handle.value
	return &registered, nil
}

// LookupTelemetry 业务作用：在声明依赖的阶段固定同一应用的遥测记录器，供 Service 或 Batch 业务实际使用。
// 参数说明：
// - scope：本阶段初始化的依赖与查找资格。
// 返回：同代记录与观测句柄，缺失或无依赖时拒绝。
func LookupTelemetry(scope *Scope) (*Telemetry, error) {
	handle, err := LookupInitializerResource[*Telemetry](scope, TelemetryInitializer, telemetryRuntimeResource)
	if err != nil {
		return nil, err
	}
	registered := *handle.value
	return &registered, nil
}

// Recorder 业务作用：提供当前应用的有界跨度写入资格，原应用负责生命周期。
// 参数说明: 无。
// 返回：固定原导出器的只写句柄，空值使用空记录器。
func (t *Telemetry) Recorder() natelemetry.SpanRecorder {
	if t == nil {
		return natelemetry.SpanRecorder{}
	}
	return t.span.Recorder()
}

// Snapshot 业务作用：读取本代两个出口的已确认交付和实际在途状态。
// 参数说明: 无。
// 返回：独立状态，不重新进入来源或向 Collector 发请求。
func (t *Telemetry) Snapshot() TelemetrySnapshot {
	if t == nil {
		return TelemetrySnapshot{}
	}
	return TelemetrySnapshot{
		Spans:   t.span.Snapshot(),
		Metrics: t.metrics.snapshot(),
	}
}
